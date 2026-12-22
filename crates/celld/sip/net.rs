// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! SIP sockets: UDP receive loops, TCP connections, and outbound writes.

use super::{SipAdvertise, SipCommand};
use anyhow::{Context, Result};
use bytes::BytesMut;
use celld_logic::sip::{self, FrameDecision, RequestTarget, ResponseTarget, SipTransport};
use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::sync::mpsc;

static NEXT_CONN_ID: AtomicU64 = AtomicU64::new(1);

type TcpWriterMap = Arc<Mutex<HashMap<u64, mpsc::UnboundedSender<Vec<u8>>>>>;
type UdpSocketPool = Arc<Mutex<Vec<(SocketAddr, Arc<UdpSocket>)>>>;

/// Shared handles to every SIP socket on this node.
#[derive(Clone)]
pub(super) struct SipNet {
    pub(super) cmd_tx: mpsc::UnboundedSender<SipCommand>,
    pub(super) udp_pool: UdpSocketPool,
    pub(super) tcp_writers: TcpWriterMap,
    pub(super) peer_conns: Arc<Mutex<HashMap<SocketAddr, u64>>>,
    pub(super) advertise: Option<SipAdvertise>,
}

pub(super) fn spawn_udp_recv_loop(
    sock_idx: usize,
    udp_recv: Arc<UdpSocket>,
    cmd_tx_udp: mpsc::UnboundedSender<SipCommand>,
) {
    crate::asyncrt::spawn(async move {
        let mut buf = vec![0u8; 65536];
        loop {
            match udp_recv.recv_from(&mut buf).await {
                Ok((n, source)) => {
                    let bytes = buf[..n].to_vec();
                    if cmd_tx_udp
                        .send(SipCommand::InboundUdp {
                            sock_idx,
                            bytes,
                            source,
                        })
                        .is_err()
                    {
                        break;
                    }
                }
                Err(err) => {
                    tracing::warn!(sock_idx, %err, "SIP UDP recv error");
                    break;
                }
            }
        }
    })
    .detach();
}

pub(super) fn spawn_tcp_accept_loop(tcp: TcpListener, net: SipNet) {
    crate::asyncrt::spawn(async move {
        loop {
            match tcp.accept().await {
                Ok((stream, source)) => {
                    net.spawn_tcp_connection(stream, source, None);
                }
                Err(err) => {
                    tracing::warn!(%err, "SIP TCP accept error");
                    break;
                }
            }
        }
    })
    .detach();
}

impl SipNet {
    /// Return the bound UDP socket for `dest_is_v6`, binding an ephemeral one if needed.
    pub(super) fn outbound_udp(&self, dest_is_v6: bool) -> Result<(SocketAddr, Arc<UdpSocket>)> {
        let find = |pool: &[(SocketAddr, Arc<UdpSocket>)]| {
            pool.iter()
                .find(|(addr, _)| addr.is_ipv6() == dest_is_v6)
                .cloned()
        };
        if let Some(found) = find(&self.udp_pool.lock().unwrap()) {
            return Ok(found);
        }
        let bind_addr: SocketAddr = if dest_is_v6 {
            SocketAddr::from(([0u16; 8], 0))
        } else {
            SocketAddr::from(([0u8, 0, 0, 0], 0))
        };
        let std_udp = std::net::UdpSocket::bind(bind_addr)
            .with_context(|| format!("bind ephemeral outbound SIP UDP socket {bind_addr}"))?;
        std_udp
            .set_nonblocking(true)
            .context("set outbound SIP UDP socket nonblocking")?;
        let local_addr = std_udp
            .local_addr()
            .context("read ephemeral SIP UDP socket address")?;
        let tokio_udp = Arc::new(
            UdpSocket::from_std(std_udp)
                .context("register ephemeral SIP UDP socket with tokio")?,
        );
        let sock_idx = {
            let mut pool = self.udp_pool.lock().unwrap();
            if let Some(found) = find(&pool) {
                return Ok(found);
            }
            pool.push((local_addr, tokio_udp.clone()));
            pool.len() - 1
        };
        spawn_udp_recv_loop(sock_idx, tokio_udp.clone(), self.cmd_tx.clone());
        Ok((local_addr, tokio_udp))
    }

    pub(super) fn udp_socket(&self, idx: usize) -> (SocketAddr, Arc<UdpSocket>) {
        let pool = self.udp_pool.lock().unwrap();
        pool.get(idx).cloned().unwrap_or_else(|| pool[0].clone())
    }

    /// The `host:port` that `remote` should use to reach the socket bound to `bound`.
    pub(super) fn advertised(&self, bound: SocketAddr, remote: IpAddr) -> String {
        if let Some(advertise) = &self.advertise {
            // An address of the other family is no use to this peer.
            if advertise.ip().is_none_or(|ip| ip.is_ipv6() == remote.is_ipv6()) {
                return advertise.host_port(bound.port());
            }
        }
        if !bound.ip().is_unspecified() {
            return bound.to_string();
        }
        let ip = probe_local_ip_for_remote(remote).unwrap_or(match remote {
            IpAddr::V4(_) => std::net::Ipv4Addr::LOCALHOST.into(),
            IpAddr::V6(_) => std::net::Ipv6Addr::LOCALHOST.into(),
        });
        SocketAddr::new(ip, bound.port()).to_string()
    }

    /// Send a response. `udp` is the socket that received the request, so that a
    /// phone behind NAT accepts the reply.
    pub(super) fn send_response(&self, target: ResponseTarget, bytes: Vec<u8>, udp: Arc<UdpSocket>) {
        match target {
            ResponseTarget::Datagram(addr) => send_datagram(udp, bytes, addr),
            ResponseTarget::SameConnection(conn_id) => {
                self.write_tcp(conn_id, bytes);
            }
        }
    }

    /// Queue bytes on an open connection, in call order. Returns them if it is closed.
    fn write_tcp(&self, conn_id: u64, bytes: Vec<u8>) -> Option<Vec<u8>> {
        let writers = self.tcp_writers.lock().unwrap();
        let Some(writer) = writers.get(&conn_id) else {
            return Some(bytes);
        };
        writer.send(bytes).err().map(|unsent| unsent.0)
    }

    fn spawn_tcp_connection(
        &self,
        stream: TcpStream,
        source: SocketAddr,
        initial_write: Option<Vec<u8>>,
    ) -> u64 {
        let conn_id = NEXT_CONN_ID.fetch_add(1, Ordering::Relaxed);
        let local_ip = stream.local_addr().ok().map(|addr| addr.ip());
        let (mut read_half, mut write_half) = stream.into_split();
        let (write_tx, mut write_rx) = mpsc::unbounded_channel::<Vec<u8>>();
        if let Some(bytes) = initial_write {
            let _ = write_tx.send(bytes);
        }

        crate::asyncrt::spawn(async move {
            while let Some(msg) = write_rx.recv().await {
                if write_half.write_all(&msg).await.is_err() {
                    break;
                }
            }
        })
        .detach();

        self.tcp_writers.lock().unwrap().insert(conn_id, write_tx);
        self.peer_conns.lock().unwrap().insert(source, conn_id);
        let net = self.clone();
        crate::asyncrt::spawn(async move {
            let mut buffer = BytesMut::with_capacity(8192);
            let max_bytes = 65535;
            let mut temp = [0u8; 4096];
            'read: loop {
                let n = match read_half.read(&mut temp).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => n,
                };
                buffer.extend_from_slice(&temp[..n]);
                loop {
                    match sip::frame(&buffer, max_bytes) {
                        FrameDecision::NeedMore => break,
                        FrameDecision::KeepAlive { len } => {
                            let _ = buffer.split_to(len);
                        }
                        FrameDecision::Message { len } => {
                            let bytes = buffer.split_to(len).to_vec();
                            let message = SipCommand::InboundTcp {
                                conn_id,
                                bytes,
                                source,
                                local_ip,
                            };
                            if net.cmd_tx.send(message).is_err() {
                                break 'read;
                            }
                        }
                        FrameDecision::Reject(_) => break 'read,
                    }
                }
            }
            net.tcp_writers.lock().unwrap().remove(&conn_id);
            // A newer connection to the same peer keeps its own entry.
            let mut peers = net.peer_conns.lock().unwrap();
            if peers.get(&source) == Some(&conn_id) {
                peers.remove(&source);
            }
        })
        .detach();

        conn_id
    }

    /// Write one request, reusing an open TCP connection if there is one.
    /// `target` must already be resolved to an address.
    pub(super) fn send_request(&self, target: &RequestTarget, payload: Vec<u8>) {
        let Some(dest) = target_addr(target) else {
            tracing::warn!(host = %target.host, "SIP request target is not an address");
            return;
        };
        match target.transport {
            SipTransport::Udp => match self.outbound_udp(dest.is_ipv6()) {
                Ok((_, udp)) => send_datagram(udp, payload, dest),
                Err(err) => tracing::warn!(%dest, %err, "no SIP UDP socket for this destination"),
            },
            SipTransport::Tcp => {
                let open = self.peer_conns.lock().unwrap().get(&dest).copied();
                let unsent = match open {
                    Some(conn_id) => self.write_tcp(conn_id, payload),
                    None => Some(payload),
                };
                let Some(payload) = unsent else {
                    return;
                };
                let net = self.clone();
                crate::asyncrt::spawn(async move {
                    match TcpStream::connect(dest).await {
                        Ok(stream) => {
                            net.spawn_tcp_connection(stream, dest, Some(payload));
                        }
                        Err(err) => tracing::warn!(%dest, %err, "SIP TCP connect failed"),
                    }
                })
                .detach();
            }
        }
    }
}

/// Send now if the socket has room, so that messages leave in the order they were
/// produced. Only a full socket buffer costs a task.
fn send_datagram(udp: Arc<UdpSocket>, bytes: Vec<u8>, addr: SocketAddr) {
    match udp.try_send_to(&bytes, addr) {
        Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
            crate::asyncrt::spawn(async move {
                let _ = udp.send_to(&bytes, addr).await;
            })
            .detach();
        }
        Err(err) => tracing::debug!(%addr, %err, "SIP UDP send failed"),
        Ok(_) => {}
    }
}

/// The address of a target whose host is already an IP address.
pub(super) fn target_addr(target: &RequestTarget) -> Option<SocketAddr> {
    let ip = target.host.parse::<IpAddr>().ok()?;
    Some(SocketAddr::new(ip, target.port))
}

pub(super) async fn resolve_host(host: &str, port: u16) -> Result<IpAddr> {
    tokio::net::lookup_host((host, port))
        .await
        .with_context(|| format!("resolve SIP host {host:?}"))?
        .next()
        .map(|addr| addr.ip())
        .with_context(|| format!("SIP host {host:?} has no address"))
}

/// The local address that packets to `remote` leave from. Connecting a UDP socket
/// picks a route without sending anything.
fn probe_local_ip_for_remote(remote: IpAddr) -> Option<IpAddr> {
    let any: SocketAddr = match remote {
        IpAddr::V4(_) => SocketAddr::from(([0u8, 0, 0, 0], 0)),
        IpAddr::V6(_) => SocketAddr::from(([0u16; 8], 0)),
    };
    let socket = std::net::UdpSocket::bind(any).ok()?;
    socket.connect(SocketAddr::new(remote, 9)).ok()?;
    let ip = socket.local_addr().ok()?.ip();
    (!ip.is_unspecified()).then_some(ip)
}
