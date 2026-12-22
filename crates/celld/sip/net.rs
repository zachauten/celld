// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! SIP sockets: UDP receive loops, TCP connections, and outbound writes.

use super::SipCommand;
use anyhow::{Context, Result};
use bytes::BytesMut;
use celld_logic::sip::{self, FrameDecision, ResponseTarget, SipTransport};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::sync::{mpsc, Mutex};

static NEXT_CONN_ID: AtomicU64 = AtomicU64::new(1);

type TcpWriterMap = Arc<Mutex<HashMap<u64, mpsc::UnboundedSender<Vec<u8>>>>>;
type UdpSocketPool = Arc<std::sync::Mutex<Vec<(SocketAddr, Arc<UdpSocket>)>>>;

/// Shared handles to every SIP socket on this node.
#[derive(Clone)]
pub(super) struct SipNet {
    pub(super) cmd_tx: mpsc::UnboundedSender<SipCommand>,
    pub(super) udp_pool: UdpSocketPool,
    pub(super) tcp_writers: TcpWriterMap,
    pub(super) peer_conns: Arc<Mutex<HashMap<SocketAddr, u64>>>,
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

    pub(super) fn resolve_tx_udp_socket(
        &self,
        tx_id: u64,
        target: &ResponseTarget,
        tx_udp_sock: &HashMap<u64, usize>,
        peer_udp_sock: &HashMap<SocketAddr, usize>,
    ) -> Arc<UdpSocket> {
        if let Some(&idx) = tx_udp_sock.get(&tx_id) {
            return self.udp_socket(idx).1;
        }
        if let ResponseTarget::Datagram(addr) = target {
            if let Some(&idx) = peer_udp_sock.get(addr) {
                return self.udp_socket(idx).1;
            }
            let pool = self.udp_pool.lock().unwrap();
            if let Some((_, sock)) = pool
                .iter()
                .find(|(local, _)| local.is_ipv6() == addr.is_ipv6())
            {
                return sock.clone();
            }
        }
        self.udp_socket(0).1
    }

    pub(super) fn send_response(&self, target: ResponseTarget, bytes: Vec<u8>, udp: Arc<UdpSocket>) {
        let writers = self.tcp_writers.clone();
        crate::asyncrt::spawn(async move {
            match target {
                ResponseTarget::Datagram(addr) => {
                    let _ = udp.send_to(&bytes, addr).await;
                }
                ResponseTarget::SameConnection(conn_id) => {
                    let tx = writers.lock().await.get(&conn_id).cloned();
                    if let Some(tx) = tx {
                        let _ = tx.send(bytes);
                    }
                }
            }
        })
        .detach();
    }

    fn spawn_tcp_connection(
        &self,
        stream: TcpStream,
        source: SocketAddr,
        initial_write: Option<Vec<u8>>,
    ) -> u64 {
        let conn_id = NEXT_CONN_ID.fetch_add(1, Ordering::Relaxed);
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

        let net = self.clone();
        crate::asyncrt::spawn(async move {
            net.tcp_writers.lock().await.insert(conn_id, write_tx);
            net.peer_conns.lock().await.insert(source, conn_id);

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
                            };
                            if net.cmd_tx.send(message).is_err() {
                                break 'read;
                            }
                        }
                        FrameDecision::Reject(_) => break 'read,
                    }
                }
            }
            net.tcp_writers.lock().await.remove(&conn_id);
            net.peer_conns.lock().await.remove(&source);
            let _ = net.cmd_tx.send(SipCommand::TcpClosed { conn_id });
        })
        .detach();

        conn_id
    }

    /// Resolve `target` and write one request, reusing an open TCP connection if there is one.
    pub(super) fn send_request(&self, target: sip::RequestTarget, payload: Vec<u8>) {
        let net = self.clone();
        crate::asyncrt::spawn(async move {
            let Some(dest) = resolve_host(&target.host, target.port).await else {
                return;
            };
            match target.transport {
                SipTransport::Udp => {
                    if let Ok((_, udp)) = net.outbound_udp(dest.is_ipv6()) {
                        let _ = udp.send_to(&payload, dest).await;
                    }
                }
                SipTransport::Tcp => {
                    let conn_id = net.peer_conns.lock().await.get(&dest).copied();
                    if let Some(cid) = conn_id {
                        let tx = net.tcp_writers.lock().await.get(&cid).cloned();
                        if let Some(tx) = tx {
                            if tx.send(payload.clone()).is_ok() {
                                return;
                            }
                        }
                    }
                    if let Ok(stream) = TcpStream::connect(dest).await {
                        net.spawn_tcp_connection(stream, dest, Some(payload));
                    }
                }
            }
        })
        .detach();
    }
}

async fn resolve_host(host: &str, port: u16) -> Option<SocketAddr> {
    if let Ok(ip) = host.parse::<std::net::IpAddr>() {
        return Some(SocketAddr::new(ip, port));
    }
    tokio::net::lookup_host((host, port)).await.ok()?.next()
}
