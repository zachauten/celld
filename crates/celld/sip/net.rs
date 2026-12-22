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
use tokio::net::{TcpStream, UdpSocket};
use tokio::sync::{mpsc, Mutex};

static NEXT_CONN_ID: AtomicU64 = AtomicU64::new(1);

pub(super) type TcpWriterMap = Arc<Mutex<HashMap<u64, mpsc::UnboundedSender<Vec<u8>>>>>;
pub(super) type UdpSocketPool = Arc<std::sync::Mutex<Vec<(SocketAddr, Arc<UdpSocket>)>>>;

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

pub(super) fn select_or_bind_outbound_udp(
    pool: &UdpSocketPool,
    dest_is_v6: bool,
    cmd_tx: &mpsc::UnboundedSender<SipCommand>,
) -> Result<(SocketAddr, Arc<UdpSocket>)> {
    {
        let guard = pool.lock().unwrap();
        if let Some(found) = guard
            .iter()
            .find(|(addr, _)| addr.is_ipv6() == dest_is_v6)
        {
            return Ok(found.clone());
        }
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
        let mut guard = pool.lock().unwrap();
        if let Some(found) = guard
            .iter()
            .find(|(addr, _)| addr.is_ipv6() == dest_is_v6)
        {
            return Ok(found.clone());
        }
        let idx = guard.len();
        guard.push((local_addr, tokio_udp.clone()));
        idx
    };
    spawn_udp_recv_loop(sock_idx, tokio_udp.clone(), cmd_tx.clone());
    Ok((local_addr, tokio_udp))
}

pub(super) fn pool_udp_socket(pool: &UdpSocketPool, idx: usize) -> (SocketAddr, Arc<UdpSocket>) {
    let guard = pool.lock().unwrap();
    guard
        .get(idx)
        .cloned()
        .unwrap_or_else(|| guard[0].clone())
}

pub(super) fn resolve_tx_udp_socket(
    pool: &UdpSocketPool,
    tx_id: Option<u64>,
    target: &ResponseTarget,
    tx_udp_sock: &HashMap<u64, usize>,
    peer_udp_sock: &HashMap<SocketAddr, usize>,
) -> Arc<UdpSocket> {
    if let Some(id) = tx_id {
        if let Some(&idx) = tx_udp_sock.get(&id) {
            return pool_udp_socket(pool, idx).1;
        }
    }
    if let ResponseTarget::Datagram(addr) = target {
        if let Some(&idx) = peer_udp_sock.get(addr) {
            return pool_udp_socket(pool, idx).1;
        }
        let guard = pool.lock().unwrap();
        if let Some((_, sock)) = guard
            .iter()
            .find(|(local, _)| local.is_ipv6() == addr.is_ipv6())
        {
            return sock.clone();
        }
    }
    pool.lock().unwrap()[0].1.clone()
}

pub(super) fn spawn_send_response_target(
    target: ResponseTarget,
    bytes: Vec<u8>,
    udp: Arc<UdpSocket>,
    writers: TcpWriterMap,
) {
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

pub(super) fn spawn_tcp_connection(
    stream: TcpStream,
    source: SocketAddr,
    cmd_tx: mpsc::UnboundedSender<SipCommand>,
    writers: TcpWriterMap,
    peer_map: Arc<Mutex<HashMap<SocketAddr, u64>>>,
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

    let writers_insert = writers.clone();
    let peer_insert = peer_map.clone();
    crate::asyncrt::spawn(async move {
        writers_insert.lock().await.insert(conn_id, write_tx);
        peer_insert.lock().await.insert(source, conn_id);

        let mut buffer = BytesMut::with_capacity(8192);
        let max_bytes = 65535;
        let mut temp = [0u8; 4096];
        loop {
            match read_half.read(&mut temp).await {
                Ok(0) => break, // EOF
                Ok(n) => {
                    buffer.extend_from_slice(&temp[..n]);
                    let mut rejected = false;
                    loop {
                        match sip::frame(&buffer, max_bytes) {
                            FrameDecision::NeedMore => break,
                            FrameDecision::KeepAlive { len } => {
                                let _ = buffer.split_to(len);
                            }
                            FrameDecision::Message { len } => {
                                let msg_bytes = buffer.split_to(len).to_vec();
                                if cmd_tx
                                    .send(SipCommand::InboundTcp {
                                        conn_id,
                                        bytes: msg_bytes,
                                        source,
                                    })
                                    .is_err()
                                {
                                    rejected = true;
                                    break;
                                }
                            }
                            FrameDecision::Reject(_) => {
                                rejected = true;
                                break;
                            }
                        }
                    }
                    if rejected {
                        break;
                    }
                }
                Err(_) => break,
            }
        }
        writers.lock().await.remove(&conn_id);
        peer_map.lock().await.remove(&source);
        let _ = cmd_tx.send(SipCommand::TcpClosed { conn_id });
    })
    .detach();

    conn_id
}

pub(super) fn send_outbound_bytes(
    target: sip::RequestTarget,
    payload: Vec<u8>,
    cmd_tx: &mpsc::UnboundedSender<SipCommand>,
    udp_pool: &UdpSocketPool,
    writers: &TcpWriterMap,
    peer_conn_map: &Arc<Mutex<HashMap<SocketAddr, u64>>>,
) {
    match target.transport {
        SipTransport::Udp => {
            let pool = udp_pool.clone();
            let cmd_tx_udp = cmd_tx.clone();
            let host = target.host;
            let port = target.port;
            crate::asyncrt::spawn(async move {
                let dest = if let Ok(ip) = host.parse::<std::net::IpAddr>() {
                    Some(SocketAddr::new(ip, port))
                } else if let Ok(mut addrs) = tokio::net::lookup_host((host.as_str(), port)).await
                {
                    addrs.next()
                } else {
                    None
                };
                if let Some(dest) = dest {
                    if let Ok((_, udp_send)) =
                        select_or_bind_outbound_udp(&pool, dest.is_ipv6(), &cmd_tx_udp)
                    {
                        let _ = udp_send.send_to(&payload, dest).await;
                    }
                }
            })
            .detach();
        }
        SipTransport::Tcp => {
            let writers_clone = writers.clone();
            let peer_map = peer_conn_map.clone();
            let cmd_tx_conn = cmd_tx.clone();
            crate::asyncrt::spawn(async move {
                let resolved = if let Ok(ip) = target.host.parse::<std::net::IpAddr>() {
                    Some(SocketAddr::new(ip, target.port))
                } else if let Ok(mut addrs) =
                    tokio::net::lookup_host((target.host.as_str(), target.port)).await
                {
                    addrs.next()
                } else {
                    None
                };
                if let Some(dest) = resolved {
                    let conn_id = peer_map.lock().await.get(&dest).copied();
                    if let Some(cid) = conn_id {
                        let tx = writers_clone.lock().await.get(&cid).cloned();
                        if let Some(tx) = tx {
                            if tx.send(payload.clone()).is_ok() {
                                return;
                            }
                        }
                    }
                    // Connect new TCP stream and spawn both reader and writer loops
                    if let Ok(stream) = TcpStream::connect(dest).await {
                        spawn_tcp_connection(
                            stream,
                            dest,
                            cmd_tx_conn,
                            writers_clone,
                            peer_map,
                            Some(payload),
                        );
                    }
                }
            })
            .detach();
        }
    }
}
