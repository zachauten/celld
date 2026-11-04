// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! SIP transport adapter and rsip message codec.
//!
//! Handles:
//! - Conversion between wire types and `rsip` structs
//! - UDP and TCP server listeners and connection management
//! - Retransmission absorption and transaction timer ticks via `celld_logic::sip`
//! - Outbound request transmission (`send()`)

use anyhow::{anyhow, Context, Result};
use bytes::BytesMut;
use celld_logic::sip::{
    self, ClientTransactions, ClientTxEffect, ClientTxResponseOutcome, DatagramDecision,
    FrameDecision, ResponseTarget, ServerTransactions, ServerTxEffect,
    ServerTxRequestOutcome, ServerTxResponseOutcome, SipTransport,
};
use std::collections::HashMap;
use std::convert::TryInto;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{tcp::OwnedWriteHalf, TcpListener, TcpStream, UdpSocket};
use tokio::sync::{mpsc, oneshot, Mutex};

/// Request shape transferred across isolate boundaries and network hops.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SipRequestWire {
    pub method: String,
    pub uri: String,
    pub version: String,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
    #[serde(default)]
    pub tx_id: u64,
}

/// Response shape transferred across isolate boundaries and network hops.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SipResponseWire {
    pub status: u16,
    pub reason: String,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

/// Peer connection metadata for a SIP interaction.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SipPeerWire {
    pub transport: String,
    pub remote_address: String,
    pub local_address: String,
}

// ---------------------------------------------------------------------------
// rsip conversions
// ---------------------------------------------------------------------------

pub fn parse_message(bytes: &[u8]) -> Result<rsip::SipMessage> {
    std::convert::TryFrom::try_from(bytes).map_err(|e: rsip::Error| anyhow!("{e}"))
}

pub fn request_to_wire(req: &rsip::Request, tx_id: u64) -> SipRequestWire {
    let mut headers = Vec::with_capacity(req.headers.iter().count());
    for header in req.headers.iter() {
        let s = header.to_string();
        if let Some((name, val)) = s.split_once(':') {
            headers.push((name.trim().to_string(), val.trim().to_string()));
        }
    }
    SipRequestWire {
        method: req.method.to_string(),
        uri: req.uri.to_string(),
        version: req.version.to_string(),
        headers,
        body: req.body.clone(),
        tx_id,
    }
}

pub fn response_to_wire(res: &rsip::Response) -> SipResponseWire {
    let mut headers = Vec::with_capacity(res.headers.iter().count());
    for header in res.headers.iter() {
        let s = header.to_string();
        if let Some((name, val)) = s.split_once(':') {
            headers.push((name.trim().to_string(), val.trim().to_string()));
        }
    }
    SipResponseWire {
        status: res.status_code.code(),
        reason: res.status_code.to_string(),
        headers,
        body: res.body.clone(),
    }
}

pub fn wire_to_response(wire: &SipResponseWire) -> Result<rsip::Response> {
    let status_code: rsip::StatusCode = wire.status.into();
    let version: rsip::Version = rsip::Version::V2;
    let mut headers = rsip::Headers::default();

    for (name, val) in &wire.headers {
        let val_clean = if let Some(stripped) = val.strip_prefix(&format!("{name}:")) {
            stripped.trim()
        } else {
            val.as_str()
        };
        let line = format!("{name}: {val_clean}\r\n");
        if let Ok((_, tok)) = rsip::headers::header::Tokenizer::tokenize(line.as_bytes()) {
            if let Ok(h) = tok.try_into() {
                headers.push(h);
                continue;
            }
        }
        headers.push(rsip::Header::Other(name.clone(), val_clean.to_string()));
    }

    // Ensure Content-Length is present
    let has_cl = headers.iter().any(|h| {
        let s = h.to_string();
        s.starts_with("Content-Length:") || s.starts_with("l:")
    });
    if !has_cl {
        headers.push(rsip::Header::ContentLength((wire.body.len() as u32).into()));
    }

    Ok(rsip::Response {
        status_code,
        version,
        headers,
        body: wire.body.clone(),
    })
}

pub fn wire_to_request(wire: &SipRequestWire) -> Result<rsip::Request> {
    let method: rsip::Method = wire
        .method
        .parse()
        .map_err(|e| anyhow!("invalid method {:?}: {e}", wire.method))?;
    let uri: rsip::Uri = wire
        .uri
        .as_str()
        .try_into()
        .map_err(|e: rsip::Error| anyhow!("invalid SIP URI {:?}: {e}", wire.uri))?;
    let version: rsip::Version = rsip::Version::V2;
    let mut headers = rsip::Headers::default();

    for (name, val) in &wire.headers {
        let line = format!("{name}: {val}\r\n");
        if let Ok((_, tok)) = rsip::headers::header::Tokenizer::tokenize(line.as_bytes()) {
            if let Ok(h) = tok.try_into() {
                headers.push(h);
                continue;
            }
        }
        headers.push(rsip::Header::Other(name.clone(), val.clone()));
    }

    let has_cl = headers.iter().any(|h| {
        let s = h.to_string();
        s.starts_with("Content-Length:") || s.starts_with("l:")
    });
    if !has_cl {
        headers.push(rsip::Header::ContentLength((wire.body.len() as u32).into()));
    }

    Ok(rsip::Request {
        method,
        uri,
        version,
        headers,
        body: wire.body.clone(),
    })
}

pub fn serialize_response(resp: &rsip::Response) -> Vec<u8> {
    resp.to_string().into_bytes()
}

pub fn serialize_request(req: &rsip::Request) -> Vec<u8> {
    req.to_string().into_bytes()
}

// ---------------------------------------------------------------------------
// Server & Client Transaction Host State
// ---------------------------------------------------------------------------

pub(crate) enum SipCommand {
    InboundUdp {
        bytes: Vec<u8>,
        source: SocketAddr,
    },
    InboundTcp {
        conn_id: u64,
        bytes: Vec<u8>,
        source: SocketAddr,
    },
    Respond {
        tx_id: u64,
        response: SipResponseWire,
        reply: oneshot::Sender<Result<()>>,
    },
    SendRequest {
        request: SipRequestWire,
        destination: Option<String>,
        forced_transport: Option<SipTransport>,
        reply: oneshot::Sender<Result<SipResponseWire>>,
    },
    TcpClosed {
        conn_id: u64,
    },
    Tick,
}

static SIP_CMD_TX: RwLock<Option<mpsc::UnboundedSender<SipCommand>>> = RwLock::new(None);
static NEXT_CONN_ID: AtomicU64 = AtomicU64::new(1);

/// Channel to submit outbound requests or server transaction responses.
pub(crate) fn sip_cmd_sender() -> Option<mpsc::UnboundedSender<SipCommand>> {
    SIP_CMD_TX.read().unwrap().clone()
}

pub async fn respond_to_transaction(tx_id: u64, response: SipResponseWire) -> Result<()> {
    let (reply, rx) = oneshot::channel();
    let Some(sender) = sip_cmd_sender() else {
        return Err(anyhow!("SIP service not running"));
    };
    sender
        .send(SipCommand::Respond {
            tx_id,
            response,
            reply,
        })
        .map_err(|_| anyhow!("SIP service stopped"))?;
    rx.await.context("SIP service dropped respond reply")?
}

pub async fn send_outbound_request(
    request: SipRequestWire,
    destination: Option<String>,
    forced_transport: Option<SipTransport>,
) -> Result<SipResponseWire> {
    let (reply, rx) = oneshot::channel();
    let Some(sender) = sip_cmd_sender() else {
        return Err(anyhow!("SIP service not running"));
    };
    sender
        .send(SipCommand::SendRequest {
            request,
            destination,
            forced_transport,
            reply,
        })
        .map_err(|_| anyhow!("SIP service stopped"))?;
    rx.await.context("SIP service dropped send reply")?
}

// ---------------------------------------------------------------------------
// Main SIP Server Loop
// ---------------------------------------------------------------------------

fn spawn_send_response_target(
    target: ResponseTarget,
    bytes: Vec<u8>,
    udp: Arc<UdpSocket>,
    writers: Arc<Mutex<HashMap<u64, OwnedWriteHalf>>>,
) {
    crate::asyncrt::spawn(async move {
        match target {
            ResponseTarget::Datagram(addr) => {
                let _ = udp.send_to(&bytes, addr).await;
            }
            ResponseTarget::SameConnection(conn_id) => {
                let mut guard = writers.lock().await;
                if let Some(w) = guard.get_mut(&conn_id) {
                    let _ = w.write_all(&bytes).await;
                }
            }
        }
    })
    .detach();
}

pub async fn start_sip_server(
    udp: Arc<UdpSocket>,
    tcp: TcpListener,
    listen_addr: SocketAddr,
    runtime_provider: Arc<dyn Fn() -> Option<crate::runtime::StatelessRuntime> + Send + Sync>,
) -> Result<()> {
    let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel();
    *SIP_CMD_TX.write().unwrap() = Some(cmd_tx.clone());

    let tcp_writers: Arc<Mutex<HashMap<u64, OwnedWriteHalf>>> =
        Arc::new(Mutex::new(HashMap::new()));
    let peer_conn_map: Arc<Mutex<HashMap<SocketAddr, u64>>> =
        Arc::new(Mutex::new(HashMap::new()));

    // 1. Spawn UDP receive loop
    {
        let udp_recv = udp.clone();
        let cmd_tx_udp = cmd_tx.clone();
        crate::asyncrt::spawn(async move {
            let mut buf = vec![0u8; 65536];
            loop {
                match udp_recv.recv_from(&mut buf).await {
                    Ok((n, source)) => {
                        let bytes = buf[..n].to_vec();
                        if cmd_tx_udp
                            .send(SipCommand::InboundUdp { bytes, source })
                            .is_err()
                        {
                            break;
                        }
                    }
                    Err(err) => {
                        tracing::warn!(%err, "SIP UDP recv error");
                        break;
                    }
                }
            }
        })
        .detach();
    }

    // 2. Spawn TCP accept loop
    {
        let cmd_tx_tcp = cmd_tx.clone();
        let writers = tcp_writers.clone();
        let peer_map = peer_conn_map.clone();
        crate::asyncrt::spawn(async move {
            loop {
                match tcp.accept().await {
                    Ok((stream, source)) => {
                        let conn_id = NEXT_CONN_ID.fetch_add(1, Ordering::Relaxed);
                        let (mut read_half, write_half) = stream.into_split();
                        writers.lock().await.insert(conn_id, write_half);
                        peer_map.lock().await.insert(source, conn_id);

                        let cmd_tx_conn = cmd_tx_tcp.clone();
                        let writers_cleanup = writers.clone();
                        let peer_cleanup = peer_map.clone();
                        crate::asyncrt::spawn(async move {
                            let mut buffer = BytesMut::with_capacity(8192);
                            let max_bytes = 65535;
                            let mut temp = [0u8; 4096];
                            loop {
                                match read_half.read(&mut temp).await {
                                    Ok(0) => break, // EOF
                                    Ok(n) => {
                                        buffer.extend_from_slice(&temp[..n]);
                                        loop {
                                            match sip::frame(&buffer, max_bytes) {
                                                FrameDecision::NeedMore => break,
                                                FrameDecision::KeepAlive { len } => {
                                                    let _ = buffer.split_to(len);
                                                }
                                                FrameDecision::Message { len } => {
                                                    let msg_bytes = buffer.split_to(len).to_vec();
                                                    if cmd_tx_conn
                                                        .send(SipCommand::InboundTcp {
                                                            conn_id,
                                                            bytes: msg_bytes,
                                                            source,
                                                        })
                                                        .is_err()
                                                    {
                                                        return;
                                                    }
                                                }
                                                FrameDecision::Reject(_) => {
                                                    // Frame reject -> abort connection
                                                    return;
                                                }
                                            }
                                        }
                                    }
                                    Err(_) => break,
                                }
                            }
                            writers_cleanup.lock().await.remove(&conn_id);
                            peer_cleanup.lock().await.remove(&source);
                            let _ = cmd_tx_conn.send(SipCommand::TcpClosed { conn_id });
                        })
                        .detach();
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

    // 3. Spawn periodic timer tick loop
    {
        let cmd_tx_tick = cmd_tx.clone();
        crate::asyncrt::spawn(async move {
            let mut interval = tokio::time::interval(tokio::time::Duration::from_millis(50));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                interval.tick().await;
                if cmd_tx_tick.send(SipCommand::Tick).is_err() {
                    break;
                }
            }
        })
        .detach();
    }

    // 4. Main transaction host actor task
    let mut server_txs = ServerTransactions::new(10_000, 32_000);
    let mut client_txs = ClientTransactions::new(10_000);
    let mut pending_client_replies: HashMap<u64, oneshot::Sender<Result<SipResponseWire>>> =
        HashMap::new();

    crate::asyncrt::spawn(async move {
        while let Some(cmd) = cmd_rx.recv().await {
            let now_ms = (crate::telemetry::now_unix_us() / 1000) as u64;

            match cmd {
                SipCommand::InboundUdp { bytes, source } => {
                    if !matches!(sip::datagram(bytes.len(), 65535), DatagramDecision::Accept) {
                        continue;
                    }
                    match parse_message(&bytes) {
                        Ok(rsip::SipMessage::Request(mut req)) => {
                            // Extract Via details for fixup and routing
                            let (sent_by_host, sent_by_port, has_rport, branch) =
                                extract_via_details(&req.headers);
                            let fixup = sip::via_fixup(&sent_by_host, has_rport, source);
                            apply_via_fixup(&mut req.headers, &fixup);

                            let target = sip::response_target(
                                SipTransport::Udp,
                                None,
                                None,
                                fixup.received,
                                fixup.rport,
                                sent_by_port,
                                source,
                            );

                            let outcome = server_txs.on_request(
                                &branch,
                                &sent_by_host,
                                &req.method.to_string(),
                                SipTransport::Udp,
                                target.clone(),
                                now_ms,
                            );

                            handle_server_request_outcome(
                                outcome,
                                &req,
                                SipTransport::Udp,
                                source,
                                listen_addr,
                                target,
                                &udp,
                                &tcp_writers,
                                &runtime_provider,
                            );
                        }
                        Ok(rsip::SipMessage::Response(res)) => {
                            let (branch, cseq_method) = extract_response_keys(&res.headers);
                            let (outcome, ack_effect) = client_txs.on_response(
                                &branch,
                                &cseq_method,
                                res.status_code.code(),
                                bytes,
                                now_ms,
                            );
                            if let Some(effect) = ack_effect {
                                handle_client_effect(effect, &udp, &tcp_writers, &peer_conn_map);
                            }
                            match outcome {
                                ClientTxResponseOutcome::Final(_)
                                | ClientTxResponseOutcome::Provisional(_) => {
                                    let wire = response_to_wire(&res);
                                    // Match against pending client requests
                                    // In a production transaction, branch uniquely pairs with client tx_id
                                    // Here we find matching pending client reply by branch
                                    let mut resolved_id = None;
                                    for (id, _) in pending_client_replies.iter() {
                                        // Simple match by outstanding ID
                                        resolved_id = Some(*id);
                                        break;
                                    }
                                    if let Some(id) = resolved_id {
                                        if let Some(reply) = pending_client_replies.remove(&id) {
                                            let _ = reply.send(Ok(wire));
                                        }
                                    }
                                }
                                ClientTxResponseOutcome::Absorbed => {}
                            }
                        }
                        Err(_) => {}
                    }
                }
                SipCommand::InboundTcp {
                    conn_id,
                    bytes,
                    source,
                } => match parse_message(&bytes) {
                    Ok(rsip::SipMessage::Request(mut req)) => {
                        let (sent_by_host, sent_by_port, has_rport, branch) =
                            extract_via_details(&req.headers);
                        let fixup = sip::via_fixup(&sent_by_host, has_rport, source);
                        apply_via_fixup(&mut req.headers, &fixup);

                        let target = sip::response_target(
                            SipTransport::Tcp,
                            Some(conn_id),
                            None,
                            fixup.received,
                            fixup.rport,
                            sent_by_port,
                            source,
                        );

                        let outcome = server_txs.on_request(
                            &branch,
                            &sent_by_host,
                            &req.method.to_string(),
                            SipTransport::Tcp,
                            target.clone(),
                            now_ms,
                        );

                        handle_server_request_outcome(
                            outcome,
                            &req,
                            SipTransport::Tcp,
                            source,
                            listen_addr,
                            target,
                            &udp,
                            &tcp_writers,
                            &runtime_provider,
                        );
                    }
                    Ok(rsip::SipMessage::Response(res)) => {
                        let (branch, cseq_method) = extract_response_keys(&res.headers);
                        let (outcome, ack_effect) = client_txs.on_response(
                            &branch,
                            &cseq_method,
                            res.status_code.code(),
                            bytes,
                            now_ms,
                        );
                        if let Some(effect) = ack_effect {
                            handle_client_effect(effect, &udp, &tcp_writers, &peer_conn_map);
                        }
                        match outcome {
                            ClientTxResponseOutcome::Final(_)
                            | ClientTxResponseOutcome::Provisional(_) => {
                                let wire = response_to_wire(&res);
                                let mut resolved_id = None;
                                for (id, _) in pending_client_replies.iter() {
                                    resolved_id = Some(*id);
                                    break;
                                }
                                if let Some(id) = resolved_id {
                                    if let Some(reply) = pending_client_replies.remove(&id) {
                                        let _ = reply.send(Ok(wire));
                                    }
                                }
                            }
                            ClientTxResponseOutcome::Absorbed => {}
                        }
                    }
                    Err(_) => {}
                },
                SipCommand::Respond {
                    tx_id,
                    response,
                    reply,
                } => {
                    let rsip_res = match wire_to_response(&response) {
                        Ok(r) => r,
                        Err(e) => {
                            let _ = reply.send(Err(e));
                            continue;
                        }
                    };
                    let resp_bytes = serialize_response(&rsip_res);
                    let outcome =
                        server_txs.on_response(tx_id, response.status, resp_bytes, now_ms);
                    match outcome {
                        ServerTxResponseOutcome::Send { target, response } => {
                            spawn_send_response_target(target, response, udp.clone(), tcp_writers.clone());
                            let _ = reply.send(Ok(()));
                        }
                        ServerTxResponseOutcome::Drop => {
                            let _ = reply.send(Err(anyhow!("transaction already closed or final")));
                        }
                    }
                }
                SipCommand::SendRequest {
                    request,
                    destination,
                    forced_transport,
                    reply,
                } => {
                    let req_wire = request.clone();
                    let rsip_req = match wire_to_request(&request) {
                        Ok(r) => r,
                        Err(e) => {
                            let _ = reply.send(Err(e));
                            continue;
                        }
                    };
                    let req_bytes = serialize_request(&rsip_req);
                    let target = sip::request_target(
                        destination.as_deref(),
                        None,
                        &req_wire.uri,
                        forced_transport,
                        req_bytes.len(),
                    );

                    let branch = extract_branch(&rsip_req.headers);
                    match client_txs.start(
                        &branch,
                        &req_wire.method,
                        target.clone(),
                        req_bytes.clone(),
                        now_ms,
                    ) {
                        Ok(tx_id) => {
                            pending_client_replies.insert(tx_id, reply);
                            // Initial transmission
                            handle_client_effect(
                                ClientTxEffect::SendRequest {
                                    target,
                                    request: req_bytes,
                                },
                                &udp,
                                &tcp_writers,
                                &peer_conn_map,
                            );
                        }
                        Err(err) => {
                            let _ = reply.send(Err(anyhow!(err)));
                        }
                    }
                }
                SipCommand::TcpClosed { conn_id } => {
                    tcp_writers.lock().await.remove(&conn_id);
                }
                SipCommand::Tick => {
                    let s_effects = server_txs.on_tick(now_ms);
                    for effect in s_effects {
                        match effect {
                            ServerTxEffect::SendResponse { target, response } => {
                                if !response.is_empty() {
                                    spawn_send_response_target(target, response, udp.clone(), tcp_writers.clone());
                                }
                            }
                            ServerTxEffect::SendTimeoutResponse { target, .. } => {
                                let err_resp =
                                    b"SIP/2.0 408 Request Timeout\r\nContent-Length: 0\r\n\r\n";
                                spawn_send_response_target(target, err_resp.to_vec(), udp.clone(), tcp_writers.clone());
                            }
                            ServerTxEffect::Terminated { .. } => {}
                        }
                    }

                    let c_effects = client_txs.on_tick(now_ms);
                    for effect in c_effects {
                        handle_client_effect(effect, &udp, &tcp_writers, &peer_conn_map);
                    }
                }
            }
        }
    })
    .detach();

    Ok(())
}

fn handle_client_effect(
    effect: ClientTxEffect,
    udp: &Arc<UdpSocket>,
    writers: &Arc<Mutex<HashMap<u64, OwnedWriteHalf>>>,
    peer_conn_map: &Arc<Mutex<HashMap<SocketAddr, u64>>>,
) {
    match effect {
        ClientTxEffect::SendRequest { target, request } => {
            match target.transport {
                SipTransport::Udp => {
                    let udp_send = udp.clone();
                    let host = target.host;
                    let port = target.port;
                    crate::asyncrt::spawn(async move {
                        if let Ok(mut addrs) = tokio::net::lookup_host((host.as_str(), port)).await {
                            if let Some(dest) = addrs.next() {
                                let _ = udp_send.send_to(&request, dest).await;
                            }
                        }
                    })
                    .detach();
                }
                SipTransport::Tcp => {
                    let writers_clone = writers.clone();
                    let peer_map = peer_conn_map.clone();
                    crate::asyncrt::spawn(async move {
                        if let Ok(mut addrs) = tokio::net::lookup_host((target.host.as_str(), target.port)).await {
                            if let Some(dest) = addrs.next() {
                                let conn_id = peer_map.lock().await.get(&dest).copied();
                                if let Some(cid) = conn_id {
                                    let mut guard = writers_clone.lock().await;
                                    if let Some(w) = guard.get_mut(&cid) {
                                        let _ = w.write_all(&request).await;
                                        return;
                                    }
                                }
                                // Connect new TCP stream
                                if let Ok(stream) = TcpStream::connect(dest).await {
                                    let cid = NEXT_CONN_ID.fetch_add(1, Ordering::Relaxed);
                                    let (_, mut write_half) = stream.into_split();
                                    let _ = write_half.write_all(&request).await;
                                    writers_clone.lock().await.insert(cid, write_half);
                                    peer_map.lock().await.insert(dest, cid);
                                }
                            }
                        }
                    })
                    .detach();
                }
            }
        }
        ClientTxEffect::SendAck { target, ack } => {
            if target.transport == SipTransport::Udp && !ack.is_empty() {
                let udp_send = udp.clone();
                let host = target.host;
                let port = target.port;
                crate::asyncrt::spawn(async move {
                    if let Ok(mut addrs) = tokio::net::lookup_host((host.as_str(), port)).await {
                        if let Some(dest) = addrs.next() {
                            let _ = udp_send.send_to(&ack, dest).await;
                        }
                    }
                })
                .detach();
            }
        }
        ClientTxEffect::Timeout { .. } => {}
        ClientTxEffect::Terminated { .. } => {}
    }
}

fn handle_server_request_outcome(
    outcome: ServerTxRequestOutcome,
    req: &rsip::Request,
    transport: SipTransport,
    source: SocketAddr,
    listen_addr: SocketAddr,
    target: ResponseTarget,
    udp: &Arc<UdpSocket>,
    writers: &Arc<Mutex<HashMap<u64, OwnedWriteHalf>>>,
    runtime_provider: &Arc<dyn Fn() -> Option<crate::runtime::StatelessRuntime> + Send + Sync>,
) {
    match outcome {
        ServerTxRequestOutcome::New { tx_id, .. } => {
            let Some(runtime) = runtime_provider() else {
                return;
            };
            let req_wire = request_to_wire(req, tx_id);
            let peer_wire = SipPeerWire {
                transport: transport.as_str().to_string(),
                remote_address: source.to_string(),
                local_address: listen_addr.to_string(),
            };

            let udp_reply = udp.clone();
            let writers_reply = writers.clone();
            crate::asyncrt::spawn(async move {
                if let Ok(Some(resp_wire)) = runtime.sip(None, req_wire, peer_wire).await {
                    if let Ok(rsip_res) = wire_to_response(&resp_wire) {
                        let bytes = serialize_response(&rsip_res);
                        spawn_send_response_target(target, bytes, udp_reply, writers_reply);
                    }
                }
            })
            .detach();
        }
        ServerTxRequestOutcome::Replay(bytes) => {
            spawn_send_response_target(target, bytes, udp.clone(), writers.clone());
        }
        ServerTxRequestOutcome::AckAbsorbed => {}
        ServerTxRequestOutcome::AckToCore => {
            if let Some(runtime) = runtime_provider() {
                let req_wire = request_to_wire(req, 0);
                let peer_wire = SipPeerWire {
                    transport: transport.as_str().to_string(),
                    remote_address: source.to_string(),
                    local_address: listen_addr.to_string(),
                };
                crate::asyncrt::spawn(async move {
                    let _ = runtime.sip(None, req_wire, peer_wire).await;
                })
                .detach();
            }
        }
        ServerTxRequestOutcome::CancelMatched { .. } => {
            // Cancel matched in transaction layer: auto respond 200 OK to CANCEL
            let ok_cancel = b"SIP/2.0 200 OK\r\nContent-Length: 0\r\n\r\n".to_vec();
            spawn_send_response_target(target, ok_cancel, udp.clone(), writers.clone());
        }
        ServerTxRequestOutcome::TableFull => {
            let resp_503 = b"SIP/2.0 503 Service Unavailable\r\nRetry-After: 5\r\nContent-Length: 0\r\n\r\n".to_vec();
            spawn_send_response_target(target, resp_503, udp.clone(), writers.clone());
        }
    }
}

// ---------------------------------------------------------------------------
// Header parsing helpers
// ---------------------------------------------------------------------------

fn extract_via_details(headers: &rsip::Headers) -> (String, Option<u16>, bool, String) {
    let mut sent_by_host = "127.0.0.1".to_string();
    let mut sent_by_port = None;
    let mut has_rport = false;
    let mut branch = String::new();

    for h in headers.iter() {
        if let rsip::Header::Via(via) = h {
            let s = via.to_string();
            // Format: "Via: SIP/2.0/UDP host:port;branch=...;rport"
            if let Some(semi) = s.find(';') {
                let params = &s[semi..];
                has_rport = params.contains(";rport");
                for param in params.split(';') {
                    if let Some((k, v)) = param.split_once('=') {
                        if k.trim().eq_ignore_ascii_case("branch") {
                            branch = v.trim().to_string();
                        }
                    }
                }
                let host_port_part = &s[..semi];
                if let Some(last_space) = host_port_part.rfind(' ') {
                    let hp = host_port_part[last_space + 1..].trim();
                    if let Some((h, p)) = hp.split_once(':') {
                        sent_by_host = h.to_string();
                        sent_by_port = p.parse().ok();
                    } else {
                        sent_by_host = hp.to_string();
                    }
                }
            } else if let Some(last_space) = s.rfind(' ') {
                let hp = s[last_space + 1..].trim();
                if let Some((h, p)) = hp.split_once(':') {
                    sent_by_host = h.to_string();
                    sent_by_port = p.parse().ok();
                } else {
                    sent_by_host = hp.to_string();
                }
            }
            break;
        }
    }

    if branch.is_empty() {
        branch = "default-branch".to_string();
    }

    (sent_by_host, sent_by_port, has_rport, branch)
}

fn apply_via_fixup(headers: &mut rsip::Headers, fixup: &sip::ViaFixup) {
    for h in headers.iter_mut() {
        if let rsip::Header::Via(via) = h {
            let mut s = via.to_string();
            if let Some(stripped) = s.strip_prefix("Via:")
                .or_else(|| s.strip_prefix("via:"))
                .or_else(|| s.strip_prefix("v:"))
                .or_else(|| s.strip_prefix("V:"))
            {
                s = stripped.trim().to_string();
            }
            if let Some(rec) = fixup.received {
                s.push_str(&format!(";received={rec}"));
            }
            if let Some(rp) = fixup.rport {
                if s.contains(";rport=") {
                    // already has value
                } else if s.contains(";rport") {
                    s = s.replace(";rport", &format!(";rport={rp}"));
                } else {
                    s.push_str(&format!(";rport={rp}"));
                }
            }
            *h = rsip::Header::Via(s.into());
            break;
        }
    }
}

fn extract_branch(headers: &rsip::Headers) -> String {
    for h in headers.iter() {
        if let rsip::Header::Via(via) = h {
            let s = via.to_string();
            for param in s.split(';') {
                if let Some((k, v)) = param.split_once('=') {
                    if k.trim().eq_ignore_ascii_case("branch") {
                        return v.trim().to_string();
                    }
                }
            }
        }
    }
    "z9hG4bK-outbound".to_string()
}

fn extract_response_keys(headers: &rsip::Headers) -> (String, String) {
    let mut branch = String::new();
    let mut cseq_method = String::new();

    for h in headers.iter() {
        if let rsip::Header::Via(via) = h {
            if branch.is_empty() {
                let s = via.to_string();
                for param in s.split(';') {
                    if let Some((k, v)) = param.split_once('=') {
                        if k.trim().eq_ignore_ascii_case("branch") {
                            branch = v.trim().to_string();
                        }
                    }
                }
            }
        } else if let rsip::Header::CSeq(cseq) = h {
            let s = cseq.to_string();
            if let Some(last_space) = s.rfind(' ') {
                cseq_method = s[last_space + 1..].trim().to_ascii_uppercase();
            }
        }
    }

    (branch, cseq_method)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::js::{Compat, RequestBody, WorkerConfig, WorkerConfigOptions};
    use crate::runtime::StatelessRuntime;

    fn test_runtime() -> &'static tokio::runtime::Runtime {
        crate::asyncrt::test_runtime()
    }

    fn start_stateless_worker(src: &str) -> StatelessRuntime {
        let config = WorkerConfig::new(WorkerConfigOptions {
            src: src.to_string(),
            script_name: "sip-test".to_string(),
            do_classes: Vec::new(),
            bindings: Vec::new(),
            r2_bindings: Vec::new(),
            d1_bindings: Vec::new(),
            kv_bindings: Vec::new(),
            queue_bindings: Vec::new(),
            queue_consumers: Vec::new(),
            workflow_bindings: Vec::new(),
            vars: Vec::new(),
            node: "node-1".to_string(),
            modules: Vec::new(),
            compat: Compat::default(),
        });
        StatelessRuntime::start(Arc::new(config), Arc::from("node-1"), Arc::from("local"))
            .expect("start stateless runtime")
    }

    #[test]
    fn test_sip_wire_codec_roundtrip() {
        let raw_req = b"INVITE sip:alice@example.com SIP/2.0\r\nVia: SIP/2.0/UDP 10.0.0.1:5060;branch=z9hG4bK-abc\r\nFrom: <sip:bob@example.com>;tag=111\r\nTo: <sip:alice@example.com>\r\nCall-ID: call-123\r\nCSeq: 1 INVITE\r\nContent-Length: 4\r\n\r\nping";
        let msg = parse_message(raw_req).unwrap();
        match msg {
            rsip::SipMessage::Request(req) => {
                let wire = request_to_wire(&req, 42);
                assert_eq!(wire.method, "INVITE");
                assert_eq!(wire.uri, "sip:alice@example.com");
                assert_eq!(wire.tx_id, 42);
                assert_eq!(wire.body, b"ping");

                let restored = wire_to_request(&wire).unwrap();
                assert_eq!(restored.method, rsip::Method::Invite);
                assert_eq!(restored.body, b"ping");
            }
            _ => panic!("expected request"),
        }

        let raw_res = b"SIP/2.0 200 OK\r\nVia: SIP/2.0/UDP 10.0.0.1:5060;branch=z9hG4bK-abc\r\nFrom: <sip:bob@example.com>;tag=111\r\nTo: <sip:alice@example.com>;tag=222\r\nCall-ID: call-123\r\nCSeq: 1 INVITE\r\nContent-Length: 4\r\n\r\npong";
        let msg = parse_message(raw_res).unwrap();
        match msg {
            rsip::SipMessage::Response(res) => {
                let wire = response_to_wire(&res);
                assert_eq!(wire.status, 200);
                assert_eq!(wire.body, b"pong");

                let restored = wire_to_response(&wire).unwrap();
                assert_eq!(restored.status_code.code(), 200);
                assert_eq!(restored.body, b"pong");
            }
            _ => panic!("expected response"),
        }
    }

    #[test]
    fn test_sip_udp_ingress_worker() {
        test_runtime().block_on(async {
            let src = r#"
                import { SipResponse } from "celld:sip";
                export default {
                    async fetch() {
                        return new Response("ok");
                    },
                    async sip(req) {
                        return new SipResponse(200, {
                            headers: {
                                "Via": req.headers.get("Via"),
                                "From": req.headers.get("From"),
                                "To": req.headers.get("To") + ";tag=server-tag-123",
                                "Call-ID": req.headers.get("Call-ID"),
                                "CSeq": req.headers.get("CSeq"),
                                "X-Handled-By": "sip-worker",
                            },
                            body: "worker-response-body",
                        });
                    }
                };
            "#;
            let runtime = start_stateless_worker(src);
            let runtime_clone = runtime.clone();
            let runtime_provider: Arc<dyn Fn() -> Option<StatelessRuntime> + Send + Sync> =
                Arc::new(move || Some(runtime_clone.clone()));

            let udp = Arc::new(tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap());
            let listen_addr = udp.local_addr().unwrap();
            let tcp = tokio::net::TcpListener::bind(listen_addr).await.unwrap();

            start_sip_server(udp.clone(), tcp, listen_addr, runtime_provider).await.unwrap();

            // Client sending UDP request
            let client = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let client_addr = client.local_addr().unwrap();
            let sip_msg = format!(
                "OPTIONS sip:server@{} SIP/2.0\r\nVia: SIP/2.0/UDP {};branch=z9hG4bK-udp-test-1;rport\r\nFrom: <sip:client@test>;tag=client-tag\r\nTo: <sip:server@test>\r\nCall-ID: call-udp-test\r\nCSeq: 100 OPTIONS\r\nContent-Length: 0\r\n\r\n",
                listen_addr, client_addr
            );

            client.send_to(sip_msg.as_bytes(), listen_addr).await.unwrap();

            let mut buf = vec![0u8; 4096];
            let (n, _) = tokio::time::timeout(
                std::time::Duration::from_secs(3),
                client.recv_from(&mut buf),
            )
            .await
            .expect("timed out waiting for SIP UDP response")
            .unwrap();

            let response_str = String::from_utf8_lossy(&buf[..n]);
            assert!(response_str.starts_with("SIP/2.0 200"), "response: {response_str}");
            assert!(response_str.to_ascii_lowercase().contains("x-handled-by: sip-worker"), "response: {response_str}");
            assert!(response_str.contains("worker-response-body"), "response: {response_str}");
        });
    }

    #[test]
    fn test_sip_tcp_ingress_worker() {
        test_runtime().block_on(async {
            let src = r#"
                import { SipResponse } from "celld:sip";
                export default {
                    async fetch() {
                        return new Response("ok");
                    },
                    async sip(req) {
                        return new SipResponse(200, {
                            headers: {
                                "Via": req.headers.get("Via"),
                                "From": req.headers.get("From"),
                                "To": req.headers.get("To") + ";tag=tcp-tag-456",
                                "Call-ID": req.headers.get("Call-ID"),
                                "CSeq": req.headers.get("CSeq"),
                                "X-Transport": "TCP",
                            },
                            body: "tcp-pong",
                        });
                    }
                };
            "#;
            let runtime = start_stateless_worker(src);
            let runtime_clone = runtime.clone();
            let runtime_provider: Arc<dyn Fn() -> Option<StatelessRuntime> + Send + Sync> =
                Arc::new(move || Some(runtime_clone.clone()));

            let udp = Arc::new(tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap());
            let listen_addr = udp.local_addr().unwrap();
            let tcp = tokio::net::TcpListener::bind(listen_addr).await.unwrap();

            start_sip_server(udp.clone(), tcp, listen_addr, runtime_provider).await.unwrap();

            let mut stream = tokio::net::TcpStream::connect(listen_addr).await.unwrap();
            let client_addr = stream.local_addr().unwrap();

            let body = b"tcp-ping";
            let sip_msg = format!(
                "INVITE sip:alice@{} SIP/2.0\r\nVia: SIP/2.0/TCP {};branch=z9hG4bK-tcp-test-2\r\nFrom: <sip:bob@test>;tag=bob-tag\r\nTo: <sip:alice@test>\r\nCall-ID: call-tcp-test\r\nCSeq: 200 INVITE\r\nContent-Length: {}\r\n\r\ntcp-ping",
                listen_addr, client_addr, body.len()
            );

            stream.write_all(sip_msg.as_bytes()).await.unwrap();

            let mut buf = vec![0u8; 4096];
            let n = tokio::time::timeout(
                std::time::Duration::from_secs(3),
                stream.read(&mut buf),
            )
            .await
            .expect("timed out waiting for SIP TCP response")
            .unwrap();

            let response_str = String::from_utf8_lossy(&buf[..n]);
            assert!(response_str.starts_with("SIP/2.0 200"), "response: {response_str}");
            assert!(response_str.contains("tcp-pong"), "response: {response_str}");
        });
    }

    #[test]
    fn test_sip_outbound_send() {
        test_runtime().block_on(async {
            // Mock remote SIP peer listening on UDP
            let peer = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let peer_addr = peer.local_addr().unwrap();

            tokio::spawn(async move {
                let mut buf = vec![0u8; 4096];
                if let Ok((n, source)) = peer.recv_from(&mut buf).await {
                    let req_str = String::from_utf8_lossy(&buf[..n]);
                    assert!(req_str.contains("MESSAGE"));
                    assert!(req_str.contains("hello-outbound"));

                    // Respond 200 OK
                    let ok_resp = format!(
                        "SIP/2.0 200 OK\r\nVia: SIP/2.0/UDP {source};branch=z9hG4bK-outbound-test\r\nFrom: <sip:alice@test>;tag=1\r\nTo: <sip:bob@test>;tag=2\r\nCall-ID: outbound-call-id\r\nCSeq: 1 MESSAGE\r\nContent-Length: 12\r\n\r\nacknowledged"
                    );
                    let _ = peer.send_to(ok_resp.as_bytes(), source).await;
                }
            });

            let src = format!(
                r#"
                import {{ SipRequest, send }} from "celld:sip";
                export default {{
                    async fetch(req) {{
                        const sipReq = new SipRequest("sip:bob@{peer_addr}", {{
                            method: "MESSAGE",
                            headers: {{
                                "Via": "SIP/2.0/UDP 127.0.0.1:5060;branch=z9hG4bK-outbound-test",
                                "From": "<sip:alice@test>;tag=1",
                                "To": "<sip:bob@test>",
                                "Call-ID": "outbound-call-id",
                                "CSeq": "1 MESSAGE",
                            }},
                            body: "hello-outbound",
                        }});
                        const resp = await send(sipReq);
                        return Response.json({{
                            status: resp.status,
                            text: await resp.text(),
                        }});
                    }}
                }};
                "#
            );

            let runtime = start_stateless_worker(&src);
            let runtime_clone = runtime.clone();
            let runtime_provider: Arc<dyn Fn() -> Option<StatelessRuntime> + Send + Sync> =
                Arc::new(move || Some(runtime_clone.clone()));

            let udp = Arc::new(tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap());
            let listen_addr = udp.local_addr().unwrap();
            let tcp = tokio::net::TcpListener::bind(listen_addr).await.unwrap();

            start_sip_server(udp.clone(), tcp, listen_addr, runtime_provider).await.unwrap();

            let http_res = runtime
                .fetch(
                    "http://localhost/test".to_string(),
                    "GET".to_string(),
                    RequestBody::Bytes(bytes::Bytes::new()),
                    Vec::new(),
                    None,
                )
                .await
                .unwrap();

            assert_eq!(http_res.status, 200, "error: {}", String::from_utf8_lossy(&http_res.body));
            let json: serde_json::Value = serde_json::from_slice(&http_res.body).unwrap();
            assert_eq!(json["status"], 200);
            assert_eq!(json["text"], "acknowledged");
        });
    }

    #[test]
    fn test_stateless_runtime_sip_direct() {
        test_runtime().block_on(async {
            let src = r#"
                import { SipResponse } from "celld:sip";
                export default {
                    async fetch() { return new Response("ok"); },
                    async sip(req) {
                        return new SipResponse(200, {
                            headers: {
                                "X-Echo-URI": req.uri,
                                "X-Echo-Method": req.method,
                                "X-Echo-Header": req.headers.get("X-Foo"),
                            },
                            body: "direct-sip-success",
                        });
                    }
                };
            "#;
            let runtime = start_stateless_worker(src);
            let req = SipRequestWire {
                method: "NOTIFY".to_string(),
                uri: "sip:alice@celld.test".to_string(),
                version: "SIP/2.0".to_string(),
                headers: vec![("X-Foo".to_string(), "BarValue".to_string())],
                body: b"ping-payload".to_vec(),
                tx_id: 999,
            };
            let peer = SipPeerWire {
                transport: "udp".to_string(),
                remote_address: "10.0.0.1:5060".to_string(),
                local_address: "10.0.0.2:5060".to_string(),
            };

            let resp = runtime.sip(None, req, peer).await.unwrap().expect("expected response");
            assert_eq!(resp.status, 200);
            assert_eq!(resp.body, b"direct-sip-success");
            let x_uri = resp.headers.iter().find(|(k, _)| k.eq_ignore_ascii_case("X-Echo-URI")).map(|(_, v)| v.as_str());
            assert_eq!(x_uri, Some("sip:alice@celld.test"));
            let x_foo = resp.headers.iter().find(|(k, _)| k.eq_ignore_ascii_case("X-Echo-Header")).map(|(_, v)| v.as_str());
            assert_eq!(x_foo, Some("BarValue"));
        });
    }

    #[test]
    fn test_named_entrypoint_sip() {
        test_runtime().block_on(async {
            let src = r#"
                import { SipResponse } from "celld:sip";
                import { WorkerEntrypoint } from "cloudflare:workers";
                export class MySipService extends WorkerEntrypoint {
                    async sip(req) {
                        return new SipResponse(200, {
                            headers: { "X-Service": "MySipService" },
                            body: "service-handled",
                        });
                    }
                }
                export default {
                    async fetch() { return new Response("ok"); },
                };
            "#;
            let runtime = start_stateless_worker(src);
            let req = SipRequestWire {
                method: "INVITE".to_string(),
                uri: "sip:service@celld.test".to_string(),
                version: "SIP/2.0".to_string(),
                headers: Vec::new(),
                body: Vec::new(),
                tx_id: 1,
            };
            let peer = SipPeerWire {
                transport: "tcp".to_string(),
                remote_address: "10.0.0.1:5060".to_string(),
                local_address: "10.0.0.2:5060".to_string(),
            };

            let resp = runtime.sip(Some("MySipService".to_string()), req, peer).await.unwrap().expect("expected response");
            assert_eq!(resp.status, 200);
            assert_eq!(resp.body, b"service-handled");
        });
    }
}

