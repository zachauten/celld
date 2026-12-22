// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! SIP service: public API, server start, and the transaction actor.
//!
//! - `codec` parses and serializes messages.
//! - `net` owns sockets, connections, and writes.
//! - Transaction decisions and timers live in `celld_logic::sip`.

mod codec;
mod net;

use anyhow::{anyhow, Context, Result};
use celld_logic::sip::{
    self, ClientTransactions, ClientTxEffect, ClientTxResponseOutcome, DatagramDecision,
    ResponseTarget, ServerTransactions, ServerTxEffect, ServerTxRequestOutcome,
    ServerTxResponseOutcome, SipTransport,
};
use codec::*;
use net::*;
use rand::RngCore;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, RwLock};
use tokio::net::{TcpListener, UdpSocket};
use tokio::sync::{mpsc, oneshot, Mutex};

pub use codec::{
    parse_message, request_to_wire, response_to_wire, serialize_request, serialize_response,
    wire_to_request, wire_to_response,
};

/// Request shape transferred across isolate boundaries and network hops.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SipRequestWire {
    pub method: String,
    pub uri: String,
    pub version: String,
    pub headers: Vec<(String, String)>,
    #[serde(default)]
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
    #[serde(default)]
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
// Server & Client Transaction Host State
// ---------------------------------------------------------------------------

pub(crate) enum SipCommand {
    InboundUdp {
        sock_idx: usize,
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

pub async fn start_sip_server(
    udp: Arc<UdpSocket>,
    tcp: TcpListener,
    listen_addr: SocketAddr,
    runtime_provider: Arc<dyn Fn() -> Option<crate::runtime::StatelessRuntime> + Send + Sync>,
) -> Result<()> {
    start_sip_server_multi(vec![udp], tcp, listen_addr, runtime_provider).await
}

pub async fn start_sip_server_multi(
    udps: Vec<Arc<UdpSocket>>,
    tcp: TcpListener,
    tcp_listen: SocketAddr,
    runtime_provider: Arc<dyn Fn() -> Option<crate::runtime::StatelessRuntime> + Send + Sync>,
) -> Result<()> {
    anyhow::ensure!(!udps.is_empty(), "start_sip_server_multi requires at least one UDP socket");
    let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel();
    *SIP_CMD_TX.write().unwrap() = Some(cmd_tx.clone());

    let mut initial_pool = Vec::with_capacity(udps.len());
    for sock in udps {
        let addr = sock.local_addr().context("read SIP UDP local_addr")?;
        initial_pool.push((addr, sock));
    }
    let udp_pool: UdpSocketPool = Arc::new(std::sync::Mutex::new(initial_pool));

    let tcp_writers: TcpWriterMap = Arc::new(Mutex::new(HashMap::new()));
    let peer_conn_map: Arc<Mutex<HashMap<SocketAddr, u64>>> =
        Arc::new(Mutex::new(HashMap::new()));

    // 1. Spawn UDP receive loop for each bound UDP socket
    {
        let entries: Vec<_> = udp_pool.lock().unwrap().iter().cloned().collect();
        for (sock_idx, (_, udp_recv)) in entries.into_iter().enumerate() {
            spawn_udp_recv_loop(sock_idx, udp_recv, cmd_tx.clone());
        }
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
                        spawn_tcp_connection(
                            stream,
                            source,
                            cmd_tx_tcp.clone(),
                            writers.clone(),
                            peer_map.clone(),
                            None,
                        );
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
            let mut interval = crate::asyncrt::interval(std::time::Duration::from_millis(50));
            interval.set_missed_tick_behavior(crate::asyncrt::MissedTickBehavior::Delay);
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
    let mut server_txs = ServerTransactions::new(65_536, 32_000);
    let mut server_reqs: HashMap<u64, SipRequestWire> = HashMap::new();
    let mut accepted_invite_by_dialog: HashMap<(String, u32), u64> = HashMap::new();
    let mut accepted_dialog_by_tx: HashMap<u64, (String, u32)> = HashMap::new();
    let mut tx_udp_sock: HashMap<u64, usize> = HashMap::new();
    let mut peer_udp_sock: HashMap<SocketAddr, usize> = HashMap::new();
    let mut client_txs = ClientTransactions::new(65_536);
    let mut pending_client_replies: HashMap<u64, oneshot::Sender<Result<SipResponseWire>>> =
        HashMap::new();

    let cmd_tx_loop = cmd_tx.clone();
    crate::asyncrt::spawn(async move {
        while let Some(cmd) = cmd_rx.recv().await {
            let now_ms = crate::asyncrt::mono_ms();

            match cmd {
                SipCommand::InboundUdp {
                    sock_idx,
                    bytes,
                    source,
                } => {
                    if !matches!(sip::datagram(&bytes, 65535), DatagramDecision::Accept) {
                        continue;
                    }
                    let (udp_listen_addr, udp_sock) = pool_udp_socket(&udp_pool, sock_idx);
                    match parse_wire_message(&bytes) {
                        Ok(ParsedSipMessage::Request(mut req)) => {
                            peer_udp_sock.insert(source, sock_idx);
                            let (sent_by_host, sent_by_port, has_rport, branch) =
                                extract_wire_via_details(&req.headers);
                            let fixup = sip::via_fixup(&sent_by_host, has_rport, source);
                            apply_wire_via_fixup(&mut req.headers, &fixup);

                            let target = sip::response_target(
                                SipTransport::Udp,
                                None,
                                None,
                                fixup.received,
                                fixup.rport,
                                sent_by_port,
                                source,
                            );

                            let sent_by = match sent_by_port {
                                Some(p) => format!("{sent_by_host}:{p}"),
                                None => sent_by_host.clone(),
                            };

                            let outcome = server_txs.on_request(
                                &branch,
                                &sent_by,
                                &req.method,
                                SipTransport::Udp,
                                target.clone(),
                                now_ms,
                            );
                            if let ServerTxRequestOutcome::New { tx_id, .. } = &outcome {
                                tx_udp_sock.insert(*tx_id, sock_idx);
                            }
                            let cancel_invite_udp = match &outcome {
                                ServerTxRequestOutcome::CancelMatched { invite_tx_id } => {
                                    tx_udp_sock
                                        .get(invite_tx_id)
                                        .copied()
                                        .map(|idx| pool_udp_socket(&udp_pool, idx).1)
                                }
                                _ => None,
                            };

                            handle_server_request_outcome(
                                outcome,
                                &req,
                                SipTransport::Udp,
                                source,
                                udp_listen_addr,
                                target,
                                now_ms,
                                &mut server_txs,
                                &mut server_reqs,
                                &mut accepted_invite_by_dialog,
                                &mut accepted_dialog_by_tx,
                                &cmd_tx_loop,
                                &udp_sock,
                                cancel_invite_udp.as_ref().unwrap_or(&udp_sock),
                                &tcp_writers,
                                &runtime_provider,
                            );
                        }
                        Ok(ParsedSipMessage::Response(res)) => {
                            let (branch, cseq_method) = extract_wire_response_keys(&res.headers);
                            let status_code = res.status;
                            let (outcome, ack_effect) = client_txs.on_response(
                                &branch,
                                &cseq_method,
                                status_code,
                                bytes,
                                now_ms,
                            );
                            if let Some(effect) = ack_effect {
                                handle_client_effect(
                                    effect,
                                    &cmd_tx_loop,
                                    &udp_pool,
                                    &tcp_writers,
                                    &peer_conn_map,
                                    &mut pending_client_replies,
                                );
                            }
                            match outcome {
                                ClientTxResponseOutcome::Final { tx_id, .. } => {
                                    if let Some(reply) = pending_client_replies.remove(&tx_id) {
                                        let _ = reply.send(Ok(res));
                                    }
                                }
                                ClientTxResponseOutcome::Provisional { .. }
                                | ClientTxResponseOutcome::Absorbed => {}
                            }
                        }
                        Err(err) => {
                            tracing::debug!(%err, %source, "ignoring unparseable SIP UDP datagram");
                        }
                    }
                }
                SipCommand::InboundTcp {
                    conn_id,
                    bytes,
                    source,
                } => match parse_wire_message(&bytes) {
                    Ok(ParsedSipMessage::Request(mut req)) => {
                        let (sent_by_host, sent_by_port, has_rport, branch) =
                            extract_wire_via_details(&req.headers);
                        let fixup = sip::via_fixup(&sent_by_host, has_rport, source);
                        apply_wire_via_fixup(&mut req.headers, &fixup);

                        let target = sip::response_target(
                            SipTransport::Tcp,
                            Some(conn_id),
                            None,
                            fixup.received,
                            fixup.rport,
                            sent_by_port,
                            source,
                        );

                        let sent_by = match sent_by_port {
                            Some(p) => format!("{sent_by_host}:{p}"),
                            None => sent_by_host.clone(),
                        };

                        let outcome = server_txs.on_request(
                            &branch,
                            &sent_by,
                            &req.method,
                            SipTransport::Tcp,
                            target.clone(),
                            now_ms,
                        );

                        let fallback_udp = pool_udp_socket(&udp_pool, 0).1;
                        handle_server_request_outcome(
                            outcome,
                            &req,
                            SipTransport::Tcp,
                            source,
                            tcp_listen,
                            target,
                            now_ms,
                            &mut server_txs,
                            &mut server_reqs,
                            &mut accepted_invite_by_dialog,
                            &mut accepted_dialog_by_tx,
                            &cmd_tx_loop,
                            &fallback_udp,
                            &fallback_udp,
                            &tcp_writers,
                            &runtime_provider,
                        );
                    }
                    Ok(ParsedSipMessage::Response(res)) => {
                        let (branch, cseq_method) = extract_wire_response_keys(&res.headers);
                        let status_code = res.status;
                        let (outcome, ack_effect) = client_txs.on_response(
                            &branch,
                            &cseq_method,
                            status_code,
                            bytes,
                            now_ms,
                        );
                        if let Some(effect) = ack_effect {
                            handle_client_effect(
                                effect,
                                &cmd_tx_loop,
                                &udp_pool,
                                &tcp_writers,
                                &peer_conn_map,
                                &mut pending_client_replies,
                            );
                        }
                        match outcome {
                            ClientTxResponseOutcome::Final { tx_id, .. } => {
                                if let Some(reply) = pending_client_replies.remove(&tx_id) {
                                    let _ = reply.send(Ok(res));
                                }
                            }
                            ClientTxResponseOutcome::Provisional { .. }
                            | ClientTxResponseOutcome::Absorbed => {}
                        }
                    }
                    Err(err) => {
                        tracing::debug!(%err, %source, "ignoring unparseable SIP TCP message");
                    }
                },
                SipCommand::Respond {
                    tx_id,
                    response,
                    reply,
                } => {
                    let resp_bytes = match serialize_wire_response(&response) {
                        Ok(bytes) => bytes,
                        Err(e) => {
                            let _ = reply.send(Err(e));
                            continue;
                        }
                    };
                    let status = response.status;
                    let outcome = server_txs.on_response(tx_id, status, resp_bytes, now_ms);
                    match outcome {
                        ServerTxResponseOutcome::Send { target, response } => {
                            if (200..300).contains(&status) {
                                if let Some(inv_req) = server_reqs.get(&tx_id) {
                                    if inv_req.method.eq_ignore_ascii_case("INVITE") {
                                        if let Some(dialog_key) =
                                            extract_wire_call_id_and_cseq_num(&inv_req.headers)
                                        {
                                            accepted_invite_by_dialog
                                                .insert(dialog_key.clone(), tx_id);
                                            accepted_dialog_by_tx.insert(tx_id, dialog_key);
                                        }
                                    }
                                }
                            }
                            let udp = resolve_tx_udp_socket(
                                &udp_pool,
                                Some(tx_id),
                                &target,
                                &tx_udp_sock,
                                &peer_udp_sock,
                            );
                            spawn_send_response_target(
                                target,
                                response,
                                udp,
                                tcp_writers.clone(),
                            );
                            let _ = reply.send(Ok(()));
                        }
                        ServerTxResponseOutcome::Drop => {
                            let _ = reply.send(Err(anyhow!("transaction already closed or final")));
                        }
                    }
                }
                SipCommand::SendRequest {
                    mut request,
                    destination,
                    forced_transport,
                    reply,
                } => {
                    let preliminary_len = estimate_wire_request_len(&request);
                    let target = sip::request_target(
                        destination.as_deref(),
                        None,
                        &request.uri,
                        forced_transport,
                        preliminary_len,
                    );

                    // Ensure a valid RFC 3261 Via header with unique z9hG4bK branch is present
                    let branch = match extract_wire_via_branch(&request.headers) {
                        Some(b) => b,
                        None => {
                            let mut entropy = [0u8; 16];
                            crate::asyncrt::rng("sip.branch").fill_bytes(&mut entropy);
                            let generated = sip::format_branch(entropy);
                            let (proto, via_addr) = match target.transport {
                                SipTransport::Udp => {
                                    let want_v6 = target
                                        .host
                                        .parse::<std::net::IpAddr>()
                                        .map(|ip| ip.is_ipv6())
                                        .unwrap_or_else(|_| target.host.ends_with(".internal"));
                                    let addr = select_or_bind_outbound_udp(
                                        &udp_pool,
                                        want_v6,
                                        &cmd_tx_loop,
                                    )
                                    .map(|(addr, _)| addr)
                                    .unwrap_or_else(|_| pool_udp_socket(&udp_pool, 0).0);
                                    ("UDP", addr)
                                }
                                SipTransport::Tcp => ("TCP", tcp_listen),
                            };
                            let via_val =
                                format!("SIP/2.0/{proto} {via_addr};branch={generated};rport");
                            request.headers.insert(0, ("Via".to_string(), via_val));
                            generated
                        }
                    };

                    let req_bytes = match serialize_wire_request(&request) {
                        Ok(bytes) => bytes,
                        Err(e) => {
                            let _ = reply.send(Err(e));
                            continue;
                        }
                    };

                    // RFC 3261 §17.1.1.2: 2xx ACK is not a client transaction and elicits no response.
                    if request.method.eq_ignore_ascii_case("ACK") {
                        send_outbound_bytes(
                            target,
                            req_bytes,
                            &cmd_tx_loop,
                            &udp_pool,
                            &tcp_writers,
                            &peer_conn_map,
                        );
                        let _ = reply.send(Ok(SipResponseWire {
                            status: 200,
                            reason: "OK".to_string(),
                            headers: Vec::new(),
                            body: Vec::new(),
                        }));
                        continue;
                    }

                    match client_txs.start(
                        &branch,
                        &request.method,
                        target.clone(),
                        req_bytes.clone(),
                        now_ms,
                    ) {
                        Ok(tx_id) => {
                            pending_client_replies.insert(tx_id, reply);
                            handle_client_effect(
                                ClientTxEffect::SendRequest {
                                    target,
                                    request: req_bytes,
                                },
                                &cmd_tx_loop,
                                &udp_pool,
                                &tcp_writers,
                                &peer_conn_map,
                                &mut pending_client_replies,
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
                            ServerTxEffect::SendAuto100Trying { tx_id, target: _ } => {
                                if let Some(req) = server_reqs.get(&tx_id) {
                                    let trying = build_wire_synthetic_response(req, 100, false, &[]);
                                    if let ServerTxResponseOutcome::Send { target, response } =
                                        server_txs.on_response(tx_id, 100, trying, now_ms)
                                    {
                                        let udp = resolve_tx_udp_socket(
                                            &udp_pool,
                                            Some(tx_id),
                                            &target,
                                            &tx_udp_sock,
                                            &peer_udp_sock,
                                        );
                                        spawn_send_response_target(
                                            target,
                                            response,
                                            udp,
                                            tcp_writers.clone(),
                                        );
                                    }
                                }
                            }
                            ServerTxEffect::SendResponse {
                                tx_id,
                                target,
                                response,
                            } => {
                                if !response.is_empty() {
                                    let udp = resolve_tx_udp_socket(
                                        &udp_pool,
                                        Some(tx_id),
                                        &target,
                                        &tx_udp_sock,
                                        &peer_udp_sock,
                                    );
                                    spawn_send_response_target(
                                        target,
                                        response,
                                        udp,
                                        tcp_writers.clone(),
                                    );
                                }
                            }
                            ServerTxEffect::SendTimeoutResponse { tx_id, target } => {
                                let timeout_resp = if let Some(req) = server_reqs.get(&tx_id) {
                                    build_wire_synthetic_response(req, 408, true, &[])
                                } else {
                                    b"SIP/2.0 408 Request Timeout\r\nContent-Length: 0\r\n\r\n"
                                        .to_vec()
                                };
                                let udp = resolve_tx_udp_socket(
                                    &udp_pool,
                                    Some(tx_id),
                                    &target,
                                    &tx_udp_sock,
                                    &peer_udp_sock,
                                );
                                spawn_send_response_target(
                                    target,
                                    timeout_resp,
                                    udp,
                                    tcp_writers.clone(),
                                );
                            }
                            ServerTxEffect::Terminated { tx_id } => {
                                server_reqs.remove(&tx_id);
                                tx_udp_sock.remove(&tx_id);
                                if let Some(dialog_key) = accepted_dialog_by_tx.remove(&tx_id) {
                                    if accepted_invite_by_dialog.get(&dialog_key) == Some(&tx_id) {
                                        accepted_invite_by_dialog.remove(&dialog_key);
                                    }
                                }
                            }
                        }
                    }

                    let c_effects = client_txs.on_tick(now_ms);
                    for effect in c_effects {
                        handle_client_effect(
                            effect,
                            &cmd_tx_loop,
                            &udp_pool,
                            &tcp_writers,
                            &peer_conn_map,
                            &mut pending_client_replies,
                        );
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
    cmd_tx: &mpsc::UnboundedSender<SipCommand>,
    udp_pool: &UdpSocketPool,
    writers: &TcpWriterMap,
    peer_conn_map: &Arc<Mutex<HashMap<SocketAddr, u64>>>,
    pending_client_replies: &mut HashMap<u64, oneshot::Sender<Result<SipResponseWire>>>,
) {
    match effect {
        ClientTxEffect::SendRequest { target, request } => {
            send_outbound_bytes(target, request, cmd_tx, udp_pool, writers, peer_conn_map);
        }
        ClientTxEffect::SendAck {
            target,
            request,
            response,
        } => {
            if let Some(ack_bytes) = build_ack_for_non_2xx(&request, &response) {
                send_outbound_bytes(target, ack_bytes, cmd_tx, udp_pool, writers, peer_conn_map);
            }
        }
        ClientTxEffect::Timeout { tx_id } => {
            if let Some(reply) = pending_client_replies.remove(&tx_id) {
                let _ = reply.send(Err(anyhow!("SIP client transaction {tx_id} timed out")));
            }
        }
        ClientTxEffect::Terminated { .. } => {}
    }
}

#[allow(clippy::too_many_arguments)]
fn handle_server_request_outcome(
    outcome: ServerTxRequestOutcome,
    req: &SipRequestWire,
    transport: SipTransport,
    source: SocketAddr,
    listen_addr: SocketAddr,
    target: ResponseTarget,
    now_ms: u64,
    server_txs: &mut ServerTransactions,
    server_reqs: &mut HashMap<u64, SipRequestWire>,
    accepted_invite_by_dialog: &mut HashMap<(String, u32), u64>,
    accepted_dialog_by_tx: &mut HashMap<u64, (String, u32)>,
    cmd_tx: &mpsc::UnboundedSender<SipCommand>,
    udp: &Arc<UdpSocket>,
    cancel_invite_udp: &Arc<UdpSocket>,
    writers: &TcpWriterMap,
    runtime_provider: &Arc<dyn Fn() -> Option<crate::runtime::StatelessRuntime> + Send + Sync>,
) {
    match outcome {
        ServerTxRequestOutcome::New { tx_id, kind } => {
            server_reqs.insert(tx_id, req.clone());
            let Some(runtime) = runtime_provider() else {
                return;
            };
            if kind == celld_logic::sip::ServerTxKind::Invite {
                // RFC 3261 §17.2.1: emit 100 Trying immediately on INVITE and cache it in the
                // server transaction so retransmissions in Proceeding replay 100 Trying instead of
                // triggering spurious upstream timeouts.
                let trying = build_wire_synthetic_response(req, 100, false, &[]);
                if let ServerTxResponseOutcome::Send {
                    target: trying_target,
                    response,
                } = server_txs.on_response(tx_id, 100, trying, now_ms)
                {
                    spawn_send_response_target(
                        trying_target,
                        response,
                        udp.clone(),
                        writers.clone(),
                    );
                }
            }
            let req_fallback = req.clone();
            let mut req_wire = req.clone();
            req_wire.tx_id = tx_id;
            let peer_wire = SipPeerWire {
                transport: transport.as_str().to_string(),
                remote_address: source.to_string(),
                local_address: listen_addr.to_string(),
            };

            let cmd_tx_reply = cmd_tx.clone();
            crate::asyncrt::spawn(async move {
                match runtime.sip(None, req_wire, peer_wire).await {
                    Ok(Some(resp_wire)) => {
                        let (reply_tx, _reply_rx) = oneshot::channel();
                        let _ = cmd_tx_reply.send(SipCommand::Respond {
                            tx_id,
                            response: resp_wire,
                            reply: reply_tx,
                        });
                    }
                    Ok(None) => {}
                    Err(err) => {
                        tracing::warn!(
                            tx_id,
                            method = %req_fallback.method,
                            %err,
                            "SIP handler dispatch failed; returning 500"
                        );
                        let resp_500 = build_wire_synthetic_response_wire(
                            &req_fallback,
                            500,
                            "Server Internal Error",
                            true,
                            &[],
                        );
                        let (reply_tx, _reply_rx) = oneshot::channel();
                        let _ = cmd_tx_reply.send(SipCommand::Respond {
                            tx_id,
                            response: resp_500,
                            reply: reply_tx,
                        });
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
            if req.method.eq_ignore_ascii_case("ACK") {
                if let Some(dialog_key) = extract_wire_call_id_and_cseq_num(&req.headers) {
                    if let Some(invite_tx_id) = accepted_invite_by_dialog.remove(&dialog_key) {
                        accepted_dialog_by_tx.remove(&invite_tx_id);
                        server_txs.stop_retransmit(invite_tx_id);
                    }
                }
            }
            if let Some(runtime) = runtime_provider() {
                let mut req_wire = req.clone();
                req_wire.tx_id = 0;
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
        ServerTxRequestOutcome::CancelMatched { invite_tx_id } => {
            let ok_cancel = build_wire_synthetic_response(req, 200, true, &[]);
            spawn_send_response_target(target, ok_cancel, udp.clone(), writers.clone());

            if let Some(invite_req) = server_reqs.get(&invite_tx_id) {
                let resp_487 = build_wire_synthetic_response(invite_req, 487, true, &[]);
                if let ServerTxResponseOutcome::Send {
                    target: invite_target,
                    response,
                } = server_txs.on_response(invite_tx_id, 487, resp_487, now_ms)
                {
                    spawn_send_response_target(
                        invite_target,
                        response,
                        cancel_invite_udp.clone(),
                        writers.clone(),
                    );
                }
            }
        }
        ServerTxRequestOutcome::TableFull => {
            let resp_503 =
                build_wire_synthetic_response(req, 503, true, &[("Retry-After", "5")]);
            spawn_send_response_target(target, resp_503, udp.clone(), writers.clone());
        }
    }
}

#[cfg(test)]
mod tests;
