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
    ServerTxKind, ServerTxResponseOutcome, SipTransport,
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

type RuntimeProvider = Arc<dyn Fn() -> Option<crate::runtime::StatelessRuntime> + Send + Sync>;

pub async fn start_sip_server(
    udp: Arc<UdpSocket>,
    tcp: TcpListener,
    listen_addr: SocketAddr,
    runtime_provider: RuntimeProvider,
) -> Result<()> {
    start_sip_server_multi(vec![udp], tcp, listen_addr, runtime_provider).await
}

pub async fn start_sip_server_multi(
    udps: Vec<Arc<UdpSocket>>,
    tcp: TcpListener,
    tcp_listen: SocketAddr,
    runtime_provider: RuntimeProvider,
) -> Result<()> {
    anyhow::ensure!(!udps.is_empty(), "start_sip_server_multi requires at least one UDP socket");
    let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel();
    *SIP_CMD_TX.write().unwrap() = Some(cmd_tx.clone());

    let mut initial_pool = Vec::with_capacity(udps.len());
    for sock in udps {
        let addr = sock.local_addr().context("read SIP UDP local_addr")?;
        initial_pool.push((addr, sock));
    }
    for (sock_idx, (_, udp_recv)) in initial_pool.iter().enumerate() {
        spawn_udp_recv_loop(sock_idx, udp_recv.clone(), cmd_tx.clone());
    }
    let mut actor = SipActor {
        net: SipNet {
            cmd_tx: cmd_tx.clone(),
            udp_pool: Arc::new(std::sync::Mutex::new(initial_pool)),
            tcp_writers: Arc::new(Mutex::new(HashMap::new())),
            peer_conns: Arc::new(Mutex::new(HashMap::new())),
        },
        tcp_listen,
        runtime_provider,
        server_txs: ServerTransactions::new(65_536, 32_000),
        server_reqs: HashMap::new(),
        accepted_invite_by_dialog: HashMap::new(),
        accepted_dialog_by_tx: HashMap::new(),
        tx_udp_sock: HashMap::new(),
        peer_udp_sock: HashMap::new(),
        client_txs: ClientTransactions::new(65_536),
        pending_client_replies: HashMap::new(),
    };

    spawn_tcp_accept_loop(tcp, actor.net.clone());
    spawn_tick_loop(cmd_tx);
    crate::asyncrt::spawn(async move {
        while let Some(cmd) = cmd_rx.recv().await {
            actor.handle(cmd, crate::asyncrt::mono_ms()).await;
        }
    })
    .detach();

    Ok(())
}

fn spawn_tick_loop(cmd_tx: mpsc::UnboundedSender<SipCommand>) {
    crate::asyncrt::spawn(async move {
        let mut interval = crate::asyncrt::interval(std::time::Duration::from_millis(50));
        interval.set_missed_tick_behavior(crate::asyncrt::MissedTickBehavior::Delay);
        loop {
            interval.tick().await;
            if cmd_tx.send(SipCommand::Tick).is_err() {
                break;
            }
        }
    })
    .detach();
}

/// Where one inbound message came from.
struct Inbound {
    transport: SipTransport,
    source: SocketAddr,
    local: SocketAddr,
    conn_id: Option<u64>,
    /// Index of the receiving UDP socket. TCP messages have none.
    sock_idx: Option<usize>,
}

impl Inbound {
    fn peer(&self) -> SipPeerWire {
        SipPeerWire {
            transport: self.transport.as_str().to_string(),
            remote_address: self.source.to_string(),
            local_address: self.local.to_string(),
        }
    }
}

/// The single owner of every SIP transaction on this node.
struct SipActor {
    net: SipNet,
    tcp_listen: SocketAddr,
    runtime_provider: RuntimeProvider,
    server_txs: ServerTransactions,
    server_reqs: HashMap<u64, SipRequestWire>,
    accepted_invite_by_dialog: HashMap<(String, u32), u64>,
    accepted_dialog_by_tx: HashMap<u64, (String, u32)>,
    tx_udp_sock: HashMap<u64, usize>,
    peer_udp_sock: HashMap<SocketAddr, usize>,
    client_txs: ClientTransactions,
    pending_client_replies: HashMap<u64, oneshot::Sender<Result<SipResponseWire>>>,
}

impl SipActor {
    async fn handle(&mut self, cmd: SipCommand, now_ms: u64) {
        match cmd {
            SipCommand::InboundUdp {
                sock_idx,
                bytes,
                source,
            } => {
                if !matches!(sip::datagram(&bytes, 65535), DatagramDecision::Accept) {
                    return;
                }
                let from = Inbound {
                    transport: SipTransport::Udp,
                    source,
                    local: self.net.udp_socket(sock_idx).0,
                    conn_id: None,
                    sock_idx: Some(sock_idx),
                };
                self.on_message(bytes, from, now_ms);
            }
            SipCommand::InboundTcp {
                conn_id,
                bytes,
                source,
            } => {
                let from = Inbound {
                    transport: SipTransport::Tcp,
                    source,
                    local: self.tcp_listen,
                    conn_id: Some(conn_id),
                    sock_idx: None,
                };
                self.on_message(bytes, from, now_ms);
            }
            SipCommand::Respond {
                tx_id,
                response,
                reply,
            } => {
                let _ = reply.send(self.respond(tx_id, response, now_ms));
            }
            SipCommand::SendRequest {
                request,
                destination,
                forced_transport,
                reply,
            } => self.send_request(request, destination, forced_transport, reply, now_ms),
            SipCommand::TcpClosed { conn_id } => {
                self.net.tcp_writers.lock().await.remove(&conn_id);
            }
            SipCommand::Tick => self.on_tick(now_ms),
        }
    }

    fn on_message(&mut self, bytes: Vec<u8>, from: Inbound, now_ms: u64) {
        match parse_wire_message(&bytes) {
            Ok(ParsedSipMessage::Request(req)) => self.on_request(req, from, now_ms),
            Ok(ParsedSipMessage::Response(res)) => self.on_response(res, bytes, now_ms),
            Err(err) => {
                tracing::debug!(
                    %err,
                    source = %from.source,
                    transport = from.transport.as_str(),
                    "ignoring unparseable SIP message"
                );
            }
        }
    }

    fn on_request(&mut self, mut req: SipRequestWire, from: Inbound, now_ms: u64) {
        if let Some(sock_idx) = from.sock_idx {
            self.peer_udp_sock.insert(from.source, sock_idx);
        }
        let (sent_by_host, sent_by_port, has_rport, branch) =
            extract_wire_via_details(&req.headers);
        let fixup = sip::via_fixup(&sent_by_host, has_rport, from.source);
        apply_wire_via_fixup(&mut req.headers, &fixup);
        let target = sip::response_target(
            from.transport,
            from.conn_id,
            None,
            fixup.received,
            fixup.rport,
            sent_by_port,
            from.source,
        );
        let sent_by = match sent_by_port {
            Some(p) => format!("{sent_by_host}:{p}"),
            None => sent_by_host,
        };
        let outcome = self.server_txs.on_request(
            &branch,
            &sent_by,
            &req.method,
            from.transport,
            target.clone(),
            now_ms,
        );
        self.on_request_outcome(outcome, req, from, target, now_ms);
    }

    fn on_request_outcome(
        &mut self,
        outcome: ServerTxRequestOutcome,
        req: SipRequestWire,
        from: Inbound,
        target: ResponseTarget,
        now_ms: u64,
    ) {
        let udp = self.net.udp_socket(from.sock_idx.unwrap_or(0)).1;
        match outcome {
            ServerTxRequestOutcome::New { tx_id, kind } => {
                if let Some(sock_idx) = from.sock_idx {
                    self.tx_udp_sock.insert(tx_id, sock_idx);
                }
                self.server_reqs.insert(tx_id, req.clone());
                let Some(runtime) = (self.runtime_provider)() else {
                    return;
                };
                if kind == ServerTxKind::Invite {
                    // RFC 3261 §17.2.1: emit 100 Trying at once and cache it in the server
                    // transaction, so a retransmitted INVITE replays it.
                    let trying = build_wire_synthetic_response(&req, 100, false, &[]);
                    self.submit_response(tx_id, 100, trying, now_ms);
                }
                self.dispatch(runtime, tx_id, req, from.peer());
            }
            ServerTxRequestOutcome::Replay(bytes) => {
                self.net.send_response(target, bytes, udp);
            }
            ServerTxRequestOutcome::AckAbsorbed => {}
            ServerTxRequestOutcome::AckToCore => {
                if req.method.eq_ignore_ascii_case("ACK") {
                    if let Some(dialog_key) = extract_wire_call_id_and_cseq_num(&req.headers) {
                        if let Some(invite_tx_id) =
                            self.accepted_invite_by_dialog.remove(&dialog_key)
                        {
                            self.accepted_dialog_by_tx.remove(&invite_tx_id);
                            self.server_txs.stop_retransmit(invite_tx_id);
                        }
                    }
                }
                if let Some(runtime) = (self.runtime_provider)() {
                    let peer = from.peer();
                    crate::asyncrt::spawn(async move {
                        let _ = runtime.sip(None, req, peer).await;
                    })
                    .detach();
                }
            }
            ServerTxRequestOutcome::CancelMatched { invite_tx_id } => {
                let ok_cancel = build_wire_synthetic_response(&req, 200, true, &[]);
                self.net.send_response(target, ok_cancel, udp);
                if let Some(invite_req) = self.server_reqs.get(&invite_tx_id) {
                    let resp_487 = build_wire_synthetic_response(invite_req, 487, true, &[]);
                    self.submit_response(invite_tx_id, 487, resp_487, now_ms);
                }
            }
            ServerTxRequestOutcome::TableFull => {
                let resp_503 =
                    build_wire_synthetic_response(&req, 503, true, &[("Retry-After", "5")]);
                self.net.send_response(target, resp_503, udp);
            }
        }
    }

    /// Run the Worker's `sip()` handler for a new transaction and submit what it returns.
    fn dispatch(
        &self,
        runtime: crate::runtime::StatelessRuntime,
        tx_id: u64,
        req: SipRequestWire,
        peer: SipPeerWire,
    ) {
        let cmd_tx = self.net.cmd_tx.clone();
        let mut req_wire = req.clone();
        req_wire.tx_id = tx_id;
        crate::asyncrt::spawn(async move {
            let response = match runtime.sip(None, req_wire, peer).await {
                Ok(Some(response)) => response,
                Ok(None) => return,
                Err(err) => {
                    tracing::warn!(
                        tx_id,
                        method = %req.method,
                        %err,
                        "SIP handler dispatch failed; returning 500"
                    );
                    build_wire_synthetic_response_wire(&req, 500, "Server Internal Error", true, &[])
                }
            };
            let (reply, _) = oneshot::channel();
            let _ = cmd_tx.send(SipCommand::Respond {
                tx_id,
                response,
                reply,
            });
        })
        .detach();
    }

    fn on_response(&mut self, res: SipResponseWire, bytes: Vec<u8>, now_ms: u64) {
        let (branch, cseq_method) = extract_wire_response_keys(&res.headers);
        let (outcome, ack_effect) =
            self.client_txs
                .on_response(&branch, &cseq_method, res.status, bytes, now_ms);
        if let Some(effect) = ack_effect {
            self.on_client_effect(effect);
        }
        if let ClientTxResponseOutcome::Final { tx_id, .. } = outcome {
            if let Some(reply) = self.pending_client_replies.remove(&tx_id) {
                let _ = reply.send(Ok(res));
            }
        }
    }

    /// Submit an application response to a server transaction.
    fn respond(&mut self, tx_id: u64, response: SipResponseWire, now_ms: u64) -> Result<()> {
        let bytes = serialize_wire_response(&response)?;
        anyhow::ensure!(
            self.submit_response(tx_id, response.status, bytes, now_ms),
            "transaction already closed or final"
        );
        if (200..300).contains(&response.status) {
            if let Some(req) = self.server_reqs.get(&tx_id) {
                if req.method.eq_ignore_ascii_case("INVITE") {
                    if let Some(dialog_key) = extract_wire_call_id_and_cseq_num(&req.headers) {
                        self.accepted_invite_by_dialog
                            .insert(dialog_key.clone(), tx_id);
                        self.accepted_dialog_by_tx.insert(tx_id, dialog_key);
                    }
                }
            }
        }
        Ok(())
    }

    /// Hand a response to the transaction and send it. Returns false when the
    /// transaction is gone or already has a final response.
    fn submit_response(&mut self, tx_id: u64, status: u16, bytes: Vec<u8>, now_ms: u64) -> bool {
        match self.server_txs.on_response(tx_id, status, bytes, now_ms) {
            ServerTxResponseOutcome::Send { target, response } => {
                self.send_tx_response(tx_id, target, response);
                true
            }
            ServerTxResponseOutcome::Drop => false,
        }
    }

    fn send_tx_response(&self, tx_id: u64, target: ResponseTarget, bytes: Vec<u8>) {
        let udp = self.net.resolve_tx_udp_socket(
            tx_id,
            &target,
            &self.tx_udp_sock,
            &self.peer_udp_sock,
        );
        self.net.send_response(target, bytes, udp);
    }

    fn send_request(
        &mut self,
        mut request: SipRequestWire,
        destination: Option<String>,
        forced_transport: Option<SipTransport>,
        reply: oneshot::Sender<Result<SipResponseWire>>,
        now_ms: u64,
    ) {
        let preliminary_len = estimate_wire_request_len(&request);
        let target = sip::request_target(
            destination.as_deref(),
            None,
            &request.uri,
            forced_transport,
            preliminary_len,
        );

        // Ensure a valid RFC 3261 Via header with a unique z9hG4bK branch is present.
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
                        let addr = self
                            .net
                            .outbound_udp(want_v6)
                            .map(|(addr, _)| addr)
                            .unwrap_or_else(|_| self.net.udp_socket(0).0);
                        ("UDP", addr)
                    }
                    SipTransport::Tcp => ("TCP", self.tcp_listen),
                };
                let via_val = format!("SIP/2.0/{proto} {via_addr};branch={generated};rport");
                request.headers.insert(0, ("Via".to_string(), via_val));
                generated
            }
        };

        let req_bytes = match serialize_wire_request(&request) {
            Ok(bytes) => bytes,
            Err(e) => {
                let _ = reply.send(Err(e));
                return;
            }
        };

        // RFC 3261 §17.1.1.2: a 2xx ACK is not a client transaction and gets no response.
        if request.method.eq_ignore_ascii_case("ACK") {
            self.net.send_request(target, req_bytes);
            let _ = reply.send(Ok(SipResponseWire {
                status: 200,
                reason: "OK".to_string(),
                headers: Vec::new(),
                body: Vec::new(),
            }));
            return;
        }

        match self.client_txs.start(
            &branch,
            &request.method,
            target.clone(),
            req_bytes.clone(),
            now_ms,
        ) {
            Ok(tx_id) => {
                self.pending_client_replies.insert(tx_id, reply);
                self.net.send_request(target, req_bytes);
            }
            Err(err) => {
                let _ = reply.send(Err(anyhow!(err)));
            }
        }
    }

    fn on_tick(&mut self, now_ms: u64) {
        for effect in self.server_txs.on_tick(now_ms) {
            self.on_server_effect(effect, now_ms);
        }
        for effect in self.client_txs.on_tick(now_ms) {
            self.on_client_effect(effect);
        }
    }

    fn on_server_effect(&mut self, effect: ServerTxEffect, now_ms: u64) {
        match effect {
            ServerTxEffect::SendAuto100Trying { tx_id, .. } => {
                if let Some(req) = self.server_reqs.get(&tx_id) {
                    let trying = build_wire_synthetic_response(req, 100, false, &[]);
                    self.submit_response(tx_id, 100, trying, now_ms);
                }
            }
            ServerTxEffect::SendResponse {
                tx_id,
                target,
                response,
            } => {
                if !response.is_empty() {
                    self.send_tx_response(tx_id, target, response);
                }
            }
            ServerTxEffect::SendTimeoutResponse { tx_id, target } => {
                let timeout_resp = match self.server_reqs.get(&tx_id) {
                    Some(req) => build_wire_synthetic_response(req, 408, true, &[]),
                    None => {
                        b"SIP/2.0 408 Request Timeout\r\nContent-Length: 0\r\n\r\n".to_vec()
                    }
                };
                self.send_tx_response(tx_id, target, timeout_resp);
            }
            ServerTxEffect::Terminated { tx_id } => {
                self.server_reqs.remove(&tx_id);
                self.tx_udp_sock.remove(&tx_id);
                if let Some(dialog_key) = self.accepted_dialog_by_tx.remove(&tx_id) {
                    if self.accepted_invite_by_dialog.get(&dialog_key) == Some(&tx_id) {
                        self.accepted_invite_by_dialog.remove(&dialog_key);
                    }
                }
            }
        }
    }

    fn on_client_effect(&mut self, effect: ClientTxEffect) {
        match effect {
            ClientTxEffect::SendRequest { target, request } => {
                self.net.send_request(target, request);
            }
            ClientTxEffect::SendAck {
                target,
                request,
                response,
            } => {
                if let Some(ack_bytes) = build_ack_for_non_2xx(&request, &response) {
                    self.net.send_request(target, ack_bytes);
                }
            }
            ClientTxEffect::Timeout { tx_id } => {
                if let Some(reply) = self.pending_client_replies.remove(&tx_id) {
                    let _ = reply.send(Err(anyhow!("SIP client transaction {tx_id} timed out")));
                }
            }
            ClientTxEffect::Terminated { .. } => {}
        }
    }
}

#[cfg(test)]
mod tests;
