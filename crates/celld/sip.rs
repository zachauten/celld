// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! SIP service: public API, server start, and the transaction actor.
//!
//! - `codec` parses and serializes messages.
//! - `net` owns sockets, connections, and writes.
//! - `outbound` carries responses to whoever sent a request.
//! - Transaction decisions and timers live in `celld_logic::sip`.

mod codec;
mod net;
mod outbound;

use anyhow::{anyhow, Context, Result};
use celld_logic::sip::{
    self, ClientRequest, ClientTransactions, ClientTxEffect, ClientTxResponseOutcome,
    DatagramDecision, RequestTarget, ResponseTarget, ServerTransactions, ServerTxEffect,
    ServerTxKind, ServerTxRequestOutcome, ServerTxResponseOutcome, SipTransport,
};
use codec::*;
use net::*;
use rand::RngCore;
use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex, RwLock};
use tokio::net::{TcpListener, UdpSocket};
use tokio::sync::{mpsc, oneshot};

pub use codec::{
    parse_message, request_to_wire, response_to_wire, serialize_request, serialize_response,
    wire_to_request, wire_to_response,
};
pub(crate) use outbound::{
    cancel_outbound, finish_outbound, next_outbound_response, start_outbound, OutboundGuard,
    OutboundStart,
};

/// Request shape transferred across isolate boundaries and network hops.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SipRequestWire {
    pub method: String,
    pub uri: String,
    pub version: String,
    pub headers: Vec<(String, String)>,
    #[serde(default)]
    pub body: Vec<u8>,
    #[serde(default)]
    pub tx_id: u64,
    /// The To tag for every response to this request. `None` when the request
    /// already has one, because it is inside a dialog.
    #[serde(default)]
    pub to_tag: Option<String>,
    /// The runtime made this request to report that a call ended. No peer sent it.
    #[serde(default)]
    pub synthetic: bool,
}

/// Response shape transferred across isolate boundaries and network hops.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SipResponseWire {
    pub status: u16,
    pub reason: String,
    pub headers: Vec<(String, String)>,
    #[serde(default)]
    pub body: Vec<u8>,
    /// Who sent it, when it came from the network.
    #[serde(default)]
    pub peer: Option<SipPeerWire>,
}

/// Peer connection metadata for a SIP interaction.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SipPeerWire {
    pub transport: String,
    pub remote_address: String,
    pub local_address: String,
}

/// The address peers are told to use, when it is not the one a socket is bound to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SipAdvertise {
    /// A DNS name or an IP address, with brackets around IPv6.
    host: String,
    port: Option<u16>,
}

impl std::str::FromStr for SipAdvertise {
    type Err = anyhow::Error;

    /// Accepts `HOST` or `HOST:PORT`, with brackets around an IPv6 address.
    fn from_str(value: &str) -> Result<Self> {
        let value = value.trim();
        let invalid = || anyhow!("invalid SIP advertise address {value:?}: expected HOST[:PORT]");
        if let Ok(address) = value.parse::<SocketAddr>() {
            anyhow::ensure!(
                !address.ip().is_unspecified() && address.port() != 0,
                "SIP advertise address {value:?} is not reachable by a peer"
            );
            let host = match address.ip() {
                IpAddr::V4(ip) => ip.to_string(),
                IpAddr::V6(ip) => format!("[{ip}]"),
            };
            return Ok(Self {
                host,
                port: Some(address.port()),
            });
        }
        if let Ok(ip) = value.trim_matches(['[', ']']).parse::<IpAddr>() {
            return SocketAddr::new(ip, 5060).to_string().parse().map(|with_port: Self| Self {
                port: None,
                ..with_port
            });
        }
        let (host, port) = match value.split_once(':') {
            Some((host, port)) => (host, Some(port.parse().map_err(|_| invalid())?)),
            None => (value, None),
        };
        anyhow::ensure!(crate::startup::is_dns_name(host) && port != Some(0), invalid());
        Ok(Self {
            host: host.to_string(),
            port,
        })
    }
}

impl SipAdvertise {
    fn ip(&self) -> Option<IpAddr> {
        self.host.trim_matches(['[', ']']).parse().ok()
    }

    fn host_port(&self, bound_port: u16) -> String {
        format!("{}:{}", self.host, self.port.unwrap_or(bound_port))
    }
}

/// Settings of the SIP service.
#[derive(Clone, Debug)]
pub struct SipConfig {
    pub advertise: Option<SipAdvertise>,
    /// How long an inbound INVITE may go without a final response.
    pub max_ring_ms: u64,
}

impl Default for SipConfig {
    fn default() -> Self {
        Self {
            advertise: None,
            max_ring_ms: sip::DEFAULT_MAX_RING_MS,
        }
    }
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
        local_ip: Option<IpAddr>,
    },
    Respond {
        tx_id: u64,
        response: SipResponseWire,
        reply: oneshot::Sender<Result<()>>,
    },
    SendRequest(OutboundStart),
    /// The Worker's handler for a request has ended.
    Returned {
        tx_id: u64,
        response: Option<SipResponseWire>,
    },
    /// The host name of a waiting request was looked up.
    Resolved {
        id: u64,
        address: Result<IpAddr>,
    },
    /// The caller of an outbound request no longer wants it.
    Cancel {
        id: u64,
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
    let config = SipConfig::default();
    start_sip_server_multi(vec![udp], tcp, listen_addr, config, runtime_provider).await
}

pub async fn start_sip_server_multi(
    udps: Vec<Arc<UdpSocket>>,
    tcp: TcpListener,
    tcp_listen: SocketAddr,
    config: SipConfig,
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
            udp_pool: Arc::new(Mutex::new(initial_pool)),
            tcp_writers: Arc::new(Mutex::new(HashMap::new())),
            peer_conns: Arc::new(Mutex::new(HashMap::new())),
            advertise: config.advertise,
        },
        tcp_listen,
        runtime_provider,
        server_txs: ServerTransactions::new(65_536, 32_000).with_max_ring_ms(config.max_ring_ms),
        calls: HashMap::new(),
        accepted_invite_by_dialog: HashMap::new(),
        ended_early: HashMap::new(),
        client_txs: ClientTransactions::new(65_536),
        resolving: HashMap::new(),
        explicit_destinations: HashMap::new(),
    };

    spawn_tcp_accept_loop(tcp, actor.net.clone());
    spawn_tick_loop(cmd_tx);
    crate::asyncrt::spawn(async move {
        while let Some(cmd) = cmd_rx.recv().await {
            actor.handle(cmd, crate::asyncrt::mono_ms());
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
    /// The address of ours that it reached.
    local: SocketAddr,
    conn_id: Option<u64>,
    /// Index of the receiving UDP socket. TCP messages have none.
    sock_idx: Option<usize>,
}

/// A request whose server transaction is still open.
struct ServerCall {
    request: SipRequestWire,
    peer: SipPeerWire,
    /// Index of the UDP socket to answer from.
    sock_idx: usize,
    /// Set once an INVITE got a 2xx, to find it again by the ACK.
    accepted_dialog: Option<AckKey>,
}

/// What an ACK for a 2xx has in common with its INVITE: Call-ID, CSeq number and
/// our tag. Two branches of a forked INVITE differ only in the tag.
type AckKey = (String, u32, String);

fn ack_key(headers: &[(String, String)], our_tag: &str) -> Option<AckKey> {
    let (call_id, cseq) = extract_wire_call_id_and_cseq_num(headers)?;
    Some((call_id, cseq, our_tag.to_string()))
}

/// Where the application asked an INVITE to go, for the requests the runtime may
/// have to send inside the resulting call.
struct ExplicitDestination {
    destination: Option<String>,
    forced_transport: Option<SipTransport>,
}

/// The single owner of every SIP transaction on this node.
struct SipActor {
    net: SipNet,
    tcp_listen: SocketAddr,
    runtime_provider: RuntimeProvider,
    server_txs: ServerTransactions,
    calls: HashMap<u64, ServerCall>,
    accepted_invite_by_dialog: HashMap<AckKey, u64>,
    /// New calls that ended while the Worker's INVITE handler still ran. If it
    /// answers after all, it has to learn that there is no call.
    ended_early: HashMap<u64, (SipRequestWire, SipPeerWire)>,
    client_txs: ClientTransactions,
    /// Requests that wait for a DNS answer.
    resolving: HashMap<u64, (OutboundStart, RequestTarget)>,
    explicit_destinations: HashMap<u64, ExplicitDestination>,
}

impl SipActor {
    fn handle(&mut self, cmd: SipCommand, now_ms: u64) {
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
                local_ip,
            } => {
                let from = Inbound {
                    transport: SipTransport::Tcp,
                    source,
                    // The port peers can connect to, even on a connection we opened.
                    local: SocketAddr::new(
                        local_ip.unwrap_or(self.tcp_listen.ip()),
                        self.tcp_listen.port(),
                    ),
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
            SipCommand::Returned { tx_id, response } => self.on_returned(tx_id, response, now_ms),
            SipCommand::SendRequest(start) => self.send_request(start, now_ms),
            SipCommand::Resolved { id, address } => {
                let Some((start, mut target)) = self.resolving.remove(&id) else {
                    return;
                };
                match address {
                    Ok(ip) => {
                        target.host = ip.to_string();
                        self.start_request(start, target, now_ms);
                    }
                    Err(err) => {
                        outbound::deliver(id, Err(format!("{err:#}")));
                    }
                }
            }
            SipCommand::Cancel { id } => {
                // Only an INVITE can be cancelled. Any other request still goes out.
                if let Some((start, _)) = self.resolving.get(&id) {
                    if start.request.method.eq_ignore_ascii_case("INVITE") {
                        self.resolving.remove(&id);
                    }
                }
                self.cancel(id, now_ms);
            }
            SipCommand::Tick => self.on_tick(now_ms),
        }
    }

    fn on_message(&mut self, bytes: Vec<u8>, from: Inbound, now_ms: u64) {
        match parse_wire_message(&bytes) {
            Ok(ParsedSipMessage::Request(req)) => self.on_request(req, from, now_ms),
            Ok(ParsedSipMessage::Response(mut res)) => {
                res.peer = Some(self.peer(&from));
                self.on_response(res, bytes, now_ms);
            }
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
        let via = top_via(&req.headers);
        let fixup = sip::via_fixup(&via.host, via.has_rport, from.source);
        apply_wire_via_fixup(&mut req.headers, &fixup);
        let target = sip::response_target(
            from.transport,
            from.conn_id,
            None,
            fixup.received,
            fixup.rport,
            via.port,
            from.source,
        );
        let (call_id, cseq) =
            extract_wire_call_id_and_cseq_num(&req.headers).unwrap_or_default();
        let from_tag = header(&req.headers, "from").and_then(tag_param);
        let branch = sip::transaction_branch(
            &via.branch,
            &req.uri,
            &call_id,
            from_tag.unwrap_or_default(),
            cseq,
        );
        let sent_by = match via.port {
            Some(port) => format!("{}:{port}", via.host),
            None => via.host,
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
        mut req: SipRequestWire,
        from: Inbound,
        target: ResponseTarget,
        now_ms: u64,
    ) {
        let udp = self.net.udp_socket(from.sock_idx.unwrap_or(0)).1;
        match outcome {
            ServerTxRequestOutcome::New { tx_id, kind } => {
                if header(&req.headers, "to").and_then(tag_param).is_none() {
                    let mut entropy = [0u8; 8];
                    crate::asyncrt::rng("sip.totag").fill_bytes(&mut entropy);
                    req.to_tag = Some(sip::format_tag(entropy));
                }
                req.tx_id = tx_id;
                self.calls.insert(
                    tx_id,
                    ServerCall {
                        request: req,
                        peer: self.peer(&from),
                        sock_idx: from.sock_idx.unwrap_or(0),
                        accepted_dialog: None,
                    },
                );
                self.on_new_request(tx_id, kind, now_ms);
            }
            ServerTxRequestOutcome::Replay(bytes) => {
                self.net.send_response(target, bytes, udp);
            }
            ServerTxRequestOutcome::AckAbsorbed => {}
            ServerTxRequestOutcome::AckToCore => {
                let our_tag = header(&req.headers, "to").and_then(tag_param).unwrap_or_default();
                if let Some(dialog) = ack_key(&req.headers, our_tag) {
                    if let Some(invite_tx_id) = self.accepted_invite_by_dialog.remove(&dialog) {
                        self.server_txs.on_ack(invite_tx_id);
                    }
                }
                self.notify_worker(req, self.peer(&from));
            }
            ServerTxRequestOutcome::CancelMatched { invite_tx_id } => {
                let invite = self.calls.get(&invite_tx_id).map(|call| call.request.clone());
                req.to_tag = invite.as_ref().and_then(|invite| invite.to_tag.clone());
                let ok = build_wire_synthetic_response(&req, 200, &[]);
                self.net.send_response(target, ok, udp);
                let Some(invite) = invite else {
                    return;
                };
                let terminated = build_wire_synthetic_response(&invite, 487, &[]);
                // Refused when the call already has a final response. Then the CANCEL
                // came too late, or is a repeat, and the Worker must not see it.
                if self.submit_response(invite_tx_id, 487, terminated, now_ms) {
                    self.note_early_end(invite_tx_id);
                    self.notify_worker(req, self.peer(&from));
                }
            }
            ServerTxRequestOutcome::TableFull => {
                let busy = build_wire_synthetic_response(&req, 503, &[("Retry-After", "5")]);
                self.net.send_response(target, busy, udp);
            }
        }
    }

    /// Answer a new request, or hand it to the Worker.
    fn on_new_request(&mut self, tx_id: u64, kind: ServerTxKind, now_ms: u64) {
        let Some(call) = self.calls.get(&tx_id) else {
            return;
        };
        let request = &call.request;
        // RFC 3261 §9.2: a CANCEL that matches no INVITE has nothing to cancel. The
        // Worker must not take it for the end of an answered call.
        if request.method == "CANCEL" {
            let unknown = build_wire_synthetic_response(request, 481, &[]);
            self.submit_response(tx_id, 481, unknown, now_ms);
            return;
        }
        let unsupported =
            sip::unsupported_extensions(header_values(&request.headers, "require")).join(", ");
        // An ACK never gets here, and must not be answered.
        if !unsupported.is_empty() {
            let refusal =
                build_wire_synthetic_response(request, 420, &[("Unsupported", &unsupported)]);
            self.submit_response(tx_id, 420, refusal, now_ms);
            return;
        }
        let Some(runtime) = (self.runtime_provider)() else {
            let busy = build_wire_synthetic_response(request, 503, &[("Retry-After", "5")]);
            self.submit_response(tx_id, 503, busy, now_ms);
            return;
        };
        let (request, peer) = (request.clone(), call.peer.clone());
        if kind == ServerTxKind::Invite {
            // RFC 3261 §17.2.1: emit 100 Trying at once and cache it in the server
            // transaction, so a retransmitted INVITE replays it.
            let trying = build_wire_synthetic_response(&request, 100, &[]);
            self.submit_response(tx_id, 100, trying, now_ms);
        }
        self.dispatch(runtime, tx_id, request, peer);
    }

    fn peer(&self, from: &Inbound) -> SipPeerWire {
        SipPeerWire {
            transport: from.transport.as_str().to_string(),
            remote_address: from.source.to_string(),
            local_address: self.net.advertised(from.local, from.source.ip()),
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
        crate::asyncrt::spawn(async move {
            let response = match runtime.sip(None, req.clone(), peer).await {
                Ok(response) => response,
                Err(err) => {
                    tracing::warn!(
                        tx_id,
                        method = %req.method,
                        %err,
                        "SIP handler dispatch failed; returning 500"
                    );
                    Some(build_wire_synthetic_response_wire(&req, 500, &[]))
                }
            };
            let _ = cmd_tx.send(SipCommand::Returned { tx_id, response });
        })
        .detach();
    }

    /// Run the Worker's `sip()` handler for a request that gets no response from it:
    /// an ACK, a CANCEL, or the end of a call that the runtime reports.
    fn notify_worker(&self, req: SipRequestWire, peer: SipPeerWire) {
        let Some(runtime) = (self.runtime_provider)() else {
            return;
        };
        crate::asyncrt::spawn(async move {
            let method = req.method.clone();
            if let Err(err) = runtime.sip(None, req, peer).await {
                tracing::warn!(%method, %err, "SIP handler failed");
            }
        })
        .detach();
    }

    fn on_response(&mut self, res: SipResponseWire, bytes: Vec<u8>, now_ms: u64) {
        let (branch, cseq_method) = extract_wire_response_keys(&res.headers);
        let to_tag = header(&res.headers, "to").and_then(tag_param).unwrap_or_default();
        let (outcome, effect) =
            self.client_txs
                .on_response(&branch, &cseq_method, res.status, to_tag, bytes, now_ms);
        if let Some(effect) = effect {
            self.on_client_effect(effect, now_ms);
        }
        match outcome {
            // A 100 comes from the next hop and says nothing about the call.
            ClientTxResponseOutcome::Provisional { tx_id, .. } if res.status > 100 => {
                outbound::deliver(tx_id, Ok(res));
            }
            ClientTxResponseOutcome::Final { tx_id, .. } => {
                if !outbound::deliver(tx_id, Ok(res)) {
                    // Nobody is left to take the call.
                    self.cancel(tx_id, now_ms);
                }
            }
            ClientTxResponseOutcome::Provisional { .. } | ClientTxResponseOutcome::Absorbed => {}
        }
    }

    fn cancel(&mut self, tx_id: u64, now_ms: u64) {
        if let Some(effect) = self.client_txs.cancel(tx_id, now_ms) {
            self.on_client_effect(effect, now_ms);
        }
    }

    /// The runtime gave the caller a final response while the handler was running.
    fn note_early_end(&mut self, tx_id: u64) {
        // Without a To tag there was no call before this INVITE.
        if let Some(call) = self.calls.get(&tx_id).filter(|call| {
            call.request.method == "INVITE" && call.request.to_tag.is_some()
        }) {
            let ended = (call.request.clone(), call.peer.clone());
            self.ended_early.insert(tx_id, ended);
        }
    }

    fn on_returned(&mut self, tx_id: u64, response: Option<SipResponseWire>, now_ms: u64) {
        let ended_early = self.ended_early.remove(&tx_id);
        let Some(response) = response else {
            return;
        };
        let answered = (200..300).contains(&response.status);
        if let Some((invite, peer)) = ended_early.filter(|_| answered) {
            // The CANCEL overtook the INVITE on its way to the Worker, or the
            // Worker did not act on it. It now believes that the call is up.
            self.notify_worker(build_synthetic_ending(&invite, Ending::AnsweredTooLate), peer);
            return;
        }
        if let Err(err) = self.respond(tx_id, response, now_ms) {
            tracing::debug!(tx_id, %err, "SIP response from the handler was not sent");
        }
    }

    /// Submit an application response to a server transaction.
    fn respond(&mut self, tx_id: u64, mut response: SipResponseWire, now_ms: u64) -> Result<()> {
        if let Some(call) = self.calls.get(&tx_id) {
            complete_response(&mut response, &call.request);
        }
        let bytes = serialize_wire_response(&response)?;
        anyhow::ensure!(
            self.submit_response(tx_id, response.status, bytes, now_ms),
            "transaction already closed or final"
        );
        let Some(call) = self.calls.get_mut(&tx_id) else {
            return Ok(());
        };
        // An application may choose its own tag. Later responses must repeat it.
        if call.request.to_tag.is_some() {
            if let Some(tag) = header(&response.headers, "to").and_then(tag_param) {
                call.request.to_tag = Some(tag.to_string());
            }
        }
        if (200..300).contains(&response.status) && call.request.method == "INVITE" {
            let our_tag = header(&response.headers, "to").and_then(tag_param).unwrap_or_default();
            call.accepted_dialog = ack_key(&call.request.headers, our_tag);
            if let Some(dialog) = &call.accepted_dialog {
                self.accepted_invite_by_dialog.insert(dialog.clone(), tx_id);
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
        let sock_idx = self.calls.get(&tx_id).map_or(0, |call| call.sock_idx);
        self.net
            .send_response(target, bytes, self.net.udp_socket(sock_idx).1);
    }

    /// Work out where a request goes, and start it once that is an address.
    fn send_request(&mut self, start: OutboundStart, now_ms: u64) {
        let target = sip::request_target(
            start.destination.as_deref(),
            header(&start.request.headers, "route"),
            &start.request.uri,
            start.forced_transport,
            estimate_wire_request_len(&start.request),
        );
        if target_addr(&target).is_some() {
            self.start_request(start, target, now_ms);
            return;
        }
        // DNS can take seconds, and every call on this node waits for the actor.
        let (id, host, port) = (start.id, target.host.clone(), target.port);
        self.resolving.insert(id, (start, target));
        let cmd_tx = self.net.cmd_tx.clone();
        crate::asyncrt::spawn(async move {
            let address = resolve_host(&host, port).await;
            let _ = cmd_tx.send(SipCommand::Resolved { id, address });
        })
        .detach();
    }

    fn start_request(&mut self, start: OutboundStart, target: RequestTarget, now_ms: u64) {
        let id = start.id;
        if let Err(err) = self.try_start_request(start, target, now_ms) {
            outbound::deliver(id, Err(format!("{err:#}")));
        }
    }

    fn try_start_request(
        &mut self,
        start: OutboundStart,
        target: RequestTarget,
        now_ms: u64,
    ) -> Result<()> {
        let OutboundStart {
            id,
            mut request,
            destination,
            forced_transport,
            ring_timeout_ms,
        } = start;
        let dest = target_addr(&target).context("SIP request target is not an address")?;

        // Ensure a valid RFC 3261 Via header with a unique z9hG4bK branch is present.
        let branch = match extract_wire_via_branch(&request.headers) {
            Some(branch) => branch,
            None => {
                let mut entropy = [0u8; 16];
                crate::asyncrt::rng("sip.branch").fill_bytes(&mut entropy);
                let branch = sip::format_branch(entropy);
                let (proto, bound) = match target.transport {
                    SipTransport::Udp => ("UDP", self.net.outbound_udp(dest.is_ipv6())?.0),
                    SipTransport::Tcp => ("TCP", self.tcp_listen),
                };
                let sent_by = self.net.advertised(bound, dest.ip());
                let via = format!("SIP/2.0/{proto} {sent_by};branch={branch};rport");
                request.headers.insert(0, ("Via".to_string(), via));
                branch
            }
        };
        let bytes = serialize_wire_request(&request)?;
        let (call_id, cseq) =
            extract_wire_call_id_and_cseq_num(&request.headers).unwrap_or_default();

        // RFC 3261 §17.1.1.2: a 2xx ACK is not a client transaction and gets no response.
        if request.method.eq_ignore_ascii_case("ACK") {
            self.net.send_request(&target, bytes.clone());
            let to_tag = header(&request.headers, "to").and_then(tag_param).unwrap_or_default();
            self.client_txs.on_app_ack(&call_id, cseq, to_tag, target, bytes);
            let sent = SipResponseWire {
                status: 200,
                reason: "OK".to_string(),
                headers: Vec::new(),
                body: Vec::new(),
                peer: None,
            };
            outbound::deliver(id, Ok(sent));
            return Ok(());
        }

        if request.method.eq_ignore_ascii_case("INVITE") {
            self.explicit_destinations.insert(
                id,
                ExplicitDestination {
                    destination,
                    forced_transport,
                },
            );
        }
        let started = self.client_txs.start(
            id,
            ClientRequest {
                branch,
                method: request.method,
                call_id,
                cseq,
                target: target.clone(),
                bytes: bytes.clone(),
                ring_timeout_ms,
                in_dialog: header(&request.headers, "to").and_then(tag_param).is_some(),
            },
            now_ms,
        );
        if let Err(err) = started {
            self.explicit_destinations.remove(&id);
            return Err(anyhow!(err));
        }
        self.net.send_request(&target, bytes);
        Ok(())
    }

    /// Send a request that the runtime made and whose response nobody waits for.
    fn send_own_request(
        &mut self,
        request: SipRequestWire,
        destination: Option<String>,
        forced_transport: Option<SipTransport>,
        now_ms: u64,
    ) {
        let start = OutboundStart {
            id: outbound::next_id(),
            request,
            destination,
            forced_transport,
            ring_timeout_ms: None,
        };
        self.send_request(start, now_ms);
    }

    fn on_tick(&mut self, now_ms: u64) {
        for effect in self.server_txs.on_tick(now_ms) {
            self.on_server_effect(effect, now_ms);
        }
        for effect in self.client_txs.on_tick(now_ms) {
            self.on_client_effect(effect, now_ms);
        }
    }

    fn on_server_effect(&mut self, effect: ServerTxEffect, now_ms: u64) {
        match effect {
            ServerTxEffect::SendAuto100Trying { tx_id, .. } => {
                if let Some(call) = self.calls.get(&tx_id) {
                    let trying = build_wire_synthetic_response(&call.request, 100, &[]);
                    self.submit_response(tx_id, 100, trying, now_ms);
                }
            }
            ServerTxEffect::SendResponse {
                tx_id,
                target,
                response,
            } => self.send_tx_response(tx_id, target, response),
            ServerTxEffect::TimedOut { tx_id } => {
                let Some(call) = self.calls.get(&tx_id) else {
                    return;
                };
                let (request, peer) = (call.request.clone(), call.peer.clone());
                let timeout = build_wire_synthetic_response(&request, 408, &[]);
                self.submit_response(tx_id, 408, timeout, now_ms);
                if request.method == "INVITE" {
                    self.note_early_end(tx_id);
                    self.notify_worker(build_synthetic_ending(&request, Ending::RingTimeout), peer);
                }
            }
            ServerTxEffect::AckTimeout { tx_id } => {
                let Some(call) = self.calls.get(&tx_id) else {
                    return;
                };
                let (request, peer) = (call.request.clone(), call.peer.clone());
                if let Some((bye, next_hop)) = build_ack_timeout_bye(&request) {
                    // Without a route, reply to where the call came from: the Contact
                    // of a phone behind NAT is a private address.
                    let (destination, transport) = match next_hop {
                        Some(route) => (route, None),
                        None if peer.transport == "tcp" => {
                            (peer.remote_address.clone(), Some(SipTransport::Tcp))
                        }
                        None => (peer.remote_address.clone(), Some(SipTransport::Udp)),
                    };
                    self.send_own_request(bye, Some(destination), transport, now_ms);
                }
                self.notify_worker(build_synthetic_ending(&request, Ending::AckTimeout), peer);
            }
            ServerTxEffect::Terminated { tx_id } => {
                let dialog = self.calls.remove(&tx_id).and_then(|call| call.accepted_dialog);
                if let Some(dialog) = dialog {
                    if self.accepted_invite_by_dialog.get(&dialog) == Some(&tx_id) {
                        self.accepted_invite_by_dialog.remove(&dialog);
                    }
                }
            }
        }
    }

    fn on_client_effect(&mut self, effect: ClientTxEffect, now_ms: u64) {
        match effect {
            ClientTxEffect::SendRequest { target, request } => {
                self.net.send_request(&target, request);
            }
            ClientTxEffect::SendAck {
                target,
                request,
                response,
            } => {
                if let Some(ack) = build_ack_for_non_2xx(&request, &response) {
                    self.net.send_request(&target, ack);
                }
            }
            ClientTxEffect::SendCancel { target, invite } => {
                if let Some(cancel) = build_cancel(&invite) {
                    let start = OutboundStart {
                        id: outbound::next_id(),
                        request: cancel,
                        destination: None,
                        forced_transport: None,
                        ring_timeout_ms: None,
                    };
                    // It must reach the same hop as its INVITE.
                    self.start_request(start, target, now_ms);
                }
            }
            ClientTxEffect::DiscardAnswer {
                tx_id,
                invite,
                response,
                bye,
                ..
            } => self.discard_answer(tx_id, &invite, &response, bye, now_ms),
            ClientTxEffect::Timeout { tx_id } => {
                outbound::deliver(
                    tx_id,
                    Err(format!("SIP client transaction {tx_id} timed out")),
                );
            }
            ClientTxEffect::Terminated { tx_id } => {
                self.explicit_destinations.remove(&tx_id);
            }
        }
    }

    /// Acknowledge an answer that nobody wants and, if `bye`, hang it up.
    fn discard_answer(
        &mut self,
        tx_id: u64,
        invite: &[u8],
        response: &[u8],
        bye: bool,
        now_ms: u64,
    ) {
        let Some(hangup) = build_answer_hangup(invite, response) else {
            return;
        };
        let explicit = self.explicit_destinations.get(&tx_id);
        let (destination, transport) = match (hangup.next_hop, explicit) {
            (Some(route), _) => (Some(route), None),
            (None, Some(explicit)) => (explicit.destination.clone(), explicit.forced_transport),
            (None, None) => (None, None),
        };
        self.send_own_request(hangup.ack, destination.clone(), transport, now_ms);
        if bye {
            self.send_own_request(hangup.bye, destination, transport, now_ms);
        }
    }
}

#[cfg(test)]
mod call_tests;
#[cfg(test)]
mod tests;
