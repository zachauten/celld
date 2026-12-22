// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! SIP service: public API, server start, and the transaction actor.
//!
//! - `config` holds the settings of the service.
//! - `codec` parses and serializes messages.
//! - `net` owns sockets, connections, and writes.
//! - `tls` loads certificates, and `resolve` asks DNS where a request goes.
//! - `outbound` carries responses to whoever sent a request.
//! - `flow` names requests and phones for other nodes, and `peers` talks to those.
//! - Transaction decisions and timers live in `celld_logic::sip`, and limits in
//!   `celld_logic::sip_admission`.

mod codec;
mod config;
mod flow;
mod metrics;
mod net;
mod outbound;
mod peers;
mod resolve;
mod tls;

use anyhow::{anyhow, Context, Result};
use celld_logic::sip::{
    self, ClientRequest, ClientTransactions, ClientTxEffect, ClientTxResponseOutcome, Hop,
    ResponseTarget, ServerTransactions, ServerTxEffect, ServerTxRequestOutcome,
    ServerTxResponseOutcome, SipTransport,
};
use celld_logic::sip_admission::{
    transaction_slots, ActiveCalls, Admission, AdmissionStats, DropReason, SourceClass,
};
use celld_logic::sip_dns;
use celld_logic::sip_flow::{registration_ttl_s, Drain, DrainStep, Flow, Keepalives, Registration};
use codec::*;
use flow::Identity;
use metrics::{call_result, Direction, SipMetrics};
use net::*;
use peers::PeerLinks;
use rand::RngCore;
use resolve::SipResolver;
use std::collections::{HashMap, HashSet, VecDeque};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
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
pub(crate) use peers::{encode as encode_message, respond_to_request};
pub use config::{SipAdvertise, SipCertificate, SipConfig};
pub use flow::SipFleet;
pub use peers::{serve_peer_response, serve_peer_stream, PeerIo, SipPeers, MAX_PEER_MESSAGE_BYTES};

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
    /// Names this request on every node of the fleet, for answering it later.
    #[serde(default)]
    pub handle: Option<String>,
    /// A token for sending requests back the way this one came.
    #[serde(default)]
    pub flow: Option<String>,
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
    /// The operator listed the peer's network as trusted.
    #[serde(default)]
    pub trusted: bool,
}

/// The sockets that the service answers on.
pub struct SipListeners {
    pub udps: Vec<Arc<UdpSocket>>,
    pub tcp: TcpListener,
    pub tls: Option<TcpListener>,
}

// ---------------------------------------------------------------------------
// Server & Client Transaction Host State
// ---------------------------------------------------------------------------

/// Everything the actor reacts to besides messages from the network.
pub(crate) enum SipCommand {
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
    /// The Worker's handler for a message that has no response has ended.
    Notified {
        class: SourceClass,
    },
    /// The host name of a waiting request was looked up.
    Resolved {
        id: u64,
        hops: Result<Vec<Hop>>,
    },
    /// A request could not be written, or its connection failed.
    SendFailed {
        tx_id: u64,
        error: String,
    },
    /// The caller of an outbound request no longer wants it.
    Cancel {
        id: u64,
    },
    /// The Worker checked the credentials of a request.
    AuthResult {
        tx_id: u64,
        source: String,
        passed: bool,
    },
    /// Take no more calls, and tell `done` when the present ones are over.
    Drain {
        max_wait_ms: u64,
        done: oneshot::Sender<()>,
    },
    Tick,
}

/// The running service, as the rest of the process sees it.
struct SipService {
    cmd_tx: mpsc::UnboundedSender<SipCommand>,
    admission: Arc<Mutex<Admission>>,
    active_calls: Arc<AtomicUsize>,
    identity: Arc<Identity>,
    links: Option<Arc<PeerLinks>>,
    draining: AtomicBool,
    metrics: Arc<Mutex<SipMetrics>>,
}

static SERVICE: RwLock<Option<SipService>> = RwLock::new(None);

/// Channel to submit outbound requests or server transaction responses.
pub(crate) fn sip_cmd_sender() -> Option<mpsc::UnboundedSender<SipCommand>> {
    SERVICE.read().unwrap().as_ref().map(|service| service.cmd_tx.clone())
}

/// Numbers for operators.
#[derive(Debug)]
pub struct SipStats {
    /// Answered calls. One that this node passes on counts twice, once per side.
    pub active_calls: usize,
    pub admission: AdmissionStats,
    draining: bool,
    metrics: SipMetrics,
}

impl SipStats {
    /// The `sip` part of `/state`.
    pub fn to_json(&self) -> serde_json::Value {
        let dropped: serde_json::Map<_, _> = self
            .admission
            .dropped
            .iter()
            .map(|(reason, count)| (reason.as_str().to_string(), (*count).into()))
            .collect();
        serde_json::json!({
            "activeCalls": self.active_calls,
            "transactions": self.admission.transactions,
            "dispatches": self.admission.dispatches,
            "connections": self.admission.connections,
            "sources": self.admission.sources,
            "dropped": dropped,
        })
    }

    pub(crate) fn write_metrics(&self, text: &mut crate::metrics::Text) {
        self.metrics.write(text);
        text.gauge(
            "celld_sip_active_calls",
            "Answered calls. One that this node passes on counts twice, once per side.",
            self.active_calls,
        );
        let now = &self.admission;
        text.gauge("celld_sip_transactions", "Open inbound transactions.", now.transactions);
        text.gauge("celld_sip_dispatches", "Running sip() handlers.", now.dispatches);
        text.gauge("celld_sip_connections", "Inbound TCP and TLS connections.", now.connections);
        text.gauge("celld_sip_sources", "Sources with limits of their own.", now.sources);
        text.gauge(
            "celld_sip_draining",
            "1 while the node waits for its calls before it stops.",
            u8::from(self.draining),
        );
        let dropped: Vec<_> = now
            .dropped
            .iter()
            .map(|(reason, count)| ([("reason", reason.as_str())], *count))
            .collect();
        text.counter(
            "celld_sip_messages_dropped_total",
            "Messages that the limits turned away, and those that are not SIP.",
            dropped.iter().map(|(labels, count)| (&labels[..], count)),
        );
    }
}

/// `None` while the SIP service does not run.
pub fn stats() -> Option<SipStats> {
    let service = SERVICE.read().unwrap();
    let service = service.as_ref()?;
    let admission = service.admission.lock().unwrap().stats();
    let metrics = service.metrics.lock().unwrap().clone();
    Some(SipStats {
        active_calls: service.active_calls.load(Ordering::Relaxed),
        admission,
        draining: service.draining.load(Ordering::Relaxed),
        metrics,
    })
}

/// Whether this node turns new calls away because it is about to stop.
pub fn is_draining() -> bool {
    let service = SERVICE.read().unwrap();
    service.as_ref().is_some_and(|service| service.draining.load(Ordering::Relaxed))
}

/// Turn new calls away from now on. Resolves when no call rings and none has audio
/// on this node, which takes `max_wait_ms` and a few seconds at most: whatever is
/// left then is told to end.
pub async fn drain(max_wait_ms: u64) {
    let (done, drained) = oneshot::channel();
    if let Some(service) = SERVICE.read().unwrap().as_ref() {
        service.draining.store(true, Ordering::Relaxed);
        let _ = service.cmd_tx.send(SipCommand::Drain { max_wait_ms, done });
    }
    // Without a service the sender is gone, and this returns at once.
    let _ = drained.await;
}

/// Tell the limits whether `source` gave the right credentials for a request. Only
/// the node that received the request counts them.
pub(crate) fn report_auth_result(tx_id: u64, handle: &str, source: &str, passed: bool) {
    #[cfg(test)]
    auth_tests::note_auth_result(tx_id, source, passed);
    if !peers::is_ours(handle) {
        return;
    }
    if let Some(actor) = sip_cmd_sender() {
        let source = source.to_string();
        let _ = actor.send(SipCommand::AuthResult {
            tx_id,
            source,
            passed,
        });
    }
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
    runtime_provider: RuntimeProvider,
) -> Result<()> {
    let listeners = SipListeners {
        udps: vec![udp],
        tcp,
        tls: None,
    };
    start_sip_server_multi(listeners, SipConfig::default(), runtime_provider).await
}

pub async fn start_sip_server_multi(
    listeners: SipListeners,
    config: SipConfig,
    runtime_provider: RuntimeProvider,
) -> Result<()> {
    let SipListeners { udps, tcp, tls } = listeners;
    anyhow::ensure!(!udps.is_empty(), "start_sip_server_multi requires at least one UDP socket");
    let tls = match (tls, config.certificate) {
        (Some(listener), Some(certificate)) => Some((listener, tls::acceptor(certificate)?)),
        (Some(_), None) => anyhow::bail!("a SIP TLS listener needs a certificate"),
        (None, _) => None,
    };
    let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel();
    let (inbound, mut queues) = inbound_queues();
    let max_transactions = config.admission.max_transactions;
    let admission = Arc::new(Mutex::new(Admission::new(config.admission)));
    let active_calls = Arc::new(AtomicUsize::new(0));

    let mut udp_pool = Vec::with_capacity(udps.len());
    for sock in udps {
        let addr = sock.local_addr().context("read SIP UDP local_addr")?;
        udp_pool.push((addr, sock));
    }
    let net = SipNet {
        cmd_tx: cmd_tx.clone(),
        inbound,
        admission: admission.clone(),
        udp_pool: Arc::new(Mutex::new(udp_pool.clone())),
        connections: Arc::default(),
        advertise: config.advertise,
        tcp_listen: tcp.local_addr().context("read SIP TCP local_addr")?,
        tls_listen: match &tls {
            Some((listener, _)) => Some(listener.local_addr().context("read SIP TLS local_addr")?),
            None => None,
        },
        tls_connector: tls::connector(config.extra_ca.as_deref())?,
    };
    let identity = Arc::new(Identity::new(config.fleet.as_ref()));
    let metrics = Arc::<Mutex<SipMetrics>>::default();
    *SERVICE.write().unwrap() = Some(SipService {
        cmd_tx: cmd_tx.clone(),
        admission,
        active_calls: active_calls.clone(),
        identity: identity.clone(),
        links: config.fleet.map(|fleet| Arc::new(PeerLinks::new(fleet.peers))),
        draining: AtomicBool::new(false),
        metrics: metrics.clone(),
    });

    for (sock_idx, (_, udp)) in udp_pool.into_iter().enumerate() {
        net.spawn_udp_recv_loop(sock_idx, udp);
    }
    net.spawn_accept_loop(tcp, None);
    if let Some((listener, acceptor)) = tls {
        net.spawn_accept_loop(listener, Some(acceptor));
    }
    spawn_tick_loop(cmd_tx);

    let mut actor = SipActor {
        net,
        metrics,
        identity,
        keepalives: Keepalives::new(MAX_KEEPALIVES),
        runtime_provider,
        resolver: Arc::new(SipResolver::new(config.dns_server)),
        server_txs: ServerTransactions::new(max_transactions, 32_000)
            .with_max_ring_ms(config.max_ring_ms),
        calls: HashMap::new(),
        accepted_invite_by_dialog: HashMap::new(),
        dispatches: HashMap::new(),
        active_calls: ActiveCalls::new(MAX_ACTIVE_CALLS),
        client_txs: ClientTransactions::new(65_536),
        resolving: HashMap::new(),
        attempts: HashMap::new(),
        attempt_by_tx: HashMap::new(),
        explicitly_routed: HashSet::new(),
        draining: None,
    };
    crate::asyncrt::spawn(async move {
        loop {
            crate::asyncrt::select_biased! {
                "a flood from strangers must not hold up timers, responses or known peers";
                cmd = cmd_rx.recv() => match cmd {
                    Some(cmd) => actor.on_command(cmd, crate::asyncrt::mono_ms()),
                    None => break,
                },
                Some(message) = queues.known.recv() => {
                    actor.on_message(message, crate::asyncrt::mono_ms());
                }
                Some(message) = queues.unknown.recv() => {
                    actor.on_message(message, crate::asyncrt::mono_ms());
                }
            }
            active_calls.store(actor.active_calls.len(), Ordering::Relaxed);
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

/// A request whose server transaction is still open.
struct ServerCall {
    request: SipRequestWire,
    peer: SipPeerWire,
    /// Index of the UDP socket to answer from.
    sock_idx: usize,
    flow: Flow,
    /// What the transaction takes from the node's capacity, and as whom.
    class: SourceClass,
    slots: usize,
    started_ms: u64,
    /// The caller knows that it rings, or has the answer.
    is_set_up: bool,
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

/// How long a server gets to react before the next one is tried.
const FAILOVER_MS: u64 = 8_000;

/// More calls than one node can carry. It only bounds what a leak could cost.
const MAX_ACTIVE_CALLS: usize = 65_536;

/// Phones that this node sends packets to so that their NAT lets calls in.
const MAX_KEEPALIVES: usize = 65_536;

/// An outbound request and the servers it can go to. Each try is a client
/// transaction of its own.
struct Attempt {
    start: OutboundStart,
    /// Not tried yet, best first. Emptied once a server reacted to the request.
    hops: VecDeque<Hop>,
    /// The transaction of the current try.
    tx_id: u64,
    started_ms: u64,
    /// It rings, or was answered.
    is_set_up: bool,
}

/// Whether this is the first INVITE of a call, and not one inside it.
fn is_new_call(request: &SipRequestWire) -> bool {
    request.method.eq_ignore_ascii_case("INVITE")
        && header(&request.headers, "to").and_then(tag_param).is_none()
}

enum Sent {
    /// A client transaction waits for the response.
    Started,
    /// An ACK, which gets no response.
    Done,
}

/// Where to send a request that the runtime makes itself.
enum OwnRoute {
    Hop(Hop),
    /// A URI, or else the one in the request, and the transport if that is fixed.
    Uri(Option<String>, Option<SipTransport>),
}

/// The transport to insist on for the rest of a call. One that began over TLS does
/// not go on without it, whatever a Contact says.
fn only_tls(began_on: Option<SipTransport>) -> Option<SipTransport> {
    began_on.filter(|transport| *transport == SipTransport::Tls)
}

fn contacts(headers: &[(String, String)]) -> Vec<&str> {
    header_values(headers, "contact").flat_map(sip::split_header_list).collect()
}

/// Index of the UDP socket to answer a message from.
fn sock_idx(message: &InboundMessage) -> usize {
    match message.arrival {
        Arrival::Udp { sock_idx } => sock_idx,
        Arrival::Connection { .. } => 0,
    }
}

/// Why an INVITE of the application failed when the node could wait no longer.
const STOPPING: &str = "the node is about to stop";

/// The single owner of every SIP transaction on this node.
struct SipActor {
    net: SipNet,
    metrics: Arc<Mutex<SipMetrics>>,
    identity: Arc<Identity>,
    keepalives: Keepalives,
    runtime_provider: RuntimeProvider,
    resolver: Arc<SipResolver>,
    server_txs: ServerTransactions,
    calls: HashMap<u64, ServerCall>,
    accepted_invite_by_dialog: HashMap<AckKey, u64>,
    /// The running handlers of server transactions.
    dispatches: HashMap<u64, Dispatch>,
    active_calls: ActiveCalls,
    client_txs: ClientTransactions,
    /// Requests that wait for a DNS answer.
    resolving: HashMap<u64, OutboundStart>,
    /// By the id that the application knows the request by.
    attempts: HashMap<u64, Attempt>,
    attempt_by_tx: HashMap<u64, u64>,
    /// INVITE transactions whose destination the application chose. Requests that
    /// the runtime sends inside the resulting call go the same way.
    explicitly_routed: HashSet<u64>,
    /// Set once the node is about to stop.
    draining: Option<Draining>,
}

struct Dispatch {
    /// Whose capacity it uses.
    class: SourceClass,
    /// The new call that it was to answer, which is over. If it answers after all,
    /// it has to learn that there is no call.
    ended_early: Option<(SipRequestWire, SipPeerWire)>,
}

struct Draining {
    calls: Drain,
    /// Taken when there is nothing left to wait for.
    done: Option<oneshot::Sender<()>>,
}

impl SipActor {
    fn admission(&self) -> std::sync::MutexGuard<'_, Admission> {
        self.net.admission.lock().unwrap()
    }

    fn on_command(&mut self, cmd: SipCommand, now_ms: u64) {
        match cmd {
            SipCommand::Respond {
                tx_id,
                response,
                reply,
            } => {
                let _ = reply.send(self.respond(tx_id, response, now_ms));
            }
            SipCommand::Returned { tx_id, response } => {
                let dispatch = self.dispatches.remove(&tx_id);
                if let Some(dispatch) = &dispatch {
                    self.admission().close_dispatch(dispatch.class);
                }
                let ended_early = dispatch.and_then(|dispatch| dispatch.ended_early);
                self.on_returned(tx_id, response, ended_early, now_ms);
            }
            SipCommand::Notified { class } => self.admission().close_dispatch(class),
            SipCommand::SendRequest(start) => self.send_request(start, now_ms),
            SipCommand::Resolved { id, hops } => {
                let Some(start) = self.resolving.remove(&id) else {
                    return;
                };
                match hops {
                    Ok(hops) => self.start_request(start, hops, now_ms),
                    Err(err) => {
                        self.count_outbound(&start.request, "failed");
                        outbound::deliver(id, Err(format!("{err:#}")));
                    }
                }
            }
            SipCommand::SendFailed { tx_id, error } => {
                if self.client_txs.is_unanswered(tx_id) {
                    self.try_next_hop(tx_id, error, now_ms);
                }
            }
            SipCommand::Cancel { id } => {
                // Only an INVITE can be cancelled. Any other request still goes out.
                if let Some(start) = self.resolving.get(&id) {
                    if start.is_invite() {
                        self.resolving.remove(&id);
                    }
                }
                if let Some(attempt) = self.attempts.get_mut(&id) {
                    attempt.hops.clear();
                    let tx_id = attempt.tx_id;
                    self.cancel(tx_id, now_ms);
                }
            }
            SipCommand::AuthResult {
                tx_id,
                source,
                passed,
            } => self.on_auth_result(tx_id, &source, passed, now_ms),
            SipCommand::Drain { max_wait_ms, done } => {
                self.draining = Some(Draining {
                    calls: Drain::new(max_wait_ms, now_ms),
                    done: Some(done),
                });
                self.drain(now_ms);
            }
            SipCommand::Tick => self.on_tick(now_ms),
        }
    }

    fn on_auth_result(&mut self, tx_id: u64, source: &str, passed: bool, now_ms: u64) {
        let Some(call) = self.calls.get_mut(&tx_id) else {
            return;
        };
        let Some(address) = source
            .parse::<SocketAddr>()
            .ok()
            .filter(|_| call.peer.remote_address == source)
        else {
            return;
        };
        self.metrics.lock().unwrap().login(passed);
        let mut admission = self.net.admission.lock().unwrap();
        admission.on_auth_result(address.ip(), passed, now_ms);
        if !passed || call.class != SourceClass::Unknown {
            return;
        }
        // A caller who may ring for minutes should not take a stranger's place.
        admission.close_transaction(call.class, call.slots);
        call.class = SourceClass::Authenticated;
        admission.open_transaction(call.class, call.slots);
        if let Some(dispatch) = self.dispatches.get_mut(&tx_id) {
            admission.close_dispatch(dispatch.class);
            dispatch.class = SourceClass::Authenticated;
            admission.open_dispatch(dispatch.class);
        }
    }

    fn on_message(&mut self, message: InboundMessage, now_ms: u64) {
        match parse_wire_message(&message.bytes) {
            Ok(ParsedSipMessage::Request(req)) => self.on_request(req, message, now_ms),
            Ok(ParsedSipMessage::Response(mut res)) => {
                res.peer = Some(self.peer(&message));
                self.on_response(res, message.bytes, now_ms);
            }
            Err(err) => {
                self.admission().count(DropReason::Malformed);
                tracing::debug!(%err, source = %message.source, "ignoring unparseable SIP message");
            }
        }
    }

    fn on_request(&mut self, mut req: SipRequestWire, mut from: InboundMessage, now_ms: u64) {
        let via = top_via(&req.headers);
        let fixup = sip::via_fixup(&via.host, via.has_rport, from.source);
        apply_wire_via_fixup(&mut req.headers, &fixup);
        let (transport, conn_id) = match from.arrival {
            Arrival::Udp { .. } => (SipTransport::Udp, None),
            Arrival::Connection {
                transport, conn_id, ..
            } => (transport, Some(conn_id)),
        };
        let flow = self.net.flow(&from.arrival);
        req.flow = Some(self.identity.flow_token(transport, from.source, flow));
        let target = sip::response_target(
            transport,
            conn_id,
            None,
            fixup.received,
            fixup.rport,
            via.port,
            from.source,
        );
        if let Err(err) = check_wire_request(&req) {
            self.admission().count(DropReason::Malformed);
            tracing::debug!(%err, source = %from.source, "refusing a malformed SIP request");
            // An ACK gets no answer, whatever is wrong with it.
            if req.method != "ACK" && !via.host.is_empty() {
                self.refuse(&req, 400, target, &from);
            }
            return;
        }
        let (call_id, cseq) =
            extract_wire_call_id_and_cseq_num(&req.headers).unwrap_or_default();
        let from_tag = header(&req.headers, "from").and_then(tag_param);
        let our_tag = header(&req.headers, "to").and_then(tag_param);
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
        if from.class == SourceClass::Unknown
            && our_tag.is_some_and(|tag| self.active_calls.contains(&call_id, tag))
        {
            from.class = SourceClass::InCall;
        }
        if self.server_txs.is_new_request(&branch, &sent_by, &req.method) {
            let slots = transaction_slots(from.bytes.len());
            let refused = self.admission().check_request(from.class, slots);
            if let Err(reason) = refused {
                self.admission().count(reason);
                self.refuse(&req, 503, target, &from);
                return;
            }
        }
        let outcome = self.server_txs.on_request(
            &branch,
            &sent_by,
            &req.method,
            transport,
            target.clone(),
            now_ms,
        );
        self.on_request_outcome(outcome, req, from, target, now_ms);
    }

    /// Answer without keeping anything about the request.
    fn refuse(&self, req: &SipRequestWire, status: u16, target: ResponseTarget, from: &InboundMessage) {
        // A flood over UDP invents its sources. Answers would hit bystanders.
        if matches!(from.arrival, Arrival::Udp { .. }) && from.class == SourceClass::Unknown {
            return;
        }
        let retry: &[_] = if status == 503 { &[("Retry-After", "5")] } else { &[] };
        let refusal = build_wire_synthetic_response(req, status, retry);
        self.net.send_response(target, refusal, sock_idx(from));
    }

    fn on_request_outcome(
        &mut self,
        outcome: ServerTxRequestOutcome,
        mut req: SipRequestWire,
        from: InboundMessage,
        target: ResponseTarget,
        now_ms: u64,
    ) {
        match outcome {
            ServerTxRequestOutcome::New { tx_id, .. } => {
                if header(&req.headers, "to").and_then(tag_param).is_none() {
                    let mut entropy = [0u8; 8];
                    crate::asyncrt::rng("sip.totag").fill_bytes(&mut entropy);
                    req.to_tag = Some(sip::format_tag(entropy));
                }
                req.tx_id = tx_id;
                req.handle = Some(self.identity.handle(tx_id));
                let slots = transaction_slots(from.bytes.len());
                self.admission().open_transaction(from.class, slots);
                self.calls.insert(
                    tx_id,
                    ServerCall {
                        request: req,
                        peer: self.peer(&from),
                        sock_idx: sock_idx(&from),
                        flow: self.net.flow(&from.arrival),
                        class: from.class,
                        slots,
                        started_ms: now_ms,
                        is_set_up: false,
                        accepted_dialog: None,
                    },
                );
                self.on_new_request(tx_id, now_ms);
            }
            ServerTxRequestOutcome::Replay(bytes) => {
                self.net.send_response(target, bytes, sock_idx(&from));
            }
            ServerTxRequestOutcome::AckAbsorbed => {}
            ServerTxRequestOutcome::AckToCore => {
                let our_tag = header(&req.headers, "to").and_then(tag_param).unwrap_or_default();
                if let Some(dialog) = ack_key(&req.headers, our_tag) {
                    if let Some(invite_tx_id) = self.accepted_invite_by_dialog.remove(&dialog) {
                        self.server_txs.on_ack(invite_tx_id);
                    }
                }
                // An ACK opens no transaction, so nothing else limits these.
                let refused = self.admission().check_request(from.class, 0);
                match refused {
                    Ok(()) => self.notify_worker(req, self.peer(&from), from.class),
                    Err(reason) => self.admission().count(reason),
                }
            }
            ServerTxRequestOutcome::CancelMatched { invite_tx_id } => {
                let invite = self.calls.get(&invite_tx_id).map(|call| call.request.clone());
                req.to_tag = invite.as_ref().and_then(|invite| invite.to_tag.clone());
                let ok = build_wire_synthetic_response(&req, 200, &[]);
                self.net.send_response(target, ok, sock_idx(&from));
                let Some(invite) = invite else {
                    return;
                };
                let terminated = build_wire_synthetic_response(&invite, 487, &[]);
                // Refused when the call already has a final response. Then the CANCEL
                // came too late, or is a repeat, and the Worker must not see it.
                if self.submit_response(invite_tx_id, 487, terminated, now_ms) {
                    self.note_early_end(invite_tx_id);
                    self.notify_worker(req, self.peer(&from), from.class);
                }
            }
            ServerTxRequestOutcome::TableFull => self.refuse(&req, 503, target, &from),
        }
    }

    /// Answer a new request, or hand it to the Worker.
    fn on_new_request(&mut self, tx_id: u64, now_ms: u64) {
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
        // Other nodes take these. OPTIONS is how a carrier finds out which ones do.
        if self.draining.is_some()
            && request.to_tag.is_some()
            && matches!(request.method.as_str(), "INVITE" | "REGISTER" | "OPTIONS")
        {
            let refusal = build_wire_synthetic_response(request, 503, &[("Retry-After", "5")]);
            self.submit_response(tx_id, 503, refusal, now_ms);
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
        // An INVITE gets its 100 Trying from a timer, if the Worker takes longer than
        // 200 ms. A flood that is turned away at once thus gets one answer, not two.
        let (request, peer, class) = (request.clone(), call.peer.clone(), call.class);
        self.dispatches.insert(tx_id, Dispatch { class, ended_early: None });
        self.admission().open_dispatch(class);
        self.dispatch(runtime, tx_id, request, peer);
    }

    fn peer(&self, from: &InboundMessage) -> SipPeerWire {
        let transport = match from.arrival {
            Arrival::Udp { .. } => SipTransport::Udp,
            Arrival::Connection { transport, .. } => transport,
        };
        SipPeerWire {
            transport: transport.as_str().to_string(),
            remote_address: from.source.to_string(),
            local_address: self.net.local_address(&from.arrival, from.source.ip()),
            trusted: from.class == SourceClass::Trusted,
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
    /// an ACK, a CANCEL, or the end of a call that the runtime reports. It uses the
    /// capacity of `class`.
    fn notify_worker(&self, req: SipRequestWire, peer: SipPeerWire, class: SourceClass) {
        let Some(runtime) = (self.runtime_provider)() else {
            return;
        };
        self.admission().open_dispatch(class);
        let cmd_tx = self.net.cmd_tx.clone();
        crate::asyncrt::spawn(async move {
            let method = req.method.clone();
            if let Err(err) = runtime.sip(None, req, peer).await {
                tracing::warn!(%method, %err, "SIP handler failed");
            }
            let _ = cmd_tx.send(SipCommand::Notified { class });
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
        let (ClientTxResponseOutcome::Provisional { tx_id, .. }
        | ClientTxResponseOutcome::Final { tx_id, .. }) = outcome
        else {
            return;
        };
        let metrics = self.metrics.clone();
        let Some((id, attempt)) = self.current_attempt(tx_id) else {
            // The answer of a server that was given up on.
            self.cancel(tx_id, now_ms);
            return;
        };
        match res.status {
            // A 100 comes from the next hop and says nothing about the call.
            100 => {}
            503 if !attempt.hops.is_empty() => {
                self.try_next_hop(tx_id, "503 Service Unavailable".to_string(), now_ms);
            }
            status => {
                // Another server would ring the same phone again.
                attempt.hops.clear();
                if is_new_call(&attempt.start.request) {
                    let mut metrics = metrics.lock().unwrap();
                    if matches!(status, 180..=299) && !attempt.is_set_up {
                        attempt.is_set_up = true;
                        metrics.call_set_up(Direction::Outbound, now_ms - attempt.started_ms);
                    }
                    if status >= 200 {
                        metrics.call_ended(Direction::Outbound, call_result(status));
                    }
                }
                if !(200..300).contains(&status) || cseq_method != "INVITE" {
                    outbound::deliver(id, Ok(res));
                } else {
                    let call_id = extract_wire_call_id_and_cseq_num(&res.headers);
                    let our_tag = header(&res.headers, "from").and_then(tag_param);
                    if let (Some((call_id, _)), Some(our_tag)) = (call_id, our_tag) {
                        self.active_calls.insert(&call_id, our_tag, now_ms);
                    }
                    if !outbound::deliver(id, Ok(res)) {
                        // Nobody is left to take the call.
                        self.cancel(tx_id, now_ms);
                    }
                }
            }
        }
    }

    /// The request that `tx_id` is the latest try of.
    fn current_attempt(&mut self, tx_id: u64) -> Option<(u64, &mut Attempt)> {
        let id = *self.attempt_by_tx.get(&tx_id)?;
        let attempt = self.attempts.get_mut(&id)?;
        (attempt.tx_id == tx_id).then_some((id, attempt))
    }

    fn cancel(&mut self, tx_id: u64, now_ms: u64) {
        if let Some(effect) = self.client_txs.cancel(tx_id, now_ms) {
            self.on_client_effect(effect, now_ms);
        }
    }

    /// The runtime gave the caller a final response while the handler was running.
    fn note_early_end(&mut self, tx_id: u64) {
        // Without a To tag there was no call before this INVITE.
        let call = self.calls.get(&tx_id).filter(|call| {
            call.request.method == "INVITE" && call.request.to_tag.is_some()
        });
        if let Some((call, dispatch)) = call.zip(self.dispatches.get_mut(&tx_id)) {
            dispatch.ended_early = Some((call.request.clone(), call.peer.clone()));
        }
    }

    fn on_returned(
        &mut self,
        tx_id: u64,
        response: Option<SipResponseWire>,
        ended_early: Option<(SipRequestWire, SipPeerWire)>,
        now_ms: u64,
    ) {
        let Some(response) = response else {
            return;
        };
        let answered = (200..300).contains(&response.status);
        if let Some((invite, peer)) = ended_early.filter(|_| answered) {
            // The CANCEL overtook the INVITE on its way to the Worker, or the
            // Worker did not act on it. It now believes that the call is up.
            let ending = build_synthetic_ending(&invite, Ending::AnsweredTooLate);
            self.notify_worker(ending, peer, SourceClass::InCall);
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
        let our_tag = header(&response.headers, "to").and_then(tag_param).unwrap_or_default();
        let call_id = header(&call.request.headers, "call-id").unwrap_or_default();
        match (call.request.method.as_str(), response.status) {
            ("INVITE", 200..=299) => {
                self.active_calls.insert(call_id, our_tag, now_ms);
                call.accepted_dialog = ack_key(&call.request.headers, our_tag);
                if let Some(dialog) = &call.accepted_dialog {
                    self.accepted_invite_by_dialog.insert(dialog.clone(), tx_id);
                }
            }
            ("BYE", 200..=299 | 481) => self.active_calls.remove(call_id, our_tag),
            ("REGISTER", 200..=299) => {
                if let (Flow::Datagram { local }, Ok(remote)) =
                    (call.flow, call.peer.remote_address.parse())
                {
                    let asked = contacts(&call.request.headers);
                    let granted = contacts(&response.headers);
                    let registration = |contacts, headers| Registration {
                        contacts,
                        expires: header(headers, "expires"),
                    };
                    let ttl_s = registration_ttl_s(
                        registration(&asked, &call.request.headers),
                        registration(&granted, &response.headers),
                    );
                    if let Some(ttl_s) = ttl_s {
                        self.keepalives.register((local, remote), ttl_s * 1_000, now_ms);
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// Hand a response to the transaction and send it. Returns false when the
    /// transaction is gone or already has a final response.
    fn submit_response(&mut self, tx_id: u64, status: u16, bytes: Vec<u8>, now_ms: u64) -> bool {
        match self.server_txs.on_response(tx_id, status, bytes, now_ms) {
            ServerTxResponseOutcome::Send { target, response } => {
                self.send_tx_response(tx_id, target, response);
                self.count_inbound(tx_id, status, now_ms);
                true
            }
            ServerTxResponseOutcome::Drop => false,
        }
    }

    /// The caller got this response, which the transaction lets through only once if
    /// it is final.
    fn count_inbound(&mut self, tx_id: u64, status: u16, now_ms: u64) {
        let Some(call) = self.calls.get_mut(&tx_id).filter(|call| is_new_call(&call.request))
        else {
            return;
        };
        let mut metrics = self.metrics.lock().unwrap();
        if matches!(status, 180..=299) && !call.is_set_up {
            call.is_set_up = true;
            metrics.call_set_up(Direction::Inbound, now_ms - call.started_ms);
        }
        if status >= 200 {
            metrics.call_ended(Direction::Inbound, call_result(status));
        }
    }

    fn count_outbound(&self, request: &SipRequestWire, result: &'static str) {
        if is_new_call(request) {
            self.metrics.lock().unwrap().call_ended(Direction::Outbound, result);
        }
    }

    fn send_tx_response(&self, tx_id: u64, target: ResponseTarget, bytes: Vec<u8>) {
        let sock_idx = self.calls.get(&tx_id).map_or(0, |call| call.sock_idx);
        self.net.send_response(target, bytes, sock_idx);
    }

    /// Work out where a request goes, and start it once that is an address.
    fn send_request(&mut self, start: OutboundStart, now_ms: u64) {
        let id = start.id;
        if let Some(flow) = &start.flow {
            match self.flow_hop(flow, &start.request.uri) {
                Ok(hop) => self.start_request(start, vec![hop], now_ms),
                Err(err) => {
                    self.count_outbound(&start.request, "failed");
                    outbound::deliver(id, Err(format!("{err:#}")));
                }
            }
            return;
        }
        let target = sip::request_target(
            start.destination.as_deref(),
            header(&start.request.headers, "route"),
            &start.request.uri,
            start.forced_transport,
            estimate_wire_request_len(&start.request),
        );
        let target = match target {
            Ok(target) => target,
            Err(err) => {
                self.count_outbound(&start.request, "failed");
                outbound::deliver(id, Err(err.to_string()));
                return;
            }
        };
        if let Some(hops) = sip_dns::literal_hops(&target) {
            self.start_request(start, hops, now_ms);
            return;
        }
        // DNS can take seconds, and every call on this node waits for the actor.
        self.resolving.insert(id, start);
        let (cmd_tx, resolver) = (self.net.cmd_tx.clone(), self.resolver.clone());
        crate::asyncrt::spawn(async move {
            let hops = resolver.hops(&target).await;
            let _ = cmd_tx.send(SipCommand::Resolved { id, hops });
        })
        .detach();
    }

    /// The path that a `flow` token stands for.
    fn flow_hop(&self, token: &str, uri: &str) -> Result<Hop> {
        let hop = self.identity.hop(&self.identity.open_flow_token(token)?, &self.net)?;
        let secure = uri.get(..5).is_some_and(|scheme| scheme.eq_ignore_ascii_case("sips:"));
        anyhow::ensure!(
            !secure || hop.transport == SipTransport::Tls,
            "a sips: request must not leave over the phone's {} flow",
            hop.transport.as_str()
        );
        Ok(hop)
    }

    fn start_request(&mut self, start: OutboundStart, mut hops: Vec<Hop>, now_ms: u64) {
        // Nothing tells whether an ACK arrived, so it cannot move on to the next
        // address of a name. The one that answered the INVITE is known to work.
        if start.request.method.eq_ignore_ascii_case("ACK") {
            let invite = extract_wire_call_id_and_cseq_num(&start.request.headers)
                .and_then(|(call_id, cseq)| self.client_txs.invite_target(&call_id, cseq));
            if let Some(invite) = invite {
                let same = |hop: &Hop| (hop.addr, hop.transport) == (invite.addr, invite.transport);
                // Stable, so the others keep their order.
                hops.sort_by_key(|hop| !same(hop));
            }
        }
        let attempt = Attempt {
            tx_id: start.id,
            start,
            hops: hops.into(),
            started_ms: now_ms,
            is_set_up: false,
        };
        self.try_hops(attempt, "no address to send to".to_string(), now_ms);
    }

    /// Give up on the server of `tx_id`, and try the next one.
    fn try_next_hop(&mut self, tx_id: u64, error: String, now_ms: u64) {
        let Some((id, _)) = self.current_attempt(tx_id) else {
            return;
        };
        let attempt = self.attempts.remove(&id);
        if let Some(effect) = self.client_txs.abandon(tx_id, now_ms) {
            self.on_client_effect(effect, now_ms);
        }
        if let Some(mut attempt) = attempt {
            attempt.tx_id = outbound::next_id();
            self.try_hops(attempt, error, now_ms);
        }
    }

    /// Start the request at the first hop that works. `error` is why the hop before
    /// did not, and what the caller gets if none is left.
    fn try_hops(&mut self, mut attempt: Attempt, mut error: String, now_ms: u64) {
        let id = attempt.start.id;
        while let Some(hop) = attempt.hops.pop_front() {
            // The IPv6 half of the answers is no use to a node without IPv6.
            let sent_by = match self.net.sent_by(&hop) {
                Ok(sent_by) => sent_by,
                Err(err) => {
                    error = format!("{err:#}");
                    continue;
                }
            };
            match self.start_on(&attempt, hop, &sent_by, now_ms) {
                Ok(Sent::Started) => {
                    self.attempt_by_tx.insert(attempt.tx_id, id);
                    self.attempts.insert(id, attempt);
                    return;
                }
                Ok(Sent::Done) => return,
                Err(err) => {
                    error = format!("{err:#}");
                    break;
                }
            }
        }
        self.count_outbound(&attempt.start.request, "failed");
        outbound::deliver(id, Err(error));
    }

    fn start_on(
        &mut self,
        attempt: &Attempt,
        hop: Hop,
        sent_by: &str,
        now_ms: u64,
    ) -> Result<Sent> {
        let (start, tx_id) = (&attempt.start, attempt.tx_id);
        let mut request = start.request.clone();
        let mut branch = extract_wire_via_branch(&request.headers);
        if tx_id != start.id && branch.is_some() {
            // The application's own Via served for the first try. Each further one
            // is a new transaction and needs a new branch.
            let top = request.headers.iter().position(|(name, _)| is_header(name, "via"));
            top.map(|top| request.headers.remove(top));
            branch = None;
        }
        // Ensure a valid RFC 3261 Via header with a unique z9hG4bK branch is present.
        let branch = branch.unwrap_or_else(|| {
            let mut entropy = [0u8; 16];
            crate::asyncrt::rng("sip.branch").fill_bytes(&mut entropy);
            let branch = sip::format_branch(entropy);
            let proto = hop.transport.as_str().to_ascii_uppercase();
            let via = format!("SIP/2.0/{proto} {sent_by};branch={branch};rport");
            request.headers.insert(0, ("Via".to_string(), via));
            branch
        });
        let bytes = serialize_wire_request(&request)?;
        let (call_id, cseq) =
            extract_wire_call_id_and_cseq_num(&request.headers).unwrap_or_default();
        let to_tag = header(&request.headers, "to").and_then(tag_param);

        // RFC 3261 §17.1.1.2: a 2xx ACK is not a client transaction and gets no response.
        if request.method.eq_ignore_ascii_case("ACK") {
            self.net.send_request(&hop, bytes.clone(), None);
            self.client_txs
                .on_app_ack(&call_id, cseq, to_tag.unwrap_or_default(), hop, bytes);
            let sent = SipResponseWire {
                status: 200,
                reason: "OK".to_string(),
                headers: Vec::new(),
                body: Vec::new(),
                peer: None,
            };
            outbound::deliver(start.id, Ok(sent));
            return Ok(Sent::Done);
        }

        let ring_timeout_ms = match start.ring_timeout_ms {
            Some(limit_ms) => {
                let left_ms = limit_ms.saturating_sub(now_ms - attempt.started_ms);
                anyhow::ensure!(left_ms > 0 || limit_ms == 0, "SIP request timed out");
                Some(left_ms)
            }
            None => None,
        };
        let request_method = request.method.to_ascii_uppercase();
        if request_method == "BYE" {
            if let Some(our_tag) = header(&request.headers, "from").and_then(tag_param) {
                self.active_calls.remove(&call_id, our_tag);
            }
        }
        let started = self.client_txs.start(
            tx_id,
            ClientRequest {
                branch,
                method: request.method,
                call_id,
                cseq,
                target: hop.clone(),
                bytes: bytes.clone(),
                ring_timeout_ms,
                in_dialog: to_tag.is_some(),
                failover_ms: (!attempt.hops.is_empty()).then_some(FAILOVER_MS),
            },
            now_ms,
        );
        started.map_err(|err| anyhow!(err))?;
        let explicit = start.destination.is_some()
            || start.forced_transport.is_some()
            || start.flow.is_some();
        if explicit && request_method == "INVITE" {
            self.explicitly_routed.insert(tx_id);
        }
        self.net.send_request(&hop, bytes, Some(tx_id));
        Ok(Sent::Started)
    }

    /// Send a request that the runtime made and whose response nobody waits for.
    fn send_own_request(&mut self, request: SipRequestWire, route: OwnRoute, now_ms: u64) {
        let mut start = OutboundStart {
            id: outbound::next_id(),
            request,
            destination: None,
            forced_transport: None,
            flow: None,
            ring_timeout_ms: None,
        };
        match route {
            OwnRoute::Hop(hop) => self.start_request(start, vec![hop], now_ms),
            OwnRoute::Uri(uri, transport) => {
                start.destination = uri;
                start.forced_transport = transport;
                self.send_request(start, now_ms);
            }
        }
    }

    fn on_tick(&mut self, now_ms: u64) {
        for flow in self.keepalives.on_tick(now_ms) {
            self.net.send_keepalive(flow);
        }
        for effect in self.server_txs.on_tick(now_ms) {
            self.on_server_effect(effect, now_ms);
        }
        for effect in self.client_txs.on_tick(now_ms) {
            self.on_client_effect(effect, now_ms);
        }
        self.drain(now_ms);
    }

    /// See whether a node that is about to stop still has calls.
    fn drain(&mut self, now_ms: u64) {
        let Some(draining) = self.draining.as_mut().filter(|draining| draining.done.is_some())
        else {
            return;
        };
        let relayed = outbound::relayed();
        let resolving = self.resolving.len();
        let resolving_invites = self.resolving.values().filter(|start| start.is_invite()).count();
        let ringing = self.server_txs.ringing().len()
            + self.client_txs.ringing()
            + resolving_invites
            + relayed.ringing;
        let unconfirmed = self.server_txs.unconfirmed()
            + self.client_txs.unconfirmed()
            + (resolving - resolving_invites)
            + relayed.unconfirmed;
        let live = crate::media::session_count();
        match draining.calls.step(ringing, live, unconfirmed, now_ms) {
            DrainStep::Wait => {}
            DrainStep::EndCalls => self.end_calls(now_ms),
            DrainStep::Done => {
                if let Some(done) = draining.done.take() {
                    let _ = done.send(());
                }
            }
        }
    }

    /// The node can wait no longer. Ringing stops here; an answered call belongs to
    /// the application, which hears of it from its media session.
    fn end_calls(&mut self, now_ms: u64) {
        crate::media::announce_draining();
        for tx_id in self.server_txs.ringing() {
            let Some(call) = self.calls.get(&tx_id) else {
                continue;
            };
            let (request, peer) = (call.request.clone(), call.peer.clone());
            let refusal = build_wire_synthetic_response(&request, 503, &[("Retry-After", "5")]);
            if self.submit_response(tx_id, 503, refusal, now_ms) {
                self.note_early_end(tx_id);
                let ending = build_synthetic_ending(&request, Ending::NodeStopping);
                self.notify_worker(ending, peer, SourceClass::InCall);
            }
        }
        outbound::stop_relayed_invites(STOPPING);
        let resolving = self.resolving.extract_if(|_, start| start.is_invite());
        for (id, _) in resolving {
            outbound::deliver(id, Err(STOPPING.to_string()));
        }
        let outbound: Vec<_> = self
            .attempts
            .iter_mut()
            .filter(|(_, attempt)| attempt.start.is_invite())
            .map(|(id, attempt)| {
                attempt.hops.clear();
                (*id, attempt.tx_id)
            })
            .collect();
        for (id, tx_id) in outbound {
            // An answered INVITE is a call of its own now, and stays.
            if self.client_txs.is_ringing(tx_id) {
                outbound::deliver(id, Err(STOPPING.to_string()));
                self.cancel(tx_id, now_ms);
            }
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
                    let ending = build_synthetic_ending(&request, Ending::RingTimeout);
                    self.notify_worker(ending, peer, SourceClass::InCall);
                }
            }
            ServerTxEffect::AckTimeout { tx_id } => {
                let Some(call) = self.calls.get(&tx_id) else {
                    return;
                };
                let (request, peer, flow) =
                    (call.request.clone(), call.peer.clone(), call.flow);
                if let Some((_, _, our_tag)) = &call.accepted_dialog {
                    let call_id = header(&request.headers, "call-id").unwrap_or_default();
                    self.active_calls.remove(call_id, our_tag);
                }
                if let Some((bye, next_hop)) = build_ack_timeout_bye(&request) {
                    // Without a route, reply to where the call came from: the Contact
                    // of a phone behind NAT is a private address.
                    let back_transport = SipTransport::from_name(&peer.transport);
                    let back = back_transport
                        .zip(peer.remote_address.parse::<SocketAddr>().ok())
                        .map(|(transport, addr)| Hop {
                            addr,
                            transport,
                            domain: addr.ip().to_string(),
                            flow: Some(flow),
                        });
                    let route = match (next_hop, back) {
                        (None, Some(back)) => OwnRoute::Hop(back),
                        (next_hop, _) => OwnRoute::Uri(next_hop, only_tls(back_transport)),
                    };
                    self.send_own_request(bye, route, now_ms);
                }
                let ending = build_synthetic_ending(&request, Ending::AckTimeout);
                self.notify_worker(ending, peer, SourceClass::InCall);
            }
            ServerTxEffect::Terminated { tx_id } => {
                let Some(call) = self.calls.remove(&tx_id) else {
                    return;
                };
                self.admission().close_transaction(call.class, call.slots);
                if let Some(dialog) = call.accepted_dialog {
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
                self.net.send_request(&target, request, None);
            }
            ClientTxEffect::SendAck {
                target,
                request,
                response,
            } => {
                if let Some(ack) = build_ack_for_non_2xx(&request, &response) {
                    self.net.send_request(&target, ack, None);
                }
            }
            ClientTxEffect::SendCancel { target, invite } => {
                if let Some(cancel) = build_cancel(&invite) {
                    // It must reach the same hop as its INVITE.
                    self.send_own_request(cancel, OwnRoute::Hop(target), now_ms);
                }
            }
            ClientTxEffect::DiscardAnswer {
                tx_id,
                target,
                invite,
                response,
                bye,
            } => {
                let Some(hangup) = build_answer_hangup(&invite, &response) else {
                    return;
                };
                let explicit = self.explicitly_routed.contains(&tx_id);
                let route = || match &hangup.next_hop {
                    None if explicit => OwnRoute::Hop(target.clone()),
                    next_hop => OwnRoute::Uri(next_hop.clone(), only_tls(Some(target.transport))),
                };
                let (to_ack, to_bye) = (route(), route());
                self.send_own_request(hangup.ack, to_ack, now_ms);
                if bye {
                    self.send_own_request(hangup.bye, to_bye, now_ms);
                }
            }
            ClientTxEffect::Unanswered { tx_id } => {
                self.try_next_hop(tx_id, "the server did not answer".to_string(), now_ms);
            }
            ClientTxEffect::Timeout { tx_id } => {
                if let Some((id, _)) = self.current_attempt(tx_id) {
                    self.count_outbound(&self.attempts[&id].start.request, "no_answer");
                    let error = format!("SIP client transaction {tx_id} timed out");
                    outbound::deliver(id, Err(error));
                }
            }
            ClientTxEffect::Terminated { tx_id } => {
                self.explicitly_routed.remove(&tx_id);
                if let Some((id, _)) = self.current_attempt(tx_id) {
                    self.attempts.remove(&id);
                }
                self.attempt_by_tx.remove(&tx_id);
            }
        }
    }
}

#[cfg(test)]
mod auth_tests;
#[cfg(test)]
mod call_tests;
#[cfg(test)]
mod fleet_tests;
#[cfg(test)]
mod network_tests;
#[cfg(test)]
mod hostile_tests;
#[cfg(test)]
mod test_certs;
#[cfg(test)]
mod tests;
