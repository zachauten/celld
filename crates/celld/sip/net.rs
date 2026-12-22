// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! SIP sockets: UDP receive loops, TCP and TLS connections, and outbound writes.

use super::flow::flow_closed;
use super::{PeerIo, SipAdvertise, SipCommand};
use anyhow::{Context, Result};
use bytes::BytesMut;
use celld_logic::sip::{self, FrameDecision, Hop, ResponseTarget, SipTransport};
use celld_logic::sip_flow::Flow;
use celld_logic::sip_admission::{Admission, DropReason, MessageDecision, SourceClass};
use std::collections::HashMap;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::sync::mpsc;

const MAX_MESSAGE_BYTES: usize = 65_535;
/// Messages waiting for the actor, in each of its two inbound queues.
const INBOUND_QUEUE: usize = 1024;
/// Messages waiting for one connection.
const WRITE_QUEUE: usize = 256;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(8);
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
/// How long a peer may take over a message that it does not read.
const WRITE_TIMEOUT: Duration = Duration::from_secs(20);
/// How long a message may take to arrive once it has begun.
const PARTIAL_MESSAGE_MS: u64 = 10_000;

const RETRY_INITIAL: Duration = Duration::from_millis(50);
const RETRY_MAX: Duration = Duration::from_secs(1);

static NEXT_CONN_ID: AtomicU64 = AtomicU64::new(1);

type UdpSocketPool = Arc<Mutex<Vec<(SocketAddr, Arc<UdpSocket>)>>>;

/// One message from the network that passed the limits of its source.
pub(super) struct InboundMessage {
    pub(super) bytes: Vec<u8>,
    pub(super) source: SocketAddr,
    pub(super) class: SourceClass,
    pub(super) arrival: Arrival,
}

pub(super) enum Arrival {
    /// Index of the receiving socket.
    Udp { sock_idx: usize },
    Connection {
        conn_id: u64,
        transport: SipTransport,
        local_ip: IpAddr,
    },
}

/// Where the actor takes messages from the network. Strangers have a queue of
/// their own, so that a flood of them delays nobody else.
pub(super) struct InboundQueues {
    pub(super) known: mpsc::Receiver<InboundMessage>,
    pub(super) unknown: mpsc::Receiver<InboundMessage>,
}

#[derive(Clone)]
pub(super) struct InboundSenders {
    known: mpsc::Sender<InboundMessage>,
    unknown: mpsc::Sender<InboundMessage>,
}

pub(super) fn inbound_queues() -> (InboundSenders, InboundQueues) {
    let (known_tx, known) = mpsc::channel(INBOUND_QUEUE);
    let (unknown_tx, unknown) = mpsc::channel(INBOUND_QUEUE);
    let senders = InboundSenders {
        known: known_tx,
        unknown: unknown_tx,
    };
    (senders, InboundQueues { known, unknown })
}

impl InboundSenders {
    fn queue(&self, class: SourceClass) -> &mpsc::Sender<InboundMessage> {
        if class == SourceClass::Unknown {
            &self.unknown
        } else {
            &self.known
        }
    }
}

struct Outgoing {
    bytes: Vec<u8>,
    /// The client transaction to tell when this cannot be sent.
    tx_id: Option<u64>,
}

/// What makes a connection fit for a request.
#[derive(Clone, PartialEq, Eq, Hash)]
struct ConnKey {
    addr: SocketAddr,
    transport: SipTransport,
    /// The name that the peer's certificate proved. `None` without TLS, and when
    /// the peer connected to us.
    verified: Option<String>,
}

#[derive(Default)]
pub(super) struct Connections {
    writers: HashMap<u64, mpsc::Sender<Outgoing>>,
    by_peer: HashMap<ConnKey, u64>,
}

impl Connections {
    fn open(&mut self, key: ConnKey) -> (u64, mpsc::Receiver<Outgoing>) {
        let conn_id = NEXT_CONN_ID.fetch_add(1, Ordering::Relaxed);
        let (writer, queue) = mpsc::channel(WRITE_QUEUE);
        self.writers.insert(conn_id, writer);
        self.by_peer.insert(key, conn_id);
        (conn_id, queue)
    }

    fn close(&mut self, conn_id: u64, key: &ConnKey) {
        self.writers.remove(&conn_id);
        // A newer connection to the same peer keeps its own entry.
        if self.by_peer.get(key) == Some(&conn_id) {
            self.by_peer.remove(key);
        }
    }

    fn find(&self, hop: &Hop) -> Option<u64> {
        let key = |verified| ConnKey {
            addr: hop.addr,
            transport: hop.transport,
            verified,
        };
        if hop.transport != SipTransport::Tls {
            return self.by_peer.get(&key(None)).copied();
        }
        // A connection that the peer opened proves its address and no name. So it
        // only serves a request that asks for that address.
        let names_address = hop.domain.parse() == Ok(hop.addr.ip());
        self.by_peer
            .get(&key(Some(hop.domain.clone())))
            .or_else(|| self.by_peer.get(&key(None)).filter(|_| names_address))
            .copied()
    }

    /// Queue bytes on an open connection, in call order. Returns them if it is
    /// gone. One whose queue is full has a peer that stopped reading, so it ends.
    fn write(&mut self, conn_id: u64, outgoing: Outgoing) -> Result<(), Outgoing> {
        let Some(writer) = self.writers.get(&conn_id) else {
            return Err(outgoing);
        };
        writer.try_send(outgoing).map_err(|unsent| {
            self.writers.remove(&conn_id);
            unsent.into_inner()
        })
    }
}

/// Counts an accepted connection until it is dropped.
struct ConnectionPermit {
    admission: Arc<Mutex<Admission>>,
    source: IpAddr,
}

impl Drop for ConnectionPermit {
    fn drop(&mut self) {
        self.admission.lock().unwrap().close_connection(self.source);
    }
}

/// Shared handles to every SIP socket on this node.
#[derive(Clone)]
pub(super) struct SipNet {
    pub(super) cmd_tx: mpsc::UnboundedSender<SipCommand>,
    pub(super) inbound: InboundSenders,
    pub(super) admission: Arc<Mutex<Admission>>,
    pub(super) udp_pool: UdpSocketPool,
    pub(super) connections: Arc<Mutex<Connections>>,
    pub(super) advertise: Option<SipAdvertise>,
    pub(super) tcp_listen: SocketAddr,
    pub(super) tls_listen: Option<SocketAddr>,
    pub(super) tls_connector: tokio_rustls::TlsConnector,
}

/// Wait longer after each error in a row, so that a lasting one, such as running
/// out of file descriptors, does not spin.
struct Backoff(Duration);

impl Backoff {
    fn new() -> Self {
        Self(RETRY_INITIAL)
    }

    async fn wait(&mut self) {
        crate::asyncrt::sleep(self.0).await;
        self.0 = (self.0 * 2).min(RETRY_MAX);
    }
}

impl SipNet {
    pub(super) fn spawn_udp_recv_loop(&self, sock_idx: usize, udp: Arc<UdpSocket>) {
        let net = self.clone();
        crate::asyncrt::spawn(async move {
            let mut buf = vec![0u8; 65_536];
            let mut backoff = Backoff::new();
            loop {
                match udp.recv_from(&mut buf).await {
                    Ok((len, source)) => {
                        backoff = Backoff::new();
                        net.on_datagram(&buf[..len], source, sock_idx);
                    }
                    // An earlier datagram of ours met a closed port. It says nothing
                    // about this socket.
                    Err(err) if err.kind() == io::ErrorKind::ConnectionReset => {}
                    Err(err) => {
                        tracing::warn!(sock_idx, %err, "SIP UDP receive failed; retrying");
                        backoff.wait().await;
                    }
                }
                if net.cmd_tx.is_closed() {
                    break;
                }
            }
        })
        .detach();
    }

    fn on_datagram(&self, bytes: &[u8], source: SocketAddr, sock_idx: usize) {
        if !matches!(
            sip::datagram(bytes, MAX_MESSAGE_BYTES),
            sip::DatagramDecision::Accept
        ) {
            return;
        }
        let now_ms = crate::asyncrt::mono_ms();
        let MessageDecision::Accept(class) =
            self.admission.lock().unwrap().on_message(source.ip(), now_ms)
        else {
            return;
        };
        let queue = self.inbound.queue(class);
        let Ok(slot) = queue.try_reserve() else {
            self.admission.lock().unwrap().count(DropReason::QueueFull);
            return;
        };
        slot.send(InboundMessage {
            bytes: bytes.to_vec(),
            source,
            class,
            arrival: Arrival::Udp { sock_idx },
        });
    }

    /// Accept connections, over TLS when there is an `acceptor`.
    pub(super) fn spawn_accept_loop(
        &self,
        listener: TcpListener,
        acceptor: Option<tokio_rustls::TlsAcceptor>,
    ) {
        let net = self.clone();
        crate::asyncrt::spawn(async move {
            let mut backoff = Backoff::new();
            loop {
                match listener.accept().await {
                    Ok((stream, source)) => {
                        backoff = Backoff::new();
                        net.on_connection(stream, source, acceptor.clone());
                    }
                    Err(err) => {
                        tracing::warn!(%err, "SIP accept failed; retrying");
                        backoff.wait().await;
                    }
                }
                if net.cmd_tx.is_closed() {
                    break;
                }
            }
        })
        .detach();
    }

    fn on_connection(
        &self,
        stream: TcpStream,
        source: SocketAddr,
        acceptor: Option<tokio_rustls::TlsAcceptor>,
    ) {
        if self.admission.lock().unwrap().open_connection(source.ip()).is_err() {
            return;
        }
        let permit = ConnectionPermit {
            admission: self.admission.clone(),
            source: source.ip(),
        };
        let net = self.clone();
        crate::asyncrt::spawn(async move {
            let _permit = permit;
            let Ok(local) = stream.local_addr() else {
                return;
            };
            let _ = stream.set_nodelay(true);
            let (stream, transport): (Box<dyn PeerIo>, _) = match acceptor {
                None => (Box::new(stream), SipTransport::Tcp),
                Some(acceptor) => {
                    let handshake = acceptor.accept(stream);
                    match crate::asyncrt::timeout(HANDSHAKE_TIMEOUT, handshake).await {
                        Ok(Ok(stream)) => (Box::new(stream), SipTransport::Tls),
                        Ok(Err(err)) => {
                            tracing::debug!(%source, %err, "SIP TLS handshake failed");
                            return;
                        }
                        Err(_) => return,
                    }
                }
            };
            let key = ConnKey {
                addr: source,
                transport,
                verified: None,
            };
            let (conn_id, queue) = net.connections.lock().unwrap().open(key.clone());
            net.run_connection(conn_id, &key, stream, local.ip(), queue).await;
        })
        .detach();
    }

    /// Move messages both ways until either side is done.
    async fn run_connection(
        &self,
        conn_id: u64,
        key: &ConnKey,
        stream: Box<dyn PeerIo>,
        local_ip: IpAddr,
        mut queue: mpsc::Receiver<Outgoing>,
    ) {
        let (reader, mut writer) = tokio::io::split(stream);
        let error = crate::asyncrt::select! {
            () = self.read_messages(conn_id, key, local_ip, reader) => "connection closed",
            () = write_messages(&self.cmd_tx, &mut queue, &mut writer) => "connection lost",
        };
        self.connections.lock().unwrap().close(conn_id, key);
        // No sender is left, so this ends with what is queued already.
        while let Some(unsent) = queue.recv().await {
            report_failure(&self.cmd_tx, unsent.tx_id, error);
        }
        let _ = crate::asyncrt::timeout(WRITE_TIMEOUT, writer.shutdown()).await;
    }

    async fn read_messages(
        &self,
        conn_id: u64,
        key: &ConnKey,
        local_ip: IpAddr,
        mut reader: impl AsyncRead + Unpin,
    ) {
        let source = key.addr;
        let mut buffer = BytesMut::with_capacity(4096);
        let mut idle_ms = self.idle_timeout_ms(source.ip());
        let mut message_began_ms = None;
        loop {
            let deadline_ms = match message_began_ms {
                Some(began_ms) => began_ms + PARTIAL_MESSAGE_MS,
                None => crate::asyncrt::mono_ms().saturating_add(idle_ms),
            };
            match crate::asyncrt::timeout_at(deadline_ms, reader.read_buf(&mut buffer)).await {
                Ok(Ok(len)) if len > 0 => {}
                _ => return,
            }
            let mut pinged = false;
            loop {
                match sip::frame(&buffer, MAX_MESSAGE_BYTES) {
                    FrameDecision::NeedMore => break,
                    FrameDecision::KeepAlive { len } => {
                        let _ = buffer.split_to(len);
                        // RFC 5626 §4.4.1: a double CRLF asks for a single one, by
                        // which a phone knows that its connection still works.
                        pinged |= len == 4;
                    }
                    FrameDecision::Message { len } => {
                        let Some(class) = self.admit(source.ip()).await else {
                            return;
                        };
                        idle_ms = self.idle_timeout_ms(source.ip());
                        let message = InboundMessage {
                            bytes: buffer.split_to(len).to_vec(),
                            source,
                            class,
                            arrival: Arrival::Connection {
                                conn_id,
                                transport: key.transport,
                                local_ip,
                            },
                        };
                        // Waiting here stops reading, which slows the peer down.
                        if self.inbound.queue(class).send(message).await.is_err() {
                            return;
                        }
                    }
                    FrameDecision::Reject(_) => {
                        self.admission.lock().unwrap().count(DropReason::Malformed);
                        return;
                    }
                }
                message_began_ms = None;
            }
            if pinged {
                let pong = Outgoing {
                    bytes: b"\r\n".to_vec(),
                    tx_id: None,
                };
                let _ = self.connections.lock().unwrap().write(conn_id, pong);
            }
            if buffer.is_empty() {
                message_began_ms = None;
            } else {
                message_began_ms.get_or_insert_with(crate::asyncrt::mono_ms);
            }
        }
    }

    /// Wait until `source` may send another message. `None` when it never may.
    async fn admit(&self, source: IpAddr) -> Option<SourceClass> {
        loop {
            let now_ms = crate::asyncrt::mono_ms();
            let decision = self.admission.lock().unwrap().on_message(source, now_ms);
            match decision {
                MessageDecision::Accept(class) => return Some(class),
                MessageDecision::Denied => return None,
                MessageDecision::RateLimited { retry_after_ms } => {
                    crate::asyncrt::sleep(Duration::from_millis(retry_after_ms.max(10))).await;
                }
            }
        }
    }

    /// How long a silent connection stays open. A phone that logged in gets to
    /// keep its connection for the length of a call.
    fn idle_timeout_ms(&self, source: IpAddr) -> u64 {
        let now_ms = crate::asyncrt::mono_ms();
        match self.admission.lock().unwrap().class(source, now_ms) {
            SourceClass::Trusted => u64::MAX,
            SourceClass::Authenticated => 4 * 3_600_000,
            _ => 15 * 60_000,
        }
    }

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
        self.spawn_udp_recv_loop(sock_idx, tokio_udp.clone());
        Ok((local_addr, tokio_udp))
    }

    pub(super) fn udp_socket(&self, idx: usize) -> (SocketAddr, Arc<UdpSocket>) {
        let pool = self.udp_pool.lock().unwrap();
        pool.get(idx).cloned().unwrap_or_else(|| pool[0].clone())
    }

    /// The socket bound to `bound`. After a restart the machine may have another
    /// address, but a NAT only goes by the one that packets leave from.
    pub(super) fn udp_socket_at(&self, bound: SocketAddr) -> Option<(SocketAddr, Arc<UdpSocket>)> {
        let pool = self.udp_pool.lock().unwrap();
        let same_port = |addr: &SocketAddr| {
            addr.port() == bound.port() && addr.is_ipv6() == bound.is_ipv6()
        };
        pool.iter()
            .find(|(addr, _)| *addr == bound)
            .or_else(|| pool.iter().find(|(addr, _)| same_port(addr)))
            .cloned()
    }

    /// The path that a message took, for sending something back along it.
    pub(super) fn flow(&self, arrival: &Arrival) -> Flow {
        match *arrival {
            Arrival::Udp { sock_idx } => Flow::Datagram {
                local: self.udp_socket(sock_idx).0,
            },
            Arrival::Connection { conn_id, .. } => Flow::Connection(conn_id),
        }
    }

    /// The socket for a request to `hop` over UDP.
    fn udp_for(&self, hop: &Hop) -> Result<(SocketAddr, Arc<UdpSocket>)> {
        match hop.flow {
            Some(Flow::Datagram { local }) => self
                .udp_socket_at(local)
                .ok_or_else(|| flow_closed("the node no longer has that socket")),
            _ => self.outbound_udp(hop.addr.is_ipv6()),
        }
    }

    /// Keep the mapping of a phone's NAT alive.
    pub(super) fn send_keepalive(&self, (local, remote): (SocketAddr, SocketAddr)) {
        if let Some((_, udp)) = self.udp_socket_at(local) {
            let _ = send_datagram(udp, b"\r\n".to_vec(), remote);
        }
    }

    /// The port that peers connect to for `transport`, even if we connected to them.
    fn listen_port(&self, transport: SipTransport) -> u16 {
        match (transport, self.tls_listen) {
            (SipTransport::Tls, Some(tls)) => tls.port(),
            (SipTransport::Tls, None) => transport.default_port(),
            _ => self.tcp_listen.port(),
        }
    }

    /// The `host:port` of ours that a message reached.
    pub(super) fn local_address(&self, arrival: &Arrival, remote: IpAddr) -> String {
        match *arrival {
            Arrival::Udp { sock_idx } => {
                self.advertised(SipTransport::Udp, self.udp_socket(sock_idx).0, remote)
            }
            Arrival::Connection {
                transport,
                local_ip,
                ..
            } => {
                let local = SocketAddr::new(local_ip, self.listen_port(transport));
                self.advertised(transport, local, remote)
            }
        }
    }

    /// The `host:port` that a server at `hop` can reach us at, for a Via header.
    pub(super) fn sent_by(&self, hop: &Hop) -> Result<String> {
        let bound = match hop.transport {
            SipTransport::Udp => self.udp_for(hop)?.0,
            SipTransport::Tcp => self.tcp_listen,
            SipTransport::Tls => SocketAddr::new(
                self.tls_listen.unwrap_or(self.tcp_listen).ip(),
                self.listen_port(SipTransport::Tls),
            ),
        };
        Ok(self.advertised(hop.transport, bound, hop.addr.ip()))
    }

    /// The `host:port` that `remote` should use to reach the socket bound to `bound`.
    fn advertised(&self, transport: SipTransport, bound: SocketAddr, remote: IpAddr) -> String {
        if let Some(advertise) = &self.advertise {
            // An address of the other family is no use to this peer.
            if advertise.ip().is_none_or(|ip| ip.is_ipv6() == remote.is_ipv6()) {
                return match transport {
                    // The advertised port is that of plain SIP.
                    SipTransport::Tls => format!("{}:{}", advertise.host, bound.port()),
                    _ => advertise.host_port(bound.port()),
                };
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

    /// Send a response. `sock_idx` is the socket that received the request, so
    /// that a phone behind NAT accepts the reply.
    pub(super) fn send_response(&self, target: ResponseTarget, bytes: Vec<u8>, sock_idx: usize) {
        match target {
            ResponseTarget::Datagram(addr) => {
                if let Err(err) = send_datagram(self.udp_socket(sock_idx).1, bytes, addr) {
                    tracing::debug!(%addr, %err, "SIP response not sent");
                }
            }
            ResponseTarget::SameConnection(conn_id) => {
                let outgoing = Outgoing { bytes, tx_id: None };
                let _ = self.connections.lock().unwrap().write(conn_id, outgoing);
            }
        }
    }

    /// Write one request, over an open connection if there is one. A failure is
    /// reported for `tx_id`, now or later.
    pub(super) fn has_connection(&self, conn_id: u64) -> bool {
        self.connections.lock().unwrap().writers.contains_key(&conn_id)
    }

    pub(super) fn send_request(&self, hop: &Hop, bytes: Vec<u8>, tx_id: Option<u64>) {
        if hop.transport == SipTransport::Udp {
            let sent = self
                .udp_for(hop)
                .and_then(|(_, udp)| Ok(send_datagram(udp, bytes, hop.addr)?));
            if let Err(err) = sent {
                report_failure(&self.cmd_tx, tx_id, &format!("{err:#}"));
            }
            return;
        }
        let mut outgoing = Outgoing { bytes, tx_id };
        let mut connections = self.connections.lock().unwrap();
        if let Some(Flow::Connection(conn_id)) = hop.flow {
            // A new connection would end at the phone's NAT.
            if connections.write(conn_id, outgoing).is_err() {
                let error = flow_closed("the phone disconnected").to_string();
                report_failure(&self.cmd_tx, tx_id, &error);
            }
            return;
        }
        if let Some(conn_id) = connections.find(hop) {
            match connections.write(conn_id, outgoing) {
                Ok(()) => return,
                Err(unsent) => outgoing = unsent,
            }
        }
        let key = ConnKey {
            addr: hop.addr,
            transport: hop.transport,
            verified: (hop.transport == SipTransport::Tls).then(|| hop.domain.clone()),
        };
        // Later requests queue behind this one while the connection comes up.
        let (conn_id, queue) = connections.open(key.clone());
        let _ = connections.write(conn_id, outgoing);
        drop(connections);
        self.spawn_connect(conn_id, key, hop.domain.clone(), queue);
    }

    fn spawn_connect(
        &self,
        conn_id: u64,
        key: ConnKey,
        domain: String,
        mut queue: mpsc::Receiver<Outgoing>,
    ) {
        let net = self.clone();
        crate::asyncrt::spawn(async move {
            match net.connect(&key, domain).await {
                Ok((stream, local_ip)) => {
                    net.run_connection(conn_id, &key, stream, local_ip, queue).await;
                }
                Err(err) => {
                    net.connections.lock().unwrap().close(conn_id, &key);
                    let error = format!("{err:#}");
                    tracing::debug!(peer = %key.addr, error, "SIP connection failed");
                    while let Some(unsent) = queue.recv().await {
                        report_failure(&net.cmd_tx, unsent.tx_id, &error);
                    }
                }
            }
        })
        .detach();
    }

    async fn connect(&self, key: &ConnKey, domain: String) -> Result<(Box<dyn PeerIo>, IpAddr)> {
        let addr = key.addr;
        let stream = crate::asyncrt::timeout(CONNECT_TIMEOUT, TcpStream::connect(addr))
            .await
            .with_context(|| format!("connect to {addr}"))?
            .with_context(|| format!("connect to {addr}"))?;
        let _ = stream.set_nodelay(true);
        let local_ip = stream.local_addr()?.ip();
        if key.transport != SipTransport::Tls {
            return Ok((Box::new(stream), local_ip));
        }
        let context = || format!("TLS with {domain} at {addr}");
        let name = rustls::pki_types::ServerName::try_from(domain.clone()).with_context(context)?;
        let handshake = self.tls_connector.connect(name, stream);
        let stream = crate::asyncrt::timeout(HANDSHAKE_TIMEOUT, handshake)
            .await
            .with_context(context)?
            .with_context(context)?;
        Ok((Box::new(stream), local_ip))
    }
}

/// Returns when the connection fails. The message that met the failure is
/// reported; the caller reports the ones still queued.
async fn write_messages(
    cmd_tx: &mpsc::UnboundedSender<SipCommand>,
    queue: &mut mpsc::Receiver<Outgoing>,
    writer: &mut (impl AsyncWrite + Unpin),
) {
    while let Some(Outgoing { bytes, tx_id }) = queue.recv().await {
        let write = async {
            writer.write_all(&bytes).await?;
            writer.flush().await
        };
        let error = match crate::asyncrt::timeout(WRITE_TIMEOUT, write).await {
            Ok(Ok(())) => continue,
            Ok(Err(err)) => err.to_string(),
            Err(_) => "the peer does not read".to_string(),
        };
        report_failure(cmd_tx, tx_id, &error);
        return;
    }
}

fn report_failure(cmd_tx: &mpsc::UnboundedSender<SipCommand>, tx_id: Option<u64>, error: &str) {
    match tx_id {
        Some(tx_id) => {
            let error = error.to_string();
            let _ = cmd_tx.send(SipCommand::SendFailed { tx_id, error });
        }
        None => tracing::debug!(error, "SIP message not sent"),
    }
}

/// Send now if the socket has room, so that messages leave in the order they were
/// produced. Only a full socket buffer costs a task.
fn send_datagram(udp: Arc<UdpSocket>, bytes: Vec<u8>, addr: SocketAddr) -> io::Result<()> {
    match udp.try_send_to(&bytes, addr) {
        Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
            crate::asyncrt::spawn(async move {
                let _ = udp.send_to(&bytes, addr).await;
            })
            .detach();
            Ok(())
        }
        // The error of an earlier datagram to a closed port.
        Err(err) if err.kind() == io::ErrorKind::ConnectionRefused => {
            udp.try_send_to(&bytes, addr).map(|_| ())
        }
        sent => sent.map(|_| ()),
    }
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
