// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! SIP protocol predicates and sans-IO decision core.
//!
//! Handles:
//! - Stream framing and size gating for TCP (RFC 3261 §18.3, RFC 5626)
//! - Datagram sizing and keepalive for UDP (RFC 3261 §18.1.1)
//! - Inbound Via header fixups (RFC 3261 §18.2.1, RFC 3581)
//! - Response and request target resolution (RFC 3261 §18.2.2, RFC 3263)
//! - RFC 3261 / RFC 6026 Server Transaction state machine (INVITE & Non-INVITE)
//! - RFC 3261 Client Transaction state machine (INVITE & Non-INVITE)
//! - Branch and tag validation/formatting
//!
//! Zero dependencies, zero I/O, no async, no clocks (timestamps passed as `now_ms`).

use std::collections::BTreeMap;
use std::net::{IpAddr, SocketAddr};

/// Supported SIP transports.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum SipTransport {
    Udp,
    Tcp,
}

impl SipTransport {
    #[inline]
    pub fn is_reliable(self) -> bool {
        matches!(self, Self::Tcp)
    }

    #[inline]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Udp => "udp",
            Self::Tcp => "tcp",
        }
    }
}

/// Errors detected during message framing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FrameError {
    Oversize { max: usize, actual: usize },
    MalformedContentLength,
    ConflictingContentLength,
    MissingContentLength,
}

impl std::fmt::Display for FrameError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Oversize { max, actual } => {
                write!(f, "SIP message size {actual} exceeds limit {max}")
            }
            Self::MalformedContentLength => write!(f, "malformed Content-Length header"),
            Self::ConflictingContentLength => {
                write!(f, "conflicting Content-Length headers in message")
            }
            Self::MissingContentLength => {
                write!(f, "Content-Length header required on stream transport")
            }
        }
    }
}

/// Outcome of attempting to frame a SIP message on a byte stream.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FrameDecision {
    NeedMore,
    KeepAlive { len: usize },
    Message { len: usize },
    Reject(FrameError),
}

/// Outcome of evaluating an inbound UDP datagram.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DatagramDecision {
    Accept,
    KeepAlive,
    Reject(FrameError),
}

/// Evaluate an inbound datagram against configured limit and RFC 5626 keepalive rules.
#[inline]
pub fn datagram(buf: &[u8], max_bytes: usize) -> DatagramDecision {
    let len = buf.len();
    if len > max_bytes {
        return DatagramDecision::Reject(FrameError::Oversize {
            max: max_bytes,
            actual: len,
        });
    }
    // RFC 5626 §4.4.1: single or double CRLF keepalive
    if buf == b"\r\n" || buf == b"\r\n\r\n" {
        return DatagramDecision::KeepAlive;
    }
    DatagramDecision::Accept
}

/// Frame one SIP message from a stream buffer (RFC 3261 §18.3).
///
/// On a stream transport, headers are terminated by `\r\n\r\n` and followed by
/// exactly `Content-Length` body bytes.
pub fn frame(buf: &[u8], max_bytes: usize) -> FrameDecision {
    if buf.is_empty() {
        return FrameDecision::NeedMore;
    }

    // RFC 5626 §4.4.1: CRLF or CRLFCRLF keepalive ping
    if buf.starts_with(b"\r\n\r\n") {
        return FrameDecision::KeepAlive { len: 4 };
    }
    if buf.starts_with(b"\r\n") {
        return FrameDecision::KeepAlive { len: 2 };
    }

    // Locate header-body boundary \r\n\r\n
    let Some(header_end) = find_header_end(buf) else {
        if buf.len() > max_bytes {
            return FrameDecision::Reject(FrameError::Oversize {
                max: max_bytes,
                actual: buf.len(),
            });
        }
        return FrameDecision::NeedMore;
    };

    let header_bytes = &buf[..header_end];
    let content_length = match parse_content_length(header_bytes) {
        Ok(Some(cl)) => cl,
        Ok(None) => return FrameDecision::Reject(FrameError::MissingContentLength),
        Err(err) => return FrameDecision::Reject(err),
    };

    let total_len = header_end + 4 + content_length;
    if total_len > max_bytes {
        return FrameDecision::Reject(FrameError::Oversize {
            max: max_bytes,
            actual: total_len,
        });
    }

    if buf.len() < total_len {
        FrameDecision::NeedMore
    } else {
        FrameDecision::Message { len: total_len }
    }
}

fn find_header_end(buf: &[u8]) -> Option<usize> {
    if buf.len() < 4 {
        return None;
    }
    for i in 0..=buf.len() - 4 {
        if &buf[i..i + 4] == b"\r\n\r\n" {
            return Some(i);
        }
    }
    None
}

/// Extract and validate Content-Length (or compact `l:`) from headers.
fn parse_content_length(headers: &[u8]) -> Result<Option<usize>, FrameError> {
    let mut found: Option<usize> = None;
    let mut cursor = headers;

    while !cursor.is_empty() {
        let line_len = cursor
            .windows(2)
            .position(|w| w == b"\r\n")
            .unwrap_or(cursor.len());
        let line = &cursor[..line_len];
        cursor = if line_len + 2 <= cursor.len() {
            &cursor[line_len + 2..]
        } else {
            &[]
        };

        if let Some(colon) = line.iter().position(|&b| b == b':') {
            let name = &line[..colon];
            let name_trimmed = trim_ascii(name);
            let is_cl = name_trimmed.eq_ignore_ascii_case(b"content-length")
                || name_trimmed.eq_ignore_ascii_case(b"l");
            if is_cl {
                let value_raw = trim_ascii(&line[colon + 1..]);
                let value_str = std::str::from_utf8(value_raw)
                    .map_err(|_| FrameError::MalformedContentLength)?;
                let len: usize = value_str
                    .parse()
                    .map_err(|_| FrameError::MalformedContentLength)?;
                if let Some(existing) = found {
                    if existing != len {
                        return Err(FrameError::ConflictingContentLength);
                    }
                } else {
                    found = Some(len);
                }
            }
        }
    }

    Ok(found)
}

#[inline]
fn trim_ascii(bytes: &[u8]) -> &[u8] {
    let mut start = 0;
    while start < bytes.len() && (bytes[start] == b' ' || bytes[start] == b'\t') {
        start += 1;
    }
    let mut end = bytes.len();
    while end > start && (bytes[end - 1] == b' ' || bytes[end - 1] == b'\t') {
        end -= 1;
    }
    &bytes[start..end]
}

/// Inbound Via fixup values (RFC 3261 §18.2.1, RFC 3581).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ViaFixup {
    pub received: Option<IpAddr>,
    pub rport: Option<u16>,
}

/// Calculate required Via received and rport fixups.
pub fn via_fixup(
    sent_by_host: &str,
    has_rport_param: bool,
    source: SocketAddr,
) -> ViaFixup {
    let unbracketed = sent_by_host
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(sent_by_host);
    let matches_source = unbracketed
        .parse::<IpAddr>()
        .is_ok_and(|ip| ip == source.ip())
        || unbracketed.eq_ignore_ascii_case(&source.ip().to_string());
    let received = if !matches_source {
        Some(source.ip())
    } else {
        None
    };
    let rport = if has_rport_param {
        Some(source.port())
    } else {
        None
    };
    ViaFixup { received, rport }
}

/// Response routing destination (RFC 3261 §18.2.2).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ResponseTarget {
    SameConnection(u64),
    Datagram(SocketAddr),
}

/// Determine where to send a response for a received request.
pub fn response_target(
    transport: SipTransport,
    conn_id: Option<u64>,
    top_via_maddr: Option<&str>,
    top_via_received: Option<IpAddr>,
    top_via_rport: Option<u16>,
    top_via_sent_by_port: Option<u16>,
    source: SocketAddr,
) -> ResponseTarget {
    match transport {
        SipTransport::Tcp => {
            if let Some(id) = conn_id {
                ResponseTarget::SameConnection(id)
            } else {
                let ip = top_via_received.unwrap_or_else(|| source.ip());
                let port = top_via_rport.or(top_via_sent_by_port).unwrap_or(5060);
                ResponseTarget::Datagram(SocketAddr::new(ip, port))
            }
        }
        SipTransport::Udp => {
            if let Some(maddr_str) = top_via_maddr {
                if let Ok(ip) = maddr_str.parse::<IpAddr>() {
                    let port = top_via_sent_by_port.unwrap_or(5060);
                    return ResponseTarget::Datagram(SocketAddr::new(ip, port));
                }
            }
            let ip = top_via_received.unwrap_or_else(|| source.ip());
            let port = top_via_rport.or(top_via_sent_by_port).unwrap_or(source.port());
            ResponseTarget::Datagram(SocketAddr::new(ip, port))
        }
    }
}

/// Target resolution for outbound requests (RFC 3261 §18.1.1, RFC 3263 simplified).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RequestTarget {
    pub host: String,
    pub port: u16,
    pub transport: SipTransport,
}

/// Resolve destination address and transport for an outbound request.
pub fn request_target(
    explicit_dest: Option<&str>,
    top_route_uri: Option<&str>,
    request_uri: &str,
    forced_transport: Option<SipTransport>,
    message_len: usize,
) -> RequestTarget {
    let target_uri = explicit_dest
        .or(top_route_uri)
        .unwrap_or(request_uri);

    let (host, port, transport_param) = parse_sip_uri_target(target_uri);

    let transport = if let Some(t) = forced_transport {
        t
    } else if let Some(p) = transport_param {
        if p.eq_ignore_ascii_case("tcp") {
            SipTransport::Tcp
        } else {
            SipTransport::Udp
        }
    } else if message_len > 1300 {
        // RFC 3261 §18.1.1: switch to TCP if message is larger than MTU - 200
        SipTransport::Tcp
    } else {
        SipTransport::Udp
    };

    RequestTarget {
        host,
        port: port.unwrap_or(5060),
        transport,
    }
}

fn parse_sip_uri_target(uri: &str) -> (String, Option<u16>, Option<String>) {
    let mut trimmed = uri.trim();
    if let Some(start) = trimmed.find('<') {
        if let Some(end) = trimmed[start + 1..].find('>') {
            trimmed = &trimmed[start + 1..start + 1 + end];
        }
    }
    let without_scheme = trimmed
        .strip_prefix("sip:")
        .or_else(|| trimmed.strip_prefix("SIP:"))
        .or_else(|| trimmed.strip_prefix("sips:"))
        .or_else(|| trimmed.strip_prefix("SIPS:"))
        .unwrap_or(trimmed);

    let (user_host_port, params) = match without_scheme.split_once(';') {
        Some((uhp, p)) => (uhp, Some(p)),
        None => (without_scheme, None),
    };

    let host_port = match user_host_port.split_once('@') {
        Some((_, hp)) => hp,
        None => user_host_port,
    };

    let (host, port) = if host_port.starts_with('[') {
        if let Some(close) = host_port.find(']') {
            let h = &host_port[1..close];
            let rest = &host_port[close + 1..];
            let p = rest.strip_prefix(':').and_then(|p_str| p_str.parse::<u16>().ok());
            (h.to_string(), p)
        } else {
            (host_port.to_string(), None)
        }
    } else if let Some(colon) = host_port.rfind(':') {
        let (h, p_str) = host_port.split_at(colon);
        if h.contains(':') {
            // Unbracketed IPv6 address without port
            (host_port.to_string(), None)
        } else {
            let p = p_str[1..].parse::<u16>().ok();
            (h.to_string(), p)
        }
    } else {
        (host_port.to_string(), None)
    };

    let mut transport = None;
    if let Some(param_str) = params {
        for param in param_str.split(';') {
            if let Some((k, v)) = param.split_once('=') {
                if k.trim().eq_ignore_ascii_case("transport") {
                    transport = Some(v.trim().to_string());
                }
            }
        }
    }

    (host, port, transport)
}

/// The RFC 3261 branch identifier prefix (RFC 3261 §8.1.1.7).
pub const RFC3261_BRANCH_PREFIX: &str = "z9hG4bK";

#[inline]
pub fn is_rfc3261_branch(branch: &str) -> bool {
    branch.starts_with(RFC3261_BRANCH_PREFIX)
}

/// Format an RFC 3261 branch parameter using 16 bytes of entropy.
pub fn format_branch(entropy: [u8; 16]) -> String {
    let mut out = String::with_capacity(7 + 32);
    out.push_str(RFC3261_BRANCH_PREFIX);
    for b in entropy {
        use std::fmt::Write;
        let _ = write!(out, "{b:02x}");
    }
    out
}

/// Format an opaque tag string using 8 bytes of entropy.
pub fn format_tag(entropy: [u8; 8]) -> String {
    let mut out = String::with_capacity(16);
    for b in entropy {
        use std::fmt::Write;
        let _ = write!(out, "{b:02x}");
    }
    out
}

// ---------------------------------------------------------------------------
// Server Transactions (RFC 3261 §17.2, RFC 6026)
// ---------------------------------------------------------------------------

pub const DEFAULT_T1_MS: u64 = 500;
pub const DEFAULT_T2_MS: u64 = 4_000;
pub const DEFAULT_T4_MS: u64 = 5_000;
pub const DEFAULT_TIMER_H_MS: u64 = 64 * DEFAULT_T1_MS; // 32s
pub const DEFAULT_TIMER_J_MS: u64 = 64 * DEFAULT_T1_MS; // 32s
pub const DEFAULT_TIMER_L_MS: u64 = 64 * DEFAULT_T1_MS; // 32s (RFC 6026)
pub const DEFAULT_AUTO_100_TRYING_MS: u64 = 200;
pub const DEFAULT_MAX_SERVER_TRANSACTIONS: usize = 10_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ServerTxKind {
    Invite,
    NonInvite,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ServerTxState {
    // INVITE states
    Proceeding,
    Completed,
    Accepted, // RFC 6026
    // Non-INVITE states
    Trying,
    // Terminal
    Terminated,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ServerTxKey {
    pub branch: String,
    pub sent_by: String,
    pub method: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ServerTxRequestOutcome {
    New { tx_id: u64, kind: ServerTxKind },
    Replay(Vec<u8>),
    AckAbsorbed,
    AckToCore,
    CancelMatched { invite_tx_id: u64 },
    TableFull,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ServerTxResponseOutcome {
    Send { target: ResponseTarget, response: Vec<u8> },
    Drop,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ServerTxEffect {
    SendResponse {
        tx_id: u64,
        target: ResponseTarget,
        response: Vec<u8>,
    },
    SendAuto100Trying { tx_id: u64, target: ResponseTarget },
    SendTimeoutResponse { tx_id: u64, target: ResponseTarget },
    Terminated { tx_id: u64 },
}

struct ServerTx {
    id: u64,
    key: ServerTxKey,
    kind: ServerTxKind,
    state: ServerTxState,
    transport: SipTransport,
    target: ResponseTarget,
    last_response: Option<(u16, Vec<u8>)>,
    #[allow(dead_code)]
    created_at_ms: u64,
    timer_deadline_ms: u64,
    timer_g_interval_ms: u64,
    next_timer_g_ms: Option<u64>,
    auto_100_deadline_ms: Option<u64>,
}

pub struct ServerTransactions {
    next_id: u64,
    table: BTreeMap<ServerTxKey, ServerTx>,
    by_id: BTreeMap<u64, ServerTxKey>,
    max_entries: usize,
    timeout_ms: u64,
}

impl ServerTransactions {
    pub fn new(max_entries: usize, timeout_ms: u64) -> Self {
        Self {
            next_id: 1,
            table: BTreeMap::new(),
            by_id: BTreeMap::new(),
            max_entries: if max_entries == 0 {
                DEFAULT_MAX_SERVER_TRANSACTIONS
            } else {
                max_entries
            },
            timeout_ms: if timeout_ms == 0 {
                DEFAULT_TIMER_H_MS
            } else {
                timeout_ms
            },
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.table.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.table.is_empty()
    }

    /// Process an inbound request against existing server transactions.
    pub fn on_request(
        &mut self,
        branch: &str,
        sent_by: &str,
        method: &str,
        transport: SipTransport,
        target: ResponseTarget,
        now_ms: u64,
    ) -> ServerTxRequestOutcome {
        let is_invite = method.eq_ignore_ascii_case("INVITE");
        let is_ack = method.eq_ignore_ascii_case("ACK");
        let is_cancel = method.eq_ignore_ascii_case("CANCEL");

        // Special handling for ACK: RFC 3261 §17.2.1
        if is_ack {
            let invite_key = ServerTxKey {
                branch: branch.to_string(),
                sent_by: sent_by.to_string(),
                method: "INVITE".to_string(),
            };
            if let Some(tx) = self.table.get_mut(&invite_key) {
                match tx.state {
                    ServerTxState::Completed => {
                        // Absorbed ACK for non-2xx final response
                        tx.state = ServerTxState::Terminated;
                        tx.timer_deadline_ms = if transport.is_reliable() {
                            now_ms
                        } else {
                            now_ms + DEFAULT_T4_MS
                        };
                        return ServerTxRequestOutcome::AckAbsorbed;
                    }
                    ServerTxState::Accepted => {
                        // 2xx response ACK: RFC 6026 Accepted state absorbs retransmits
                        tx.next_timer_g_ms = None;
                        return ServerTxRequestOutcome::AckToCore;
                    }
                    _ => return ServerTxRequestOutcome::AckAbsorbed,
                }
            } else {
                // No transaction found: 2xx ACKs might be end-to-end
                return ServerTxRequestOutcome::AckToCore;
            }
        }

        // Special handling for CANCEL: RFC 3261 §9.2
        if is_cancel {
            let invite_key = ServerTxKey {
                branch: branch.to_string(),
                sent_by: sent_by.to_string(),
                method: "INVITE".to_string(),
            };
            if let Some(tx) = self.table.get(&invite_key) {
                return ServerTxRequestOutcome::CancelMatched {
                    invite_tx_id: tx.id,
                };
            }
        }

        let key = ServerTxKey {
            branch: branch.to_string(),
            sent_by: sent_by.to_string(),
            method: method.to_ascii_uppercase(),
        };

        if let Some(tx) = self.table.get_mut(&key) {
            // Retransmission of existing transaction request
            match tx.state {
                ServerTxState::Proceeding | ServerTxState::Completed | ServerTxState::Accepted => {
                    if let Some((_, resp_bytes)) = &tx.last_response {
                        return ServerTxRequestOutcome::Replay(resp_bytes.clone());
                    }
                    return ServerTxRequestOutcome::AckAbsorbed;
                }
                ServerTxState::Trying => return ServerTxRequestOutcome::AckAbsorbed,
                ServerTxState::Terminated => return ServerTxRequestOutcome::AckAbsorbed,
            }
        }

        if self.table.len() >= self.max_entries {
            return ServerTxRequestOutcome::TableFull;
        }

        let tx_id = self.next_id;
        self.next_id = self.next_id.wrapping_add(1).max(1);

        let kind = if is_invite {
            ServerTxKind::Invite
        } else {
            ServerTxKind::NonInvite
        };

        let (state, auto_100_deadline_ms) = if is_invite {
            (
                ServerTxState::Proceeding,
                Some(now_ms + DEFAULT_AUTO_100_TRYING_MS),
            )
        } else {
            (ServerTxState::Trying, None)
        };

        let tx = ServerTx {
            id: tx_id,
            key: key.clone(),
            kind,
            state,
            transport,
            target,
            last_response: None,
            created_at_ms: now_ms,
            timer_deadline_ms: now_ms + self.timeout_ms,
            timer_g_interval_ms: DEFAULT_T1_MS,
            next_timer_g_ms: None,
            auto_100_deadline_ms,
        };

        self.table.insert(key.clone(), tx);
        self.by_id.insert(tx_id, key);

        ServerTxRequestOutcome::New { tx_id, kind }
    }

    /// Process a response submitted by the application for a server transaction.
    pub fn on_response(
        &mut self,
        tx_id: u64,
        status_code: u16,
        response_bytes: Vec<u8>,
        now_ms: u64,
    ) -> ServerTxResponseOutcome {
        let Some(key) = self.by_id.get(&tx_id) else {
            return ServerTxResponseOutcome::Drop;
        };
        let Some(tx) = self.table.get_mut(key) else {
            return ServerTxResponseOutcome::Drop;
        };

        if matches!(
            tx.state,
            ServerTxState::Completed | ServerTxState::Accepted | ServerTxState::Terminated
        ) {
            return ServerTxResponseOutcome::Drop;
        }

        let target = tx.target.clone();
        tx.last_response = Some((status_code, response_bytes.clone()));

        match tx.kind {
            ServerTxKind::Invite => {
                if status_code < 200 {
                    // Provisional response
                    tx.state = ServerTxState::Proceeding;
                    tx.auto_100_deadline_ms = None;
                } else if (200..300).contains(&status_code) {
                    // RFC 6026 + RFC 3261 §13.3.1.4: Accepted absorbs INVITE retransmits
                    // for Timer L, while unreliable transports (UDP) keep Timer G
                    // retransmitting the 2xx response until ACK arrives.
                    tx.state = ServerTxState::Accepted;
                    tx.auto_100_deadline_ms = None;
                    if tx.transport.is_reliable() {
                        tx.next_timer_g_ms = None;
                    } else {
                        tx.timer_g_interval_ms = DEFAULT_T1_MS;
                        tx.next_timer_g_ms = Some(now_ms + DEFAULT_T1_MS);
                    }
                    tx.timer_deadline_ms = now_ms + DEFAULT_TIMER_L_MS;
                } else {
                    // 3xx - 6xx final response
                    tx.state = ServerTxState::Completed;
                    tx.auto_100_deadline_ms = None;
                    if tx.transport.is_reliable() {
                        tx.next_timer_g_ms = None;
                        tx.timer_deadline_ms = now_ms; // Terminate immediately on TCP
                    } else {
                        tx.timer_g_interval_ms = DEFAULT_T1_MS;
                        tx.next_timer_g_ms = Some(now_ms + DEFAULT_T1_MS);
                        tx.timer_deadline_ms = now_ms + DEFAULT_TIMER_H_MS;
                    }
                }
            }
            ServerTxKind::NonInvite => {
                if status_code < 200 {
                    tx.state = ServerTxState::Proceeding;
                } else {
                    tx.state = ServerTxState::Completed;
                    if tx.transport.is_reliable() {
                        tx.timer_deadline_ms = now_ms;
                    } else {
                        tx.timer_deadline_ms = now_ms + DEFAULT_TIMER_J_MS;
                    }
                }
            }
        }

        ServerTxResponseOutcome::Send {
            target,
            response: response_bytes,
        }
    }

    /// Stop Timer G retransmissions for an accepted 2xx INVITE transaction
    /// once its end-to-end ACK has arrived. Keeps `Accepted` state until Timer L
    /// expires so late retransmitted INVITEs still replay the cached response.
    pub fn stop_retransmit(&mut self, tx_id: u64) {
        let Some(key) = self.by_id.get(&tx_id) else {
            return;
        };
        if let Some(tx) = self.table.get_mut(key) {
            if tx.state == ServerTxState::Accepted {
                tx.next_timer_g_ms = None;
            }
        }
    }

    /// Advance time, running retransmissions, auto-100 Trying, and timeouts.
    pub fn on_tick(&mut self, now_ms: u64) -> Vec<ServerTxEffect> {
        let mut effects = Vec::new();
        let mut terminated_ids = Vec::new();

        for tx in self.table.values_mut() {
            // Auto 100 Trying for INVITE
            if let Some(deadline) = tx.auto_100_deadline_ms {
                if now_ms >= deadline {
                    tx.auto_100_deadline_ms = None;
                    effects.push(ServerTxEffect::SendAuto100Trying {
                        tx_id: tx.id,
                        target: tx.target.clone(),
                    });
                }
            }

            // Timer G retransmission for Completed (non-2xx) or Accepted (2xx pre-ACK)
            // INVITE on unreliable transports.
            if tx.kind == ServerTxKind::Invite
                && matches!(tx.state, ServerTxState::Completed | ServerTxState::Accepted)
                && !tx.transport.is_reliable()
                && now_ms < tx.timer_deadline_ms
            {
                if let Some(next_g) = tx.next_timer_g_ms {
                    if now_ms >= next_g {
                        if let Some((_, resp_bytes)) = &tx.last_response {
                            effects.push(ServerTxEffect::SendResponse {
                                tx_id: tx.id,
                                target: tx.target.clone(),
                                response: resp_bytes.clone(),
                            });
                            tx.timer_g_interval_ms =
                                (tx.timer_g_interval_ms * 2).min(DEFAULT_T2_MS);
                            tx.next_timer_g_ms = Some(now_ms + tx.timer_g_interval_ms);
                        }
                    }
                }
            }

            // Expiration / timeout
            if now_ms >= tx.timer_deadline_ms {
                if tx.state == ServerTxState::Trying || tx.state == ServerTxState::Proceeding {
                    // Timed out with no final response
                    effects.push(ServerTxEffect::SendTimeoutResponse {
                        tx_id: tx.id,
                        target: tx.target.clone(),
                    });
                }
                effects.push(ServerTxEffect::Terminated { tx_id: tx.id });
                terminated_ids.push((tx.id, tx.key.clone()));
            }
        }

        for (id, key) in terminated_ids {
            self.table.remove(&key);
            self.by_id.remove(&id);
        }

        effects
    }
}

// ---------------------------------------------------------------------------
// Client Transactions (RFC 3261 §17.1)
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClientTxKind {
    Invite,
    NonInvite,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClientTxState {
    Calling,
    Trying,
    Proceeding,
    Completed,
    Terminated,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ClientTxKey {
    pub branch: String,
    pub method: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClientTxResponseOutcome {
    Provisional { tx_id: u64, response: Vec<u8> },
    Final { tx_id: u64, response: Vec<u8> },
    Absorbed,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClientTxEffect {
    SendRequest {
        target: RequestTarget,
        request: Vec<u8>,
    },
    SendAck {
        target: RequestTarget,
        request: Vec<u8>,
        response: Vec<u8>,
    },
    Timeout {
        tx_id: u64,
    },
    Terminated {
        tx_id: u64,
    },
}

struct ClientTx {
    id: u64,
    key: ClientTxKey,
    kind: ClientTxKind,
    state: ClientTxState,
    target: RequestTarget,
    request_bytes: Vec<u8>,
    retransmit_interval_ms: u64,
    next_retransmit_ms: Option<u64>,
    deadline_ms: u64,
}

pub struct ClientTransactions {
    next_id: u64,
    table: BTreeMap<ClientTxKey, ClientTx>,
    by_id: BTreeMap<u64, ClientTxKey>,
    max_entries: usize,
}

impl ClientTransactions {
    pub fn new(max_entries: usize) -> Self {
        Self {
            next_id: 1,
            table: BTreeMap::new(),
            by_id: BTreeMap::new(),
            max_entries: if max_entries == 0 {
                DEFAULT_MAX_SERVER_TRANSACTIONS
            } else {
                max_entries
            },
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.table.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.table.is_empty()
    }

    /// Start a new client transaction for an outbound request.
    pub fn start(
        &mut self,
        branch: &str,
        method: &str,
        target: RequestTarget,
        request_bytes: Vec<u8>,
        now_ms: u64,
    ) -> Result<u64, &'static str> {
        if self.table.len() >= self.max_entries {
            return Err("client transaction table full");
        }

        let is_invite = method.eq_ignore_ascii_case("INVITE");
        let kind = if is_invite {
            ClientTxKind::Invite
        } else {
            ClientTxKind::NonInvite
        };

        let state = if is_invite {
            ClientTxState::Calling
        } else {
            ClientTxState::Trying
        };

        let (retransmit_interval_ms, next_retransmit_ms) = if target.transport.is_reliable() {
            (0, None)
        } else {
            (DEFAULT_T1_MS, Some(now_ms + DEFAULT_T1_MS))
        };

        let tx_id = self.next_id;
        self.next_id = self.next_id.wrapping_add(1).max(1);

        let key = ClientTxKey {
            branch: branch.to_string(),
            method: method.to_ascii_uppercase(),
        };

        let tx = ClientTx {
            id: tx_id,
            key: key.clone(),
            kind,
            state,
            target,
            request_bytes,
            retransmit_interval_ms,
            next_retransmit_ms,
            deadline_ms: now_ms + DEFAULT_TIMER_H_MS,
        };

        self.table.insert(key.clone(), tx);
        self.by_id.insert(tx_id, key);

        Ok(tx_id)
    }

    /// Process an inbound response to an outstanding client transaction.
    pub fn on_response(
        &mut self,
        branch: &str,
        method: &str,
        status_code: u16,
        response_bytes: Vec<u8>,
        now_ms: u64,
    ) -> (ClientTxResponseOutcome, Option<ClientTxEffect>) {
        let key = ClientTxKey {
            branch: branch.to_string(),
            method: method.to_ascii_uppercase(),
        };

        let Some(tx) = self.table.get_mut(&key) else {
            return (ClientTxResponseOutcome::Absorbed, None);
        };

        if tx.state == ClientTxState::Terminated {
            return (ClientTxResponseOutcome::Absorbed, None);
        }

        let tx_id = tx.id;
        let mut ack_effect = None;

        if (100..200).contains(&status_code) {
            // Provisional response
            tx.state = ClientTxState::Proceeding;
            tx.next_retransmit_ms = None; // Stop retransmitting request
            return (
                ClientTxResponseOutcome::Provisional {
                    tx_id,
                    response: response_bytes,
                },
                None,
            );
        }

        // Final response (>= 200)
        match tx.kind {
            ClientTxKind::Invite => {
                if (200..300).contains(&status_code) {
                    // 2xx response: RFC 3261 §17.1.1.2: transaction terminates immediately
                    tx.state = ClientTxState::Terminated;
                    tx.deadline_ms = now_ms;
                } else {
                    // 3xx - 6xx response: RFC 3261 §17.1.1.3: client transaction generates ACK!
                    tx.state = ClientTxState::Completed;
                    let target = tx.target.clone();
                    ack_effect = Some(ClientTxEffect::SendAck {
                        target,
                        request: tx.request_bytes.clone(),
                        response: response_bytes.clone(),
                    });

                    if tx.target.transport.is_reliable() {
                        tx.deadline_ms = now_ms;
                    } else {
                        tx.deadline_ms = now_ms + DEFAULT_TIMER_H_MS; // Timer D
                    }
                }
            }
            ClientTxKind::NonInvite => {
                tx.state = ClientTxState::Completed;
                if tx.target.transport.is_reliable() {
                    tx.deadline_ms = now_ms;
                } else {
                    tx.deadline_ms = now_ms + DEFAULT_T4_MS; // Timer K
                }
            }
        }

        (
            ClientTxResponseOutcome::Final {
                tx_id,
                response: response_bytes,
            },
            ack_effect,
        )
    }

    /// Advance time, running request retransmissions and timeout checks.
    pub fn on_tick(&mut self, now_ms: u64) -> Vec<ClientTxEffect> {
        let mut effects = Vec::new();
        let mut terminated_ids = Vec::new();

        for tx in self.table.values_mut() {
            // Retransmit request if scheduled
            if let Some(next) = tx.next_retransmit_ms {
                if now_ms >= next && (tx.state == ClientTxState::Calling || tx.state == ClientTxState::Trying) {
                    effects.push(ClientTxEffect::SendRequest {
                        target: tx.target.clone(),
                        request: tx.request_bytes.clone(),
                    });
                    let new_interval = (tx.retransmit_interval_ms * 2).min(DEFAULT_T2_MS);
                    tx.retransmit_interval_ms = new_interval;
                    tx.next_retransmit_ms = Some(now_ms + new_interval);
                }
            }

            // Expiration / timeout
            if now_ms >= tx.deadline_ms {
                if matches!(
                    tx.state,
                    ClientTxState::Calling | ClientTxState::Trying | ClientTxState::Proceeding
                ) {
                    effects.push(ClientTxEffect::Timeout { tx_id: tx.id });
                }
                effects.push(ClientTxEffect::Terminated { tx_id: tx.id });
                terminated_ids.push((tx.id, tx.key.clone()));
            }
        }

        for (id, key) in terminated_ids {
            self.table.remove(&key);
            self.by_id.remove(&id);
        }

        effects
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_framing_crlf_keepalives() {
        assert_eq!(
            frame(b"\r\n\r\n", 1024),
            FrameDecision::KeepAlive { len: 4 }
        );
        assert_eq!(
            frame(b"\r\nREST", 1024),
            FrameDecision::KeepAlive { len: 2 }
        );
    }

    #[test]
    fn test_framing_partial_and_oversize() {
        assert_eq!(frame(b"", 1024), FrameDecision::NeedMore);
        assert_eq!(
            frame(b"INVITE sip:alice@example.com SIP/2.0\r\n", 1024),
            FrameDecision::NeedMore
        );
        // Header without boundary exceeding max_bytes
        let big = vec![b'A'; 200];
        assert_eq!(
            frame(&big, 100),
            FrameDecision::Reject(FrameError::Oversize {
                max: 100,
                actual: 200
            })
        );
    }

    #[test]
    fn test_framing_content_length_parsing() {
        let req = b"INVITE sip:bob@example.com SIP/2.0\r\nContent-Length: 10\r\n\r\n0123456789";
        assert_eq!(
            frame(req, 1024),
            FrameDecision::Message { len: req.len() }
        );

        // Missing last 2 bytes
        let partial = &req[..req.len() - 2];
        assert_eq!(frame(partial, 1024), FrameDecision::NeedMore);

        // Compact header 'l:'
        let compact = b"OPTIONS sip:bob@example.com SIP/2.0\r\nl: 0\r\n\r\n";
        assert_eq!(
            frame(compact, 1024),
            FrameDecision::Message { len: compact.len() }
        );

        // Conflicting Content-Length
        let conflict = b"INVITE sip:bob@example.com SIP/2.0\r\nContent-Length: 5\r\nContent-Length: 6\r\n\r\n";
        assert_eq!(
            frame(conflict, 1024),
            FrameDecision::Reject(FrameError::ConflictingContentLength)
        );

        // Missing Content-Length on stream
        let missing = b"INVITE sip:bob@example.com SIP/2.0\r\nFrom: <sip:a@b>\r\n\r\n";
        assert_eq!(
            frame(missing, 1024),
            FrameDecision::Reject(FrameError::MissingContentLength)
        );
    }

    #[test]
    fn test_via_fixup() {
        let src: SocketAddr = "192.168.1.50:5060".parse().unwrap();

        // Host matches -> no received
        let fix = via_fixup("192.168.1.50", false, src);
        assert_eq!(fix.received, None);
        assert_eq!(fix.rport, None);

        // Host does not match -> received added
        let fix2 = via_fixup("client.internal", true, src);
        assert_eq!(fix2.received, Some("192.168.1.50".parse().unwrap()));
        assert_eq!(fix2.rport, Some(5060));
    }

    #[test]
    fn test_response_target() {
        let src: SocketAddr = "192.168.1.100:5060".parse().unwrap();

        // TCP uses connection id
        assert_eq!(
            response_target(SipTransport::Tcp, Some(42), None, None, None, None, src),
            ResponseTarget::SameConnection(42)
        );

        // UDP uses rport if present
        let rec: IpAddr = "10.0.0.1".parse().unwrap();
        assert_eq!(
            response_target(SipTransport::Udp, None, None, Some(rec), Some(5070), None, src),
            ResponseTarget::Datagram("10.0.0.1:5070".parse().unwrap())
        );

        // UDP fallback to source
        assert_eq!(
            response_target(SipTransport::Udp, None, None, None, None, None, src),
            ResponseTarget::Datagram(src)
        );
    }

    #[test]
    fn test_request_target_auto_tcp_switch() {
        // Small message uses UDP
        let target = request_target(None, None, "sip:bob@example.com", None, 500);
        assert_eq!(target.transport, SipTransport::Udp);
        assert_eq!(target.host, "example.com");
        assert_eq!(target.port, 5060);

        // Message > 1300 switches to TCP
        let big_target = request_target(None, None, "sip:bob@example.com:5080", None, 1400);
        assert_eq!(big_target.transport, SipTransport::Tcp);
        assert_eq!(big_target.port, 5080);
    }

    #[test]
    fn test_server_transaction_invite_lifecycle_and_retransmits() {
        let mut stx = ServerTransactions::new(100, 32000);
        let target = ResponseTarget::Datagram("192.168.1.1:5060".parse().unwrap());

        // 1. New INVITE
        let outcome = stx.on_request(
            "z9hG4bK-branch1",
            "192.168.1.1:5060",
            "INVITE",
            SipTransport::Udp,
            target.clone(),
            1000,
        );
        let tx_id = match outcome {
            ServerTxRequestOutcome::New { tx_id, kind } => {
                assert_eq!(kind, ServerTxKind::Invite);
                tx_id
            }
            _ => panic!("expected new transaction"),
        };

        // 2. Submit provisional 180 Ringing
        let resp_180 = b"SIP/2.0 180 Ringing\r\n\r\n".to_vec();
        let resp_outcome = stx.on_response(tx_id, 180, resp_180.clone(), 1100);
        assert_eq!(
            resp_outcome,
            ServerTxResponseOutcome::Send {
                target: target.clone(),
                response: resp_180.clone()
            }
        );

        // 3. Retransmitted INVITE returns last response
        let retx = stx.on_request(
            "z9hG4bK-branch1",
            "192.168.1.1:5060",
            "INVITE",
            SipTransport::Udp,
            target.clone(),
            1200,
        );
        assert_eq!(retx, ServerTxRequestOutcome::Replay(resp_180));

        // 4. Submit 200 OK
        let resp_200 = b"SIP/2.0 200 OK\r\n\r\n".to_vec();
        let _ = stx.on_response(tx_id, 200, resp_200, 1300);

        // 5. ACK for 2xx passes to core
        let ack = stx.on_request(
            "z9hG4bK-branch1",
            "192.168.1.1:5060",
            "ACK",
            SipTransport::Udp,
            target,
            1400,
        );
        assert_eq!(ack, ServerTxRequestOutcome::AckToCore);
    }

    #[test]
    fn test_server_transaction_non_2xx_ack_absorbed() {
        let mut stx = ServerTransactions::new(100, 32000);
        let target = ResponseTarget::Datagram("192.168.1.1:5060".parse().unwrap());

        let outcome = stx.on_request(
            "z9hG4bK-b2",
            "192.168.1.1",
            "INVITE",
            SipTransport::Udp,
            target.clone(),
            1000,
        );
        let tx_id = match outcome {
            ServerTxRequestOutcome::New { tx_id, .. } => tx_id,
            _ => panic!("expected new"),
        };

        // Send 486 Busy Here
        let resp_486 = b"SIP/2.0 486 Busy Here\r\n\r\n".to_vec();
        let _ = stx.on_response(tx_id, 486, resp_486, 1050);

        // ACK arrives -> absorbed by transaction layer
        let ack = stx.on_request(
            "z9hG4bK-b2",
            "192.168.1.1",
            "ACK",
            SipTransport::Udp,
            target,
            1100,
        );
        assert_eq!(ack, ServerTxRequestOutcome::AckAbsorbed);
    }

    #[test]
    fn test_client_transaction_lifecycle() {
        let mut ctx = ClientTransactions::new(100);
        let target = RequestTarget {
            host: "10.0.0.1".into(),
            port: 5060,
            transport: SipTransport::Udp,
        };

        let req = b"OPTIONS sip:10.0.0.1 SIP/2.0\r\n\r\n".to_vec();
        let tx_id = ctx.start("z9hG4bK-c1", "OPTIONS", target, req, 1000).unwrap();
        assert_eq!(tx_id, 1);

        // Response arrives
        let (outcome, _) = ctx.on_response(
            "z9hG4bK-c1",
            "OPTIONS",
            200,
            b"SIP/2.0 200 OK\r\n\r\n".to_vec(),
            1100,
        );
        match outcome {
            ClientTxResponseOutcome::Final { tx_id: id, response: bytes } => {
                assert_eq!(id, tx_id);
                assert!(bytes.starts_with(b"SIP/2.0 200"));
            }
            _ => panic!("expected final"),
        }
    }
}
