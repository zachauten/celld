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

use crate::sip_flow::Flow;
use std::collections::{BTreeMap, BTreeSet};
use std::net::{IpAddr, SocketAddr};

/// Supported SIP transports.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum SipTransport {
    Udp,
    Tcp,
    Tls,
}

impl SipTransport {
    #[inline]
    pub fn is_reliable(self) -> bool {
        matches!(self, Self::Tcp | Self::Tls)
    }

    /// The port of a URI that names none (RFC 3261 §19.1.2).
    pub fn default_port(self) -> u16 {
        match self {
            Self::Udp | Self::Tcp => 5060,
            Self::Tls => 5061,
        }
    }

    /// Parse a `transport` parameter or option.
    pub fn from_name(name: &str) -> Option<Self> {
        [Self::Udp, Self::Tcp, Self::Tls]
            .into_iter()
            .find(|transport| name.eq_ignore_ascii_case(transport.as_str()))
    }

    #[inline]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Udp => "udp",
            Self::Tcp => "tcp",
            Self::Tls => "tls",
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

    // A length near `usize::MAX` must not wrap around to a small one.
    let total_len = (header_end + 4).saturating_add(content_length);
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

/// Extract and validate Content-Length (or compact `l:`) from the bytes of the
/// headers. Every transport must use this, so that all agree where a message ends.
pub fn parse_content_length(headers: &[u8]) -> Result<Option<usize>, FrameError> {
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

        // A folded line goes on with the value of the header above it.
        if matches!(line.first(), Some(b' ' | b'\t')) {
            continue;
        }
        if let Some(colon) = line.iter().position(|&b| b == b':') {
            let name = &line[..colon];
            let name_trimmed = trim_ascii(name);
            let is_cl = name_trimmed.eq_ignore_ascii_case(b"content-length")
                || name_trimmed.eq_ignore_ascii_case(b"l");
            if is_cl {
                let value_raw = trim_ascii(&line[colon + 1..]);
                let value_str = std::str::from_utf8(value_raw)
                    .map_err(|_| FrameError::MalformedContentLength)?;
                // Unlike `parse`, the grammar has no sign.
                let len = Some(value_str)
                    .filter(|digits| digits.bytes().all(|digit| digit.is_ascii_digit()))
                    .and_then(|digits| digits.parse().ok())
                    .ok_or(FrameError::MalformedContentLength)?;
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
    // RFC 3581 §4: a client that asked for `rport` always gets `received` too.
    let received = if !matches_source || has_rport_param {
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
        SipTransport::Tcp | SipTransport::Tls => {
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

/// Where an outbound request should go, before any DNS lookup (RFC 3263).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RequestTarget {
    /// A domain or an IP address, without brackets.
    pub host: String,
    /// The port, if the URI names one.
    pub port: Option<u16>,
    /// The transport, if the URI or the application names one.
    pub transport: Option<SipTransport>,
    /// Too long for UDP, so TCP is better (RFC 3261 §18.1.1).
    pub large: bool,
}

/// One address to send a request to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Hop {
    pub addr: SocketAddr,
    pub transport: SipTransport,
    /// The host the application asked for. A TLS certificate must be valid for
    /// this name, and not for one that an SRV record substituted.
    pub domain: String,
    /// Only this path leads there, because the peer is behind NAT. Without it any
    /// socket or connection to `addr` does.
    pub flow: Option<Flow>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TargetError {
    InvalidUri(String),
    UnknownTransport(String),
    /// A `sips:` request must not leave without encryption.
    PlaintextSips(SipTransport),
}

impl std::fmt::Display for TargetError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidUri(uri) => write!(f, "cannot send to {uri:?}: not a SIP URI or HOST[:PORT]"),
            Self::UnknownTransport(name) => {
                write!(f, "SIP transport {name:?} is not supported: use udp, tcp or tls")
            }
            Self::PlaintextSips(transport) => write!(
                f,
                "a sips: request requires tls and cannot be sent over {}",
                transport.as_str()
            ),
        }
    }
}

/// Requests longer than this leave over TCP (RFC 3261 §18.1.1).
pub const MAX_UDP_REQUEST_BYTES: usize = 1300;

/// Decide the host, port and transport of an outbound request.
///
/// `explicit_dest` is the application's choice, as a URI or `HOST[:PORT]`. A
/// `sips:` request URI requires TLS whatever the destination says.
pub fn request_target(
    explicit_dest: Option<&str>,
    top_route_uri: Option<&str>,
    request_uri: &str,
    forced_transport: Option<SipTransport>,
    message_len: usize,
) -> Result<RequestTarget, TargetError> {
    let uri = explicit_dest.or(top_route_uri).unwrap_or(request_uri);
    let target = parse_sip_uri_target(uri)?;
    let secure = target.secure || header_uri(request_uri).is_some_and(|(secure, _)| secure);
    let transport = match (forced_transport, target.transport) {
        (Some(SipTransport::Tls), _) => Some(SipTransport::Tls),
        (Some(forced), _) if secure => return Err(TargetError::PlaintextSips(forced)),
        // `sips:` with `transport=tcp` means TLS over TCP (RFC 3261 §26.2.2).
        (None, Some(SipTransport::Udp)) if secure => {
            return Err(TargetError::PlaintextSips(SipTransport::Udp));
        }
        (None, _) if secure => Some(SipTransport::Tls),
        (forced, named) => forced.or(named),
    };
    Ok(RequestTarget {
        host: target.host,
        port: target.port,
        transport,
        large: message_len > MAX_UDP_REQUEST_BYTES,
    })
}

struct UriTarget {
    secure: bool,
    host: String,
    port: Option<u16>,
    transport: Option<SipTransport>,
}

/// Strip a name-addr down to its URI, and the scheme from that. The flag is
/// true for `sips:`. `None` when there is no SIP scheme.
fn header_uri(value: &str) -> Option<(bool, &str)> {
    let uri = strip_name_addr(value);
    let (scheme, rest) = uri.split_once(':')?;
    if scheme.eq_ignore_ascii_case("sips") {
        Some((true, rest))
    } else if scheme.eq_ignore_ascii_case("sip") {
        Some((false, rest))
    } else {
        None
    }
}

fn strip_name_addr(value: &str) -> &str {
    let value = value.trim();
    match value.split_once('<') {
        Some((_, tail)) => tail.split('>').next().unwrap_or(tail).trim(),
        None => value,
    }
}

fn parse_sip_uri_target(value: &str) -> Result<UriTarget, TargetError> {
    let invalid = || TargetError::InvalidUri(value.to_string());
    let (secure, uri) = header_uri(value).unwrap_or((false, strip_name_addr(value)));
    let uri = uri.split('?').next().unwrap_or(uri);
    // A user part may contain `;`, but never an unescaped `@`.
    let host_and_params = uri.rsplit_once('@').map_or(uri, |(_, tail)| tail);
    let (host_port, params) = host_and_params
        .split_once(';')
        .unwrap_or((host_and_params, ""));

    let (host, port) = if let Some(rest) = host_port.strip_prefix('[') {
        let (host, port) = rest.split_once(']').ok_or_else(invalid)?;
        host.parse::<std::net::Ipv6Addr>().map_err(|_| invalid())?;
        match port {
            "" => (host, None),
            _ => (host, Some(port.strip_prefix(':').ok_or_else(invalid)?)),
        }
    } else if host_port.parse::<std::net::Ipv6Addr>().is_ok() {
        (host_port, None)
    } else {
        match host_port.split_once(':') {
            Some((host, port)) => (host, Some(port)),
            None => (host_port, None),
        }
    };
    if host.is_empty() || host.contains(['/', ' ']) {
        return Err(invalid());
    }
    let port = match port {
        // `parse` alone would accept a leading `+`.
        Some(port) if port.bytes().all(|b| b.is_ascii_digit()) => {
            Some(port.parse().ok().filter(|p| *p != 0).ok_or_else(invalid)?)
        }
        Some(_) => return Err(invalid()),
        None => None,
    };
    let mut transport = None;
    for param in params.split(';') {
        let Some((name, value)) = param.split_once('=') else {
            continue;
        };
        if name.trim().eq_ignore_ascii_case("transport") {
            let value = value.trim();
            transport = Some(
                SipTransport::from_name(value)
                    .ok_or_else(|| TargetError::UnknownTransport(value.to_string()))?,
            );
        }
    }
    Ok(UriTarget {
        secure,
        host: host.to_string(),
        port,
        transport,
    })
}

/// Split a comma-joined header value into its entries (RFC 3261 §7.3.1).
///
/// Commas inside a quoted string or `<...>` belong to the entry.
pub fn split_header_list(value: &str) -> Vec<&str> {
    let mut entries = Vec::new();
    let (mut start, mut quoted, mut escaped, mut bracketed) = (0, false, false, false);
    for (at, byte) in value.bytes().enumerate() {
        if escaped {
            escaped = false;
        } else if quoted {
            match byte {
                b'\\' => escaped = true,
                b'"' => quoted = false,
                _ => {}
            }
        } else {
            match byte {
                b'"' => quoted = true,
                b'<' => bracketed = true,
                b'>' => bracketed = false,
                b',' if !bracketed => {
                    entries.push(&value[start..at]);
                    start = at + 1;
                }
                _ => {}
            }
        }
    }
    entries.push(&value[start..]);
    entries
        .into_iter()
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
        .collect()
}

/// Extensions this stack implements. A request that requires any other is refused.
const SUPPORTED_EXTENSIONS: &[&str] = &[];

/// The option tags in `Require` values that this stack lacks (RFC 3261 §8.2.2.3).
pub fn unsupported_extensions<'a>(require: impl IntoIterator<Item = &'a str>) -> Vec<&'a str> {
    require
        .into_iter()
        .flat_map(split_header_list)
        .filter(|tag| !SUPPORTED_EXTENSIONS.iter().any(|s| s.eq_ignore_ascii_case(tag)))
        .collect()
}

/// A request inside a dialog, routed through the dialog's route set.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RoutedRequest {
    pub request_uri: String,
    pub routes: Vec<String>,
    /// Where to send it. `None` means the request URI.
    pub next_hop: Option<String>,
}

/// Apply a route set to a request for `remote_target` (RFC 3261 §12.2.1.1).
///
/// The same rules are in `SipDialog.createRequest()` in `js/sip.js`.
pub fn route_request(route_set: &[String], remote_target: &str) -> RoutedRequest {
    let Some((first, rest)) = route_set.split_first() else {
        return RoutedRequest {
            request_uri: remote_target.to_string(),
            routes: Vec::new(),
            next_hop: None,
        };
    };
    let first_uri = match first.split_once('<') {
        Some((_, tail)) => tail.split('>').next().unwrap_or(tail),
        None => first.as_str(),
    };
    let is_loose = first_uri.split(';').skip(1).any(|param| {
        param
            .split('=')
            .next()
            .is_some_and(|name| name.trim().eq_ignore_ascii_case("lr"))
    });
    let (request_uri, routes) = if is_loose {
        (remote_target.to_string(), route_set.to_vec())
    } else {
        // A strict router expects itself in the request URI and the target last.
        let mut routes = rest.to_vec();
        routes.push(format!("<{remote_target}>"));
        (first_uri.to_string(), routes)
    };
    RoutedRequest {
        request_uri,
        routes,
        next_hop: Some(first.clone()),
    }
}

/// The RFC 3261 branch identifier prefix (RFC 3261 §8.1.1.7).
pub const RFC3261_BRANCH_PREFIX: &str = "z9hG4bK";

#[inline]
pub fn is_rfc3261_branch(branch: &str) -> bool {
    // The prefix alone tells no two requests apart.
    branch.len() > RFC3261_BRANCH_PREFIX.len() && branch.starts_with(RFC3261_BRANCH_PREFIX)
}

/// The branch that identifies a request's server transaction.
///
/// RFC 2543 clients send no branch, or one that is not unique, so their requests
/// are matched on other fields (RFC 3261 §17.2.3). The method and the To tag are
/// left out, because an ACK or CANCEL differs from its INVITE in both.
pub fn transaction_branch(
    branch: &str,
    request_uri: &str,
    call_id: &str,
    from_tag: &str,
    cseq: u32,
) -> String {
    if is_rfc3261_branch(branch) {
        return branch.to_string();
    }
    // A header value never contains a line break, so the parts cannot run together.
    format!("{branch}\n{request_uri}\n{call_id}\n{from_tag}\n{cseq}")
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

/// When each transaction next has something to do, so that a tick costs only as
/// much as the transactions that are due.
#[derive(Default)]
struct Wakeups(BTreeSet<(u64, u64)>);

impl Wakeups {
    /// Move `tx_id` from its last wake-up, kept in `scheduled`, to `at_ms`.
    fn set(&mut self, tx_id: u64, scheduled: &mut u64, at_ms: u64) {
        if *scheduled != at_ms {
            self.0.remove(&(*scheduled, tx_id));
            *scheduled = at_ms;
        }
        self.0.insert((at_ms, tx_id));
    }

    fn remove(&mut self, tx_id: u64, scheduled: u64) {
        self.0.remove(&(scheduled, tx_id));
    }

    /// Transactions that are due, in the order of their timers.
    fn due(&self, now_ms: u64) -> Vec<u64> {
        self.0
            .range(..=(now_ms, u64::MAX))
            .map(|(_, tx_id)| *tx_id)
            .collect()
    }
}

fn earliest(timers: impl IntoIterator<Item = Option<u64>>) -> u64 {
    timers.into_iter().flatten().min().unwrap_or(u64::MAX)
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
/// How long an INVITE may ring after its last 101-199 response (RFC 3261 Timer C).
pub const RING_EXTENSION_MS: u64 = 180_000;
/// How long an inbound INVITE may ring in total.
pub const DEFAULT_MAX_RING_MS: u64 = 600_000;
/// How often a ringing response is repeated, so that upstream proxies do not
/// give up on the call (RFC 3261 §13.3.1.1).
pub const RING_REFRESH_MS: u64 = 60_000;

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
    /// No final response in time. The executor submits a 408 through
    /// `on_response`, so it is retransmitted and its ACK absorbed as usual.
    TimedOut { tx_id: u64 },
    /// The 2xx to an INVITE was never acknowledged.
    AckTimeout { tx_id: u64 },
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
    created_at_ms: u64,
    timer_deadline_ms: u64,
    timer_g_interval_ms: u64,
    next_timer_g_ms: Option<u64>,
    auto_100_deadline_ms: Option<u64>,
    /// When to repeat the last ringing response.
    next_refresh_ms: Option<u64>,
    /// `TimedOut` was already reported.
    timed_out: bool,
    /// The ACK for a 2xx arrived.
    acked: bool,
    wake_at_ms: u64,
}

impl ServerTx {
    fn schedule(&mut self, wakeups: &mut Wakeups) {
        let at_ms = earliest([
            self.auto_100_deadline_ms,
            self.next_refresh_ms,
            self.next_timer_g_ms,
            Some(self.timer_deadline_ms),
        ]);
        wakeups.set(self.id, &mut self.wake_at_ms, at_ms);
    }
}

pub struct ServerTransactions {
    next_id: u64,
    table: BTreeMap<ServerTxKey, ServerTx>,
    by_id: BTreeMap<u64, ServerTxKey>,
    wakeups: Wakeups,
    max_entries: usize,
    timeout_ms: u64,
    max_ring_ms: u64,
}

impl ServerTransactions {
    pub fn new(max_entries: usize, timeout_ms: u64) -> Self {
        Self {
            next_id: 1,
            table: BTreeMap::new(),
            by_id: BTreeMap::new(),
            wakeups: Wakeups::default(),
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
            max_ring_ms: DEFAULT_MAX_RING_MS,
        }
    }

    /// Limit how long an INVITE may go without a final response.
    pub fn with_max_ring_ms(mut self, max_ring_ms: u64) -> Self {
        self.max_ring_ms = max_ring_ms;
        self
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.table.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.table.is_empty()
    }

    /// The INVITEs that have no final response.
    pub fn ringing(&self) -> Vec<u64> {
        self.table
            .values()
            .filter(|tx| tx.kind == ServerTxKind::Invite && tx.state == ServerTxState::Proceeding)
            .map(|tx| tx.id)
            .collect()
    }

    /// How many INVITEs got a final response whose ACK is still to come. A
    /// challenge does not count: it is sent once, and scanners never confirm it.
    pub fn unconfirmed(&self) -> usize {
        self.table
            .values()
            .filter(|tx| match tx.state {
                ServerTxState::Accepted => !tx.acked,
                ServerTxState::Completed => {
                    let status = tx.last_response.as_ref().map(|(status, _)| *status);
                    tx.kind == ServerTxKind::Invite && !matches!(status, Some(401 | 407))
                }
                _ => false,
            })
            .count()
    }

    /// Whether [`Self::on_request`] would open a transaction, so that a limit can
    /// be checked first. Repeats, ACKs and matched CANCELs take nothing new.
    pub fn is_new_request(&self, branch: &str, sent_by: &str, method: &str) -> bool {
        let is_known = |method: &str| {
            self.table.contains_key(&ServerTxKey {
                branch: branch.to_string(),
                sent_by: sent_by.to_string(),
                method: method.to_ascii_uppercase(),
            })
        };
        !method.eq_ignore_ascii_case("ACK")
            && !is_known(method)
            && !(method.eq_ignore_ascii_case("CANCEL") && is_known("INVITE"))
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
                        tx.next_timer_g_ms = None;
                        tx.timer_deadline_ms = if transport.is_reliable() {
                            now_ms
                        } else {
                            now_ms + DEFAULT_T4_MS
                        };
                        tx.schedule(&mut self.wakeups);
                        return ServerTxRequestOutcome::AckAbsorbed;
                    }
                    ServerTxState::Accepted => {
                        // 2xx response ACK: RFC 6026 Accepted state absorbs retransmits
                        tx.next_timer_g_ms = None;
                        tx.acked = true;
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

        let mut tx = ServerTx {
            id: tx_id,
            key: key.clone(),
            kind,
            state,
            transport,
            target,
            last_response: None,
            created_at_ms: now_ms,
            timer_deadline_ms: now_ms + self.timeout_ms.min(self.max_ring_ms),
            timer_g_interval_ms: DEFAULT_T1_MS,
            next_timer_g_ms: None,
            auto_100_deadline_ms,
            next_refresh_ms: None,
            timed_out: false,
            acked: false,
            wake_at_ms: 0,
        };
        tx.schedule(&mut self.wakeups);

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
        // A 100 sent after ringing started must not replace the ringing response.
        if status_code > 100 || tx.last_response.is_none() {
            tx.last_response = Some((status_code, response_bytes.clone()));
        }
        if status_code != 100 {
            tx.next_refresh_ms = None;
        }

        match tx.kind {
            ServerTxKind::Invite => {
                if status_code < 200 {
                    // Provisional response
                    tx.state = ServerTxState::Proceeding;
                    tx.auto_100_deadline_ms = None;
                    if status_code > 100 {
                        tx.timer_deadline_ms = (now_ms + RING_EXTENSION_MS)
                            .min(tx.created_at_ms + self.max_ring_ms);
                        tx.next_refresh_ms = Some(now_ms + RING_REFRESH_MS);
                    }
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
                    // A challenge goes out once per INVITE received. Its source may
                    // be invented, and would get every repeat.
                    if tx.transport.is_reliable() || matches!(status_code, 401 | 407) {
                        tx.next_timer_g_ms = None;
                    } else {
                        tx.timer_g_interval_ms = DEFAULT_T1_MS;
                        tx.next_timer_g_ms = Some(now_ms + DEFAULT_T1_MS);
                    }
                    // Timer H runs on every transport: the ACK is still to come.
                    tx.timer_deadline_ms = now_ms + DEFAULT_TIMER_H_MS;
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

        tx.schedule(&mut self.wakeups);
        ServerTxResponseOutcome::Send {
            target,
            response: response_bytes,
        }
    }

    /// The end-to-end ACK for a 2xx arrived. Stops its retransmission but keeps
    /// `Accepted` until Timer L, so a late INVITE still replays the response.
    pub fn on_ack(&mut self, tx_id: u64) {
        let Some(key) = self.by_id.get(&tx_id) else {
            return;
        };
        if let Some(tx) = self.table.get_mut(key) {
            if tx.state == ServerTxState::Accepted {
                tx.next_timer_g_ms = None;
                tx.acked = true;
            }
        }
    }

    /// Advance time, running retransmissions, auto-100 Trying, and timeouts.
    pub fn on_tick(&mut self, now_ms: u64) -> Vec<ServerTxEffect> {
        let mut effects = Vec::new();
        let mut terminated_ids = Vec::new();

        for tx_id in self.wakeups.due(now_ms) {
            let Some(tx) = self.by_id.get(&tx_id).and_then(|key| self.table.get_mut(key)) else {
                continue;
            };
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

            if let Some(refresh) = tx.next_refresh_ms {
                if now_ms >= refresh && now_ms < tx.timer_deadline_ms {
                    tx.next_refresh_ms = Some(now_ms + RING_REFRESH_MS);
                    if let Some((_, response)) = &tx.last_response {
                        effects.push(ServerTxEffect::SendResponse {
                            tx_id: tx.id,
                            target: tx.target.clone(),
                            response: response.clone(),
                        });
                    }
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
                let unanswered =
                    matches!(tx.state, ServerTxState::Trying | ServerTxState::Proceeding);
                if unanswered && !tx.timed_out {
                    // The executor answers with a 408. If it does not, the
                    // transaction still ends at the next deadline.
                    tx.timed_out = true;
                    tx.next_refresh_ms = None;
                    tx.timer_deadline_ms = now_ms + DEFAULT_TIMER_H_MS;
                    effects.push(ServerTxEffect::TimedOut { tx_id: tx.id });
                    tx.schedule(&mut self.wakeups);
                    continue;
                }
                if tx.state == ServerTxState::Accepted && !tx.acked {
                    effects.push(ServerTxEffect::AckTimeout { tx_id: tx.id });
                }
                effects.push(ServerTxEffect::Terminated { tx_id: tx.id });
                terminated_ids.push((tx.id, tx.key.clone()));
                self.wakeups.remove(tx.id, tx.wake_at_ms);
                continue;
            }
            tx.schedule(&mut self.wakeups);
        }

        for (id, key) in terminated_ids {
            self.table.remove(&key);
            self.by_id.remove(&id);
        }

        effects
    }
}

// ---------------------------------------------------------------------------
// Client Transactions (RFC 3261 §17.1, RFC 6026)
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
    /// An INVITE got a 2xx. The transaction stays to match repeats of it and
    /// answers from other forks (RFC 6026).
    Accepted,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ClientTxKey {
    pub branch: String,
    pub method: String,
}

/// An outbound request to run as a client transaction.
#[derive(Clone, Debug)]
pub struct ClientRequest {
    pub branch: String,
    pub method: String,
    pub call_id: String,
    pub cseq: u32,
    pub target: Hop,
    pub bytes: Vec<u8>,
    /// How long an INVITE may ring, counted from the start.
    pub ring_timeout_ms: Option<u64>,
    /// The request belongs to an existing call. Giving up a re-INVITE must not
    /// end that call.
    pub in_dialog: bool,
    /// Report [`ClientTxEffect::Unanswered`] when there is no response at all by
    /// then, because there is another server to try.
    pub failover_ms: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClientTxResponseOutcome {
    Provisional { tx_id: u64, response: Vec<u8> },
    Final { tx_id: u64, response: Vec<u8> },
    /// Nothing for the caller to see.
    Absorbed,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClientTxEffect {
    SendRequest {
        target: Hop,
        request: Vec<u8>,
    },
    SendAck {
        target: Hop,
        request: Vec<u8>,
        response: Vec<u8>,
    },
    /// Send a CANCEL for this INVITE, as a transaction of its own.
    SendCancel {
        target: Hop,
        invite: Vec<u8>,
    },
    /// A 2xx that nobody wants: ACK it and, if `bye`, hang up, so that the far
    /// end is not left in a call with no one.
    DiscardAnswer {
        tx_id: u64,
        target: Hop,
        invite: Vec<u8>,
        response: Vec<u8>,
        bye: bool,
    },
    Timeout {
        tx_id: u64,
    },
    /// The server has not reacted within `failover_ms`. The transaction goes on
    /// until the executor gives it up with [`ClientTransactions::abandon`].
    Unanswered {
        tx_id: u64,
    },
    Terminated {
        tx_id: u64,
    },
}

/// Whether the caller still wants an INVITE.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Cancel {
    No,
    /// Given up, but a CANCEL must wait for a provisional response (RFC 3261 §9.1).
    Wanted,
    Sent,
}

/// One 2xx to an INVITE. Each fork that answers has its own To tag.
struct Answer {
    to_tag: String,
    response: Vec<u8>,
    ack: Option<(Hop, Vec<u8>)>,
    discarded: bool,
}

/// Answers handled per INVITE. Later forks are ignored.
const MAX_ANSWERS: usize = 16;

struct ClientTx {
    id: u64,
    kind: ClientTxKind,
    state: ClientTxState,
    target: Hop,
    request_bytes: Vec<u8>,
    dialog: (String, u32),
    in_dialog: bool,
    started_ms: u64,
    ring_timeout_ms: Option<u64>,
    cancel: Cancel,
    answers: Vec<Answer>,
    retransmit_interval_ms: u64,
    next_retransmit_ms: Option<u64>,
    failover_at_ms: Option<u64>,
    deadline_ms: u64,
    wake_at_ms: u64,
}

impl ClientTx {
    fn is_ringing(&self) -> bool {
        matches!(self.state, ClientTxState::Calling | ClientTxState::Proceeding)
            && self.kind == ClientTxKind::Invite
            && self.cancel != Cancel::Wanted
    }

    fn schedule(&mut self, wakeups: &mut Wakeups) {
        let at_ms = earliest([
            self.next_retransmit_ms,
            self.failover_at_ms,
            Some(self.deadline_ms),
        ]);
        wakeups.set(self.id, &mut self.wake_at_ms, at_ms);
    }

    fn send_cancel(&mut self, now_ms: u64) -> ClientTxEffect {
        self.cancel = Cancel::Sent;
        // Time for the 487 to arrive.
        self.deadline_ms = now_ms + DEFAULT_TIMER_H_MS;
        ClientTxEffect::SendCancel {
            target: self.target.clone(),
            invite: self.request_bytes.clone(),
        }
    }

    fn discard(&self, response: Vec<u8>, bye: bool) -> ClientTxEffect {
        ClientTxEffect::DiscardAnswer {
            tx_id: self.id,
            target: self.target.clone(),
            invite: self.request_bytes.clone(),
            response,
            bye: bye && !self.in_dialog,
        }
    }

    fn on_provisional(
        &mut self,
        status_code: u16,
        response: Vec<u8>,
        now_ms: u64,
    ) -> (ClientTxResponseOutcome, Option<ClientTxEffect>) {
        let first = match self.state {
            ClientTxState::Calling | ClientTxState::Trying => true,
            ClientTxState::Proceeding => false,
            ClientTxState::Completed | ClientTxState::Accepted => {
                return (ClientTxResponseOutcome::Absorbed, None);
            }
        };
        self.state = ClientTxState::Proceeding;
        // An INVITE is no longer repeated. Other requests go on at a slower pace,
        // because only a repeat recovers a lost final response (RFC 3261 §17.1.2.2).
        if self.kind == ClientTxKind::NonInvite && self.next_retransmit_ms.is_some() {
            self.retransmit_interval_ms = DEFAULT_T2_MS;
            self.next_retransmit_ms = Some(now_ms + DEFAULT_T2_MS);
        } else {
            self.next_retransmit_ms = None;
        }
        match self.cancel {
            Cancel::Wanted => {
                return (ClientTxResponseOutcome::Absorbed, Some(self.send_cancel(now_ms)));
            }
            Cancel::Sent => return (ClientTxResponseOutcome::Absorbed, None),
            Cancel::No => {}
        }
        if self.kind == ClientTxKind::Invite {
            if let Some(ring_ms) = self.ring_timeout_ms {
                self.deadline_ms = self.started_ms + ring_ms;
            } else if first || status_code > 100 {
                self.deadline_ms = now_ms + RING_EXTENSION_MS;
            }
        }
        (
            ClientTxResponseOutcome::Provisional {
                tx_id: self.id,
                response,
            },
            None,
        )
    }

    fn on_answer(
        &mut self,
        to_tag: &str,
        response: Vec<u8>,
        now_ms: u64,
    ) -> (ClientTxResponseOutcome, Option<ClientTxEffect>) {
        if let Some(known) = self.answers.iter().find(|a| a.to_tag == to_tag) {
            let effect = if known.discarded {
                Some(self.discard(response, false))
            } else {
                known
                    .ack
                    .clone()
                    .map(|(target, request)| ClientTxEffect::SendRequest { target, request })
            };
            return (ClientTxResponseOutcome::Absorbed, effect);
        }
        let wanted = self.cancel == Cancel::No
            && matches!(self.state, ClientTxState::Calling | ClientTxState::Proceeding);
        if self.state != ClientTxState::Accepted {
            self.state = ClientTxState::Accepted;
            self.next_retransmit_ms = None;
            self.deadline_ms = now_ms + DEFAULT_TIMER_L_MS;
        }
        // Every answer costs an ACK and a BYE to an address the peer picks.
        if self.answers.len() >= MAX_ANSWERS {
            return (ClientTxResponseOutcome::Absorbed, None);
        }
        self.answers.push(Answer {
            to_tag: to_tag.to_string(),
            response: response.clone(),
            ack: None,
            discarded: !wanted,
        });
        if wanted {
            let tx_id = self.id;
            (ClientTxResponseOutcome::Final { tx_id, response }, None)
        } else {
            (
                ClientTxResponseOutcome::Absorbed,
                Some(self.discard(response, true)),
            )
        }
    }

    fn on_response(
        &mut self,
        status_code: u16,
        to_tag: &str,
        response_bytes: Vec<u8>,
        now_ms: u64,
    ) -> (ClientTxResponseOutcome, Option<ClientTxEffect>) {
        if status_code < 200 {
            return self.on_provisional(status_code, response_bytes, now_ms);
        }
        if self.kind == ClientTxKind::Invite && status_code < 300 {
            return self.on_answer(to_tag, response_bytes, now_ms);
        }
        if self.state == ClientTxState::Accepted {
            return (ClientTxResponseOutcome::Absorbed, None);
        }

        let first = self.state != ClientTxState::Completed;
        self.state = ClientTxState::Completed;
        self.next_retransmit_ms = None;
        let mut effect = None;
        let linger_ms = match self.kind {
            ClientTxKind::Invite => {
                // RFC 3261 §17.1.1.3: the transaction acknowledges a non-2xx itself.
                effect = Some(ClientTxEffect::SendAck {
                    target: self.target.clone(),
                    request: self.request_bytes.clone(),
                    response: response_bytes.clone(),
                });
                DEFAULT_TIMER_H_MS // Timer D
            }
            ClientTxKind::NonInvite => DEFAULT_T4_MS, // Timer K
        };
        if first {
            self.deadline_ms = if self.target.transport.is_reliable() {
                now_ms
            } else {
                now_ms + linger_ms
            };
        }
        let outcome = if first && self.cancel == Cancel::No {
            ClientTxResponseOutcome::Final {
                tx_id: self.id,
                response: response_bytes,
            }
        } else {
            ClientTxResponseOutcome::Absorbed
        };
        (outcome, effect)
    }
}

pub struct ClientTransactions {
    table: BTreeMap<ClientTxKey, ClientTx>,
    by_id: BTreeMap<u64, ClientTxKey>,
    wakeups: Wakeups,
    invite_by_dialog: BTreeMap<(String, u32), u64>,
    max_entries: usize,
}

impl ClientTransactions {
    pub fn new(max_entries: usize) -> Self {
        Self {
            table: BTreeMap::new(),
            by_id: BTreeMap::new(),
            wakeups: Wakeups::default(),
            invite_by_dialog: BTreeMap::new(),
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

    fn get_mut(&mut self, tx_id: u64) -> Option<&mut ClientTx> {
        self.table.get_mut(self.by_id.get(&tx_id)?)
    }

    /// Start a new client transaction for an outbound request. The caller picks
    /// `tx_id` and must not reuse it.
    pub fn start(
        &mut self,
        tx_id: u64,
        request: ClientRequest,
        now_ms: u64,
    ) -> Result<(), &'static str> {
        if self.table.len() >= self.max_entries {
            return Err("client transaction table full");
        }
        let key = ClientTxKey {
            branch: request.branch,
            method: request.method.to_ascii_uppercase(),
        };
        if self.table.contains_key(&key) {
            return Err("Via branch is already in use");
        }

        let (kind, state) = if key.method == "INVITE" {
            (ClientTxKind::Invite, ClientTxState::Calling)
        } else {
            (ClientTxKind::NonInvite, ClientTxState::Trying)
        };
        let (retransmit_interval_ms, next_retransmit_ms) =
            if request.target.transport.is_reliable() {
                (0, None)
            } else {
                (DEFAULT_T1_MS, Some(now_ms + DEFAULT_T1_MS))
            };
        let ring_timeout_ms = request.ring_timeout_ms;
        let dialog = (request.call_id, request.cseq);
        if kind == ClientTxKind::Invite {
            self.invite_by_dialog.insert(dialog.clone(), tx_id);
        }

        let mut tx = ClientTx {
            id: tx_id,
            kind,
            state,
            target: request.target,
            request_bytes: request.bytes,
            dialog,
            in_dialog: request.in_dialog,
            started_ms: now_ms,
            ring_timeout_ms,
            cancel: Cancel::No,
            answers: Vec::new(),
            retransmit_interval_ms,
            next_retransmit_ms,
            failover_at_ms: request.failover_ms.map(|after| now_ms + after),
            deadline_ms: now_ms
                + ring_timeout_ms.unwrap_or(u64::MAX).min(DEFAULT_TIMER_H_MS),
            wake_at_ms: 0,
        };
        tx.schedule(&mut self.wakeups);
        self.table.insert(key.clone(), tx);
        self.by_id.insert(tx_id, key);
        Ok(())
    }

    /// Stop wanting an INVITE. The CANCEL goes out now, or with the first
    /// provisional response if there has been none. Other methods cannot be
    /// cancelled (RFC 3261 §9.1).
    pub fn cancel(&mut self, tx_id: u64, now_ms: u64) -> Option<ClientTxEffect> {
        let tx = self.table.get_mut(self.by_id.get(&tx_id)?)?;
        if tx.kind != ClientTxKind::Invite {
            return None;
        }
        let effect = match tx.state {
            ClientTxState::Calling if tx.cancel == Cancel::No => {
                tx.cancel = Cancel::Wanted;
                // However short the ring limit was, a phone that reacts late must
                // still find the transaction and be told to stop.
                tx.deadline_ms = tx.deadline_ms.max(now_ms + DEFAULT_TIMER_H_MS);
                None
            }
            ClientTxState::Proceeding if tx.cancel == Cancel::No => Some(tx.send_cancel(now_ms)),
            ClientTxState::Accepted => {
                // The answer raced this call. Unless the caller took it up with an
                // ACK, nobody will.
                let answer = tx.answers.first_mut()?;
                if answer.discarded || answer.ack.is_some() {
                    return None;
                }
                answer.discarded = true;
                let response = answer.response.clone();
                Some(tx.discard(response, true))
            }
            _ => None,
        };
        tx.schedule(&mut self.wakeups);
        effect
    }

    /// Stop waiting for this server, because another one is tried or the
    /// connection failed. A late answer from it is hung up.
    pub fn abandon(&mut self, tx_id: u64, now_ms: u64) -> Option<ClientTxEffect> {
        let tx = self.table.get_mut(self.by_id.get(&tx_id)?)?;
        if tx.kind == ClientTxKind::Invite {
            return self.cancel(tx_id, now_ms);
        }
        if tx.state == ClientTxState::Trying || tx.state == ClientTxState::Proceeding {
            tx.state = ClientTxState::Completed;
            tx.next_retransmit_ms = None;
            tx.deadline_ms = now_ms;
            tx.schedule(&mut self.wakeups);
        }
        None
    }

    /// How many INVITEs still wait for a final response that somebody wants, or
    /// that a CANCEL asked for.
    pub fn ringing(&self) -> usize {
        self.table.values().filter(|tx| tx.is_ringing()).count()
    }

    /// How many other requests, such as a BYE, still wait for their response.
    pub fn unconfirmed(&self) -> usize {
        let waits = |tx: &&ClientTx| {
            tx.kind == ClientTxKind::NonInvite
                && matches!(tx.state, ClientTxState::Trying | ClientTxState::Proceeding)
        };
        self.table.values().filter(waits).count()
    }

    pub fn is_ringing(&self, tx_id: u64) -> bool {
        let tx = self.by_id.get(&tx_id).and_then(|key| self.table.get(key));
        tx.is_some_and(ClientTx::is_ringing)
    }

    /// Whether the server has sent nothing at all yet.
    pub fn is_unanswered(&self, tx_id: u64) -> bool {
        self.by_id
            .get(&tx_id)
            .and_then(|key| self.table.get(key))
            .is_some_and(|tx| matches!(tx.state, ClientTxState::Calling | ClientTxState::Trying))
    }

    /// The server that took the INVITE which an ACK with this Call-ID and CSeq is for.
    pub fn invite_target(&self, call_id: &str, cseq: u32) -> Option<&Hop> {
        let tx_id = self.invite_by_dialog.get(&(call_id.to_string(), cseq))?;
        self.table.get(self.by_id.get(tx_id)?).map(|tx| &tx.target)
    }

    /// Remember the application's ACK for a 2xx, to resend if the 2xx repeats.
    /// It has a branch of its own, so it is matched by dialog.
    pub fn on_app_ack(
        &mut self,
        call_id: &str,
        cseq: u32,
        to_tag: &str,
        target: Hop,
        bytes: Vec<u8>,
    ) {
        let dialog = (call_id.to_string(), cseq);
        let Some(&tx_id) = self.invite_by_dialog.get(&dialog) else {
            return;
        };
        let Some(tx) = self.get_mut(tx_id) else {
            return;
        };
        if let Some(answer) = tx.answers.iter_mut().find(|a| a.to_tag == to_tag) {
            answer.ack = Some((target, bytes));
        }
    }

    /// Process an inbound response to an outstanding client transaction.
    pub fn on_response(
        &mut self,
        branch: &str,
        method: &str,
        status_code: u16,
        to_tag: &str,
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
        let reaction = tx.on_response(status_code, to_tag, response_bytes, now_ms);
        tx.schedule(&mut self.wakeups);
        reaction
    }

    /// Advance time, running request retransmissions and timeout checks.
    pub fn on_tick(&mut self, now_ms: u64) -> Vec<ClientTxEffect> {
        let mut effects = Vec::new();
        let mut terminated = Vec::new();

        for tx_id in self.wakeups.due(now_ms) {
            let Some(tx) = self.by_id.get(&tx_id).and_then(|key| self.table.get_mut(key)) else {
                continue;
            };
            let waiting = matches!(
                tx.state,
                ClientTxState::Calling | ClientTxState::Trying | ClientTxState::Proceeding
            );
            // Retransmit request if scheduled
            if let Some(next) = tx.next_retransmit_ms {
                if waiting && now_ms >= next && now_ms < tx.deadline_ms {
                    effects.push(ClientTxEffect::SendRequest {
                        target: tx.target.clone(),
                        request: tx.request_bytes.clone(),
                    });
                    let interval = (tx.retransmit_interval_ms * 2).min(DEFAULT_T2_MS);
                    tx.retransmit_interval_ms = interval;
                    tx.next_retransmit_ms = Some(now_ms + interval);
                }
            }

            if tx.failover_at_ms.is_some_and(|at| now_ms >= at) {
                tx.failover_at_ms = None;
                let unanswered =
                    matches!(tx.state, ClientTxState::Calling | ClientTxState::Trying);
                if unanswered && tx.cancel == Cancel::No {
                    effects.push(ClientTxEffect::Unanswered { tx_id: tx.id });
                }
            }

            if now_ms < tx.deadline_ms {
                tx.schedule(&mut self.wakeups);
                continue;
            }
            if waiting && tx.cancel == Cancel::No {
                effects.push(ClientTxEffect::Timeout { tx_id: tx.id });
                if tx.kind == ClientTxKind::Invite {
                    // Keep the transaction, so an answer that is already on its
                    // way finds it and is hung up.
                    tx.next_retransmit_ms = None;
                    if tx.state == ClientTxState::Proceeding {
                        effects.push(tx.send_cancel(now_ms));
                    } else {
                        tx.cancel = Cancel::Wanted;
                        tx.deadline_ms = now_ms + DEFAULT_TIMER_H_MS;
                    }
                    tx.schedule(&mut self.wakeups);
                    continue;
                }
            }
            self.wakeups.remove(tx.id, tx.wake_at_ms);
            effects.push(ClientTxEffect::Terminated { tx_id: tx.id });
            terminated.push(tx.id);
        }

        for tx_id in terminated {
            let Some(tx) = self.by_id.remove(&tx_id).and_then(|key| self.table.remove(&key))
            else {
                continue;
            };
            // A later INVITE may have taken over the same dialog key.
            if self.invite_by_dialog.get(&tx.dialog) == Some(&tx_id) {
                self.invite_by_dialog.remove(&tx.dialog);
            }
        }

        effects
    }
}
