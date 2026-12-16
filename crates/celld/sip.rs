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
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::sync::{mpsc, oneshot, Mutex};
use rand::RngCore;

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
    let full_status = res.status_code.to_string();
    let code_prefix = res.status_code.code().to_string();
    let reason = full_status
        .strip_prefix(&code_prefix)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(&full_status)
        .to_string();
    SipResponseWire {
        status: res.status_code.code(),
        reason,
        headers,
        body: res.body.clone(),
    }
}

pub fn wire_to_response(wire: &SipResponseWire) -> Result<rsip::Response> {
    let default_sc: rsip::StatusCode = wire.status.into();
    let status_code = if !wire.reason.is_empty() {
        let code_prefix = wire.status.to_string();
        let clean_reason = wire
            .reason
            .strip_prefix(&code_prefix)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(wire.reason.trim());
        let default_full = default_sc.to_string();
        let default_reason = default_full
            .strip_prefix(&code_prefix)
            .map(str::trim)
            .unwrap_or(default_full.as_str());
        if clean_reason.eq_ignore_ascii_case(default_reason) {
            default_sc
        } else {
            rsip::StatusCode::Other(wire.status, clean_reason.to_string())
        }
    } else {
        default_sc
    };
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

enum ParsedSipMessage {
    Request(SipRequestWire),
    Response(SipResponseWire),
}

fn default_reason_phrase(status: u16) -> &'static str {
    match status {
        100 => "Trying",
        180 => "Ringing",
        181 => "Call Is Being Forwarded",
        182 => "Queued",
        183 => "Session Progress",
        200 => "OK",
        202 => "Accepted",
        300 => "Multiple Choices",
        301 => "Moved Permanently",
        302 => "Moved Temporarily",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        408 => "Request Timeout",
        415 => "Unsupported Media Type",
        480 => "Temporarily Unavailable",
        481 => "Call/Transaction Does Not Exist",
        486 => "Busy Here",
        487 => "Request Terminated",
        488 => "Not Acceptable Here",
        500 => "Server Internal Error",
        501 => "Not Implemented",
        502 => "Bad Gateway",
        503 => "Service Unavailable",
        504 => "Server Time-out",
        603 => "Decline",
        _ => "Status",
    }
}

fn parse_wire_headers<'a>(lines: impl Iterator<Item = &'a str>) -> Result<Vec<(String, String)>> {
    let mut headers: Vec<(String, String)> = Vec::new();
    for line in lines {
        if line.is_empty() {
            continue;
        }
        if line.starts_with(' ') || line.starts_with('\t') {
            if let Some((_, val)) = headers.last_mut() {
                if !val.is_empty() {
                    val.push(' ');
                }
                val.push_str(line.trim());
                continue;
            }
            anyhow::bail!("unexpected SIP header continuation line");
        }
        let (name, val) = line
            .split_once(':')
            .ok_or_else(|| anyhow!("malformed SIP header line: {line:?}"))?;
        let name = name.trim();
        anyhow::ensure!(!name.is_empty(), "empty SIP header name");
        headers.push((name.to_string(), val.trim().to_string()));
    }
    Ok(headers)
}

/// RFC 3261 + RFC 5118 wire parser supporting bracketed IPv6 SIP URIs and Via
/// headers (e.g. `sip:[fdaa:...]:5060`), avoiding `rsip`'s colon-splitting bug.
fn parse_wire_message(bytes: &[u8]) -> Result<ParsedSipMessage> {
    let hdr_end = bytes
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| anyhow!("SIP message missing CRLFCRLF header terminator"))?;
    let hdr_str = std::str::from_utf8(&bytes[..hdr_end])
        .context("SIP headers are not valid UTF-8")?;
    let mut lines = hdr_str.split("\r\n");
    let start_line = lines
        .next()
        .map(str::trim_end)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| anyhow!("empty SIP start line"))?;
    let headers = parse_wire_headers(lines)?;

    let raw_body = &bytes[hdr_end + 4..];
    let cl = headers.iter().find_map(|(name, val)| {
        let trimmed = name.trim();
        if trimmed.eq_ignore_ascii_case("content-length") || trimmed.eq_ignore_ascii_case("l") {
            val.trim().parse::<usize>().ok()
        } else {
            None
        }
    });
    let body = match cl {
        Some(len) if raw_body.len() >= len => raw_body[..len].to_vec(),
        _ => raw_body.to_vec(),
    };

    if start_line
        .get(..8)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("sip/2.0 "))
    {
        let rest = start_line[8..].trim_start();
        let (code_str, reason) = match rest.split_once(char::is_whitespace) {
            Some((c, r)) => (c, r.trim().to_string()),
            None => (rest, String::new()),
        };
        let status: u16 = code_str.parse().context("invalid SIP status code")?;
        anyhow::ensure!(
            (100..=699).contains(&status),
            "SIP status code out of range: {status}"
        );
        return Ok(ParsedSipMessage::Response(SipResponseWire {
            status,
            reason,
            headers,
            body,
        }));
    }

    let mut parts = start_line.split_whitespace();
    let method = parts
        .next()
        .ok_or_else(|| anyhow!("missing SIP request method"))?;
    let uri = parts
        .next()
        .ok_or_else(|| anyhow!("missing SIP request URI"))?;
    let version = parts
        .next()
        .ok_or_else(|| anyhow!("missing SIP request version"))?;
    anyhow::ensure!(
        parts.next().is_none() && version.eq_ignore_ascii_case("SIP/2.0"),
        "invalid SIP request start line: {start_line:?}"
    );
    Ok(ParsedSipMessage::Request(SipRequestWire {
        method: method.to_ascii_uppercase(),
        uri: uri.to_string(),
        version: "SIP/2.0".to_string(),
        headers,
        body,
        tx_id: 0,
    }))
}

fn contains_crlf(s: &str) -> bool {
    s.bytes().any(|b| b == b'\r' || b == b'\n')
}

fn serialize_wire_request(wire: &SipRequestWire) -> Result<Vec<u8>> {
    let method = wire.method.trim();
    let uri = wire.uri.trim();
    anyhow::ensure!(
        !method.is_empty() && !contains_crlf(method) && !method.contains(char::is_whitespace),
        "invalid SIP method {:?}",
        wire.method
    );
    anyhow::ensure!(
        !uri.is_empty() && !contains_crlf(uri) && !uri.contains(char::is_whitespace),
        "invalid SIP URI {:?}",
        wire.uri
    );

    let mut out = Vec::with_capacity(estimate_wire_request_len(wire));
    use std::io::Write as _;
    let _ = write!(out, "{method} {uri} SIP/2.0\r\n");
    let mut has_cl = false;
    for (name, val) in &wire.headers {
        let name_clean = name.trim();
        if name_clean.is_empty() || contains_crlf(name_clean) || contains_crlf(val) {
            anyhow::bail!("invalid SIP header {name:?}");
        }
        if name_clean.eq_ignore_ascii_case("content-length") || name_clean.eq_ignore_ascii_case("l")
        {
            has_cl = true;
        }
        let _ = write!(out, "{name_clean}: {val}\r\n");
    }
    if !has_cl {
        let _ = write!(out, "Content-Length: {}\r\n", wire.body.len());
    }
    out.extend_from_slice(b"\r\n");
    out.extend_from_slice(&wire.body);
    Ok(out)
}

fn serialize_wire_response(wire: &SipResponseWire) -> Result<Vec<u8>> {
    anyhow::ensure!(
        (100..=699).contains(&wire.status),
        "invalid SIP status code {}",
        wire.status
    );
    let code_prefix = wire.status.to_string();
    let reason = if wire.reason.trim().is_empty() {
        default_reason_phrase(wire.status)
    } else {
        wire.reason
            .strip_prefix(&code_prefix)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(wire.reason.trim())
    };
    anyhow::ensure!(!contains_crlf(reason), "invalid SIP reason phrase");

    let mut out = Vec::with_capacity(256 + wire.body.len());
    use std::io::Write as _;
    let _ = write!(out, "SIP/2.0 {} {reason}\r\n", wire.status);
    let mut has_cl = false;
    for (name, val) in &wire.headers {
        let name_clean = name.trim();
        if name_clean.is_empty() || contains_crlf(name_clean) || contains_crlf(val) {
            anyhow::bail!("invalid SIP response header {name:?}");
        }
        let val_clean = if let Some(stripped) = val.strip_prefix(&format!("{name_clean}:")) {
            stripped.trim()
        } else {
            val.as_str()
        };
        if name_clean.eq_ignore_ascii_case("content-length") || name_clean.eq_ignore_ascii_case("l")
        {
            has_cl = true;
        }
        let _ = write!(out, "{name_clean}: {val_clean}\r\n");
    }
    if !has_cl {
        let _ = write!(out, "Content-Length: {}\r\n", wire.body.len());
    }
    out.extend_from_slice(b"\r\n");
    out.extend_from_slice(&wire.body);
    Ok(out)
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

type TcpWriterMap = Arc<Mutex<HashMap<u64, mpsc::UnboundedSender<Vec<u8>>>>>;
type UdpSocketPool = Arc<std::sync::Mutex<Vec<(SocketAddr, Arc<UdpSocket>)>>>;

fn spawn_udp_recv_loop(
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

fn select_or_bind_outbound_udp(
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

fn pool_udp_socket(pool: &UdpSocketPool, idx: usize) -> (SocketAddr, Arc<UdpSocket>) {
    let guard = pool.lock().unwrap();
    guard
        .get(idx)
        .cloned()
        .unwrap_or_else(|| guard[0].clone())
}

fn resolve_tx_udp_socket(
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

fn spawn_send_response_target(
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

fn spawn_tcp_connection(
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

/// Metadata extracted from an incoming SIP request for multi-app routing.
#[derive(Clone, Debug)]
pub struct SipRouteQuery {
    pub method: String,
    pub uri: String,
    pub call_id: Option<String>,
    pub to_header: Option<String>,
    pub route_header: Option<String>,
}

/// Resolved SIP target runtime for a request.
pub struct ResolvedSipRuntime {
    pub app_id: String,
    pub multi_app: bool,
    pub runtime: crate::runtime::StatelessRuntime,
}

/// Asynchronous resolver mapping a SIP request to the target app's stateless runtime.
pub type SipRuntimeResolver = Arc<
    dyn Fn(
            SipRouteQuery,
        )
            -> std::pin::Pin<Box<dyn std::future::Future<Output = Option<ResolvedSipRuntime>> + Send>>
        + Send
        + Sync,
>;

/// Shared multi-app SIP route table and dialog-affinity tracker backed by
/// `celld_logic::sip::SipDialogRouter`.
pub struct MultiAppSipRouter {
    inner: std::sync::Mutex<celld_logic::sip::SipDialogRouter>,
}

impl Default for MultiAppSipRouter {
    fn default() -> Self {
        Self::new()
    }
}

impl MultiAppSipRouter {
    pub fn new() -> Self {
        Self {
            inner: std::sync::Mutex::new(celld_logic::sip::SipDialogRouter::new(
                celld_logic::sip::SipRouteTable::default(),
                16_384,
                3_600_000,
            )),
        }
    }

    pub fn update_from_manifest(&self, manifest: &crate::protocol::AppsManifest) {
        let rules = manifest
            .sip_routes
            .iter()
            .map(|r| celld_logic::sip::SipRouteRule {
                domain: r.domain.clone(),
                user_prefix: r.user_prefix.clone(),
                app: r.app.clone(),
            })
            .collect();
        let table = celld_logic::sip::SipRouteTable {
            rules,
            default_app: manifest.default_sip_app.clone(),
        };
        self.inner.lock().unwrap().set_table(table);
    }

    pub fn resolve(&self, query: &SipRouteQuery) -> Option<String> {
        let now_ms = crate::asyncrt::mono_ms();
        self.inner.lock().unwrap().resolve_request(
            &query.method,
            &query.uri,
            query.call_id.as_deref(),
            query.to_header.as_deref(),
            query.route_header.as_deref(),
            now_ms,
        )
    }

    pub fn on_bye_ok(&self, call_id: &str) {
        self.inner.lock().unwrap().on_dialog_terminated(call_id);
    }
}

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
    let resolver: SipRuntimeResolver = Arc::new(move |_query| {
        let resolved = runtime_provider().map(|runtime| ResolvedSipRuntime {
            app_id: String::new(),
            multi_app: false,
            runtime,
        });
        Box::pin(async move { resolved })
    });
    start_sip_server_routed(udps, tcp, tcp_listen, resolver, None).await
}

pub async fn start_sip_server_routed(
    udps: Vec<Arc<UdpSocket>>,
    tcp: TcpListener,
    tcp_listen: SocketAddr,
    runtime_resolver: SipRuntimeResolver,
    dialog_router: Option<Arc<MultiAppSipRouter>>,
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
                                &runtime_resolver,
                                dialog_router.as_ref(),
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
                            &runtime_resolver,
                            dialog_router.as_ref(),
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

fn send_outbound_bytes(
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
    runtime_resolver: &SipRuntimeResolver,
    dialog_router: Option<&Arc<MultiAppSipRouter>>,
) {
    let extract_header = |headers: &[(String, String)], names: &[&str]| -> Option<String> {
        headers.iter().find_map(|(k, v)| {
            names
                .iter()
                .any(|n| k.eq_ignore_ascii_case(n))
                .then(|| v.clone())
        })
    };
    let make_query = |req: &SipRequestWire| SipRouteQuery {
        method: req.method.clone(),
        uri: req.uri.clone(),
        call_id: extract_header(&req.headers, &["Call-ID", "i"]),
        to_header: extract_header(&req.headers, &["To", "t"]),
        route_header: extract_header(&req.headers, &["Route"]),
    };
    match outcome {
        ServerTxRequestOutcome::New { tx_id, kind } => {
            server_reqs.insert(tx_id, req.clone());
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
            let query = make_query(req);
            let resolver = runtime_resolver.clone();
            let dialog_router = dialog_router.cloned();

            let cmd_tx_reply = cmd_tx.clone();
            crate::asyncrt::spawn(async move {
                let Some(resolved) = resolver(query.clone()).await else {
                    let resp_404 = build_wire_synthetic_response_wire(
                        &req_fallback,
                        404,
                        "Not Found",
                        true,
                        &[],
                    );
                    let (reply_tx, _reply_rx) = oneshot::channel();
                    let _ = cmd_tx_reply.send(SipCommand::Respond {
                        tx_id,
                        response: resp_404,
                        reply: reply_tx,
                    });
                    return;
                };
                match resolved.runtime.sip(None, req_wire, peer_wire).await {
                    Ok(Some(mut resp_wire)) => {
                        if resolved.multi_app
                            && !resolved.app_id.is_empty()
                            && req_fallback.method.eq_ignore_ascii_case("INVITE")
                            && (200..300).contains(&resp_wire.status)
                        {
                            for (name, value) in &mut resp_wire.headers {
                                if name.eq_ignore_ascii_case("Contact")
                                    || name.eq_ignore_ascii_case("m")
                                {
                                    *value = celld_logic::sip::tag_contact_header_with_app(
                                        value,
                                        &resolved.app_id,
                                    );
                                }
                            }
                        }
                        if req_fallback.method.eq_ignore_ascii_case("BYE")
                            && (200..300).contains(&resp_wire.status)
                        {
                            if let (Some(router), Some(call_id)) =
                                (dialog_router.as_ref(), query.call_id.as_deref())
                            {
                                router.on_bye_ok(call_id);
                            }
                        }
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
            let mut req_wire = req.clone();
            req_wire.tx_id = 0;
            let peer_wire = SipPeerWire {
                transport: transport.as_str().to_string(),
                remote_address: source.to_string(),
                local_address: listen_addr.to_string(),
            };
            let query = make_query(req);
            let resolver = runtime_resolver.clone();
            crate::asyncrt::spawn(async move {
                if let Some(resolved) = resolver(query).await {
                    let _ = resolved.runtime.sip(None, req_wire, peer_wire).await;
                }
            })
            .detach();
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

// ---------------------------------------------------------------------------
// Header & RFC 3261 message synthesis helpers
// ---------------------------------------------------------------------------

#[cfg(test)]
fn build_synthetic_response(
    req: &rsip::Request,
    status: u16,
    add_to_tag: bool,
    extra_headers: &[(&str, &str)],
) -> Vec<u8> {
    build_wire_synthetic_response(&request_to_wire(req, 0), status, add_to_tag, extra_headers)
}

fn build_wire_synthetic_response_wire(
    req: &SipRequestWire,
    status: u16,
    reason: &str,
    add_to_tag: bool,
    extra_headers: &[(&str, &str)],
) -> SipResponseWire {
    let mut headers = Vec::new();
    for (name, val) in &req.headers {
        let name_trim = name.trim();
        let val_trim = val.trim();
        if name_trim.eq_ignore_ascii_case("Via")
            || name_trim.eq_ignore_ascii_case("v")
            || name_trim.eq_ignore_ascii_case("From")
            || name_trim.eq_ignore_ascii_case("f")
            || name_trim.eq_ignore_ascii_case("Call-ID")
            || name_trim.eq_ignore_ascii_case("i")
            || name_trim.eq_ignore_ascii_case("CSeq")
        {
            headers.push((name_trim.to_string(), val_trim.to_string()));
        } else if name_trim.eq_ignore_ascii_case("To") || name_trim.eq_ignore_ascii_case("t") {
            let to_val = if add_to_tag && !val_trim.to_ascii_lowercase().contains(";tag=") {
                let tag_rand = crate::asyncrt::rng("sip.totag").next_u64();
                format!("{val_trim};tag={tag_rand:08x}")
            } else {
                val_trim.to_string()
            };
            headers.push(("To".to_string(), to_val));
        }
    }
    for (k, v) in extra_headers {
        headers.push(((*k).to_string(), (*v).to_string()));
    }
    SipResponseWire {
        status,
        reason: reason.to_string(),
        headers,
        body: Vec::new(),
    }
}

fn build_wire_synthetic_response(
    req: &SipRequestWire,
    status: u16,
    add_to_tag: bool,
    extra_headers: &[(&str, &str)],
) -> Vec<u8> {
    let wire = build_wire_synthetic_response_wire(req, status, "", add_to_tag, extra_headers);
    serialize_wire_response(&wire)
        .unwrap_or_else(|_| format!("SIP/2.0 {status}\r\nContent-Length: 0\r\n\r\n").into_bytes())
}

fn build_ack_for_non_2xx(invite_bytes: &[u8], resp_bytes: &[u8]) -> Option<Vec<u8>> {
    let Ok(ParsedSipMessage::Request(inv_req)) = parse_wire_message(invite_bytes) else {
        return None;
    };
    let resp_to = if let Ok(ParsedSipMessage::Response(res)) = parse_wire_message(resp_bytes) {
        res.headers.iter().find_map(|(name, val)| {
            let trimmed = name.trim();
            if trimmed.eq_ignore_ascii_case("To") || trimmed.eq_ignore_ascii_case("t") {
                Some(val.trim().to_string())
            } else {
                None
            }
        })
    } else {
        None
    };

    let mut headers = Vec::new();
    let mut took_first_via = false;
    for (name, val) in &inv_req.headers {
        let name_trim = name.trim();
        let val_trim = val.trim();
        if name_trim.eq_ignore_ascii_case("Via") || name_trim.eq_ignore_ascii_case("v") {
            if !took_first_via {
                headers.push(("Via".to_string(), val_trim.to_string()));
                took_first_via = true;
            }
        } else if name_trim.eq_ignore_ascii_case("From") || name_trim.eq_ignore_ascii_case("f") {
            headers.push(("From".to_string(), val_trim.to_string()));
        } else if name_trim.eq_ignore_ascii_case("To") || name_trim.eq_ignore_ascii_case("t") {
            headers.push((
                "To".to_string(),
                resp_to.clone().unwrap_or_else(|| val_trim.to_string()),
            ));
        } else if name_trim.eq_ignore_ascii_case("Call-ID") || name_trim.eq_ignore_ascii_case("i") {
            headers.push(("Call-ID".to_string(), val_trim.to_string()));
        } else if name_trim.eq_ignore_ascii_case("CSeq") {
            let seq_num = val_trim.split_whitespace().next().unwrap_or("1");
            headers.push(("CSeq".to_string(), format!("{seq_num} ACK")));
        } else if name_trim.eq_ignore_ascii_case("Route") {
            headers.push(("Route".to_string(), val_trim.to_string()));
        }
    }
    headers.push(("Max-Forwards".to_string(), "70".to_string()));

    let ack_wire = SipRequestWire {
        method: "ACK".to_string(),
        uri: inv_req.uri,
        version: "SIP/2.0".to_string(),
        headers,
        body: Vec::new(),
        tx_id: 0,
    };
    serialize_wire_request(&ack_wire).ok()
}

fn parse_via_host_port(hp: &str) -> (String, Option<u16>) {
    if let Some(rest) = hp.strip_prefix('[') {
        if let Some((h, after)) = rest.split_once(']') {
            let port = after.strip_prefix(':').and_then(|p| p.parse().ok());
            return (format!("[{h}]"), port);
        }
        return (hp.to_string(), None);
    }
    if let Some((h, p)) = hp.rsplit_once(':') {
        (h.to_string(), p.parse().ok())
    } else {
        (hp.to_string(), None)
    }
}

fn extract_wire_via_details(headers: &[(String, String)]) -> (String, Option<u16>, bool, String) {
    let mut sent_by_host = "127.0.0.1".to_string();
    let mut sent_by_port = None;
    let mut has_rport = false;
    let mut branch = String::new();

    for (name, val) in headers {
        let trimmed = name.trim();
        if trimmed.eq_ignore_ascii_case("via") || trimmed.eq_ignore_ascii_case("v") {
            // Multiple Via values may be comma-separated; inspect the top-most Via entry.
            let first = val.split(',').next().unwrap_or(val).trim();
            if let Some(semi) = first.find(';') {
                let params = &first[semi..];
                has_rport = params.split(';').any(|p| {
                    let t = p.trim();
                    t.eq_ignore_ascii_case("rport")
                        || t.to_ascii_lowercase().starts_with("rport=")
                });
                for param in params.split(';') {
                    if let Some((k, v)) = param.split_once('=') {
                        if k.trim().eq_ignore_ascii_case("branch") {
                            branch = v.trim().to_string();
                        }
                    }
                }
                let host_port_part = &first[..semi];
                if let Some(last_space) = host_port_part.rfind(' ') {
                    let hp = host_port_part[last_space + 1..].trim();
                    (sent_by_host, sent_by_port) = parse_via_host_port(hp);
                }
            } else if let Some(last_space) = first.rfind(' ') {
                let hp = first[last_space + 1..].trim();
                (sent_by_host, sent_by_port) = parse_via_host_port(hp);
            }
            break;
        }
    }

    if branch.is_empty() {
        branch = "default-branch".to_string();
    }

    (sent_by_host, sent_by_port, has_rport, branch)
}

fn apply_wire_via_fixup(headers: &mut [(String, String)], fixup: &sip::ViaFixup) {
    for (name, val) in headers.iter_mut() {
        let trimmed = name.trim();
        if trimmed.eq_ignore_ascii_case("via") || trimmed.eq_ignore_ascii_case("v") {
            let mut s = val.trim().to_string();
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
            *val = s;
            break;
        }
    }
}

fn extract_branch_param(via_value: &str) -> Option<String> {
    for param in via_value.split(';') {
        if let Some((k, v)) = param.split_once('=') {
            if k.trim().eq_ignore_ascii_case("branch") {
                let b = v.trim();
                if !b.is_empty() {
                    return Some(b.to_string());
                }
            }
        }
    }
    None
}

fn extract_wire_via_branch(headers: &[(String, String)]) -> Option<String> {
    for (name, value) in headers {
        let trimmed = name.trim();
        if trimmed.eq_ignore_ascii_case("via") || trimmed.eq_ignore_ascii_case("v") {
            if let Some(b) = extract_branch_param(value) {
                return Some(b);
            }
        }
    }
    None
}

fn decimal_digits(mut n: usize) -> usize {
    if n == 0 {
        return 1;
    }
    let mut digits = 0;
    while n > 0 {
        digits += 1;
        n /= 10;
    }
    digits
}

fn estimate_wire_request_len(wire: &SipRequestWire) -> usize {
    let mut len = wire.method.len() + 1 + wire.uri.len() + 1 + 7 + 2;
    let mut has_cl = false;
    for (name, val) in &wire.headers {
        let trimmed = name.trim();
        if trimmed.eq_ignore_ascii_case("content-length") || trimmed.eq_ignore_ascii_case("l") {
            has_cl = true;
        }
        len += name.len() + 2 + val.len() + 2;
    }
    if !has_cl {
        // "Content-Length: " (16) + digits + "\r\n" (2)
        len += 18 + decimal_digits(wire.body.len());
    }
    len + 2 + wire.body.len()
}

fn extract_wire_response_keys(headers: &[(String, String)]) -> (String, String) {
    let mut branch = String::new();
    let mut cseq_method = String::new();

    for (name, val) in headers {
        let trimmed = name.trim();
        if trimmed.eq_ignore_ascii_case("via") || trimmed.eq_ignore_ascii_case("v") {
            if branch.is_empty() {
                if let Some(b) = extract_branch_param(val) {
                    branch = b;
                }
            }
        } else if trimmed.eq_ignore_ascii_case("cseq") {
            if let Some(last_space) = val.trim().rfind(char::is_whitespace) {
                cseq_method = val.trim()[last_space + 1..].trim().to_ascii_uppercase();
            }
        }
    }

    (branch, cseq_method)
}

fn extract_wire_call_id_and_cseq_num(headers: &[(String, String)]) -> Option<(String, u32)> {
    let mut call_id: Option<String> = None;
    let mut cseq_num: Option<u32> = None;
    for (name, val) in headers {
        let trimmed = name.trim();
        if trimmed.eq_ignore_ascii_case("call-id") || trimmed.eq_ignore_ascii_case("i") {
            if call_id.is_none() {
                call_id = Some(val.trim().to_string());
            }
        } else if trimmed.eq_ignore_ascii_case("cseq") && cseq_num.is_none() {
            if let Some(num_str) = val.split_whitespace().next() {
                cseq_num = num_str.parse::<u32>().ok();
            }
        }
    }
    Some((call_id?, cseq_num?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::js::{Compat, RequestBody, WorkerConfig, WorkerConfigOptions};
    use crate::runtime::StatelessRuntime;

    fn test_runtime() -> &'static tokio::runtime::Runtime {
        crate::asyncrt::test_runtime()
    }

    static TEST_SIP_SERVER_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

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
            let _sip_guard = TEST_SIP_SERVER_LOCK.lock().await;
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
            let (n, _) = crate::asyncrt::timeout(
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
            let _sip_guard = TEST_SIP_SERVER_LOCK.lock().await;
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

            let response_str =
                recv_tcp_final_sip_response(&mut stream, std::time::Duration::from_secs(3)).await;
            assert!(response_str.starts_with("SIP/2.0 200"), "response: {response_str}");
            assert!(response_str.contains("tcp-pong"), "response: {response_str}");
        });
    }

    #[test]
    fn test_sip_outbound_send() {
        test_runtime().block_on(async {
            let _sip_guard = TEST_SIP_SERVER_LOCK.lock().await;
            // Mock remote SIP peer listening on UDP
            let peer = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let peer_addr = peer.local_addr().unwrap();

            crate::asyncrt::spawn(async move {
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
            })
            .detach();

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

    #[test]
    fn test_sip_b2bua_invite_ack_bye_forwarding() {
        test_runtime().block_on(async {
            let _sip_guard = TEST_SIP_SERVER_LOCK.lock().await;
            // Downstream B-leg UAS peer
            let b_leg = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let b_leg_addr = b_leg.local_addr().unwrap();
            let (ack_tx, ack_rx) = tokio::sync::oneshot::channel::<bool>();

            crate::asyncrt::spawn(async move {
                let mut ack_tx = Some(ack_tx);
                let mut buf = vec![0u8; 4096];
                for _ in 0..3 {
                    let Ok((n, source)) = b_leg.recv_from(&mut buf).await else {
                        break;
                    };
                    let Ok(rsip::SipMessage::Request(req)) = parse_message(&buf[..n]) else {
                        continue;
                    };
                    let method = req.method.to_string();
                    if method == "INVITE" || method == "BYE" {
                        let resp_bytes = build_synthetic_response(
                            &req,
                            200,
                            true,
                            &[("Contact", "<sip:uas@127.0.0.1:5070>")],
                        );
                        let _ = b_leg.send_to(&resp_bytes, source).await;
                    } else if method == "ACK" {
                        if let Some(tx) = ack_tx.take() {
                            let _ = tx.send(true);
                        }
                    }
                }
            })
            .detach();

            let src = format!(
                r#"
                import {{ SipRequest, send }} from "celld:sip";
                export default {{
                    async fetch() {{ return new Response("ok"); }},
                    async sip(req) {{
                        const callId = req.headers.get("Call-ID") || "b2b-1";
                        const cseq = req.headers.get("CSeq") || `1 ${{req.method}}`;
                        const outReq = new SipRequest(req.method, "sip:uas@{b_leg_addr}", {{
                            headers: {{
                                "From": req.headers.get("From") || "<sip:a@test>;tag=1",
                                "To": req.headers.get("To") || "<sip:b@test>",
                                "Call-ID": `b2b-${{callId}}`,
                                "CSeq": cseq,
                            }},
                            body: req.body,
                        }});
                        const outRes = await send(outReq);
                        if (req.method === "ACK") {{
                            return;
                        }}
                        return req.createResponse(outRes.status, outRes.reason, {{
                            "Contact": "<sip:b2bua@127.0.0.1:5060>",
                        }}, outRes.body);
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

            let uac = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let uac_addr = uac.local_addr().unwrap();
            let mut buf = vec![0u8; 4096];

            // 1. Send INVITE
            let invite = format!(
                "INVITE sip:b2bua@{listen_addr} SIP/2.0\r\nVia: SIP/2.0/UDP {uac_addr};branch=z9hG4bK-b2b-inv;rport\r\nFrom: <sip:caller@test>;tag=uac1\r\nTo: <sip:b2bua@test>\r\nCall-ID: call-b2b-1\r\nCSeq: 1 INVITE\r\nContent-Length: 0\r\n\r\n"
            );
            uac.send_to(invite.as_bytes(), listen_addr).await.unwrap();
            let inv_resp =
                recv_udp_final_sip_response(&uac, std::time::Duration::from_secs(3)).await;
            assert!(inv_resp.starts_with("SIP/2.0 200"), "unexpected INVITE resp: {inv_resp}");

            // 2. Send ACK (forwarded via send() to B-leg without hanging)
            let ack = format!(
                "ACK sip:b2bua@{listen_addr} SIP/2.0\r\nVia: SIP/2.0/UDP {uac_addr};branch=z9hG4bK-b2b-ack;rport\r\nFrom: <sip:caller@test>;tag=uac1\r\nTo: <sip:b2bua@test>;tag=uas1\r\nCall-ID: call-b2b-1\r\nCSeq: 1 ACK\r\nContent-Length: 0\r\n\r\n"
            );
            uac.send_to(ack.as_bytes(), listen_addr).await.unwrap();
            let ack_received = crate::asyncrt::timeout(std::time::Duration::from_secs(3), ack_rx)
                .await
                .expect("B-leg ACK timeout")
                .unwrap();
            assert!(ack_received);

            // 3. Send BYE
            let bye = format!(
                "BYE sip:b2bua@{listen_addr} SIP/2.0\r\nVia: SIP/2.0/UDP {uac_addr};branch=z9hG4bK-b2b-bye;rport\r\nFrom: <sip:caller@test>;tag=uac1\r\nTo: <sip:b2bua@test>;tag=uas1\r\nCall-ID: call-b2b-1\r\nCSeq: 2 BYE\r\nContent-Length: 0\r\n\r\n"
            );
            uac.send_to(bye.as_bytes(), listen_addr).await.unwrap();
            let (n, _) = crate::asyncrt::timeout(
                std::time::Duration::from_secs(3),
                uac.recv_from(&mut buf),
            )
            .await
            .expect("BYE 200 OK timeout")
            .unwrap();
            let bye_resp = String::from_utf8_lossy(&buf[..n]);
            assert!(bye_resp.starts_with("SIP/2.0 200"), "unexpected BYE resp: {bye_resp}");
        });
    }

    #[test]
    fn test_estimate_wire_request_len_and_wire_via_branch() {
        let with_via = SipRequestWire {
            method: "INVITE".to_string(),
            uri: "sip:bob@127.0.0.1:5060".to_string(),
            version: "SIP/2.0".to_string(),
            headers: vec![
                ("Via".to_string(), "SIP/2.0/UDP 127.0.0.1:5060;branch=z9hG4bK-test-1;rport".to_string()),
                ("From".to_string(), "<sip:alice@test>;tag=1".to_string()),
                ("To".to_string(), "<sip:bob@test>".to_string()),
                ("Call-ID".to_string(), "call-len-1".to_string()),
                ("CSeq".to_string(), "1 INVITE".to_string()),
            ],
            body: b"v=0\r\no=- 1 1 IN IP4 127.0.0.1\r\n".to_vec(),
            tx_id: 0,
        };
        assert_eq!(
            extract_wire_via_branch(&with_via.headers).as_deref(),
            Some("z9hG4bK-test-1")
        );
        let actual_len = serialize_request(&wire_to_request(&with_via).unwrap()).len();
        assert_eq!(estimate_wire_request_len(&with_via), actual_len);

        let compact_via = vec![
            ("v".to_string(), "SIP/2.0/UDP 127.0.0.1:5060;Branch=z9hG4bK-compact".to_string()),
        ];
        assert_eq!(
            extract_wire_via_branch(&compact_via).as_deref(),
            Some("z9hG4bK-compact")
        );
        let missing_branch = vec![
            ("Via".to_string(), "SIP/2.0/UDP 127.0.0.1:5060;rport".to_string()),
        ];
        assert_eq!(extract_wire_via_branch(&missing_branch), None);
    }

    #[test]
    fn test_sip_binary_non_utf8_dispatch_roundtrip() {
        test_runtime().block_on(async {
            let src = r#"
                import { SipResponse } from "celld:sip";
                export default {
                    async fetch() { return new Response("ok"); },
                    async sip(req) {
                        const raw = req.bytes();
                        const echoed = new Uint8Array(raw.length);
                        echoed.set(raw);
                        return new SipResponse(200, {
                            headers: { "X-Body-Len": String(raw.length) },
                            body: echoed,
                        });
                    }
                };
            "#;
            let runtime = start_stateless_worker(src);
            let payload = vec![0x00, 0x01, 0xfe, 0xff, 0x42, 0x80];
            let req = SipRequestWire {
                method: "MESSAGE".to_string(),
                uri: "sip:binary@celld.test".to_string(),
                version: "SIP/2.0".to_string(),
                headers: vec![("Call-ID".to_string(), "bin-dispatch-1".to_string())],
                body: payload.clone(),
                tx_id: 42,
            };
            let peer = SipPeerWire {
                transport: "udp".to_string(),
                remote_address: "10.0.0.1:5060".to_string(),
                local_address: "10.0.0.2:5060".to_string(),
            };

            let resp = runtime.sip(None, req, peer).await.unwrap().expect("expected response");
            assert_eq!(resp.status, 200);
            assert_eq!(resp.body, payload);
        });
    }

    #[test]
    fn test_sip_binary_body_framing_roundtrip() {
        test_runtime().block_on(async {
            let _sip_guard = TEST_SIP_SERVER_LOCK.lock().await;
            let peer = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let peer_addr = peer.local_addr().unwrap();

            crate::asyncrt::spawn(async move {
                let mut buf = vec![0u8; 4096];
                for i in 0..2 {
                    let (n, source) = peer.recv_from(&mut buf).await.unwrap();
                    let msg = parse_message(&buf[..n]).expect("valid outbound SIP msg");
                    let rsip::SipMessage::Request(req) = msg else {
                        panic!("expected request");
                    };
                    let via_branch = req
                        .headers
                        .iter()
                        .find_map(|h| match h {
                            rsip::Header::Via(v) => extract_branch_param(&v.to_string()),
                            _ => None,
                        })
                        .expect("generated Via branch");
                    assert!(
                        via_branch.starts_with("z9hG4bK"),
                        "unexpected branch: {via_branch}"
                    );
                    let via = req
                        .headers
                        .iter()
                        .find_map(|h| match h {
                            rsip::Header::Via(v) => Some(v.to_string()),
                            _ => None,
                        })
                        .unwrap();
                    let from = req
                        .headers
                        .iter()
                        .find_map(|h| match h {
                            rsip::Header::From(v) => Some(v.to_string()),
                            _ => None,
                        })
                        .unwrap();
                    let to = req
                        .headers
                        .iter()
                        .find_map(|h| match h {
                            rsip::Header::To(v) => Some(v.to_string()),
                            _ => None,
                        })
                        .unwrap();
                    let call_id = req
                        .headers
                        .iter()
                        .find_map(|h| match h {
                            rsip::Header::CallId(v) => Some(v.to_string()),
                            _ => None,
                        })
                        .unwrap();
                    let cseq = req
                        .headers
                        .iter()
                        .find_map(|h| match h {
                            rsip::Header::CSeq(v) => Some(v.to_string()),
                            _ => None,
                        })
                        .unwrap();

                    let resp_body = if i == 0 {
                        assert_eq!(req.body, b"inbound-sdp-0\r\n");
                        b"outbound-reply-0".to_vec()
                    } else {
                        assert!(req.body.is_empty());
                        Vec::new()
                    };
                    let resp_wire = SipResponseWire {
                        status: 200,
                        reason: "OK".to_string(),
                        headers: vec![
                            ("Via".to_string(), via),
                            ("From".to_string(), from),
                            ("To".to_string(), format!("{to};tag=peer1")),
                            ("Call-ID".to_string(), call_id),
                            ("CSeq".to_string(), cseq),
                        ],
                        body: resp_body,
                    };
                    let resp_bytes = serialize_response(&wire_to_response(&resp_wire).unwrap());
                    peer.send_to(&resp_bytes, source).await.unwrap();
                }
            })
            .detach();

            let src = format!(
                r#"
                import {{ SipRequest, send }} from "celld:sip";
                export default {{
                    async fetch() {{ return new Response("ok"); }},
                    async sip(req) {{
                        const outReq = new SipRequest("sip:peer@{peer_addr}", {{
                            method: "MESSAGE",
                            headers: {{
                                "From": req.headers.get("From"),
                                "To": req.headers.get("To"),
                                "Call-ID": req.headers.get("Call-ID"),
                                "CSeq": req.headers.get("CSeq"),
                            }},
                            body: req.bytes(),
                        }});
                        const outResp = await send(outReq);
                        const resp = req.createResponse(outResp.status, outResp.reason, {{}}, outResp.bytes());
                        await req.respond(resp);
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
            start_sip_server(udp.clone(), tcp, listen_addr, runtime_provider)
                .await
                .unwrap();

            let uac = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let uac_addr = uac.local_addr().unwrap();
            let mut buf = vec![0u8; 4096];

            // 1. Non-empty body: begin_sip -> send() (generated Via, binary frame) -> req.respond()
            let body1 = "inbound-sdp-0\r\n";
            let msg1 = format!(
                "MESSAGE sip:srv@{listen_addr} SIP/2.0\r\nVia: SIP/2.0/UDP {uac_addr};branch=z9hG4bK-bin-1;rport\r\nFrom: <sip:uac@test>;tag=a1\r\nTo: <sip:srv@test>\r\nCall-ID: call-bin-1\r\nCSeq: 1 MESSAGE\r\nContent-Length: {}\r\n\r\n{body1}",
                body1.len()
            );
            uac.send_to(msg1.as_bytes(), listen_addr).await.unwrap();
            let (n, _) = crate::asyncrt::timeout(
                std::time::Duration::from_secs(3),
                uac.recv_from(&mut buf),
            )
            .await
            .expect("binary roundtrip 1 timeout")
            .unwrap();
            let rsip::SipMessage::Response(resp1) = parse_message(&buf[..n]).unwrap() else {
                panic!("expected response 1");
            };
            assert_eq!(resp1.status_code.code(), 200);
            assert_eq!(resp1.body, b"outbound-reply-0");

            // 2. Empty body through both send() and req.respond()
            let msg2 = format!(
                "MESSAGE sip:srv@{listen_addr} SIP/2.0\r\nVia: SIP/2.0/UDP {uac_addr};branch=z9hG4bK-bin-2;rport\r\nFrom: <sip:uac@test>;tag=a2\r\nTo: <sip:srv@test>\r\nCall-ID: call-bin-2\r\nCSeq: 2 MESSAGE\r\nContent-Length: 0\r\n\r\n"
            );
            uac.send_to(msg2.as_bytes(), listen_addr).await.unwrap();
            let (n, _) = crate::asyncrt::timeout(
                std::time::Duration::from_secs(3),
                uac.recv_from(&mut buf),
            )
            .await
            .expect("binary roundtrip 2 timeout")
            .unwrap();
            let rsip::SipMessage::Response(resp2) = parse_message(&buf[..n]).unwrap() else {
                panic!("expected response 2");
            };
            assert_eq!(resp2.status_code.code(), 200);
            assert!(resp2.body.is_empty());
        });
    }

    #[test]
    fn test_sip_multi_udp_replies_use_originating_socket_and_split_tcp() {
        test_runtime().block_on(async {
            let _sip_guard = TEST_SIP_SERVER_LOCK.lock().await;
            let src = r#"
                import { SipResponse } from "celld:sip";
                export default {
                    async fetch() { return new Response("ok"); },
                    async sip(req) {
                        return req.createResponse(200, "OK", {
                            "X-Local": req.peer ? req.peer.localAddress : "none",
                        });
                    }
                };
            "#;
            let runtime = start_stateless_worker(src);
            let runtime_clone = runtime.clone();
            let runtime_provider: Arc<dyn Fn() -> Option<StatelessRuntime> + Send + Sync> =
                Arc::new(move || Some(runtime_clone.clone()));

            let udp_a = Arc::new(tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap());
            let udp_b = Arc::new(tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap());
            let addr_a = udp_a.local_addr().unwrap();
            let addr_b = udp_b.local_addr().unwrap();
            let tcp = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let tcp_addr = tcp.local_addr().unwrap();
            assert_ne!(addr_a, addr_b);
            assert_ne!(tcp_addr, addr_a);

            start_sip_server_multi(
                vec![udp_a.clone(), udp_b.clone()],
                tcp,
                tcp_addr,
                runtime_provider,
            )
            .await
            .unwrap();

            let client = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let client_addr = client.local_addr().unwrap();
            let mut buf = vec![0u8; 4096];

            for (idx, target_addr) in [addr_a, addr_b].into_iter().enumerate() {
                let msg = format!(
                    "OPTIONS sip:srv@{target_addr} SIP/2.0\r\nVia: SIP/2.0/UDP {client_addr};branch=z9hG4bK-multi-{idx};rport\r\nFrom: <sip:c@test>;tag=t{idx}\r\nTo: <sip:srv@test>\r\nCall-ID: multi-{idx}\r\nCSeq: 1 OPTIONS\r\nContent-Length: 0\r\n\r\n"
                );
                client.send_to(msg.as_bytes(), target_addr).await.unwrap();
                let (n, from_addr) = crate::asyncrt::timeout(
                    std::time::Duration::from_secs(3),
                    client.recv_from(&mut buf),
                )
                .await
                .expect("multi-udp response timeout")
                .unwrap();
                assert_eq!(
                    from_addr, target_addr,
                    "response must exit through originating UDP socket"
                );
                let text = String::from_utf8_lossy(&buf[..n]);
                assert!(text.starts_with("SIP/2.0 200"), "resp: {text}");
                assert!(
                    text.contains(&format!("{target_addr}")),
                    "expected localAddress={target_addr} in {text}"
                );
            }

            // Also verify split TCP port serves independently
            use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
            let mut stream = tokio::net::TcpStream::connect(tcp_addr).await.unwrap();
            let local_tcp = stream.local_addr().unwrap();
            let tcp_msg = format!(
                "OPTIONS sip:srv@{tcp_addr} SIP/2.0\r\nVia: SIP/2.0/TCP {local_tcp};branch=z9hG4bK-split-tcp\r\nFrom: <sip:c@test>;tag=ttcp\r\nTo: <sip:srv@test>\r\nCall-ID: split-tcp-1\r\nCSeq: 1 OPTIONS\r\nContent-Length: 0\r\n\r\n"
            );
            stream.write_all(tcp_msg.as_bytes()).await.unwrap();
            let n = crate::asyncrt::timeout(
                std::time::Duration::from_secs(3),
                stream.read(&mut buf),
            )
            .await
            .expect("split-tcp response timeout")
            .unwrap();
            let tcp_text = String::from_utf8_lossy(&buf[..n]);
            assert!(tcp_text.starts_with("SIP/2.0 200"), "tcp resp: {tcp_text}");
            assert!(tcp_text.contains(&format!("{tcp_addr}")), "tcp resp: {tcp_text}");
        });
    }

    #[test]
    fn test_sip_ipv6_wire_codec_and_b2bua_roundtrip() {
        // 1. Verify exact Fly 6PN IPv6 REGISTER packet parses cleanly
        let raw_6pn = concat!(
            "REGISTER sip:[fdaa:0:4693:a7b:82e:aa6c:99a7:2]:5060 SIP/2.0\r\n",
            "Via: SIP/2.0/UDP [fdaa:0:4693:a7b:823:8417:e945:2]:16999;branch=z9hG4bK-783-1-0;rport\r\n",
            "From: user1 <sip:user1@[fdaa:0:4693:a7b:82e:aa6c:99a7:2]:5060>;tag=783SIPpTag011\r\n",
            "To: stateless-reg <sip:stateless-reg@[fdaa:0:4693:a7b:82e:aa6c:99a7:2]:5060>\r\n",
            "Call-ID: 1-783@fdaa:0:4693:a7b:823:8417:e945:2\r\n",
            "CSeq: 1 REGISTER\r\n",
            "Contact: <sip:user1@[fdaa:0:4693:a7b:823:8417:e945:2]:16999;transport=UDP>\r\n",
            "Expires: 3600\r\n",
            "Content-Length: 0\r\n\r\n"
        );
        let ParsedSipMessage::Request(parsed) = parse_wire_message(raw_6pn.as_bytes()).unwrap() else {
            panic!("expected SIP request");
        };
        assert_eq!(parsed.method, "REGISTER");
        assert_eq!(parsed.uri, "sip:[fdaa:0:4693:a7b:82e:aa6c:99a7:2]:5060");
        let (host, port, has_rport, branch) = extract_wire_via_details(&parsed.headers);
        assert_eq!(host, "[fdaa:0:4693:a7b:823:8417:e945:2]");
        assert_eq!(port, Some(16999));
        assert!(has_rport);
        assert_eq!(branch, "z9hG4bK-783-1-0");

        // 2. End-to-end [::1] IPv6 UDP + TCP + B2BUA send() test
        test_runtime().block_on(async {
            let _sip_guard = TEST_SIP_SERVER_LOCK.lock().await;
            let Ok(b_leg) = tokio::net::UdpSocket::bind("[::1]:0").await else {
                return; // skip socket portion if IPv6 loopback disabled
            };
            let b_leg_addr = b_leg.local_addr().unwrap();
            crate::asyncrt::spawn(async move {
                let mut buf = vec![0u8; 4096];
                if let Ok((n, source)) = b_leg.recv_from(&mut buf).await {
                    if let Ok(ParsedSipMessage::Request(req)) = parse_wire_message(&buf[..n]) {
                        let resp = build_wire_synthetic_response(
                            &req,
                            200,
                            true,
                            &[("Contact", &format!("<sip:uas@{b_leg_addr}>"))],
                        );
                        let _ = b_leg.send_to(&resp, source).await;
                    }
                }
            })
            .detach();

            let src = format!(
                r#"
                import {{ SipRequest, send }} from "celld:sip";
                export default {{
                    async fetch() {{ return new Response("ok"); }},
                    async sip(req) {{
                        if (req.method === "INVITE") {{
                            const outReq = new SipRequest("INVITE", "sip:uas@{b_leg_addr}", {{
                                headers: {{
                                    "From": req.headers.get("From"),
                                    "To": "<sip:uas@{b_leg_addr}>",
                                    "Call-ID": "b2b-v6-" + req.headers.get("Call-ID"),
                                    "CSeq": req.headers.get("CSeq"),
                                }}
                            }});
                            const outRes = await send(outReq);
                            return req.createResponse(outRes.status, outRes.reason, {{}});
                        }}
                        return req.createResponse(200, "OK", {{}});
                    }}
                }};
                "#
            );
            let runtime = start_stateless_worker(&src);
            let runtime_clone = runtime.clone();
            let runtime_provider: Arc<dyn Fn() -> Option<StatelessRuntime> + Send + Sync> =
                Arc::new(move || Some(runtime_clone.clone()));

            let udp = Arc::new(tokio::net::UdpSocket::bind("[::1]:0").await.unwrap());
            let listen_addr = udp.local_addr().unwrap();
            let tcp = tokio::net::TcpListener::bind(listen_addr).await.unwrap();
            start_sip_server_multi(vec![udp], tcp, listen_addr, runtime_provider)
                .await
                .unwrap();

            // IPv6 UDP INVITE -> B2BUA send() -> 200 OK
            let uac = tokio::net::UdpSocket::bind("[::1]:0").await.unwrap();
            let uac_addr = uac.local_addr().unwrap();
            let invite = format!(
                "INVITE sip:b2b@{listen_addr} SIP/2.0\r\nVia: SIP/2.0/UDP {uac_addr};branch=z9hG4bK-v6-1;rport\r\nFrom: <sip:uac@{uac_addr}>;tag=u1\r\nTo: <sip:b2b@{listen_addr}>\r\nCall-ID: call-v6-1\r\nCSeq: 1 INVITE\r\nContent-Length: 0\r\n\r\n"
            );
            uac.send_to(invite.as_bytes(), listen_addr).await.unwrap();
            let resp_txt =
                recv_udp_final_sip_response(&uac, std::time::Duration::from_secs(3)).await;
            assert!(resp_txt.starts_with("SIP/2.0 200"), "resp: {resp_txt}");

            let mut buf = vec![0u8; 4096];

            // IPv6 TCP REGISTER -> 200 OK
            use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
            let mut stream = tokio::net::TcpStream::connect(listen_addr).await.unwrap();
            let local_tcp = stream.local_addr().unwrap();
            let reg = format!(
                "REGISTER sip:{listen_addr} SIP/2.0\r\nVia: SIP/2.0/TCP {local_tcp};branch=z9hG4bK-v6-tcp\r\nFrom: <sip:uac@{local_tcp}>;tag=t2\r\nTo: <sip:reg@{listen_addr}>\r\nCall-ID: call-v6-tcp\r\nCSeq: 1 REGISTER\r\nContent-Length: 0\r\n\r\n"
            );
            stream.write_all(reg.as_bytes()).await.unwrap();
            let n = crate::asyncrt::timeout(
                std::time::Duration::from_secs(3),
                stream.read(&mut buf),
            )
            .await
            .expect("IPv6 TCP REGISTER response timeout")
            .unwrap();
            let tcp_txt = String::from_utf8_lossy(&buf[..n]);
            assert!(tcp_txt.starts_with("SIP/2.0 200"), "tcp resp: {tcp_txt}");
        });
    }

    async fn recv_udp_final_sip_response(
        sock: &tokio::net::UdpSocket,
        timeout: std::time::Duration,
    ) -> String {
        let mut buf = vec![0u8; 4096];
        let deadline = crate::asyncrt::mono_ms() + timeout.as_millis() as u64;
        loop {
            let rem_ms = deadline.saturating_sub(crate::asyncrt::mono_ms()).max(1);
            let (n, _) = crate::asyncrt::timeout(
                std::time::Duration::from_millis(rem_ms),
                sock.recv_from(&mut buf),
            )
            .await
            .expect("SIP UDP final response timeout")
            .unwrap();
            let txt = String::from_utf8_lossy(&buf[..n]).into_owned();
            if txt.starts_with("SIP/2.0 1") {
                continue;
            }
            return txt;
        }
    }

    async fn recv_tcp_final_sip_response(
        stream: &mut tokio::net::TcpStream,
        timeout: std::time::Duration,
    ) -> String {
        use tokio::io::AsyncReadExt as _;
        let mut acc = Vec::new();
        let mut buf = [0u8; 4096];
        let deadline = crate::asyncrt::mono_ms() + timeout.as_millis() as u64;
        loop {
            // Drain any complete provisional (1xx) frames buffered at the front of `acc`.
            while let Some(hdr_end) = acc.windows(4).position(|w| w == b"\r\n\r\n") {
                let hdr_bytes = &acc[..hdr_end + 4];
                let hdr_str = String::from_utf8_lossy(hdr_bytes);
                let cl: usize = hdr_str
                    .lines()
                    .find_map(|line| {
                        let (k, v) = line.split_once(':')?;
                        if k.trim().eq_ignore_ascii_case("content-length") {
                            v.trim().parse().ok()
                        } else {
                            None
                        }
                    })
                    .unwrap_or(0);
                let total_len = hdr_end + 4 + cl;
                if acc.len() < total_len {
                    break;
                }
                if hdr_str.starts_with("SIP/2.0 1") {
                    acc.drain(..total_len);
                    continue;
                }
                let frame = String::from_utf8_lossy(&acc[..total_len]).into_owned();
                return frame;
            }
            let rem_ms = deadline.saturating_sub(crate::asyncrt::mono_ms()).max(1);
            let n = crate::asyncrt::timeout(
                std::time::Duration::from_millis(rem_ms),
                stream.read(&mut buf),
            )
            .await
            .expect("SIP TCP final response timeout")
            .unwrap();
            assert!(n > 0, "SIP TCP connection closed before final response");
            acc.extend_from_slice(&buf[..n]);
        }
    }

    #[test]
    fn test_sip_invite_immediate_100_trying_retransmit_replay_and_handler_error_500() {
        test_runtime().block_on(async {
            let _sip_guard = TEST_SIP_SERVER_LOCK.lock().await;
            let src = r#"
                import { SipResponse } from "celld:sip";
                export default {
                    async fetch() { return new Response("ok"); },
                    async sip(req) {
                        const action = req.headers.get("X-Test-Action") || "ok";
                        if (action === "throw") {
                            throw new Error("boom in sip handler");
                        }
                        await new Promise(resolve => setTimeout(resolve, 120));
                        return new SipResponse(200, "OK", {}, "done");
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
            start_sip_server(udp, tcp, listen_addr, runtime_provider)
                .await
                .unwrap();

            let uac = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let uac_addr = uac.local_addr().unwrap();
            let mut buf = vec![0u8; 4096];

            // 1. Slow INVITE: 100 Trying must arrive immediately (< 80ms, well before 120ms handler).
            let invite_ok = format!(
                "INVITE sip:slow@{listen_addr} SIP/2.0\r\nVia: SIP/2.0/UDP {uac_addr};branch=z9hG4bK-100-1;rport\r\nFrom: <sip:uac@test>;tag=u1\r\nTo: <sip:slow@test>\r\nCall-ID: call-100-1\r\nCSeq: 1 INVITE\r\nContent-Length: 0\r\n\r\n"
            );
            uac.send_to(invite_ok.as_bytes(), listen_addr).await.unwrap();
            let (n, _) = crate::asyncrt::timeout(
                std::time::Duration::from_millis(80),
                uac.recv_from(&mut buf),
            )
            .await
            .expect("expected immediate 100 Trying on INVITE")
            .unwrap();
            let first = String::from_utf8_lossy(&buf[..n]);
            assert!(first.starts_with("SIP/2.0 100"), "expected 100 Trying, got: {first}");

            // Retransmitted INVITE while Proceeding must replay cached 100 Trying before 200 OK.
            uac.send_to(invite_ok.as_bytes(), listen_addr).await.unwrap();
            let (n, _) = crate::asyncrt::timeout(
                std::time::Duration::from_secs(2),
                uac.recv_from(&mut buf),
            )
            .await
            .expect("expected replayed 100 Trying on INVITE retransmit")
            .unwrap();
            let replayed = String::from_utf8_lossy(&buf[..n]);
            assert!(replayed.starts_with("SIP/2.0 100"), "expected replayed 100 Trying, got: {replayed}");

            let final_ok = recv_udp_final_sip_response(&uac, std::time::Duration::from_secs(3)).await;
            assert!(final_ok.starts_with("SIP/2.0 200"), "expected 200 OK, got: {final_ok}");

            // 2. Throwing handler must return 500 Server Internal Error after 100 Trying.
            let invite_err = format!(
                "INVITE sip:err@{listen_addr} SIP/2.0\r\nVia: SIP/2.0/UDP {uac_addr};branch=z9hG4bK-err-1;rport\r\nFrom: <sip:uac@test>;tag=u2\r\nTo: <sip:err@test>\r\nCall-ID: call-err-1\r\nCSeq: 1 INVITE\r\nX-Test-Action: throw\r\nContent-Length: 0\r\n\r\n"
            );
            uac.send_to(invite_err.as_bytes(), listen_addr).await.unwrap();
            let err_resp = recv_udp_final_sip_response(&uac, std::time::Duration::from_secs(3)).await;
            assert!(err_resp.starts_with("SIP/2.0 500"), "expected 500 on handler error, got: {err_resp}");
        });
    }

    #[test]
    fn test_sip_udp_200_ok_retransmits_until_ack_with_different_branch() {
        test_runtime().block_on(async {
            let _sip_guard = TEST_SIP_SERVER_LOCK.lock().await;
            let src = r#"
                import { SipResponse } from "celld:sip";
                export default {
                    async fetch() { return new Response("ok"); },
                    async sip(req) {
                        if (req.method === "ACK") {
                            return;
                        }
                        return new SipResponse(200, "OK", {}, "ok");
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
            start_sip_server(udp, tcp, listen_addr, runtime_provider)
                .await
                .unwrap();

            let uac = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let uac_addr = uac.local_addr().unwrap();
            let invite = format!(
                "INVITE sip:uas@{listen_addr} SIP/2.0\r\nVia: SIP/2.0/UDP {uac_addr};branch=z9hG4bK-retx-inv;rport\r\nFrom: <sip:uac@test>;tag=uac1\r\nTo: <sip:uas@test>\r\nCall-ID: call-retx-200\r\nCSeq: 1 INVITE\r\nContent-Length: 0\r\n\r\n"
            );
            uac.send_to(invite.as_bytes(), listen_addr).await.unwrap();

            // Receive initial 200 OK (after 100 Trying).
            let ok1 = recv_udp_final_sip_response(&uac, std::time::Duration::from_secs(3)).await;
            assert!(ok1.starts_with("SIP/2.0 200"), "expected 200 OK, got: {ok1}");

            // Do not send ACK yet -> UAS must retransmit 200 OK at T1 (~500ms).
            let mut buf = vec![0u8; 4096];
            let (n, _) = crate::asyncrt::timeout(
                std::time::Duration::from_millis(1200),
                uac.recv_from(&mut buf),
            )
            .await
            .expect("expected 200 OK retransmission when ACK withheld")
            .unwrap();
            let ok2 = String::from_utf8_lossy(&buf[..n]);
            assert!(ok2.starts_with("SIP/2.0 200"), "expected retransmitted 200 OK, got: {ok2}");

            // Send end-to-end 2xx ACK with a NEW Via branch (RFC 3261 §13.2.2.4).
            let ack = format!(
                "ACK sip:uas@{listen_addr} SIP/2.0\r\nVia: SIP/2.0/UDP {uac_addr};branch=z9hG4bK-retx-ack;rport\r\nFrom: <sip:uac@test>;tag=uac1\r\nTo: <sip:uas@test>;tag=uas1\r\nCall-ID: call-retx-200\r\nCSeq: 1 ACK\r\nContent-Length: 0\r\n\r\n"
            );
            uac.send_to(ack.as_bytes(), listen_addr).await.unwrap();

            // Give the actor loop a moment to consume the ACK and stop Timer G,
            // draining any retransmit already in flight, then verify silence.
            crate::asyncrt::sleep(std::time::Duration::from_millis(100)).await;
            while uac.try_recv_from(&mut buf).is_ok() {}
            let after_ack = crate::asyncrt::timeout(
                std::time::Duration::from_millis(1200),
                uac.recv_from(&mut buf),
            )
            .await;
            assert!(
                after_ack.is_err(),
                "expected no 200 OK retransmissions after ACK"
            );
        });
    }

    #[test]
    fn test_sip_multi_app_routing_contact_tagging_and_ip_bye_affinity() {
        test_runtime().block_on(async {
            let _sip_guard = TEST_SIP_SERVER_LOCK.lock().await;
            let src_a = r#"
                import { SipResponse } from "celld:sip";
                export default {
                    async fetch() { return new Response("a"); },
                    async sip(req) {
                        if (req.method === "ACK") return;
                        if (req.method === "INVITE") {
                            return new SipResponse(200, "OK", {
                                "Contact": `<sip:echo@${req.peer.localAddress}>`,
                                "X-App": "app-a",
                            }, "from-a");
                        }
                        if (req.method === "BYE") {
                            return new SipResponse(200, "OK", { "X-App": "app-a" }, "bye-a");
                        }
                        return new SipResponse(405, "Method Not Allowed");
                    }
                };
            "#;
            let src_b = r#"
                import { SipResponse } from "celld:sip";
                export default {
                    async fetch() { return new Response("b"); },
                    async sip(req) {
                        if (req.method === "ACK") return;
                        return new SipResponse(200, "OK", { "X-App": "app-b" }, "from-b");
                    }
                };
            "#;
            let rt_a = start_stateless_worker(src_a);
            let rt_b = start_stateless_worker(src_b);

            let router = Arc::new(MultiAppSipRouter::new());
            let manifest = crate::protocol::AppsManifest {
                sip_routes: vec![
                    crate::protocol::SipRouteRule {
                        domain: Some("a.sip.local".to_string()),
                        user_prefix: None,
                        app: "app-a".to_string(),
                    },
                    crate::protocol::SipRouteRule {
                        domain: Some("b.sip.local".to_string()),
                        user_prefix: None,
                        app: "app-b".to_string(),
                    },
                ],
                ..Default::default()
            };
            router.update_from_manifest(&manifest);

            let router_clone = router.clone();
            let resolver: SipRuntimeResolver = Arc::new(move |query| {
                let router = router_clone.clone();
                let rt_a = rt_a.clone();
                let rt_b = rt_b.clone();
                Box::pin(async move {
                    let app_id = router.resolve(&query)?;
                    let runtime = match app_id.as_str() {
                        "app-a" => rt_a,
                        "app-b" => rt_b,
                        _ => return None,
                    };
                    Some(ResolvedSipRuntime {
                        app_id,
                        multi_app: true,
                        runtime,
                    })
                })
            });

            let udp = Arc::new(tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap());
            let listen_addr = udp.local_addr().unwrap();
            let tcp = tokio::net::TcpListener::bind(listen_addr).await.unwrap();
            start_sip_server_routed(vec![udp], tcp, listen_addr, resolver, Some(router.clone()))
                .await
                .unwrap();

            let uac = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let uac_addr = uac.local_addr().unwrap();

            // 1. INVITE to a.sip.local -> routed to app-a, Contact tagged with ;celld-app=app-a
            let invite_a = format!(
                "INVITE sip:echo@a.sip.local SIP/2.0\r\nVia: SIP/2.0/UDP {uac_addr};branch=z9hG4bK-ma-1;rport\r\nFrom: <sip:uac@test>;tag=ma1\r\nTo: <sip:echo@a.sip.local>\r\nCall-ID: call-ma-a1\r\nCSeq: 1 INVITE\r\nContent-Length: 0\r\n\r\n"
            );
            uac.send_to(invite_a.as_bytes(), listen_addr).await.unwrap();
            let ok_a = recv_udp_final_sip_response(&uac, std::time::Duration::from_secs(3)).await;
            assert!(ok_a.starts_with("SIP/2.0 200"), "expected 200 OK, got: {ok_a}");
            assert!(ok_a.contains("X-App: app-a"), "expected X-App: app-a, got: {ok_a}");
            assert!(
                ok_a.contains(";celld-app=app-a"),
                "expected Contact header tagged with ;celld-app=app-a, got: {ok_a}"
            );

            // 2. ACK stops 200 OK retransmission
            let ack_a = format!(
                "ACK sip:echo@{listen_addr};celld-app=app-a SIP/2.0\r\nVia: SIP/2.0/UDP {uac_addr};branch=z9hG4bK-ma-ack1;rport\r\nFrom: <sip:uac@test>;tag=ma1\r\nTo: <sip:echo@a.sip.local>;tag=uas1\r\nCall-ID: call-ma-a1\r\nCSeq: 1 ACK\r\nContent-Length: 0\r\n\r\n"
            );
            uac.send_to(ack_a.as_bytes(), listen_addr).await.unwrap();

            // 3. In-dialog BYE with IP-only URI (no ;celld-app=) still routes to app-a via Call-ID affinity
            let bye_a = format!(
                "BYE sip:echo@{listen_addr} SIP/2.0\r\nVia: SIP/2.0/UDP {uac_addr};branch=z9hG4bK-ma-bye1;rport\r\nFrom: <sip:uac@test>;tag=ma1\r\nTo: <sip:echo@127.0.0.1>;tag=uas1\r\nCall-ID: call-ma-a1\r\nCSeq: 2 BYE\r\nContent-Length: 0\r\n\r\n"
            );
            uac.send_to(bye_a.as_bytes(), listen_addr).await.unwrap();
            let bye_ok = recv_udp_final_sip_response(&uac, std::time::Duration::from_secs(3)).await;
            assert!(bye_ok.starts_with("SIP/2.0 200"), "expected 200 OK for BYE, got: {bye_ok}");
            assert!(bye_ok.contains("X-App: app-a"), "expected BYE routed to app-a, got: {bye_ok}");

            // 4. Unmatched domain -> 404 Not Found
            let invite_unknown = format!(
                "INVITE sip:echo@unknown.sip.local SIP/2.0\r\nVia: SIP/2.0/UDP {uac_addr};branch=z9hG4bK-ma-404;rport\r\nFrom: <sip:uac@test>;tag=ma2\r\nTo: <sip:echo@unknown.sip.local>\r\nCall-ID: call-ma-404\r\nCSeq: 1 INVITE\r\nContent-Length: 0\r\n\r\n"
            );
            uac.send_to(invite_unknown.as_bytes(), listen_addr).await.unwrap();
            let resp_404 = recv_udp_final_sip_response(&uac, std::time::Duration::from_secs(3)).await;
            assert!(resp_404.starts_with("SIP/2.0 404"), "expected 404 Not Found, got: {resp_404}");
        });
    }
}

