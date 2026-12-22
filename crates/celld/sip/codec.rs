// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! SIP message codec: parse, serialize, and the Via/CSeq/dialog header helpers.

use super::{SipRequestWire, SipResponseWire};
use anyhow::{anyhow, Context, Result};
use celld_logic::sip;
use std::convert::TryInto;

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
        ..Default::default()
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
        peer: None,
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

pub(super) enum ParsedSipMessage {
    Request(SipRequestWire),
    Response(SipResponseWire),
}

pub(super) fn default_reason_phrase(status: u16) -> &'static str {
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
        420 => "Bad Extension",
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

pub(super) fn parse_wire_headers<'a>(lines: impl Iterator<Item = &'a str>) -> Result<Vec<(String, String)>> {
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
    // One entry per hop, so everything downstream can take the first or reverse
    // the order without parsing lists again.
    if headers.iter().any(|(name, val)| is_hop_list(name) && val.contains(',')) {
        headers = headers
            .into_iter()
            .flat_map(|(name, val)| {
                let values = if is_hop_list(&name) {
                    sip::split_header_list(&val).into_iter().map(str::to_string).collect()
                } else {
                    vec![val]
                };
                values.into_iter().map(move |val| (name.clone(), val))
            })
            .collect();
    }
    Ok(headers)
}

fn is_hop_list(name: &str) -> bool {
    ["via", "route", "record-route"].iter().any(|full| is_header(name, full))
}

/// Whether `name` is the header `full`, written out or in compact form (RFC 3261 §7.3.3).
pub(super) fn is_header(name: &str, full: &str) -> bool {
    let compact = match full {
        "via" => "v",
        "from" => "f",
        "to" => "t",
        "call-id" => "i",
        "contact" => "m",
        "content-length" => "l",
        _ => full,
    };
    let name = name.trim();
    name.eq_ignore_ascii_case(full) || name.eq_ignore_ascii_case(compact)
}

/// Every value of the header `full`, which is lowercase and not compact.
pub(super) fn header_values<'a>(
    headers: &'a [(String, String)],
    full: &'a str,
) -> impl DoubleEndedIterator<Item = &'a str> {
    headers
        .iter()
        .filter(move |(name, _)| is_header(name, full))
        .map(|(_, val)| val.trim())
}

pub(super) fn header<'a>(headers: &'a [(String, String)], full: &'a str) -> Option<&'a str> {
    header_values(headers, full).next()
}

/// The `tag` parameter of a From or To value.
pub(super) fn tag_param(value: &str) -> Option<&str> {
    let params = match value.rfind('>') {
        Some(end) => &value[end + 1..],
        None => value,
    };
    params.split(';').skip(1).find_map(|param| {
        let (name, tag) = param.split_once('=')?;
        name.trim().eq_ignore_ascii_case("tag").then_some(tag.trim())
    })
}

/// The URI inside a name-addr such as `"Bob" <sip:bob@host>;tag=1`.
fn header_uri(value: &str) -> &str {
    match value.split_once('<') {
        Some((_, tail)) => tail.split('>').next().unwrap_or(tail),
        None => value.split(';').next().unwrap_or(value),
    }
    .trim()
}

/// RFC 3261 + RFC 5118 wire parser supporting bracketed IPv6 SIP URIs and Via
/// headers (e.g. `sip:[fdaa:...]:5060`), avoiding `rsip`'s colon-splitting bug.
pub(super) fn parse_wire_message(bytes: &[u8]) -> Result<ParsedSipMessage> {
    let hdr_end = bytes
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| anyhow!("SIP message missing CRLFCRLF header terminator"))?;
    let hdr_str = std::str::from_utf8(&bytes[..hdr_end])
        .context("SIP headers are not valid UTF-8")?;
    // Half a line end is a whole one to some systems that a header may be sent on to.
    anyhow::ensure!(!hdr_str.split("\r\n").any(contains_crlf), "half a line end in the SIP headers");
    let mut lines = hdr_str.split("\r\n");
    let start_line = lines
        .next()
        .map(str::trim_end)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| anyhow!("empty SIP start line"))?;
    let headers = parse_wire_headers(lines)?;

    let raw_body = &bytes[hdr_end + 4..];
    let body = match sip::parse_content_length(&bytes[..hdr_end]).map_err(|err| anyhow!("{err}"))? {
        // What follows in the same datagram is not part of the message.
        Some(len) => raw_body.get(..len).context("SIP message shorter than its Content-Length")?,
        None => raw_body,
    }
    .to_vec();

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
            peer: None,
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
        ..Default::default()
    }))
}

pub(super) fn contains_crlf(s: &str) -> bool {
    s.bytes().any(|b| b == b'\r' || b == b'\n')
}

pub(super) fn serialize_wire_request(wire: &SipRequestWire) -> Result<Vec<u8>> {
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
    for (name, val) in &wire.headers {
        let name_clean = name.trim();
        if name_clean.is_empty() || contains_crlf(name_clean) || contains_crlf(val) {
            anyhow::bail!("invalid SIP header {name:?}");
        }
        // Ours is below. The one of a forwarded message is for its old body.
        if is_header(name_clean, "content-length") {
            continue;
        }
        let _ = write!(out, "{name_clean}: {val}\r\n");
    }
    let _ = write!(out, "Content-Length: {}\r\n", wire.body.len());
    out.extend_from_slice(b"\r\n");
    out.extend_from_slice(&wire.body);
    Ok(out)
}

pub(super) fn serialize_wire_response(wire: &SipResponseWire) -> Result<Vec<u8>> {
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
        // Ours is below. The one of a forwarded message is for its old body.
        if is_header(name_clean, "content-length") {
            continue;
        }
        let _ = write!(out, "{name_clean}: {val_clean}\r\n");
    }
    let _ = write!(out, "Content-Length: {}\r\n", wire.body.len());
    out.extend_from_slice(b"\r\n");
    out.extend_from_slice(&wire.body);
    Ok(out)
}

// ---------------------------------------------------------------------------
// Messages the runtime makes itself
// ---------------------------------------------------------------------------

#[cfg(test)]
pub(super) fn build_synthetic_response(
    req: &rsip::Request,
    status: u16,
    extra_headers: &[(&str, &str)],
) -> Vec<u8> {
    let mut wire = request_to_wire(req, 0);
    wire.to_tag = Some("test".to_string());
    build_wire_synthetic_response(&wire, status, extra_headers)
}

/// A response to `req` with no body. Its To tag is `req.to_tag`, so that every
/// response the runtime makes for one request belongs to the same dialog.
pub(super) fn build_wire_synthetic_response_wire(
    req: &SipRequestWire,
    status: u16,
    extra_headers: &[(&str, &str)],
) -> SipResponseWire {
    let mut response = SipResponseWire {
        status,
        reason: String::new(),
        headers: extra_headers
            .iter()
            .map(|(name, value)| (name.to_string(), value.to_string()))
            .collect(),
        body: Vec::new(),
        peer: None,
    };
    complete_response(&mut response, req);
    response
}

/// Add what every response must repeat from its request (RFC 3261 §8.2.6.2) and
/// `response` does not have. `new SipResponse(200)` starts without any of it.
pub(super) fn complete_response(response: &mut SipResponseWire, req: &SipRequestWire) {
    let mut repeated = Vec::new();
    for (full, name) in [
        ("via", "Via"),
        ("from", "From"),
        ("to", "To"),
        ("call-id", "Call-ID"),
        ("cseq", "CSeq"),
    ] {
        if header(&response.headers, full).is_some() {
            continue;
        }
        for value in header_values(&req.headers, full) {
            let value = match &req.to_tag {
                Some(tag) if full == "to" && response.status > 100 => with_tag(value, tag),
                _ => value.to_string(),
            };
            repeated.push((name.to_string(), value));
            if full != "via" {
                break;
            }
        }
    }
    response.headers.splice(0..0, repeated);
}

fn with_tag(value: &str, tag: &str) -> String {
    match tag_param(value) {
        Some(_) => value.to_string(),
        None => format!("{value};tag={tag}"),
    }
}

pub(super) fn build_wire_synthetic_response(
    req: &SipRequestWire,
    status: u16,
    extra_headers: &[(&str, &str)],
) -> Vec<u8> {
    let wire = build_wire_synthetic_response_wire(req, status, extra_headers);
    serialize_wire_response(&wire)
        .unwrap_or_else(|_| format!("SIP/2.0 {status}\r\nContent-Length: 0\r\n\r\n").into_bytes())
}

fn runtime_request(method: &str, uri: &str, headers: Vec<(&str, String)>) -> SipRequestWire {
    SipRequestWire {
        method: method.to_string(),
        uri: uri.to_string(),
        version: "SIP/2.0".to_string(),
        headers: headers
            .into_iter()
            .map(|(name, val)| (name.to_string(), val))
            .collect(),
        ..Default::default()
    }
}

/// A request that shares the INVITE's Via branch: its CANCEL, or the ACK for a
/// non-2xx (RFC 3261 §9.1, §17.1.1.3). It follows the INVITE's Route headers.
fn build_invite_companion(invite: &SipRequestWire, method: &str, to: &str) -> SipRequestWire {
    let from_invite = |full| header(&invite.headers, full).unwrap_or_default().to_string();
    let cseq = extract_wire_call_id_and_cseq_num(&invite.headers).map_or(1, |(_, cseq)| cseq);
    let mut headers = vec![
        ("Via", from_invite("via")),
        ("From", from_invite("from")),
        ("To", to.to_string()),
        ("Call-ID", from_invite("call-id")),
        ("CSeq", format!("{cseq} {method}")),
        ("Max-Forwards", "70".to_string()),
    ];
    for route in header_values(&invite.headers, "route") {
        headers.push(("Route", route.to_string()));
    }
    runtime_request(method, &invite.uri, headers)
}

pub(super) fn build_ack_for_non_2xx(invite: &[u8], response: &[u8]) -> Option<Vec<u8>> {
    let invite = parse_request(invite)?;
    let response = parse_response(response)?;
    let to = header(&response.headers, "to")?;
    serialize_wire_request(&build_invite_companion(&invite, "ACK", to)).ok()
}

pub(super) fn build_cancel(invite: &[u8]) -> Option<SipRequestWire> {
    let invite = parse_request(invite)?;
    let to = header(&invite.headers, "to")?;
    Some(build_invite_companion(&invite, "CANCEL", to))
}

/// One side of a call, enough to send a request inside it.
struct Dialog<'a> {
    call_id: &'a str,
    local: String,
    remote: &'a str,
    remote_target: &'a str,
    route_set: Vec<String>,
}

impl Dialog<'_> {
    /// Returns the request, and where to send it when a route decides that.
    fn request(
        &self,
        method: &str,
        cseq: u32,
        reason: Option<&str>,
    ) -> (SipRequestWire, Option<String>) {
        let routed = sip::route_request(&self.route_set, self.remote_target);
        let mut headers = vec![
            ("From", self.local.clone()),
            ("To", self.remote.to_string()),
            ("Call-ID", self.call_id.to_string()),
            ("CSeq", format!("{cseq} {method}")),
            ("Max-Forwards", "70".to_string()),
        ];
        headers.extend(routed.routes.into_iter().map(|route| ("Route", route)));
        headers.extend(reason.map(|reason| ("Reason", reason.to_string())));
        (
            runtime_request(method, &routed.request_uri, headers),
            routed.next_hop,
        )
    }
}

/// The ACK and BYE that end a call which was answered but is not wanted.
pub(super) struct Hangup {
    pub(super) ack: SipRequestWire,
    pub(super) bye: SipRequestWire,
    pub(super) next_hop: Option<String>,
}

/// Hang up on the 2xx `response` to our own `invite`.
pub(super) fn build_answer_hangup(invite: &[u8], response: &[u8]) -> Option<Hangup> {
    let invite = parse_request(invite)?;
    let response = parse_response(response)?;
    let (call_id, cseq) = extract_wire_call_id_and_cseq_num(&invite.headers)?;
    let dialog = Dialog {
        call_id: &call_id,
        local: header(&invite.headers, "from")?.to_string(),
        remote: header(&response.headers, "to")?,
        remote_target: header(&response.headers, "contact").map_or(&*invite.uri, header_uri),
        // The caller sees the recorded route in reverse (RFC 3261 §12.1.2).
        route_set: header_values(&response.headers, "record-route")
            .rev()
            .map(str::to_string)
            .collect(),
    };
    let (ack, next_hop) = dialog.request("ACK", cseq, None);
    let (bye, _) = dialog.request("BYE", cseq.saturating_add(1), Some(CALL_NOT_WANTED));
    Some(Hangup { ack, bye, next_hop })
}

const CALL_NOT_WANTED: &str = "SIP ;cause=487 ;text=\"Call no longer wanted\"";
const RING_TIMEOUT: &str = "SIP ;cause=408 ;text=\"Ring timeout\"";
const ACK_TIMEOUT: &str = "SIP ;cause=408 ;text=\"ACK timeout\"";
const NODE_STOPPING: &str = "SIP ;cause=503 ;text=\"Node stopping\"";
const ANSWERED_TOO_LATE: &str = "SIP ;cause=487 ;text=\"Answered after the caller gave up\"";

/// Why the runtime reports the end of a call to the Worker.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Ending {
    RingTimeout,
    AckTimeout,
    /// The Worker returned a 2xx that could not be sent any more.
    AnsweredTooLate,
    /// The node stops while the phone still rings.
    NodeStopping,
}

/// Our CSeq space in a call we answered is separate from the peer's, and the
/// application may have used some of it. This is above anything it plausibly sent.
const ACK_TIMEOUT_CSEQ: u32 = 1_000_000;

/// The BYE to a caller who never acknowledged our 2xx to `invite`, and where a
/// route says to send it.
pub(super) fn build_ack_timeout_bye(
    invite: &SipRequestWire,
) -> Option<(SipRequestWire, Option<String>)> {
    let to = header(&invite.headers, "to")?;
    let from = header(&invite.headers, "from")?;
    let dialog = Dialog {
        call_id: header(&invite.headers, "call-id")?,
        // A re-INVITE already has our tag.
        local: invite.to_tag.as_ref().map_or(to.to_string(), |tag| with_tag(to, tag)),
        remote: from,
        remote_target: header_uri(header(&invite.headers, "contact").unwrap_or(from)),
        route_set: header_values(&invite.headers, "record-route")
            .map(str::to_string)
            .collect(),
    };
    Some(dialog.request("BYE", ACK_TIMEOUT_CSEQ, Some(ACK_TIMEOUT)))
}

/// What the Worker sees when the runtime ends a call: the CANCEL or BYE that the
/// caller would have sent.
pub(super) fn build_synthetic_ending(invite: &SipRequestWire, ending: Ending) -> SipRequestWire {
    let from_invite = |full| header(&invite.headers, full).unwrap_or_default().to_string();
    let cseq = extract_wire_call_id_and_cseq_num(&invite.headers).map_or(1, |(_, cseq)| cseq);
    let answered = matches!(ending, Ending::AckTimeout | Ending::AnsweredTooLate);
    let (method, cseq, reason) = match ending {
        Ending::RingTimeout => ("CANCEL", cseq, RING_TIMEOUT),
        Ending::NodeStopping => ("CANCEL", cseq, NODE_STOPPING),
        Ending::AckTimeout => ("BYE", cseq.saturating_add(1), ACK_TIMEOUT),
        Ending::AnsweredTooLate => ("BYE", cseq.saturating_add(1), ANSWERED_TOO_LATE),
    };
    let to = match &invite.to_tag {
        Some(tag) if answered => with_tag(&from_invite("to"), tag),
        _ => from_invite("to"),
    };
    let mut request = runtime_request(
        method,
        &invite.uri,
        vec![
            ("Via", from_invite("via")),
            ("From", from_invite("from")),
            ("To", to),
            ("Call-ID", from_invite("call-id")),
            ("CSeq", format!("{cseq} {method}")),
            ("Reason", reason.to_string()),
        ],
    );
    request.synthetic = true;
    // The To of a CANCEL has no tag, but the Worker still learns which it was.
    request.to_tag = invite.to_tag.clone().filter(|_| !answered);
    request
}

fn parse_request(bytes: &[u8]) -> Option<SipRequestWire> {
    match parse_wire_message(bytes) {
        Ok(ParsedSipMessage::Request(request)) => Some(request),
        _ => None,
    }
}

fn parse_response(bytes: &[u8]) -> Option<SipResponseWire> {
    match parse_wire_message(bytes) {
        Ok(ParsedSipMessage::Response(response)) => Some(response),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// Header helpers
// ---------------------------------------------------------------------------

pub(super) fn parse_via_host_port(hp: &str) -> (String, Option<u16>) {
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

/// The parts of a request's top Via that decide its transaction and response path.
pub(super) struct TopVia {
    pub(super) host: String,
    pub(super) port: Option<u16>,
    pub(super) has_rport: bool,
    /// Empty when the sender gave none, as RFC 2543 clients may.
    pub(super) branch: String,
}

pub(super) fn top_via(headers: &[(String, String)]) -> TopVia {
    let via = header(headers, "via").unwrap_or_default();
    let mut parts = via.split(';');
    let sent_by = parts.next().unwrap_or_default().trim();
    let (host, port) = parse_via_host_port(sent_by.rsplit(char::is_whitespace).next().unwrap_or_default());
    TopVia {
        host,
        port,
        has_rport: parts.any(|param| is_param(param, "rport")),
        branch: extract_branch_param(via).unwrap_or_default(),
    }
}

fn is_param(param: &str, name: &str) -> bool {
    param
        .split('=')
        .next()
        .is_some_and(|found| found.trim().eq_ignore_ascii_case(name))
}

/// Record where the request really came from in its top Via. Values the sender
/// wrote are dropped, because responses are routed by them.
pub(super) fn apply_wire_via_fixup(headers: &mut [(String, String)], fixup: &sip::ViaFixup) {
    let Some((_, via)) = headers.iter_mut().find(|(name, _)| is_header(name, "via")) else {
        return;
    };
    let mut fixed: Vec<String> = via
        .split(';')
        .filter(|param| !is_param(param, "received") && !is_param(param, "rport"))
        .map(|param| param.trim().to_string())
        .collect();
    if let Some(received) = fixup.received {
        fixed.push(format!("received={received}"));
    }
    if let Some(rport) = fixup.rport {
        fixed.push(format!("rport={rport}"));
    }
    *via = fixed.join(";");
}

pub(super) fn extract_branch_param(via_value: &str) -> Option<String> {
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

pub(super) fn extract_wire_via_branch(headers: &[(String, String)]) -> Option<String> {
    header(headers, "via").and_then(extract_branch_param)
}

pub(super) fn decimal_digits(mut n: usize) -> usize {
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

pub(super) fn estimate_wire_request_len(wire: &SipRequestWire) -> usize {
    let start_line = wire.method.len() + 1 + wire.uri.len() + 1 + 7 + 2;
    let headers: usize = wire
        .headers
        .iter()
        .filter(|(name, _)| !is_header(name, "content-length"))
        .map(|(name, val)| name.len() + 2 + val.len() + 2)
        .sum();
    // "Content-Length: " (16) + digits + "\r\n" (2)
    let content_length = 18 + decimal_digits(wire.body.len());
    start_line + headers + content_length + 2 + wire.body.len()
}

/// The branch and CSeq method that match a response to its transaction.
pub(super) fn extract_wire_response_keys(headers: &[(String, String)]) -> (String, String) {
    let method = header(headers, "cseq")
        .and_then(|cseq| cseq.split_whitespace().nth(1))
        .unwrap_or_default()
        .to_ascii_uppercase();
    (extract_wire_via_branch(headers).unwrap_or_default(), method)
}

pub(super) fn extract_wire_call_id_and_cseq_num(
    headers: &[(String, String)],
) -> Option<(String, u32)> {
    let call_id = header(headers, "call-id")?.to_string();
    let cseq = header(headers, "cseq")?.split_whitespace().next()?.parse().ok()?;
    Some((call_id, cseq))
}

/// Whether a request has what its transaction and every answer to it need, once
/// each. If there were two, another system could go by the other one.
pub(super) fn check_wire_request(request: &SipRequestWire) -> Result<()> {
    for name in ["from", "to", "call-id", "cseq"] {
        let mut values = header_values(&request.headers, name);
        anyhow::ensure!(values.next().is_some_and(|value| !value.is_empty()), "no {name}");
        anyhow::ensure!(values.next().is_none(), "more than one {name}");
    }
    anyhow::ensure!(!top_via(&request.headers).host.is_empty(), "no Via");
    let (_, method) = extract_wire_response_keys(&request.headers);
    anyhow::ensure!(
        extract_wire_call_id_and_cseq_num(&request.headers).is_some()
            && method.eq_ignore_ascii_case(&request.method),
        "a CSeq that does not fit the request"
    );
    anyhow::ensure!(!request.uri.contains(['<', '>', '"']), "a request URI in brackets");
    Ok(())
}
