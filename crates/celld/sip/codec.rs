// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! SIP message codec: parse, serialize, and the Via/CSeq/dialog header helpers.

use super::{SipRequestWire, SipResponseWire};
use anyhow::{anyhow, Context, Result};
use celld_logic::sip;
use rand::RngCore;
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
    Ok(headers)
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
// Header & RFC 3261 message synthesis helpers
// ---------------------------------------------------------------------------

#[cfg(test)]
pub(super) fn build_synthetic_response(
    req: &rsip::Request,
    status: u16,
    add_to_tag: bool,
    extra_headers: &[(&str, &str)],
) -> Vec<u8> {
    build_wire_synthetic_response(&request_to_wire(req, 0), status, add_to_tag, extra_headers)
}

pub(super) fn build_wire_synthetic_response_wire(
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

pub(super) fn build_wire_synthetic_response(
    req: &SipRequestWire,
    status: u16,
    add_to_tag: bool,
    extra_headers: &[(&str, &str)],
) -> Vec<u8> {
    let wire = build_wire_synthetic_response_wire(req, status, "", add_to_tag, extra_headers);
    serialize_wire_response(&wire)
        .unwrap_or_else(|_| format!("SIP/2.0 {status}\r\nContent-Length: 0\r\n\r\n").into_bytes())
}

pub(super) fn build_ack_for_non_2xx(invite_bytes: &[u8], resp_bytes: &[u8]) -> Option<Vec<u8>> {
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

pub(super) fn extract_wire_via_details(headers: &[(String, String)]) -> (String, Option<u16>, bool, String) {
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

pub(super) fn apply_wire_via_fixup(headers: &mut [(String, String)], fixup: &sip::ViaFixup) {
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

pub(super) fn extract_wire_response_keys(headers: &[(String, String)]) -> (String, String) {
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

pub(super) fn extract_wire_call_id_and_cseq_num(headers: &[(String, String)]) -> Option<(String, u32)> {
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
