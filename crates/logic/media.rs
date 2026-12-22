// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Pure sans-IO SDP parsing/negotiation, RTP source latch, SRTP replay window, RTCP parsing,
//! and RTP port-pool state machine.

use std::collections::BTreeSet;
use std::net::{IpAddr, SocketAddr};

pub const SRTP_SUITE_AES_CM_128_HMAC_SHA1_80: &str = "AES_CM_128_HMAC_SHA1_80";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum MediaCodec {
    Pcmu,
    Pcma,
}

impl MediaCodec {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pcmu => "pcmu",
            Self::Pcma => "pcma",
        }
    }

    pub fn sdp_name(self) -> &'static str {
        match self {
            Self::Pcmu => "PCMU",
            Self::Pcma => "PCMA",
        }
    }

    pub fn static_payload_type(self) -> u8 {
        match self {
            Self::Pcmu => 0,
            Self::Pcma => 8,
        }
    }

    pub fn clock_rate(self) -> u32 {
        8000
    }

    pub fn parse(name: &str) -> Option<Self> {
        match name.trim().to_ascii_lowercase().as_str() {
            "pcmu" | "g711u" => Some(Self::Pcmu),
            "pcma" | "g711a" => Some(Self::Pcma),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MediaDirection {
    SendRecv,
    SendOnly,
    RecvOnly,
    Inactive,
}

impl MediaDirection {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::SendRecv => "sendrecv",
            Self::SendOnly => "sendonly",
            Self::RecvOnly => "recvonly",
            Self::Inactive => "inactive",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "sendrecv" => Some(Self::SendRecv),
            "sendonly" => Some(Self::SendOnly),
            "recvonly" => Some(Self::RecvOnly),
            "inactive" => Some(Self::Inactive),
            _ => None,
        }
    }

    /// The corresponding local direction given the peer's advertised direction.
    pub fn peer_perspective(self) -> Self {
        match self {
            Self::SendRecv => Self::SendRecv,
            Self::SendOnly => Self::RecvOnly,
            Self::RecvOnly => Self::SendOnly,
            Self::Inactive => Self::Inactive,
        }
    }

    pub fn can_send(self) -> bool {
        matches!(self, Self::SendRecv | Self::SendOnly)
    }

    pub fn can_recv(self) -> bool {
        matches!(self, Self::SendRecv | Self::RecvOnly)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SrtpMode {
    Disabled,
    Optional,
    Required,
}

impl SrtpMode {
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "disabled" | "off" | "none" => Some(Self::Disabled),
            "optional" => Some(Self::Optional),
            "required" | "on" => Some(Self::Required),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SrtpCryptoAttr {
    pub tag: u32,
    pub suite: String,
    pub key_b64: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RtpMap {
    pub pt: u8,
    pub name: String,
    pub clock_rate: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParsedSdp {
    pub origin: Option<String>,
    pub session_name: Option<String>,
    pub connection: Option<String>,
    pub audio_port: u16,
    pub proto: String,
    pub payload_types: Vec<u8>,
    pub rtpmaps: Vec<RtpMap>,
    pub fmtps: Vec<(u8, String)>,
    pub cryptos: Vec<SrtpCryptoAttr>,
    pub ptime_ms: Option<u32>,
    pub rtcp_mux: bool,
    pub rtcp_port: Option<u16>,
    pub direction: MediaDirection,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NegotiatedSdp {
    pub remote_addr: Option<String>,
    pub remote_rtcp_addr: Option<String>,
    pub codec: MediaCodec,
    pub payload_type: u8,
    pub dtmf_payload_type: Option<u8>,
    pub srtp_active: bool,
    pub remote_crypto: Option<SrtpCryptoAttr>,
    pub rtcp_mux: bool,
    pub direction: MediaDirection,
    pub ptime_ms: Option<u32>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SdpBuildParams<'a> {
    pub origin_user: &'a str,
    pub session_id: u64,
    pub session_version: u64,
    pub session_name: &'a str,
    pub local_ip: &'a str,
    pub local_port: u16,
    pub rtcp_port: u16,
    pub rtcp_mux: bool,
    pub codecs: &'a [(MediaCodec, u8)],
    pub dtmf_pt: Option<u8>,
    pub ptime_ms: u32,
    pub direction: MediaDirection,
    pub srtp_crypto: Option<(u32, &'a str)>,
}

fn parse_connection_line(val: &str) -> Result<String, String> {
    // c=<nettype> <addrtype> <connection-address>[/<ttl>[/<num>]]
    let mut parts = val.split_whitespace();
    let nettype = parts.next().ok_or("invalid c= line: missing nettype")?;
    let addrtype = parts.next().ok_or("invalid c= line: missing addrtype")?;
    let addr = parts.next().ok_or("invalid c= line: missing address")?;
    if !nettype.eq_ignore_ascii_case("IN")
        || (!addrtype.eq_ignore_ascii_case("IP4") && !addrtype.eq_ignore_ascii_case("IP6"))
    {
        return Err(format!("unsupported c= address type: {nettype} {addrtype}"));
    }
    let bare = addr.split('/').next().unwrap_or(addr).trim();
    if bare.is_empty() {
        return Err("invalid c= line: empty address".to_string());
    }
    Ok(bare.to_string())
}

fn parse_rtpmap_line(val: &str) -> Option<RtpMap> {
    // a=rtpmap:<payload type> <encoding name>/<clock rate>[/<encoding parameters>]
    let (pt_str, rest) = val.trim().split_once(char::is_whitespace)?;
    let pt: u8 = pt_str.trim().parse().ok()?;
    let mut parts = rest.trim().split('/');
    let name = parts.next()?.trim().to_string();
    let clock_rate: u32 = parts.next()?.trim().parse().ok()?;
    Some(RtpMap {
        pt,
        name,
        clock_rate,
    })
}

fn parse_crypto_line(val: &str) -> Option<SrtpCryptoAttr> {
    // a=crypto:<tag> <crypto-suite> inline:<key-params>[|<lifetime>|<mki>] ...
    let mut parts = val.split_whitespace();
    let tag: u32 = parts.next()?.parse().ok()?;
    let suite = parts.next()?.to_string();
    let key_params = parts.next()?;
    let inline = key_params
        .strip_prefix("inline:")
        .or_else(|| key_params.strip_prefix("INLINE:"))?;
    let key_b64 = inline.split('|').next()?.trim().to_string();
    if key_b64.is_empty() {
        return None;
    }
    Some(SrtpCryptoAttr {
        tag,
        suite,
        key_b64,
    })
}

pub fn format_host_port(ip: &str, port: u16) -> String {
    if ip.contains(':') && !ip.starts_with('[') {
        format!("[{ip}]:{port}")
    } else {
        format!("{ip}:{port}")
    }
}

pub fn parse_sdp(sdp: &str) -> Result<ParsedSdp, String> {
    let mut origin: Option<String> = None;
    let mut session_name: Option<String> = None;
    let mut session_connection: Option<String> = None;
    let mut session_direction = MediaDirection::SendRecv;

    let mut in_audio = false;
    let mut saw_audio = false;
    let mut audio_port: u16 = 0;
    let mut proto = String::new();
    let mut payload_types: Vec<u8> = Vec::new();
    let mut media_connection: Option<String> = None;
    let mut rtpmaps: Vec<RtpMap> = Vec::new();
    let mut fmtps: Vec<(u8, String)> = Vec::new();
    let mut cryptos: Vec<SrtpCryptoAttr> = Vec::new();
    let mut ptime_ms: Option<u32> = None;
    let mut rtcp_mux = false;
    let mut rtcp_port: Option<u16> = None;
    let mut media_direction: Option<MediaDirection> = None;

    for raw_line in sdp.lines() {
        let line = raw_line.trim_end_matches('\r').trim();
        if line.is_empty() {
            continue;
        }
        let Some((tag, val)) = line.split_once('=') else {
            continue;
        };
        match tag {
            "o" if !saw_audio => {
                origin = Some(val.trim().to_string());
            }
            "s" if !saw_audio => {
                session_name = Some(val.trim().to_string());
            }
            "m" => {
                let mut parts = val.split_whitespace();
                let media_type = parts.next().unwrap_or("");
                if media_type.eq_ignore_ascii_case("audio") && !saw_audio {
                    saw_audio = true;
                    in_audio = true;
                    let port_str = parts.next().ok_or("SDP m=audio missing port")?;
                    let base_port = port_str.split('/').next().unwrap_or(port_str);
                    audio_port = base_port
                        .parse::<u16>()
                        .map_err(|_| format!("invalid SDP audio port: {port_str}"))?;
                    proto = parts.next().ok_or("SDP m=audio missing proto")?.to_string();
                    for fmt in parts {
                        if let Ok(pt) = fmt.parse::<u8>() {
                            payload_types.push(pt);
                        }
                    }
                } else {
                    in_audio = false;
                }
            }
            "c" => {
                let addr = parse_connection_line(val)?;
                if in_audio {
                    media_connection = Some(addr);
                } else if !saw_audio {
                    session_connection = Some(addr);
                }
            }
            "a" => {
                let attr = val.trim();
                if let Some(dir) = MediaDirection::parse(attr) {
                    if in_audio {
                        media_direction = Some(dir);
                    } else if !saw_audio {
                        session_direction = dir;
                    }
                    continue;
                }
                if !in_audio {
                    continue;
                }
                if attr.eq_ignore_ascii_case("rtcp-mux") {
                    rtcp_mux = true;
                } else if let Some(rest) = attr.strip_prefix("rtpmap:") {
                    if let Some(rm) = parse_rtpmap_line(rest) {
                        rtpmaps.push(rm);
                    }
                } else if let Some(rest) = attr.strip_prefix("fmtp:") {
                    if let Some((pt_s, params)) = rest.trim().split_once(char::is_whitespace) {
                        if let Ok(pt) = pt_s.parse::<u8>() {
                            fmtps.push((pt, params.trim().to_string()));
                        }
                    }
                } else if let Some(rest) = attr.strip_prefix("crypto:") {
                    if let Some(c) = parse_crypto_line(rest) {
                        cryptos.push(c);
                    }
                } else if let Some(rest) = attr.strip_prefix("ptime:") {
                    if let Ok(ms) = rest.trim().parse::<u32>() {
                        if ms > 0 {
                            ptime_ms = Some(ms);
                        }
                    }
                } else if let Some(rest) = attr.strip_prefix("rtcp:") {
                    if let Some(port_s) = rest.split_whitespace().next() {
                        if let Ok(p) = port_s.parse::<u16>() {
                            rtcp_port = Some(p);
                        }
                    }
                }
            }
            _ => {}
        }
    }

    if !saw_audio {
        return Err("SDP contains no m=audio section".to_string());
    }

    Ok(ParsedSdp {
        origin,
        session_name,
        connection: media_connection.or(session_connection),
        audio_port,
        proto,
        payload_types,
        rtpmaps,
        fmtps,
        cryptos,
        ptime_ms,
        rtcp_mux,
        rtcp_port,
        direction: media_direction.unwrap_or(session_direction),
    })
}

fn find_codec_pt(remote: &ParsedSdp, codec: MediaCodec) -> Option<u8> {
    for &pt in &remote.payload_types {
        if let Some(rm) = remote.rtpmaps.iter().find(|r| r.pt == pt) {
            if MediaCodec::parse(&rm.name) == Some(codec) && rm.clock_rate == codec.clock_rate() {
                return Some(pt);
            }
        } else if pt == codec.static_payload_type() {
            return Some(pt);
        }
    }
    None
}

fn find_dtmf_pt(remote: &ParsedSdp) -> Option<u8> {
    for &pt in &remote.payload_types {
        if let Some(rm) = remote.rtpmaps.iter().find(|r| r.pt == pt) {
            if rm.name.eq_ignore_ascii_case("telephone-event") && rm.clock_rate == 8000 {
                return Some(pt);
            }
        }
    }
    None
}

fn is_savp_proto(proto: &str) -> bool {
    let upper = proto.to_ascii_uppercase();
    upper.contains("SAVP")
}

fn select_srtp(
    remote: &ParsedSdp,
    local_srtp: SrtpMode,
) -> Result<(bool, Option<SrtpCryptoAttr>), String> {
    let compatible = remote
        .cryptos
        .iter()
        .find(|c| c.suite.eq_ignore_ascii_case(SRTP_SUITE_AES_CM_128_HMAC_SHA1_80))
        .cloned();
    let remote_savp = is_savp_proto(&remote.proto);

    match local_srtp {
        SrtpMode::Disabled => {
            if remote_savp {
                return Err(format!(
                    "remote SDP requires SRTP ({}) but local SRTP is disabled",
                    remote.proto
                ));
            }
            Ok((false, None))
        }
        SrtpMode::Optional => {
            if let Some(crypto) = compatible {
                Ok((true, Some(crypto)))
            } else if remote_savp {
                Err(format!(
                    "remote SDP uses {} without a supported a=crypto ({SRTP_SUITE_AES_CM_128_HMAC_SHA1_80})",
                    remote.proto
                ))
            } else {
                Ok((false, None))
            }
        }
        SrtpMode::Required => {
            if let Some(crypto) = compatible {
                Ok((true, Some(crypto)))
            } else {
                Err(format!(
                    "SRTP required, but remote SDP has no supported {SRTP_SUITE_AES_CM_128_HMAC_SHA1_80} a=crypto attribute"
                ))
            }
        }
    }
}

fn is_unspecified_ip(ip: &str) -> bool {
    ip.parse::<IpAddr>().is_ok_and(|ip| ip.is_unspecified())
}

fn negotiate_common(
    remote: &ParsedSdp,
    local_codecs: &[MediaCodec],
    local_srtp: SrtpMode,
    local_dtmf_pt: Option<u8>,
    local_rtcp_mux: bool,
) -> Result<NegotiatedSdp, String> {
    if remote.audio_port == 0 {
        return Err("remote SDP rejected audio stream (port 0)".to_string());
    }

    let mut chosen: Option<(MediaCodec, u8)> = None;
    for &codec in local_codecs {
        if let Some(pt) = find_codec_pt(remote, codec) {
            chosen = Some((codec, pt));
            break;
        }
    }
    let (codec, payload_type) = chosen.ok_or_else(|| {
        "no mutually supported audio codec in SDP (supported: PCMU, PCMA)".to_string()
    })?;

    let dtmf_payload_type = local_dtmf_pt.and_then(|_| find_dtmf_pt(remote));
    let (srtp_active, remote_crypto) = select_srtp(remote, local_srtp)?;
    let rtcp_mux = local_rtcp_mux && remote.rtcp_mux;

    // RFC 3264 section 8.4: an unspecified address puts the call on hold. Send nothing.
    let connection = remote
        .connection
        .as_deref()
        .filter(|ip| !is_unspecified_ip(ip));
    let held = remote.connection.is_some() && connection.is_none();
    let direction = match remote.direction.peer_perspective() {
        MediaDirection::SendRecv if held => MediaDirection::RecvOnly,
        MediaDirection::SendOnly if held => MediaDirection::Inactive,
        direction => direction,
    };

    let remote_addr = connection.map(|ip| format_host_port(ip, remote.audio_port));
    let remote_rtcp_addr = if rtcp_mux {
        remote_addr.clone()
    } else {
        let rtcp_p = remote
            .rtcp_port
            .unwrap_or_else(|| remote.audio_port.saturating_add(1));
        connection.map(|ip| format_host_port(ip, rtcp_p))
    };

    Ok(NegotiatedSdp {
        remote_addr,
        remote_rtcp_addr,
        codec,
        payload_type,
        dtmf_payload_type,
        srtp_active,
        remote_crypto,
        rtcp_mux,
        direction,
        ptime_ms: remote.ptime_ms,
    })
}

pub fn negotiate_offer(
    remote_offer: &ParsedSdp,
    local_codecs: &[MediaCodec],
    local_srtp: SrtpMode,
    local_dtmf_pt: Option<u8>,
    local_rtcp_mux: bool,
) -> Result<NegotiatedSdp, String> {
    negotiate_common(
        remote_offer,
        local_codecs,
        local_srtp,
        local_dtmf_pt,
        local_rtcp_mux,
    )
}

pub fn negotiate_answer(
    remote_answer: &ParsedSdp,
    offered_codecs: &[MediaCodec],
    local_srtp: SrtpMode,
    local_dtmf_pt: Option<u8>,
    local_rtcp_mux: bool,
) -> Result<NegotiatedSdp, String> {
    negotiate_common(
        remote_answer,
        offered_codecs,
        local_srtp,
        local_dtmf_pt,
        local_rtcp_mux,
    )
}

pub fn build_sdp(params: &SdpBuildParams<'_>) -> String {
    let ip_type = if params.local_ip.contains(':') {
        "IP6"
    } else {
        "IP4"
    };
    let proto = if params.srtp_crypto.is_some() {
        "RTP/SAVP"
    } else {
        "RTP/AVP"
    };

    let mut fmts = Vec::with_capacity(params.codecs.len() + 1);
    for &(_, pt) in params.codecs {
        fmts.push(pt.to_string());
    }
    if let Some(dtmf_pt) = params.dtmf_pt {
        fmts.push(dtmf_pt.to_string());
    }

    let mut lines = vec![
        "v=0".to_string(),
        format!(
            "o={} {} {} IN {} {}",
            params.origin_user,
            params.session_id,
            params.session_version,
            ip_type,
            params.local_ip
        ),
        format!("s={}", params.session_name),
        format!("c=IN {} {}", ip_type, params.local_ip),
        "t=0 0".to_string(),
        format!("m=audio {} {} {}", params.local_port, proto, fmts.join(" ")),
    ];

    for &(codec, pt) in params.codecs {
        lines.push(format!(
            "a=rtpmap:{} {}/{}",
            pt,
            codec.sdp_name(),
            codec.clock_rate()
        ));
    }
    if let Some(dtmf_pt) = params.dtmf_pt {
        lines.push(format!("a=rtpmap:{dtmf_pt} telephone-event/8000"));
        lines.push(format!("a=fmtp:{dtmf_pt} 0-16"));
    }
    if let Some((tag, key_b64)) = params.srtp_crypto {
        lines.push(format!(
            "a=crypto:{tag} {SRTP_SUITE_AES_CM_128_HMAC_SHA1_80} inline:{key_b64}"
        ));
    }
    lines.push(format!("a=ptime:{}", params.ptime_ms));
    if params.rtcp_mux {
        lines.push("a=rtcp-mux".to_string());
    } else {
        lines.push(format!("a=rtcp:{}", params.rtcp_port));
    }
    lines.push(format!("a={}", params.direction.as_str()));

    let mut out = lines.join("\r\n");
    out.push_str("\r\n");
    out
}

/// Deterministic RTP/RTCP port allocator for a configured inclusive port range.
#[derive(Clone, Debug)]
pub struct PortPoolState {
    start: u16,
    end: u16,
    cursor: u16,
    in_use: BTreeSet<u16>,
}

impl PortPoolState {
    pub fn new(start: u16, end: u16) -> Result<Self, String> {
        if start == 0 || start > end {
            return Err(format!("invalid media port range {start}-{end}"));
        }
        Ok(Self {
            start,
            end,
            cursor: start,
            in_use: BTreeSet::new(),
        })
    }

    pub fn in_use_count(&self) -> usize {
        self.in_use.len()
    }

    pub fn allocate(&mut self, even_pair: bool) -> Option<(u16, Option<u16>)> {
        let span = u32::from(self.end - self.start) + 1;
        for offset in 0..span {
            let candidate = self.start + ((u32::from(self.cursor - self.start) + offset) % span) as u16;
            if even_pair {
                if !candidate.is_multiple_of(2) || candidate >= self.end {
                    continue;
                }
                let rtcp = candidate + 1;
                if !self.in_use.contains(&candidate) && !self.in_use.contains(&rtcp) {
                    self.in_use.insert(candidate);
                    self.in_use.insert(rtcp);
                    self.cursor = if rtcp < self.end {
                        rtcp + 1
                    } else {
                        self.start
                    };
                    return Some((candidate, Some(rtcp)));
                }
            } else if !self.in_use.contains(&candidate) {
                self.in_use.insert(candidate);
                self.cursor = if candidate < self.end {
                    candidate + 1
                } else {
                    self.start
                };
                return Some((candidate, None));
            }
        }
        None
    }

    pub fn release(&mut self, rtp_port: u16, rtcp_port: Option<u16>) {
        self.in_use.remove(&rtp_port);
        if let Some(rtcp) = rtcp_port {
            self.in_use.remove(&rtcp);
        }
    }
}

/// How long the locked source must be quiet before its stream may continue from another
/// address, and how long a replaced address stays barred after a renegotiation.
pub const RTP_SILENCE_BEFORE_MOVE_MS: u64 = 1_000;

/// The furthest a stream may have advanced while silent (RFC 3550 `MAX_DROPOUT`).
const MAX_SEQUENCE_DROPOUT: u16 = 3_000;
/// The furthest behind a packet may be and still count as late (RFC 3550 `MAX_MISORDER`).
const MAX_SEQUENCE_MISORDER: u16 = 100;

/// Which unauthenticated sources may lock a [`SourceLatch`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SourcePolicy {
    /// The peer's RTP address from SDP. `None` when it gave none, as on a `c=0.0.0.0` hold.
    pub sdp: Option<SocketAddr>,
    /// The IP that SIP signalling came from. Any port will do, because a NAT picks it.
    pub signaling_ip: Option<IpAddr>,
    /// Accept any port on the SDP host, for a peer that sends and receives on different ports.
    pub any_sdp_port: bool,
    /// Accept the first source to arrive, whoever it is.
    pub any_source: bool,
}

/// What the latch needs to know about one RTP packet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RtpArrival {
    pub src: SocketAddr,
    pub ssrc: u32,
    pub sequence: u16,
    /// SRTP proved that the peer sent this packet.
    pub authenticated: bool,
}

/// What the latch needs to know about one RTCP packet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RtcpArrival {
    pub src: SocketAddr,
    pub sender_ssrc: u32,
    pub has_bye: bool,
    /// SRTCP proved that the peer sent this packet.
    pub authenticated: bool,
    /// The peer agreed to send RTCP from its RTP port.
    pub rtcp_mux: bool,
    /// The peer's RTCP address from SDP.
    pub negotiated_rtcp: Option<SocketAddr>,
}

#[derive(Clone, Copy, Debug)]
struct LockedSource {
    addr: SocketAddr,
    ssrc: u32,
    sequence: u16,
    last_ms: u64,
}

/// An address the peer renegotiated away from.
#[derive(Clone, Copy, Debug)]
struct ReplacedSource {
    addr: SocketAddr,
    barred_until_ms: u64,
}

/// Decides which source a session listens to.
///
/// The first permitted packet locks the latch. After that it moves only on a new SDP
/// address, an SRTP-authenticated packet, or the same stream continuing from elsewhere once
/// the locked source has gone quiet.
#[derive(Clone, Debug)]
pub struct SourceLatch {
    policy: SourcePolicy,
    locked: Option<LockedSource>,
    /// Kept while it is barred, and for as long as it then holds the latch.
    replaced: Option<ReplacedSource>,
    /// Where the locked peer's RTCP comes from when it is not on the RTP port.
    rtcp_source: Option<SocketAddr>,
    /// The last SSRC reported as having said goodbye.
    bye_ssrc: Option<u32>,
}

/// Compare hosts as the network does: a dual-stack socket reports IPv4 peers in mapped form.
fn same_host(a: SocketAddr, b: SocketAddr) -> bool {
    a.ip().to_canonical() == b.ip().to_canonical()
}

fn same_endpoint(a: SocketAddr, b: SocketAddr) -> bool {
    a.port() == b.port() && same_host(a, b)
}

impl SourceLatch {
    pub fn new(policy: SourcePolicy) -> Self {
        Self {
            policy,
            locked: None,
            replaced: None,
            rtcp_source: None,
            bye_ssrc: None,
        }
    }

    pub fn policy(&self) -> SourcePolicy {
        self.policy
    }

    /// The address the peer sends from, once known.
    pub fn locked_addr(&self) -> Option<SocketAddr> {
        self.locked.map(|locked| locked.addr)
    }

    /// Note a packet that cannot be played, such as unnegotiated comfort noise. Returns
    /// whether it belongs to the locked stream, which then is not silent.
    pub fn note_unplayable(&mut self, packet: RtpArrival, now_ms: u64) -> bool {
        let is_locked_stream = self.locked.is_some_and(|locked| {
            locked.ssrc == packet.ssrc && same_endpoint(locked.addr, packet.src)
        });
        is_locked_stream && self.accept_rtp(packet, now_ms)
    }

    /// Apply a new SDP negotiation. Only a changed address reopens the latch, so a session
    /// refresh or a hold never gives another source a chance to take over.
    pub fn renegotiate(&mut self, policy: SourcePolicy, now_ms: u64) {
        let previous_sdp = self.policy.sdp;
        self.policy = SourcePolicy {
            sdp: policy.sdp.or(previous_sdp),
            ..policy
        };
        let (Some(sdp), Some(locked)) = (policy.sdp, self.locked) else {
            return;
        };
        let unchanged = previous_sdp.is_some_and(|previous| same_endpoint(previous, sdp));
        if unchanged || same_endpoint(locked.addr, sdp) {
            return;
        }
        self.locked = None;
        self.rtcp_source = None;
        self.replaced = Some(ReplacedSource {
            addr: locked.addr,
            barred_until_ms: now_ms.saturating_add(RTP_SILENCE_BEFORE_MOVE_MS),
        });
    }

    /// Whether to play this packet. An accepted packet may lock or move the latch.
    pub fn accept_rtp(&mut self, packet: RtpArrival, now_ms: u64) -> bool {
        let barred = self.is_barred(packet.src, now_ms);
        let Some(locked) = self.locked else {
            // SRTP proves who sent a packet, not that it was sent after the renegotiation.
            if !barred && (packet.authenticated || self.permits(packet.src)) {
                self.lock(packet, now_ms);
                return true;
            }
            return packet.authenticated;
        };

        if same_endpoint(locked.addr, packet.src) {
            let late = packet.ssrc == locked.ssrc
                && locked.sequence.wrapping_sub(packet.sequence) <= MAX_SEQUENCE_MISORDER;
            let sequence = if late { locked.sequence } else { packet.sequence };
            self.lock(RtpArrival { sequence, ..packet }, now_ms);
            return true;
        }

        let ahead = packet.sequence.wrapping_sub(locked.sequence);
        if packet.authenticated {
            // A late packet from the old address must not pull the latch back.
            if !barred && (packet.ssrc != locked.ssrc || (1..0x8000).contains(&ahead)) {
                self.lock(packet, now_ms);
            }
            return true;
        }

        let silent = now_ms.saturating_sub(locked.last_ms) >= RTP_SILENCE_BEFORE_MOVE_MS;
        let continues = packet.ssrc == locked.ssrc && (1..=MAX_SEQUENCE_DROPOUT).contains(&ahead);
        // The peer announced a new address but kept using the old one. The negotiation still
        // stands, so the address it named takes over as soon as it is used.
        let holds_replaced = self
            .replaced
            .is_some_and(|replaced| same_endpoint(replaced.addr, locked.addr));
        let completes_negotiation = holds_replaced
            && (self.is_sdp_source(packet.src) || (silent && self.permits(packet.src)));
        let moves = (silent && continues) || completes_negotiation;
        if moves {
            self.lock(packet, now_ms);
        }
        moves
    }

    /// Whether this RTCP packet is the peer's.
    ///
    /// Without rtcp-mux a NAT may give RTCP any port, so the latch learns it. A stranger on
    /// the same IP must then know the SSRC and speak first, and cannot do it with a BYE.
    pub fn accept_rtcp(&mut self, packet: RtcpArrival) -> bool {
        if packet.authenticated {
            return true;
        }
        let Some(locked) = self.locked else {
            // A peer that only listens never sends RTP. Its RTCP shows that it is there.
            return self.permits(packet.src)
                || packet
                    .negotiated_rtcp
                    .is_some_and(|rtcp| same_endpoint(rtcp, packet.src));
        };
        if same_endpoint(locked.addr, packet.src) {
            return true;
        }
        if packet.rtcp_mux || !same_host(locked.addr, packet.src) {
            return false;
        }
        let port = packet.src.port();
        let expected = locked.addr.port().checked_add(1) == Some(port)
            || packet.negotiated_rtcp.map(|rtcp| rtcp.port()) == Some(port);
        let accepted = expected
            || match self.rtcp_source {
                Some(known) => same_endpoint(known, packet.src),
                None => !packet.has_bye && packet.sender_ssrc == locked.ssrc,
            };
        if accepted {
            self.rtcp_source = Some(packet.src);
        }
        accepted
    }

    /// The peer's SSRC, if an accepted BYE names it for the first time.
    pub fn take_bye(&mut self, bye_ssrcs: &[u32]) -> Option<u32> {
        let ssrc = self.locked?.ssrc;
        if !bye_ssrcs.contains(&ssrc) || self.bye_ssrc == Some(ssrc) {
            return None;
        }
        self.bye_ssrc = Some(ssrc);
        Some(ssrc)
    }

    fn lock(&mut self, packet: RtpArrival, now_ms: u64) {
        if !self
            .locked
            .is_some_and(|locked| same_endpoint(locked.addr, packet.src))
        {
            self.rtcp_source = None;
        }
        self.locked = Some(LockedSource {
            addr: packet.src,
            ssrc: packet.ssrc,
            sequence: packet.sequence,
            last_ms: now_ms,
        });
        self.replaced = self.replaced.filter(|replaced| {
            now_ms < replaced.barred_until_ms || same_endpoint(replaced.addr, packet.src)
        });
    }

    fn is_sdp_source(&self, src: SocketAddr) -> bool {
        self.policy.sdp.is_some_and(|sdp| {
            same_endpoint(sdp, src) || (self.policy.any_sdp_port && same_host(sdp, src))
        })
    }

    fn permits(&self, src: SocketAddr) -> bool {
        self.policy.any_source
            || self.is_sdp_source(src)
            || self
                .policy
                .signaling_ip
                .is_some_and(|ip| ip.to_canonical() == src.ip().to_canonical())
    }

    /// Packets still in flight from the address the peer just left would otherwise win.
    fn is_barred(&self, src: SocketAddr, now_ms: u64) -> bool {
        let returned = self.policy.sdp.is_some_and(|sdp| same_endpoint(sdp, src));
        !returned
            && self.replaced.is_some_and(|replaced| {
                now_ms < replaced.barred_until_ms && same_endpoint(replaced.addr, src)
            })
    }
}

/// The IP from an `ip:port`, `[v6]:port`, or bare IP, as in a SIP request's peer address.
pub fn parse_signaling_ip(address: &str) -> Result<IpAddr, String> {
    let address = address.trim();
    if let Ok(socket) = address.parse::<SocketAddr>() {
        return Ok(socket.ip());
    }
    address
        .strip_prefix('[')
        .and_then(|rest| rest.strip_suffix(']'))
        .unwrap_or(address)
        .parse()
        .map_err(|_| format!("signalingAddress must be an IP or ip:port, got {address:?}"))
}

/// What a session needs from one RTCP datagram.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RtcpSummary {
    pub sender_ssrc: u32,
    /// It carries a sender or receiver report.
    pub has_report: bool,
    /// Every source named by a BYE.
    pub bye_ssrcs: Vec<u32>,
}

/// Walk a compound RTCP datagram. Returns `None` unless every packet in it is well formed.
pub fn parse_rtcp(datagram: &[u8]) -> Option<RtcpSummary> {
    const SENDER_REPORT: u8 = 200;
    const RECEIVER_REPORT: u8 = 201;
    const BYE: u8 = 203;

    let read_ssrc = |bytes: &[u8]| bytes.first_chunk().copied().map(u32::from_be_bytes);
    let mut summary = RtcpSummary {
        sender_ssrc: read_ssrc(datagram.get(4..)?)?,
        has_report: false,
        bye_ssrcs: Vec::new(),
    };
    let mut rest = datagram;
    while !rest.is_empty() {
        let &[first, packet_type, len_high, len_low] = rest.first_chunk()?;
        if first >> 6 != 2 || !(192..=223).contains(&packet_type) {
            return None;
        }
        let words = usize::from(u16::from_be_bytes([len_high, len_low]));
        let (packet, next) = rest.split_at_checked(4 + words * 4)?;
        match packet_type {
            SENDER_REPORT | RECEIVER_REPORT => summary.has_report = true,
            BYE => {
                let sources = usize::from(first & 0x1F);
                let named = packet.get(4..4 + sources * 4)?;
                let ssrcs = named.as_chunks().0.iter().copied();
                summary.bye_ssrcs.extend(ssrcs.map(u32::from_be_bytes));
            }
            _ => {}
        }
        rest = next;
    }
    Some(summary)
}

/// The SRTP replay window of RFC 3711 section 3.3.2, for one stream.
///
/// Look a packet up with [`is_fresh`](Self::is_fresh) before authenticating it, so that a
/// replay never reaches the cipher's rollover state. [`record`](Self::record) it only once
/// it has authenticated, so that a forgery never moves the window.
#[derive(Clone, Copy, Debug, Default)]
pub struct ReplayWindow {
    highest: Option<u64>,
    /// Bit `n` is set when `highest - n` has been seen.
    seen: u64,
}

impl ReplayWindow {
    /// How far ahead a sequence number may jump. Less than half a cycle by twice the window,
    /// so that a cipher whose rollover state trails by one late packet counts the same cycle.
    const MAX_ADVANCE: i64 = 0x8000 - 2 * u64::BITS as i64;

    /// The 48-bit packet index of an RTP sequence number, following it across wraps.
    pub fn rtp_index(&self, sequence: u16) -> Option<u64> {
        let Some(highest) = self.highest else {
            return Some(u64::from(sequence));
        };
        let distance = i64::from(sequence.wrapping_sub(highest as u16).cast_signed());
        if distance > Self::MAX_ADVANCE {
            return None;
        }
        highest.checked_add_signed(distance)
    }

    /// Neither seen before nor too old to tell.
    pub fn is_fresh(&self, index: u64) -> bool {
        let Some(highest) = self.highest else {
            return true;
        };
        match highest.checked_sub(index) {
            None => true,
            Some(age) => age < u64::from(u64::BITS) && self.seen & (1 << age) == 0,
        }
    }

    /// Remember a fresh packet that has authenticated.
    pub fn record(&mut self, index: u64) {
        const WIDTH: u64 = u64::BITS as u64;
        match self.highest {
            Some(highest) if index <= highest => {
                let age = highest - index;
                if age < WIDTH {
                    self.seen |= 1 << age;
                }
                return;
            }
            Some(highest) if index - highest < WIDTH => self.seen <<= index - highest,
            _ => self.seen = 0,
        }
        self.seen |= 1;
        self.highest = Some(index);
    }
}
