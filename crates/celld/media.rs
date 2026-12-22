// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Headless RTP/SRTP media engine, port pool, session registry, and fast-path bridge.
//!
//! Powered by `rtp-engine` with `g711` and `srtp` only (100% pure Rust, no audio device
//! threads or C dependencies). Exposes per-session `ArrayBuffer`-friendly PCM/encoded
//! streams and a Rust-level B2BUA `MediaBridge` fast path.

use crate::metrics::{Histogram, Text};
use base64::Engine as _;
use celld_logic::media::{
    Answering, MediaCodec, MediaDirection, OfferError, PortPoolState, ReplayWindow, RtcpArrival,
    RtpArrival, SRTP_SUITE_AES_CM_128_HMAC_SHA1_80, SdpBuildParams, SdpOffer, SourceLatch,
    SourcePolicy, SrtpMode, build_sdp, format_host_port, parse_rtcp, parse_signaling_ip,
};
use rand::RngCore as _;
use rtp_engine::codec::{AudioDecoder, AudioEncoder, CodecType, create_decoder, create_encoder};
use rtp_engine::jitter::{JitterBuffer, JitterConfig, JitterMode};
use rtp_engine::resample::{f32_to_i16, i16_to_f32, resample_linear_i16};
use rtp_engine::rtp::{
    RtpCounters, RtpHeader, RtpPacket, RtpStats, build_rtcp_bye, build_rtcp_rr, build_rtcp_sr,
    parse_rtp,
};
use rtp_engine::srtp::{KEYING_MATERIAL_LEN, SrtpContext};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::time::Duration;
use tokio::net::UdpSocket;
use tokio::sync::{Notify, watch};

const DEFAULT_MAX_MEDIA_SESSIONS_PER_NODE: usize = 1024;
const DEFAULT_PTIME_MS: u32 = 20;
const DEFAULT_SAMPLE_RATE: u32 = 8000;
const DEFAULT_DTMF_PT: u8 = 101;
const DEFAULT_MAX_INBOUND_BUFFERED_MS: u32 = 400;
const DEFAULT_MAX_OUTBOUND_BUFFERED_MS: u32 = 2000;
const DEFAULT_IDLE_TIMEOUT_MS: u64 = 60_000;
const DEFAULT_HOLD_TIMEOUT_MS: u64 = 30 * 60_000;
const MAX_CONSECUTIVE_PLC_FRAMES: u32 = 5;
const MAX_POPS_PER_TICK: usize = 8;
const RTCP_REPORT_INTERVAL_MS: u64 = 5_000;
const WIRE_CLOCK_RATE: u32 = 8000;

#[derive(Clone, Debug)]
pub struct MediaConfig {
    pub listen_addr: IpAddr,
    pub advertise_addr: Option<IpAddr>,
    pub port_range: Option<(u16, u16)>,
    pub max_sessions_per_node: usize,
}

impl Default for MediaConfig {
    fn default() -> Self {
        Self {
            listen_addr: IpAddr::V4(Ipv4Addr::UNSPECIFIED),
            advertise_addr: None,
            port_range: None,
            max_sessions_per_node: DEFAULT_MAX_MEDIA_SESSIONS_PER_NODE,
        }
    }
}

#[derive(Default)]
struct MediaRuntimeState {
    config: MediaConfig,
    port_pool: Option<PortPoolState>,
    sessions: HashMap<u64, Arc<MediaSessionHandle>>,
    bridges: HashMap<u64, Arc<MediaBridgeHandle>>,
    scope_sessions: HashMap<String, Vec<u64>>,
    totals: ClosedSessions,
}

/// What the sessions that are over add to the metrics.
struct ClosedSessions {
    by_reason: BTreeMap<&'static str, u64>,
    packets_sent: u64,
    packets_received: u64,
    /// Of those that heard anything: the part of the packets that was lost.
    loss: Histogram,
    jitter_s: Histogram,
}

impl Default for ClosedSessions {
    fn default() -> Self {
        Self {
            by_reason: BTreeMap::new(),
            packets_sent: 0,
            packets_received: 0,
            // Speech suffers from about 1% on, and is hard to follow beyond 5%.
            loss: Histogram::new(&[0.0, 0.001, 0.005, 0.01, 0.02, 0.05, 0.1, 0.25]),
            jitter_s: Histogram::new(&[0.001, 0.005, 0.01, 0.02, 0.03, 0.05, 0.1]),
        }
    }
}

impl ClosedSessions {
    fn add(&mut self, reason: &'static str, stats: &RtpStats) {
        *self.by_reason.entry(reason).or_default() += 1;
        self.packets_sent += stats.packets_sent;
        self.packets_received += stats.packets_received;
        if stats.packets_received > 0 {
            self.loss.observe(loss_ratio(stats));
            self.jitter_s.observe(stats.jitter_ms / 1000.0);
        }
    }
}

fn loss_ratio(stats: &RtpStats) -> f64 {
    let expected = stats.packets_received + stats.packets_lost;
    stats.packets_lost as f64 / expected.max(1) as f64
}

pub(crate) fn write_metrics(text: &mut Text) {
    // Under one lock, or a session that closes meanwhile would be missing from a
    // counter, which must never go down.
    let state = registry().read().unwrap();
    let totals = &state.totals;
    text.gauge("celld_media_sessions", "Open media sessions.", state.sessions.len());
    text.gauge(
        "celld_media_sessions_limit",
        "How many media sessions may be open at once.",
        state.config.max_sessions_per_node,
    );
    if let (Some(pool), Some((start, end))) = (&state.port_pool, state.config.port_range) {
        text.gauge("celld_media_ports_in_use", "Ports of the range in use.", pool.in_use_count());
        let size = u32::from(end - start) + 1;
        text.gauge("celld_media_ports", "Size of CELLD_MEDIA_PORT_RANGE.", size);
    }
    let (mut sent, mut received) = (totals.packets_sent, totals.packets_received);
    for session in state.sessions.values() {
        let stats = session.counters.snapshot();
        sent += stats.packets_sent;
        received += stats.packets_received;
    }
    let one = |value: u64| [(&[][..], value)];
    text.counter("celld_media_packets_sent_total", "RTP packets sent.", one(sent));
    text.counter("celld_media_packets_received_total", "RTP packets received.", one(received));
    let closed: Vec<_> =
        totals.by_reason.iter().map(|(reason, count)| ([("reason", *reason)], *count)).collect();
    text.counter(
        "celld_media_sessions_closed_total",
        "Media sessions by why they closed.",
        closed.iter().map(|(labels, count)| (&labels[..], count)),
    );
    text.histogram(
        "celld_media_session_loss_ratio",
        "Part of the inbound packets that was lost, for each session that closed.",
        [(&[][..], &totals.loss)],
    );
    text.histogram(
        "celld_media_session_jitter_seconds",
        "Inbound jitter at the end of each session.",
        [(&[][..], &totals.jitter_s)],
    );
}

fn registry() -> &'static RwLock<MediaRuntimeState> {
    static STATE: OnceLock<RwLock<MediaRuntimeState>> = OnceLock::new();
    STATE.get_or_init(Default::default)
}

fn next_session_id() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

fn next_bridge_id() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

pub fn configure(config: MediaConfig) -> Result<(), String> {
    let pool = match config.port_range {
        Some((start, end)) => Some(PortPoolState::new(start, end)?),
        None => None,
    };
    let mut guard = registry().write().unwrap();
    guard.config = config;
    guard.port_pool = pool;
    Ok(())
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MediaFormat {
    #[default]
    PcmS16Le,
    PcmF32Le,
    Encoded,
}

impl MediaFormat {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::PcmS16Le => "pcm_s16le",
            Self::PcmF32Le => "pcm_f32le",
            Self::Encoded => "encoded",
        }
    }

    pub fn parse(s: &str) -> Result<Self, String> {
        match s.trim().to_ascii_lowercase().as_str() {
            "pcm_s16le" | "s16le" => Ok(Self::PcmS16Le),
            "pcm_f32le" | "f32le" => Ok(Self::PcmF32Le),
            "encoded" => Ok(Self::Encoded),
            other => Err(format!("unsupported media format: {other}")),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum JitterModeOption {
    None,
    Fixed,
    #[default]
    Adaptive,
}

#[derive(Clone, Debug, Default, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct JitterBufferOptions {
    pub mode: Option<String>,
    pub min_ms: Option<u32>,
    pub max_ms: Option<u32>,
}

#[derive(Clone, Debug, Default, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SrtpOptionsInput {
    pub mode: Option<String>,
    pub suite: Option<String>,
    pub local_key: Option<String>,
    pub remote_key: Option<String>,
}

#[derive(Clone, Debug, Default, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MediaSessionOptions {
    pub remote: Option<String>,
    pub codec: Option<String>,
    pub codecs: Option<Vec<String>>,
    pub format: Option<String>,
    pub sample_rate: Option<u32>,
    pub read_sample_rate: Option<u32>,
    pub write_sample_rate: Option<u32>,
    pub ptime_ms: Option<u32>,
    pub read_frame_ms: Option<u32>,
    pub direction: Option<String>,
    pub srtp: Option<SrtpOptionsInput>,
    pub symmetric_rtp: Option<bool>,
    pub allow_any_source: Option<bool>,
    pub rtcp_mux: Option<bool>,
    pub dtmf_payload_type: Option<i16>,
    pub jitter_buffer: Option<JitterBufferOptions>,
    pub max_inbound_buffered_ms: Option<u32>,
    pub max_outbound_buffered_ms: Option<u32>,
    pub idle_timeout_ms: Option<u64>,
    pub hold_timeout_ms: Option<u64>,
    pub comfort_silence: Option<bool>,
}

#[derive(Clone, Debug, Default, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MediaUpdatePatch {
    pub remote: Option<String>,
    pub codec: Option<String>,
    pub direction: Option<String>,
    pub srtp: Option<SrtpOptionsInput>,
}

/// Options for `acceptOffer()` and `applyAnswer()`.
#[derive(Clone, Debug, Default, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NegotiateOptions {
    /// Where the SIP message came from. Its IP may send RTP from any port. When absent, the
    /// one from the previous negotiation still applies.
    pub signaling_address: Option<String>,
}

#[derive(Clone, Debug, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MediaSessionMeta {
    pub id: u64,
    pub local_address: String,
    pub local_ip: String,
    pub local_port: u16,
    pub rtcp_port: u16,
    pub remote_address: Option<String>,
    pub codec: String,
    pub format: String,
    pub sample_rate: u32,
    pub read_sample_rate: u32,
    pub write_sample_rate: u32,
    pub ptime_ms: u32,
    pub read_frame_ms: u32,
    pub direction: String,
    pub srtp_active: bool,
    pub rtcp_mux: bool,
    pub dtmf_payload_type: Option<u8>,
}

#[derive(Clone, Debug, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MediaStats {
    pub packets_sent: u64,
    pub packets_received: u64,
    pub bytes_sent: u64,
    pub bytes_received: u64,
    pub packets_lost: u64,
    pub jitter_ms: f64,
    pub codec: String,
    pub inbound_frames_dropped: u64,
    pub outbound_buffered_ms: u32,
    pub srtp_active: bool,
    pub remote_address: Option<String>,
}

#[derive(Clone, Debug, serde::Serialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum MediaEvent {
    Dtmf {
        digit: String,
        #[serde(rename = "durationMs")]
        duration_ms: u32,
        volume: u8,
    },
    Remotechange {
        #[serde(rename = "remoteAddress")]
        remote_address: String,
    },
    Rtcp {
        #[serde(rename = "packetsLost")]
        packets_lost: u64,
        #[serde(rename = "jitterMs")]
        jitter_ms: f64,
    },
    /// The peer said it will stop sending. SIP signalling decides whether the call is over.
    Rtcpbye {
        ssrc: u32,
    },
    /// The node is about to stop. The application has a few seconds to hang up.
    Draining,
    Error {
        message: String,
    },
    Close {
        reason: String,
    },
}

#[derive(Clone, Debug, Default, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DtmfSendOptions {
    pub duration_ms: Option<u32>,
    pub gap_ms: Option<u32>,
    pub volume: Option<u8>,
}

#[derive(Clone, Debug, Default, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateOfferOptions {
    pub origin: Option<String>,
    pub session_name: Option<String>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum BridgeMode {
    #[default]
    Auto,
    Passthrough,
    Transcode,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum BridgeDirection {
    #[default]
    Both,
    AToB,
    BToA,
}

#[derive(Clone, Debug, Default, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BridgeOptions {
    pub mode: Option<String>,
    pub direction: Option<String>,
}

#[derive(Clone, Debug, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BridgeInfo {
    pub id: u64,
    pub mode: String,
    pub direction: String,
}

#[derive(Clone, Debug, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BridgeStats {
    pub id: u64,
    pub mode: String,
    pub packets_a_to_b: u64,
    pub packets_b_to_a: u64,
    pub bytes_a_to_b: u64,
    pub bytes_b_to_a: u64,
    pub closed: bool,
}

struct DtmfStep {
    event: u8,
    volume: u8,
    total_duration_samples: u32,
    elapsed_samples: u32,
    timestamp: u32,
    started: bool,
    end_repeats_left: u8,
    gap_ticks_left: u32,
}

#[derive(Clone)]
struct BridgePeerLink {
    bridge_id: u64,
    is_leg_a: bool,
    mode: BridgeMode,
    peer: Arc<MediaSessionHandle>,
    counters: Arc<BridgeCounters>,
    ts_offset: Arc<Mutex<Option<u32>>>,
    decoder: Arc<Mutex<Box<dyn AudioDecoder>>>,
}

#[derive(Default)]
struct BridgeCounters {
    packets_a_to_b: AtomicU64,
    packets_b_to_a: AtomicU64,
    bytes_a_to_b: AtomicU64,
    bytes_b_to_a: AtomicU64,
}

pub struct MediaBridgeHandle {
    pub id: u64,
    pub leg_a: Arc<MediaSessionHandle>,
    pub leg_b: Arc<MediaSessionHandle>,
    pub effective_mode: BridgeMode,
    pub direction: BridgeDirection,
    counters: Arc<BridgeCounters>,
    closed: AtomicBool,
}

/// Why `accept_offer()` or `apply_answer()` failed.
#[derive(Debug)]
pub enum NegotiateError {
    /// The peer asked for media this session does not have. SIP calls this `488`.
    Unsupported(String),
    Failed(String),
}

impl From<OfferError> for NegotiateError {
    fn from(error: OfferError) -> Self {
        match error {
            OfferError::Unsupported(reason) => Self::Unsupported(reason),
            OfferError::Malformed(reason) => Self::Failed(reason),
        }
    }
}

impl From<String> for NegotiateError {
    fn from(reason: String) -> Self {
        Self::Failed(reason)
    }
}

struct SessionMediaState {
    /// Where our RTP goes: the SDP address, then the latched source if RTP is symmetric.
    remote_addr: Option<SocketAddr>,
    latch: SourceLatch,
    remote_rtcp_addr: Option<SocketAddr>,
    codec: MediaCodec,
    payload_type: u8,
    dtmf_pt: Option<u8>,
    offered_dtmf_pt: Option<u8>,
    /// What the peer may send: the numbers we offered and the ones it answered with.
    rx_audio_pts: [u8; 2],
    rx_dtmf_pts: [Option<u8>; 2],
    direction: MediaDirection,
    /// The peer announced in its SDP that it put the call on hold.
    on_hold: bool,
    srtp_mode: SrtpMode,
    srtp_tx: Option<SrtpSender>,
    srtp_rx: Option<SrtpReceiver>,
    /// Local keys that have protected packets and been replaced. They must not return,
    /// because a new context would repeat their keystream.
    retired_srtp_keys: Vec<SrtpKey>,
    rtcp_mux: bool,
    encoder: Box<dyn AudioEncoder>,
    decoder: Box<dyn AudioDecoder>,
    jitter: Option<JitterBuffer>,
    muted: bool,
    last_dtmf_rx: Option<(u32, u8)>,
    last_tx_mono_ms: Option<u64>,
    tx_timestamp: u32,
    tx_seq: u16,
    dtmf_queue: VecDeque<DtmfStep>,
    last_rx_mono_ms: u64,
    local_ip_advertised: String,
    sdp_session_id: u64,
    sdp_session_version: u64,
}

impl SessionMediaState {
    fn receives_dtmf(&self, payload_type: u8) -> bool {
        self.rx_dtmf_pts.contains(&Some(payload_type))
    }

    fn receives(&self, payload_type: u8) -> bool {
        self.rx_audio_pts.contains(&payload_type) || self.receives_dtmf(payload_type)
    }

    fn srtp_active(&self) -> bool {
        self.srtp_tx.as_ref().is_some_and(|tx| tx.active) && self.srtp_rx.is_some()
    }

    /// The bytes to put on the wire, encrypted if the call uses SRTP.
    fn protect(
        &mut self,
        plain: Vec<u8>,
        protect: fn(&mut SrtpContext, &[u8]) -> rtp_engine::error::Result<Vec<u8>>,
    ) -> Option<Vec<u8>> {
        let Some(tx) = self.srtp_tx.as_mut().filter(|tx| tx.active) else {
            return Some(plain);
        };
        tx.used = true;
        protect(&mut tx.context, &plain).ok()
    }

    /// The same key keeps its rollover count and replay windows.
    fn set_srtp_rx(&mut self, rx: SrtpReceiver) {
        if self.srtp_rx.as_ref().is_none_or(|old| old.key != rx.key) {
            self.srtp_rx = Some(rx);
        }
    }

    /// Replace our key. The old one never comes back if it protected anything.
    fn set_srtp_tx(&mut self, tx: Option<SrtpSender>) {
        if let Some(old) = std::mem::replace(&mut self.srtp_tx, tx) {
            if old.used {
                self.retired_srtp_keys.push(old.key);
            }
        }
    }

    /// Point our RTP at `sdp`, unless the latch already knows where the peer really is.
    fn aim_at(&mut self, sdp: SocketAddr, symmetric_rtp: bool) {
        let locked = self.latch.locked_addr().filter(|_| symmetric_rtp);
        self.remote_addr = Some(locked.unwrap_or(sdp));
    }
}

struct InboundQueue {
    frames: VecDeque<Vec<u8>>,
    max_frames: usize,
    dropped: u64,
    pending_pcm_8k: Vec<i16>,
    last_pcm_mono_ms: u64,
}

pub enum PendingOutboundWrite {
    Encoded(Vec<u8>),
    Pcm8k(Vec<i16>),
}

pub enum TryWriteOutcome {
    Written,
    WouldBlock(PendingOutboundWrite),
}

enum OutboundQueue {
    Pcm {
        samples: VecDeque<i16>,
        max_samples: usize,
    },
    Encoded {
        packets: VecDeque<Vec<u8>>,
        max_packets: usize,
    },
}

pub struct MediaSessionHandle {
    pub id: u64,
    pub scope: Option<String>,
    opened_mono_ms: u64,
    listen_addr: IpAddr,
    explicit_advertise_addr: Option<IpAddr>,
    local_port: u16,
    rtcp_port: u16,
    pool_ports: Option<(u16, Option<u16>)>,
    rtp_socket: Arc<UdpSocket>,
    rtcp_socket: Option<Arc<UdpSocket>>,
    ssrc: u32,
    codecs: Vec<MediaCodec>,
    format: MediaFormat,
    sample_rate: u32,
    read_sample_rate: u32,
    write_sample_rate: u32,
    ptime_ms: u32,
    read_frame_ms: u32,
    symmetric_rtp: bool,
    allow_any_source: bool,
    idle_timeout_ms: u64,
    /// Replaces `idle_timeout_ms` while no audio is expected.
    hold_timeout_ms: u64,
    comfort_silence: bool,
    counters: RtpCounters,
    state: Mutex<SessionMediaState>,
    inbound: Mutex<InboundQueue>,
    inbound_notify: Notify,
    outbound: Mutex<OutboundQueue>,
    outbound_space_notify: Notify,
    events: Mutex<VecDeque<MediaEvent>>,
    events_notify: Notify,
    bridge_rx: Mutex<Option<BridgePeerLink>>,
    bridge_tx_bridged: AtomicBool,
    bridge_tx_passthrough: AtomicBool,
    closed: AtomicBool,
    shutdown_tx: watch::Sender<bool>,
}

fn to_engine_codec(codec: MediaCodec) -> CodecType {
    match codec {
        MediaCodec::Pcmu => CodecType::Pcmu,
        MediaCodec::Pcma => CodecType::Pcma,
    }
}

type SrtpKey = [u8; KEYING_MATERIAL_LEN];

fn parse_srtp_key(b64: &str) -> Result<SrtpKey, String> {
    base64::engine::general_purpose::STANDARD
        .decode(b64.trim())
        .map_err(|e| format!("invalid SRTP key material: {e}"))?
        .first_chunk()
        .copied()
        .ok_or_else(|| {
            format!("invalid SRTP key material: shorter than {KEYING_MATERIAL_LEN} bytes")
        })
}

fn srtp_context(key: &SrtpKey) -> Result<SrtpContext, String> {
    SrtpContext::new(&key[..16], &key[16..])
        .map_err(|e| format!("failed to initialize SRTP context: {e}"))
}

/// Our half of SRTP. One key keeps one context for life, because a second context would
/// start its packet index over and encrypt new audio with keystream already on the wire.
struct SrtpSender {
    key: SrtpKey,
    key_b64: String,
    context: SrtpContext,
    /// False while the call is plain RTP. The key then only waits to be offered.
    active: bool,
    used: bool,
}

impl SrtpSender {
    fn new(key_b64: &str, active: bool) -> Result<Self, String> {
        let key = parse_srtp_key(key_b64)?;
        Ok(Self {
            key,
            key_b64: key_b64.trim().to_string(),
            context: srtp_context(&key)?,
            active,
            used: false,
        })
    }

    fn generate(active: bool) -> Result<Self, String> {
        let mut key = [0u8; KEYING_MATERIAL_LEN];
        crate::asyncrt::rng("media_srtp").fill_bytes(&mut key);
        Self::new(
            &base64::engine::general_purpose::STANDARD.encode(key),
            active,
        )
    }
}

/// The peer's half of SRTP. RFC 3711 counts rollovers and replays for each SSRC.
struct SrtpReceiver {
    key: SrtpKey,
    /// Has seen no packet. It becomes the context of the next new stream.
    fresh: SrtpContext,
    rtp: HashMap<u32, (SrtpContext, ReplayWindow)>,
    rtcp: HashMap<u32, ReplayWindow>,
}

impl SrtpReceiver {
    /// Only an authenticated packet adds a stream, so this bounds a misbehaving peer.
    const MAX_STREAMS: usize = 256;

    fn new(key_b64: &str) -> Result<Self, String> {
        let key = parse_srtp_key(key_b64)?;
        Ok(Self {
            key,
            fresh: srtp_context(&key)?,
            rtp: HashMap::new(),
            rtcp: HashMap::new(),
        })
    }

    fn unprotect_rtp(&mut self, packet: &[u8]) -> Option<Vec<u8>> {
        let sequence = u16::from_be_bytes(*packet.get(2..)?.first_chunk()?);
        let ssrc = u32::from_be_bytes(*packet.get(8..)?.first_chunk()?);
        if let Some((context, window)) = self.rtp.get_mut(&ssrc) {
            let index = window.rtp_index(sequence)?;
            if !window.is_fresh(index) {
                return None;
            }
            let plain = context.unprotect_rtp(packet).ok()?;
            window.record(index);
            return Some(plain);
        }
        if self.rtp.len() >= Self::MAX_STREAMS {
            return None;
        }
        let next = srtp_context(&self.key).ok()?;
        let plain = self.fresh.unprotect_rtp(packet).ok()?;
        let context = std::mem::replace(&mut self.fresh, next);
        let mut window = ReplayWindow::default();
        window.record(u64::from(sequence));
        self.rtp.insert(ssrc, (context, window));
        Some(plain)
    }

    fn unprotect_rtcp(&mut self, packet: &[u8]) -> Option<Vec<u8>> {
        const TAG_LEN: usize = 10;
        let ssrc = u32::from_be_bytes(*packet.get(4..)?.first_chunk()?);
        let trailer = packet.len().checked_sub(TAG_LEN + 4)?;
        // The top bit says whether the packet is encrypted.
        let index = u32::from_be_bytes(*packet.get(trailer..)?.first_chunk()?) & 0x7FFF_FFFF;
        let index = u64::from(index);
        let mut window = self.rtcp.get(&ssrc).copied().unwrap_or_default();
        let has_room = self.rtcp.len() < Self::MAX_STREAMS || self.rtcp.contains_key(&ssrc);
        if !has_room || !window.is_fresh(index) {
            return None;
        }
        // SRTCP carries its index in the packet, so any context with this key will do.
        let plain = self.fresh.unprotect_rtcp(packet).ok()?;
        window.record(index);
        self.rtcp.insert(ssrc, window);
        Some(plain)
    }
}

fn dtmf_char_to_code(c: char) -> Option<u8> {
    match c {
        '0'..='9' => Some((c as u8) - b'0'),
        '*' => Some(10),
        '#' => Some(11),
        'A' | 'a' => Some(12),
        'B' | 'b' => Some(13),
        'C' | 'c' => Some(14),
        'D' | 'd' => Some(15),
        _ => None,
    }
}

fn dtmf_code_to_str(code: u8) -> Option<&'static str> {
    match code {
        0 => Some("0"),
        1 => Some("1"),
        2 => Some("2"),
        3 => Some("3"),
        4 => Some("4"),
        5 => Some("5"),
        6 => Some("6"),
        7 => Some("7"),
        8 => Some("8"),
        9 => Some("9"),
        10 => Some("*"),
        11 => Some("#"),
        12 => Some("A"),
        13 => Some("B"),
        14 => Some("C"),
        15 => Some("D"),
        _ => None,
    }
}

async fn resolve_socket_addr(spec: &str) -> Result<SocketAddr, String> {
    if let Ok(addr) = spec.parse::<SocketAddr>() {
        return Ok(addr);
    }
    let mut resolved = tokio::net::lookup_host(spec)
        .await
        .map_err(|e| format!("failed to resolve media remote {spec:?}: {e}"))?;
    resolved
        .next()
        .ok_or_else(|| format!("no socket address found for {spec:?}"))
}

struct BoundMediaSockets {
    rtp_socket: Arc<UdpSocket>,
    rtcp_socket: Option<Arc<UdpSocket>>,
    pool_ports: Option<(u16, Option<u16>)>,
    listen_addr: IpAddr,
    advertise_addr: Option<IpAddr>,
}

async fn bind_media_sockets(rtcp_mux: bool) -> Result<BoundMediaSockets, String> {
    let (listen_addr, advertise_addr, has_pool) = {
        let guard = registry().read().unwrap();
        (
            guard.config.listen_addr,
            guard.config.advertise_addr,
            guard.port_pool.is_some(),
        )
    };

    if has_pool {
        for _ in 0..32 {
            let alloc = {
                let mut guard = registry().write().unwrap();
                guard
                    .port_pool
                    .as_mut()
                    .and_then(|pool| pool.allocate(!rtcp_mux))
            };
            let Some((rtp_port, rtcp_port_opt)) = alloc else {
                return Err("media port pool exhausted".to_string());
            };
            let rtp_bind = SocketAddr::new(listen_addr, rtp_port);
            match UdpSocket::bind(rtp_bind).await {
                Ok(rtp_sock) => {
                    if let Some(rtcp_port) = rtcp_port_opt {
                        let rtcp_bind = SocketAddr::new(listen_addr, rtcp_port);
                        match UdpSocket::bind(rtcp_bind).await {
                            Ok(rtcp_sock) => {
                                return Ok(BoundMediaSockets {
                                    rtp_socket: Arc::new(rtp_sock),
                                    rtcp_socket: Some(Arc::new(rtcp_sock)),
                                    pool_ports: Some((rtp_port, Some(rtcp_port))),
                                    listen_addr,
                                    advertise_addr,
                                });
                            }
                            Err(_) => {
                                drop(rtp_sock);
                                let mut guard = registry().write().unwrap();
                                if let Some(pool) = guard.port_pool.as_mut() {
                                    pool.release(rtp_port, Some(rtcp_port));
                                }
                                continue;
                            }
                        }
                    }
                    return Ok(BoundMediaSockets {
                        rtp_socket: Arc::new(rtp_sock),
                        rtcp_socket: None,
                        pool_ports: Some((rtp_port, None)),
                        listen_addr,
                        advertise_addr,
                    });
                }
                Err(_) => {
                    let mut guard = registry().write().unwrap();
                    if let Some(pool) = guard.port_pool.as_mut() {
                        pool.release(rtp_port, rtcp_port_opt);
                    }
                    continue;
                }
            }
        }
        return Err("failed to bind a free port from CELLD_MEDIA_PORT_RANGE".to_string());
    }

    let rtp_sock = UdpSocket::bind(SocketAddr::new(listen_addr, 0))
        .await
        .map_err(|e| format!("failed to bind RTP UDP socket: {e}"))?;
    let rtcp_sock = if rtcp_mux {
        None
    } else {
        Some(Arc::new(
            UdpSocket::bind(SocketAddr::new(listen_addr, 0))
                .await
                .map_err(|e| format!("failed to bind RTCP UDP socket: {e}"))?,
        ))
    };
    Ok(BoundMediaSockets {
        rtp_socket: Arc::new(rtp_sock),
        rtcp_socket: rtcp_sock,
        pool_ports: None,
        listen_addr,
        advertise_addr,
    })
}

fn choose_advertised_ip(listen_addr: IpAddr, advertise_addr: Option<IpAddr>, bound: SocketAddr) -> String {
    if let Some(ip) = advertise_addr.filter(|ip| !ip.is_unspecified()) {
        return ip.to_string();
    }
    let ip = bound.ip();
    if ip.is_unspecified() {
        match listen_addr {
            IpAddr::V4(_) => IpAddr::V4(Ipv4Addr::LOCALHOST).to_string(),
            IpAddr::V6(_) => IpAddr::V6(Ipv6Addr::LOCALHOST).to_string(),
        }
    } else {
        ip.to_string()
    }
}

async fn probe_local_ip_for_remote(remote: SocketAddr) -> Option<IpAddr> {
    let bind_addr: SocketAddr = match remote {
        SocketAddr::V4(_) => SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0),
        SocketAddr::V6(_) => SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), 0),
    };
    let sock = UdpSocket::bind(bind_addr).await.ok()?;
    sock.connect(remote).await.ok()?;
    let ip = sock.local_addr().ok()?.ip();
    (!ip.is_unspecified()).then_some(ip)
}

fn is_rtcp_packet(buf: &[u8]) -> bool {
    // RFC 5761: RTCP packets on muxed socket have payload type 64..=95 (byte 1 in 192..=223).
    // Specifically SR=200, RR=201, SDES=202, BYE=203, APP=204.
    buf.len() >= 8 && ((buf[0] >> 6) & 0x03) == 2 && (192..=223).contains(&buf[1])
}

fn decode_pcm_chunk(format: MediaFormat, bytes: &[u8]) -> Result<Vec<i16>, String> {
    match format {
        MediaFormat::PcmS16Le => {
            if !bytes.len().is_multiple_of(2) {
                return Err(format!(
                    "pcm_s16le buffer byteLength ({}) must be a multiple of 2",
                    bytes.len()
                ));
            }
            let mut out = Vec::with_capacity(bytes.len() / 2);
            for chunk in bytes.as_chunks::<2>().0 {
                out.push(i16::from_le_bytes(*chunk));
            }
            Ok(out)
        }
        MediaFormat::PcmF32Le => {
            if !bytes.len().is_multiple_of(4) {
                return Err(format!(
                    "pcm_f32le buffer byteLength ({}) must be a multiple of 4",
                    bytes.len()
                ));
            }
            let mut floats = Vec::with_capacity(bytes.len() / 4);
            for chunk in bytes.as_chunks::<4>().0 {
                let f = f32::from_le_bytes(*chunk);
                floats.push(f.clamp(-1.0, 1.0));
            }
            Ok(f32_to_i16(&floats))
        }
        MediaFormat::Encoded => Err("decode_pcm_chunk called in encoded mode".to_string()),
    }
}

fn encode_pcm_chunk(format: MediaFormat, pcm: &[i16]) -> Vec<u8> {
    match format {
        MediaFormat::PcmS16Le => {
            let mut out = Vec::with_capacity(pcm.len() * 2);
            for &s in pcm {
                out.extend_from_slice(&s.to_le_bytes());
            }
            out
        }
        MediaFormat::PcmF32Le => {
            let floats = i16_to_f32(pcm);
            let mut out = Vec::with_capacity(floats.len() * 4);
            for f in floats {
                out.extend_from_slice(&f.to_le_bytes());
            }
            out
        }
        MediaFormat::Encoded => Vec::new(),
    }
}

impl MediaSessionHandle {
    pub fn meta(&self) -> MediaSessionMeta {
        let state = self.state.lock().unwrap();
        MediaSessionMeta {
            id: self.id,
            local_address: format_host_port(&state.local_ip_advertised, self.local_port),
            local_ip: state.local_ip_advertised.clone(),
            local_port: self.local_port,
            rtcp_port: self.rtcp_port,
            remote_address: state.remote_addr.map(|a| a.to_string()),
            codec: state.codec.as_str().to_string(),
            format: self.format.as_str().to_string(),
            sample_rate: self.sample_rate,
            read_sample_rate: self.read_sample_rate,
            write_sample_rate: self.write_sample_rate,
            ptime_ms: self.ptime_ms,
            read_frame_ms: self.read_frame_ms,
            direction: state.direction.as_str().to_string(),
            srtp_active: state.srtp_active(),
            rtcp_mux: state.rtcp_mux,
            dtmf_payload_type: state.dtmf_pt,
        }
    }

    /// One line for each call leg, to look into complaints about its audio.
    fn log_summary(&self, reason: &str, rtp: &RtpStats) {
        let (codec, srtp) = {
            let state = self.state.lock().unwrap();
            (state.codec.as_str(), state.srtp_active())
        };
        tracing::info!(
            event = "media_session_closed",
            session = self.id,
            cell = self.scope.as_deref().unwrap_or_default(),
            reason,
            duration_ms = crate::asyncrt::mono_ms().saturating_sub(self.opened_mono_ms),
            codec,
            srtp,
            packets_sent = rtp.packets_sent,
            packets_received = rtp.packets_received,
            packets_lost = rtp.packets_lost,
            loss_percent = (loss_ratio(rtp) * 1000.0).round() / 10.0,
            jitter_ms = rtp.jitter_ms,
            frames_dropped = self.inbound.lock().unwrap().dropped,
            "media session closed"
        );
    }

    pub fn stats(&self) -> MediaStats {
        let rtp_stats = self.counters.snapshot();
        let state = self.state.lock().unwrap();
        let inbound_frames_dropped = self.inbound.lock().unwrap().dropped;
        let outbound_buffered_ms = match &*self.outbound.lock().unwrap() {
            OutboundQueue::Pcm { samples, .. } => {
                ((samples.len() as u64 * 1000) / u64::from(WIRE_CLOCK_RATE)) as u32
            }
            OutboundQueue::Encoded { packets, .. } => {
                (packets.len() as u32).saturating_mul(self.ptime_ms)
            }
        };
        MediaStats {
            packets_sent: rtp_stats.packets_sent,
            packets_received: rtp_stats.packets_received,
            bytes_sent: rtp_stats.bytes_sent,
            bytes_received: rtp_stats.bytes_received,
            packets_lost: rtp_stats.packets_lost,
            jitter_ms: rtp_stats.jitter_ms,
            codec: state.codec.as_str().to_string(),
            inbound_frames_dropped,
            outbound_buffered_ms,
            srtp_active: state.srtp_active(),
            remote_address: state.remote_addr.map(|a| a.to_string()),
        }
    }

    fn push_event(&self, event: MediaEvent) {
        let mut q = self.events.lock().unwrap();
        if q.len() >= 256 {
            q.pop_front();
        }
        q.push_back(event);
        drop(q);
        self.events_notify.notify_waiters();
    }

    fn encode_inbound_pcm(&self, pcm_8k: &[i16]) -> Vec<u8> {
        let resampled = if self.read_sample_rate != WIRE_CLOCK_RATE {
            resample_linear_i16(pcm_8k, WIRE_CLOCK_RATE, self.read_sample_rate)
        } else {
            pcm_8k.to_vec()
        };
        encode_pcm_chunk(self.format, &resampled)
    }

    fn push_inbound_pcm(&self, pcm_8k: &[i16]) {
        if self.format == MediaFormat::Encoded || pcm_8k.is_empty() {
            return;
        }
        let target_samples = ((WIRE_CLOCK_RATE * self.read_frame_ms) / 1000) as usize;
        if self.read_frame_ms == self.ptime_ms
            && pcm_8k.len() == target_samples
            && self.inbound.lock().unwrap().pending_pcm_8k.is_empty()
        {
            let bytes = self.encode_inbound_pcm(pcm_8k);
            self.push_inbound_bytes(bytes);
            return;
        }
        let ready_chunks: Vec<Vec<i16>> = {
            let mut q = self.inbound.lock().unwrap();
            q.pending_pcm_8k.extend_from_slice(pcm_8k);
            q.last_pcm_mono_ms = crate::asyncrt::mono_ms();
            let mut chunks = Vec::new();
            while q.pending_pcm_8k.len() >= target_samples {
                let chunk: Vec<i16> = q.pending_pcm_8k.drain(..target_samples).collect();
                chunks.push(chunk);
            }
            chunks
        };
        for chunk in ready_chunks {
            let bytes = self.encode_inbound_pcm(&chunk);
            self.push_inbound_bytes(bytes);
        }
    }

    fn flush_pending_inbound_pcm(&self) {
        if self.format == MediaFormat::Encoded {
            return;
        }
        let pending = {
            let mut q = self.inbound.lock().unwrap();
            if q.pending_pcm_8k.is_empty() {
                return;
            }
            std::mem::take(&mut q.pending_pcm_8k)
        };
        let bytes = self.encode_inbound_pcm(&pending);
        self.push_inbound_bytes(bytes);
    }

    fn push_inbound_bytes(&self, bytes: Vec<u8>) {
        if bytes.is_empty() {
            return;
        }
        let mut q = self.inbound.lock().unwrap();
        while q.frames.len() >= q.max_frames {
            q.frames.pop_front();
            q.dropped = q.dropped.saturating_add(1);
        }
        q.frames.push_back(bytes);
        drop(q);
        self.inbound_notify.notify_one();
    }

    pub async fn read_frame(&self) -> Result<Option<Vec<u8>>, String> {
        if self.bridge_rx.lock().unwrap().is_some() {
            return Err("cannot read() from a MediaSession while its inbound stream is bridged".to_string());
        }
        loop {
            // Register before checking state, so a close or frame that lands in between
            // still wakes this waiter.
            let notified = self.inbound_notify.notified();
            {
                if self.bridge_rx.lock().unwrap().is_some() {
                    return Err("MediaSession inbound stream was bridged".to_string());
                }
                let mut q = self.inbound.lock().unwrap();
                if let Some(frame) = q.frames.pop_front() {
                    return Ok(Some(frame));
                }
                if self.closed.load(Ordering::Acquire) {
                    return Ok(None);
                }
            }
            notified.await;
        }
    }

    pub fn try_write_bytes(&self, bytes: &[u8]) -> Result<TryWriteOutcome, String> {
        if self.closed.load(Ordering::Acquire) {
            return Err("MediaSession is closed".to_string());
        }
        if self.bridge_tx_bridged.load(Ordering::Acquire) {
            return Err(
                "cannot write() to a MediaSession while its outbound stream is bridged".to_string(),
            );
        }
        if bytes.is_empty() {
            return Ok(TryWriteOutcome::Written);
        }
        match self.format {
            MediaFormat::Encoded => {
                let mut q = self.outbound.lock().unwrap();
                let OutboundQueue::Encoded {
                    packets,
                    max_packets,
                } = &mut *q
                else {
                    unreachable!();
                };
                if packets.len() < *max_packets {
                    packets.push_back(bytes.to_vec());
                    Ok(TryWriteOutcome::Written)
                } else {
                    Ok(TryWriteOutcome::WouldBlock(PendingOutboundWrite::Encoded(
                        bytes.to_vec(),
                    )))
                }
            }
            MediaFormat::PcmS16Le | MediaFormat::PcmF32Le => {
                let pcm = decode_pcm_chunk(self.format, bytes)?;
                let pcm_8k = if self.write_sample_rate != WIRE_CLOCK_RATE {
                    resample_linear_i16(&pcm, self.write_sample_rate, WIRE_CLOCK_RATE)
                } else {
                    pcm
                };
                if pcm_8k.is_empty() {
                    return Ok(TryWriteOutcome::Written);
                }
                let mut q = self.outbound.lock().unwrap();
                let OutboundQueue::Pcm {
                    samples,
                    max_samples,
                } = &mut *q
                else {
                    unreachable!();
                };
                let avail = max_samples.saturating_sub(samples.len());
                if avail >= pcm_8k.len() {
                    samples.extend(&pcm_8k);
                    Ok(TryWriteOutcome::Written)
                } else {
                    if avail > 0 {
                        samples.extend(&pcm_8k[..avail]);
                    }
                    Ok(TryWriteOutcome::WouldBlock(PendingOutboundWrite::Pcm8k(
                        pcm_8k[avail..].to_vec(),
                    )))
                }
            }
        }
    }

    pub async fn write_pending(&self, pending: PendingOutboundWrite) -> Result<(), String> {
        match pending {
            PendingOutboundWrite::Encoded(bytes) => loop {
                let notified = self.outbound_space_notify.notified();
                {
                    if self.closed.load(Ordering::Acquire) {
                        return Err("MediaSession is closed".to_string());
                    }
                    if self.bridge_tx_bridged.load(Ordering::Acquire) {
                        return Err("MediaSession outbound stream was bridged".to_string());
                    }
                    let mut q = self.outbound.lock().unwrap();
                    let OutboundQueue::Encoded {
                        packets,
                        max_packets,
                    } = &mut *q
                    else {
                        unreachable!();
                    };
                    if packets.len() < *max_packets {
                        packets.push_back(bytes);
                        return Ok(());
                    }
                }
                notified.await;
            },
            PendingOutboundWrite::Pcm8k(pcm_8k) => {
                let mut offset = 0usize;
                while offset < pcm_8k.len() {
                    let notified = self.outbound_space_notify.notified();
                    {
                        if self.closed.load(Ordering::Acquire) {
                            return Err("MediaSession is closed".to_string());
                        }
                        if self.bridge_tx_bridged.load(Ordering::Acquire) {
                            return Err("MediaSession outbound stream was bridged".to_string());
                        }
                        let mut q = self.outbound.lock().unwrap();
                        let OutboundQueue::Pcm {
                            samples,
                            max_samples,
                        } = &mut *q
                        else {
                            unreachable!();
                        };
                        let avail = max_samples.saturating_sub(samples.len());
                        if avail > 0 {
                            let take = avail.min(pcm_8k.len() - offset);
                            samples.extend(&pcm_8k[offset..offset + take]);
                            offset += take;
                            if offset >= pcm_8k.len() {
                                return Ok(());
                            }
                        }
                    }
                    notified.await;
                }
                Ok(())
            }
        }
    }

    pub async fn write_bytes(&self, bytes: Vec<u8>) -> Result<(), String> {
        match self.try_write_bytes(&bytes)? {
            TryWriteOutcome::Written => Ok(()),
            TryWriteOutcome::WouldBlock(pending) => self.write_pending(pending).await,
        }
    }

    fn push_bridge_pcm(&self, pcm_8k: &[i16]) {
        if pcm_8k.is_empty() || self.closed.load(Ordering::Acquire) {
            return;
        }
        let mut q = self.outbound.lock().unwrap();
        if let OutboundQueue::Pcm { samples, max_samples } = &mut *q {
            while samples.len().saturating_add(pcm_8k.len()) > *max_samples && !samples.is_empty() {
                let excess = samples.len().saturating_add(pcm_8k.len()) - *max_samples;
                let drop_n = excess.min(samples.len());
                samples.drain(..drop_n);
            }
            samples.extend(pcm_8k.iter().copied().take(*max_samples));
        }
    }

    pub fn clear_output(&self) {
        let mut q = self.outbound.lock().unwrap();
        match &mut *q {
            OutboundQueue::Pcm { samples, .. } => samples.clear(),
            OutboundQueue::Encoded { packets, .. } => packets.clear(),
        }
        drop(q);
        self.outbound_space_notify.notify_waiters();
    }

    pub fn set_muted(&self, muted: bool) {
        self.state.lock().unwrap().muted = muted;
    }

    pub fn set_direction(&self, direction_str: &str) -> Result<MediaSessionMeta, String> {
        let dir = MediaDirection::parse(direction_str)
            .ok_or_else(|| format!("invalid media direction: {direction_str}"))?;
        {
            let mut state = self.state.lock().unwrap();
            state.direction = dir;
            // A hold set here may have outlasted the idle limit.
            state.last_rx_mono_ms = crate::asyncrt::mono_ms();
        }
        Ok(self.meta())
    }

    pub fn send_dtmf(&self, digits: &str, opts: DtmfSendOptions) -> Result<(), String> {
        if self.closed.load(Ordering::Acquire) {
            return Err("MediaSession is closed".to_string());
        }
        let codes: Vec<u8> = digits
            .chars()
            .map(|ch| dtmf_char_to_code(ch).ok_or_else(|| format!("invalid DTMF digit: {ch:?}")))
            .collect::<Result<Vec<_>, _>>()?;
        if codes.is_empty() {
            return Err("sendDtmf requires at least one DTMF digit".to_string());
        }

        let duration_ms = opts.duration_ms.unwrap_or(160).clamp(40, 2000);
        let gap_ms = opts.gap_ms.unwrap_or(50).min(1000);
        let volume = opts.volume.unwrap_or(10).min(63);
        let total_duration_samples = (WIRE_CLOCK_RATE * duration_ms) / 1000;
        let gap_ticks = gap_ms.div_ceil(self.ptime_ms);

        let mut state = self.state.lock().unwrap();
        if state.dtmf_pt.is_none() {
            return Err("DTMF telephone-event is disabled on this MediaSession".to_string());
        }
        for event in codes {
            state.dtmf_queue.push_back(DtmfStep {
                event,
                volume,
                total_duration_samples,
                elapsed_samples: 0,
                timestamp: 0,
                started: false,
                end_repeats_left: 3,
                gap_ticks_left: gap_ticks,
            });
        }
        Ok(())
    }

    pub fn create_offer(&self, opts: CreateOfferOptions) -> String {
        let mut state = self.state.lock().unwrap();
        state.sdp_session_version = state.sdp_session_version.saturating_add(1);
        state.offered_dtmf_pt = state.dtmf_pt;
        let codecs: Vec<(MediaCodec, u8)> = self
            .codecs
            .iter()
            .map(|c| (*c, c.static_payload_type()))
            .collect();
        let srtp_crypto = state
            .srtp_tx
            .as_ref()
            .filter(|_| state.srtp_mode != SrtpMode::Disabled)
            .map(|tx| (1u32, tx.key_b64.as_str()));
        let origin_user = opts.origin.as_deref().unwrap_or("celld");
        let session_name = opts.session_name.as_deref().unwrap_or("celld-media");
        build_sdp(&SdpBuildParams {
            origin_user,
            session_id: state.sdp_session_id,
            session_version: state.sdp_session_version,
            session_name,
            local_ip: &state.local_ip_advertised,
            local_port: self.local_port,
            rtcp_port: self.rtcp_port,
            rtcp_mux: state.rtcp_mux,
            codecs: &codecs,
            dtmf_pt: state.dtmf_pt,
            ptime_ms: self.ptime_ms,
            direction: state.direction,
            srtp_crypto,
            answering: None,
        })
    }

    pub async fn accept_offer(
        &self,
        offer_sdp: &str,
        opts: NegotiateOptions,
    ) -> Result<(String, MediaSessionMeta), NegotiateError> {
        let offer = SdpOffer::parse(offer_sdp)?;
        let (srtp_mode, dtmf_pt, rtcp_mux) = {
            let state = self.state.lock().unwrap();
            (state.srtp_mode, state.dtmf_pt, state.rtcp_mux)
        };
        // Fails before anything changes, so a refused re-INVITE leaves the call as it was.
        let (accepted, negotiated) =
            offer.negotiate(&self.codecs, srtp_mode, dtmf_pt, rtcp_mux)?;
        self.apply_negotiated(&negotiated, None, opts).await?;

        let answer_sdp = {
            let mut state = self.state.lock().unwrap();
            state.sdp_session_version = state.sdp_session_version.saturating_add(1);
            // The tag tells the offerer which of its keys we took.
            let srtp_crypto = negotiated
                .remote_crypto
                .as_ref()
                .zip(state.srtp_tx.as_ref())
                .filter(|_| negotiated.srtp_active)
                .map(|(chosen, tx)| (chosen.tag, tx.key_b64.as_str()));
            build_sdp(&SdpBuildParams {
                origin_user: "celld",
                session_id: state.sdp_session_id,
                session_version: state.sdp_session_version,
                session_name: "celld-media",
                local_ip: &state.local_ip_advertised,
                local_port: self.local_port,
                rtcp_port: self.rtcp_port,
                rtcp_mux: negotiated.rtcp_mux,
                codecs: &[(negotiated.codec, negotiated.payload_type)],
                dtmf_pt: negotiated.dtmf_payload_type,
                ptime_ms: self.ptime_ms,
                direction: negotiated.direction,
                srtp_crypto,
                answering: Some(Answering {
                    lines: &offer.lines,
                    accepted,
                }),
            })
        };
        Ok((answer_sdp, self.meta()))
    }

    pub async fn apply_answer(
        &self,
        answer_sdp: &str,
        opts: NegotiateOptions,
    ) -> Result<MediaSessionMeta, NegotiateError> {
        let answer = SdpOffer::parse(answer_sdp)?;
        let (srtp_mode, dtmf_pt, offered_dtmf_pt, rtcp_mux) = {
            let state = self.state.lock().unwrap();
            (
                state.srtp_mode,
                state.dtmf_pt,
                state.offered_dtmf_pt,
                state.rtcp_mux,
            )
        };
        let (_, negotiated) = answer.negotiate(&self.codecs, srtp_mode, dtmf_pt, rtcp_mux)?;
        let offered = (negotiated.codec.static_payload_type(), offered_dtmf_pt);
        self.apply_negotiated(&negotiated, Some(offered), opts)
            .await?;
        Ok(self.meta())
    }

    fn source_policy(
        &self,
        sdp: Option<SocketAddr>,
        signaling_ip: Option<IpAddr>,
    ) -> SourcePolicy {
        SourcePolicy {
            sdp,
            signaling_ip,
            // With symmetric RTP off, the peer's sending port is not the one in its SDP.
            any_sdp_port: !self.symmetric_rtp,
            any_source: self.allow_any_source,
        }
    }

    /// `offered` holds our own audio and telephone-event payload types when this is an answer.
    async fn apply_negotiated(
        &self,
        negotiated: &celld_logic::media::NegotiatedSdp,
        offered: Option<(u8, Option<u8>)>,
        opts: NegotiateOptions,
    ) -> Result<(), String> {
        let signaling_ip = opts
            .signaling_address
            .as_deref()
            .map(parse_signaling_ip)
            .transpose()?;
        let remote_addr = match &negotiated.remote_addr {
            Some(addr) => Some(resolve_socket_addr(addr).await?),
            None => None,
        };
        let remote_rtcp_addr = match &negotiated.remote_rtcp_addr {
            Some(addr) => Some(resolve_socket_addr(addr).await?),
            None => None,
        };
        let probed_local_ip = if self.explicit_advertise_addr.is_none()
            && self.listen_addr.is_unspecified()
        {
            match remote_addr {
                Some(remote) => probe_local_ip_for_remote(remote).await,
                None => None,
            }
        } else {
            None
        };
        let srtp_rx = match (&negotiated.remote_crypto, negotiated.srtp_active) {
            (Some(c), true) => Some(
                SrtpReceiver::new(&c.key_b64)
                    .map_err(|e| format!("invalid remote SRTP crypto key: {e}"))?,
            ),
            (None, true) => {
                return Err("SRTP negotiated active without remote crypto key".to_string());
            }
            (_, false) => None,
        };

        let mut state = self.state.lock().unwrap();
        if let Some(ip) = probed_local_ip {
            state.local_ip_advertised = ip.to_string();
        }
        if state.codec != negotiated.codec {
            state.codec = negotiated.codec;
            state.encoder = create_encoder(to_engine_codec(negotiated.codec))
                .map_err(|e| format!("create encoder: {e}"))?;
            state.decoder = create_decoder(to_engine_codec(negotiated.codec))
                .map_err(|e| format!("create decoder: {e}"))?;
        }
        state.payload_type = negotiated.payload_type;
        state.dtmf_pt = negotiated.dtmf_payload_type;
        let (offered_pt, offered_dtmf_pt) =
            offered.unwrap_or((negotiated.payload_type, negotiated.dtmf_payload_type));
        state.rx_audio_pts = [negotiated.payload_type, offered_pt];
        state.rx_dtmf_pts = [
            negotiated.dtmf_payload_type,
            negotiated.dtmf_payload_type.and(offered_dtmf_pt),
        ];
        state.direction = negotiated.direction;
        state.on_hold = negotiated.on_hold;
        state.rtcp_mux = negotiated.rtcp_mux;
        let now = crate::asyncrt::mono_ms();
        let signaling_ip = signaling_ip.or(state.latch.policy().signaling_ip);
        let policy = self.source_policy(remote_addr, signaling_ip);
        state.latch.renegotiate(policy, now);
        // A hold gives no address. Keep the old one for when the call resumes.
        if let Some(sdp) = remote_addr {
            state.aim_at(sdp, self.symmetric_rtp);
            state.remote_rtcp_addr = if state.rtcp_mux {
                state.remote_addr
            } else {
                remote_rtcp_addr
            };
        }
        if let Some(rx) = srtp_rx {
            match state.srtp_tx.as_mut() {
                Some(tx) => tx.active = true,
                None => state.set_srtp_tx(Some(SrtpSender::generate(true)?)),
            }
            state.set_srtp_rx(rx);
        } else {
            state.srtp_rx = None;
            // Sequence numbers run on without SRTP, so a context left behind would miss a
            // wrap. Have a new key ready in case a later offer needs one.
            if state.srtp_tx.as_ref().is_some_and(|tx| tx.used) {
                state.set_srtp_tx(Some(SrtpSender::generate(false)?));
            } else if let Some(tx) = state.srtp_tx.as_mut() {
                tx.active = false;
            }
        }
        state.last_rx_mono_ms = now;
        Ok(())
    }

    pub async fn update(&self, patch: MediaUpdatePatch) -> Result<MediaSessionMeta, String> {
        let remote_addr = match &patch.remote {
            Some(r) => Some(resolve_socket_addr(r).await?),
            None => None,
        };
        let probed_local_ip = if self.explicit_advertise_addr.is_none()
            && self.listen_addr.is_unspecified()
        {
            match remote_addr {
                Some(remote) => probe_local_ip_for_remote(remote).await,
                None => None,
            }
        } else {
            None
        };
        let mut state = self.state.lock().unwrap();
        if let Some(ip) = probed_local_ip {
            state.local_ip_advertised = ip.to_string();
        }
        if let Some(addr) = remote_addr {
            let policy = self.source_policy(Some(addr), state.latch.policy().signaling_ip);
            state.latch.renegotiate(policy, crate::asyncrt::mono_ms());
            state.aim_at(addr, self.symmetric_rtp);
            if state.rtcp_mux {
                state.remote_rtcp_addr = state.remote_addr;
            } else {
                state.remote_rtcp_addr =
                    Some(SocketAddr::new(addr.ip(), addr.port().saturating_add(1)));
            }
        }
        if let Some(codec_name) = &patch.codec {
            let codec = MediaCodec::parse(codec_name)
                .ok_or_else(|| format!("unsupported codec: {codec_name}"))?;
            if state.codec != codec {
                state.codec = codec;
                state.payload_type = codec.static_payload_type();
                state.rx_audio_pts = [state.payload_type; 2];
                state.encoder = create_encoder(to_engine_codec(codec))
                    .map_err(|e| format!("create encoder: {e}"))?;
                state.decoder = create_decoder(to_engine_codec(codec))
                    .map_err(|e| format!("create decoder: {e}"))?;
            }
        }
        if let Some(dir_s) = &patch.direction {
            state.direction = MediaDirection::parse(dir_s)
                .ok_or_else(|| format!("invalid direction: {dir_s}"))?;
        }
        if let Some(srtp) = &patch.srtp {
            if let Some(suite) = &srtp.suite {
                if !suite.eq_ignore_ascii_case(SRTP_SUITE_AES_CM_128_HMAC_SHA1_80) {
                    return Err(format!("unsupported SRTP suite: {suite}"));
                }
            }
            if let Some(mode_s) = &srtp.mode {
                state.srtp_mode = SrtpMode::parse(mode_s)
                    .ok_or_else(|| format!("invalid SRTP mode: {mode_s}"))?;
                if state.srtp_mode == SrtpMode::Disabled {
                    state.set_srtp_tx(None);
                    state.srtp_rx = None;
                } else if state.srtp_tx.is_none() {
                    // For the next offer. The call stays plain until the peer agrees.
                    state.srtp_tx = Some(SrtpSender::generate(false)?);
                }
            }
            if let Some(local_key) = &srtp.local_key {
                let new = SrtpSender::new(local_key, true)?;
                if state.retired_srtp_keys.contains(&new.key) {
                    return Err(
                        "srtp.localKey was already used on this MediaSession; use a new key"
                            .to_string(),
                    );
                }
                match state.srtp_tx.as_mut().filter(|tx| tx.key == new.key) {
                    Some(tx) => tx.active = true,
                    None => state.set_srtp_tx(Some(new)),
                }
            }
            if let Some(remote_key) = &srtp.remote_key {
                state.set_srtp_rx(SrtpReceiver::new(remote_key)?);
            }
        }
        state.last_rx_mono_ms = crate::asyncrt::mono_ms();
        // `meta()` takes the same lock.
        drop(state);
        Ok(self.meta())
    }

    pub async fn next_event(&self) -> Option<MediaEvent> {
        loop {
            let notified = self.events_notify.notified();
            {
                let mut q = self.events.lock().unwrap();
                if let Some(ev) = q.pop_front() {
                    return Some(ev);
                }
                if self.closed.load(Ordering::Acquire) {
                    return None;
                }
            }
            notified.await;
        }
    }

    fn spawn_tasks(self: &Arc<Self>) {
        let rx_self = self.clone();
        crate::asyncrt::spawn(async move {
            rx_self.run_recv_loop().await;
        });
        let tx_self = self.clone();
        crate::asyncrt::spawn(async move {
            tx_self.run_pacer_loop().await;
        });
    }

    async fn run_recv_loop(&self) {
        let mut shutdown_rx = self.shutdown_tx.subscribe();
        let mut rtp_buf = vec![0u8; 4096];
        let mut rtcp_buf = vec![0u8; 4096];

        loop {
            if self.closed.load(Ordering::Acquire) {
                break;
            }
            enum RecvEvent {
                Shutdown,
                Rtp(std::io::Result<(usize, SocketAddr)>),
                Rtcp(std::io::Result<(usize, SocketAddr)>),
            }
            let ev = {
                let mut rtcp_fut = Box::pin(async {
                    match &self.rtcp_socket {
                        Some(sock) => sock.recv_from(&mut rtcp_buf).await,
                        None => std::future::pending().await,
                    }
                });
                crate::asyncrt::select! {
                    _ = shutdown_rx.changed() => RecvEvent::Shutdown,
                    res = self.rtp_socket.recv_from(&mut rtp_buf) => RecvEvent::Rtp(res),
                    res = &mut rtcp_fut => RecvEvent::Rtcp(res),
                }
            };
            match ev {
                RecvEvent::Shutdown => break,
                RecvEvent::Rtp(Ok((n, src))) => {
                    self.handle_rtp_or_mux_datagram(&rtp_buf[..n], src).await;
                }
                RecvEvent::Rtp(Err(e)) => {
                    if !self.closed.load(Ordering::Acquire) {
                        self.push_event(MediaEvent::Error {
                            message: format!("RTP recv error: {e}"),
                        });
                    }
                    break;
                }
                RecvEvent::Rtcp(Ok((n, src))) => {
                    self.handle_rtcp_datagram(&rtcp_buf[..n], src);
                }
                RecvEvent::Rtcp(Err(_)) => {}
            }
        }
    }

    async fn handle_rtp_or_mux_datagram(&self, data: &[u8], src: SocketAddr) {
        if is_rtcp_packet(data) {
            self.handle_rtcp_datagram(data, src);
            return;
        }

        // Unprotect SRTP if active, parse RTP, handle symmetric RTP & DTMF
        enum InboundAction {
            Drop,
            Dtmf(u8, u16, u8, u32, bool),
            BridgePassthrough(BridgePeerLink, RtpHeader, Vec<u8>),
            BridgeTranscode(BridgePeerLink, Vec<i16>),
            DeliverDirect(Vec<i16>),
            BufferedInJitter,
        }

        let action = {
            let mut state = self.state.lock().unwrap();
            let authenticated = state.srtp_rx.is_some();
            let plaintext: Vec<u8>;
            let rtp_slice = if let Some(srtp_rx) = state.srtp_rx.as_mut() {
                match srtp_rx.unprotect_rtp(data) {
                    Some(pt) => {
                        plaintext = pt;
                        plaintext.as_slice()
                    }
                    None => return,
                }
            } else {
                data
            };

            let Some((header, payload)) = parse_rtp(rtp_slice) else {
                return;
            };
            // Checked only now, so that SRTP follows the sequence numbers through a hold.
            if !state.direction.can_recv() {
                return;
            }
            let now = crate::asyncrt::mono_ms();
            let arrival = RtpArrival {
                src,
                ssrc: header.ssrc,
                sequence: header.sequence,
                authenticated,
            };
            if !state.receives(header.payload_type) {
                // Unplayable, such as unnegotiated comfort noise, but the peer is still there.
                if state.latch.note_unplayable(arrival, now) {
                    state.last_rx_mono_ms = now;
                }
                return;
            }
            if !state.latch.accept_rtp(arrival, now) {
                return;
            }
            let source = state.latch.locked_addr().filter(|_| self.symmetric_rtp);
            if let Some(source) = source.filter(|_| state.remote_addr != source) {
                state.remote_addr = Some(source);
                if state.rtcp_mux {
                    state.remote_rtcp_addr = Some(source);
                }
                self.push_event(MediaEvent::Remotechange {
                    remote_address: source.to_string(),
                });
            }
            state.last_rx_mono_ms = now;
            self.counters
                .record_received(payload.len() as u64, header.sequence);

            if state.receives_dtmf(header.payload_type) && payload.len() >= 4 {
                let event = payload[0];
                let end = (payload[1] & 0x80) != 0;
                let volume = payload[1] & 0x3F;
                let duration_samples = u16::from_be_bytes([payload[2], payload[3]]);
                let bridge = self.bridge_rx.lock().unwrap().clone();
                if let Some(link) = bridge {
                    if link.mode == BridgeMode::Passthrough {
                        InboundAction::BridgePassthrough(link, header, payload.to_vec())
                    } else {
                        InboundAction::Dtmf(event, duration_samples, volume, header.timestamp, end)
                    }
                } else {
                    InboundAction::Dtmf(event, duration_samples, volume, header.timestamp, end)
                }
            } else if let Some(link) = self.bridge_rx.lock().unwrap().clone() {
                match link.mode {
                    BridgeMode::Passthrough | BridgeMode::Auto => {
                        InboundAction::BridgePassthrough(link, header, payload.to_vec())
                    }
                    BridgeMode::Transcode => {
                        let mut pcm = Vec::with_capacity(payload.len());
                        link.decoder.lock().unwrap().decode(payload, &mut pcm);
                        InboundAction::BridgeTranscode(link, pcm)
                    }
                }
            } else if self.format == MediaFormat::Encoded {
                self.push_inbound_bytes(payload.to_vec());
                InboundAction::Drop
            } else if let Some(jitter) = state.jitter.as_mut() {
                jitter.push(header.sequence, header.timestamp, payload.to_vec());
                InboundAction::BufferedInJitter
            } else {
                let mut pcm = Vec::with_capacity(payload.len());
                state.decoder.decode(payload, &mut pcm);
                InboundAction::DeliverDirect(pcm)
            }
        };

        match action {
            InboundAction::Drop | InboundAction::BufferedInJitter => {}
            InboundAction::DeliverDirect(pcm) => self.push_inbound_pcm(&pcm),
            InboundAction::Dtmf(event, duration_samples, volume, ts, end) => {
                if end {
                    let emit = {
                        let mut state = self.state.lock().unwrap();
                        if state.last_dtmf_rx != Some((ts, event)) {
                            state.last_dtmf_rx = Some((ts, event));
                            true
                        } else {
                            false
                        }
                    };
                    if emit {
                        if let Some(digit) = dtmf_code_to_str(event) {
                            let duration_ms =
                                (u32::from(duration_samples) * 1000) / WIRE_CLOCK_RATE;
                            self.push_event(MediaEvent::Dtmf {
                                digit: digit.to_string(),
                                duration_ms,
                                volume,
                            });
                            if let Some(link) = self.bridge_rx.lock().unwrap().clone() {
                                if link.mode == BridgeMode::Transcode {
                                    let _ = link.peer.send_dtmf(
                                        digit,
                                        DtmfSendOptions {
                                            duration_ms: Some(duration_ms.max(40)),
                                            gap_ms: Some(0),
                                            volume: Some(volume),
                                        },
                                    );
                                }
                            }
                        }
                    }
                }
            }
            InboundAction::BridgePassthrough(link, header, payload) => {
                self.forward_passthrough(&link, &header, &payload).await;
            }
            InboundAction::BridgeTranscode(link, pcm) => {
                let bytes = (pcm.len() * 2) as u64;
                if link.is_leg_a {
                    link.counters.packets_a_to_b.fetch_add(1, Ordering::Relaxed);
                    link.counters
                        .bytes_a_to_b
                        .fetch_add(bytes, Ordering::Relaxed);
                } else {
                    link.counters.packets_b_to_a.fetch_add(1, Ordering::Relaxed);
                    link.counters
                        .bytes_b_to_a
                        .fetch_add(bytes, Ordering::Relaxed);
                }
                link.peer.push_bridge_pcm(&pcm);
            }
        }
    }

    async fn forward_passthrough(&self, link: &BridgePeerLink, in_header: &RtpHeader, payload: &[u8]) {
        let is_dtmf = {
            let state = self.state.lock().unwrap();
            state.receives_dtmf(in_header.payload_type)
        };

        let ts_delta = {
            let mut offset = link.ts_offset.lock().unwrap();
            let base = *offset.get_or_insert(in_header.timestamp);
            in_header.timestamp.wrapping_sub(base)
        };

        let (remote_opt, out_pkt) = {
            let mut peer_state = link.peer.state.lock().unwrap();
            if !peer_state.direction.can_send() {
                return;
            }
            let Some(remote) = peer_state.remote_addr else {
                return;
            };
            let out_pt = if is_dtmf {
                let Some(pt) = peer_state.dtmf_pt else {
                    return;
                };
                pt
            } else {
                peer_state.payload_type
            };
            let seq = peer_state.tx_seq;
            peer_state.tx_seq = peer_state.tx_seq.wrapping_add(1);
            let ts = peer_state.tx_timestamp.wrapping_add(ts_delta);
            let mut out_header = RtpHeader::new(out_pt, seq, ts, link.peer.ssrc);
            out_header.marker = in_header.marker;
            let raw = RtpPacket::new(out_header, payload.to_vec()).to_bytes();
            let Some(wire) = peer_state.protect(raw, SrtpContext::protect_rtp) else {
                return;
            };
            (Some(remote), wire)
        };

        if let Some(remote) = remote_opt {
            if link.peer.rtp_socket.send_to(&out_pkt, remote).await.is_ok() {
                link.peer.counters.record_sent(payload.len() as u64);
                if link.is_leg_a {
                    link.counters.packets_a_to_b.fetch_add(1, Ordering::Relaxed);
                    link.counters
                        .bytes_a_to_b
                        .fetch_add(payload.len() as u64, Ordering::Relaxed);
                } else {
                    link.counters.packets_b_to_a.fetch_add(1, Ordering::Relaxed);
                    link.counters
                        .bytes_b_to_a
                        .fetch_add(payload.len() as u64, Ordering::Relaxed);
                }
            }
        }
    }

    fn handle_rtcp_datagram(&self, data: &[u8], src: SocketAddr) {
        let mut state = self.state.lock().unwrap();
        let authenticated = state.srtp_rx.is_some();
        let plain: Vec<u8>;
        let slice = if let Some(srtp_rx) = state.srtp_rx.as_mut() {
            match srtp_rx.unprotect_rtcp(data) {
                Some(pt) => {
                    plain = pt;
                    plain.as_slice()
                }
                None => return,
            }
        } else {
            data
        };
        let Some(summary) = parse_rtcp(slice) else {
            return;
        };
        let arrival = RtcpArrival {
            src,
            sender_ssrc: summary.sender_ssrc,
            has_bye: !summary.bye_ssrcs.is_empty(),
            authenticated,
            rtcp_mux: state.rtcp_mux,
            negotiated_rtcp: state.remote_rtcp_addr,
        };
        if !state.latch.accept_rtcp(arrival) {
            return;
        }
        if summary.has_report {
            let stats = self.counters.snapshot();
            self.push_event(MediaEvent::Rtcp {
                packets_lost: stats.packets_lost,
                jitter_ms: stats.jitter_ms,
            });
        }
        if summary.bye_ssrcs.is_empty() {
            state.last_rx_mono_ms = crate::asyncrt::mono_ms();
        } else if let Some(ssrc) = state.latch.take_bye(&summary.bye_ssrcs) {
            self.push_event(MediaEvent::Rtcpbye { ssrc });
        }
    }

    async fn run_pacer_loop(&self) {
        let mut shutdown_rx = self.shutdown_tx.subscribe();
        let mut tick = crate::asyncrt::interval(Duration::from_millis(u64::from(self.ptime_ms)));
        tick.set_missed_tick_behavior(crate::asyncrt::MissedTickBehavior::Skip);
        let samples_per_frame = ((WIRE_CLOCK_RATE * self.ptime_ms) / 1000) as usize;
        let mut last_rtcp_mono_ms = crate::asyncrt::mono_ms();
        let mut consecutive_plc_frames: u32 = 0;
        let mut inbound_wire_pcm: VecDeque<i16> = VecDeque::new();

        loop {
            crate::asyncrt::select! {
                _ = shutdown_rx.changed() => {
                    break;
                }
                _ = tick.tick() => {
                    if self.closed.load(Ordering::Acquire) {
                        break;
                    }
                    let now = crate::asyncrt::mono_ms();

                    // 1. Pop jitter buffer if active & not bridged (supports sub-ptime packets such as 10 ms PCMU)
                    if self.bridge_rx.lock().unwrap().is_none() && self.format != MediaFormat::Encoded {
                        let popped: Option<Vec<i16>> = {
                            let mut state = self.state.lock().unwrap();
                            if state.jitter.is_some() {
                                let mut pops = 0usize;
                                while inbound_wire_pcm.len() < samples_per_frame && pops < MAX_POPS_PER_TICK {
                                    pops += 1;
                                    let next_pkt = state.jitter.as_mut().unwrap().pop();
                                    match next_pkt {
                                        Some(pkt) if pkt.synthesized || pkt.payload.is_empty() => {
                                            consecutive_plc_frames = consecutive_plc_frames.saturating_add(1);
                                            if consecutive_plc_frames <= MAX_CONSECUTIVE_PLC_FRAMES {
                                                let pad = samples_per_frame.saturating_sub(inbound_wire_pcm.len());
                                                inbound_wire_pcm.extend(std::iter::repeat_n(0i16, pad));
                                            } else {
                                                // End of burst / DTX silence gap or buffer-overflow desync:
                                                // reset jitter state and keep the newest 4 packets to resync cleanly.
                                                let jitter = state.jitter.as_mut().unwrap();
                                                if jitter.is_empty() {
                                                    jitter.reset();
                                                } else {
                                                    let buffered = jitter.flush();
                                                    jitter.reset();
                                                    let keep_from = buffered.len().saturating_sub(4);
                                                    for p in buffered.into_iter().skip(keep_from) {
                                                        jitter.push(p.seq, p.timestamp, p.payload);
                                                    }
                                                }
                                                consecutive_plc_frames = 0;
                                                inbound_wire_pcm.clear();
                                            }
                                            break;
                                        }
                                        Some(pkt) => {
                                            consecutive_plc_frames = 0;
                                            let mut pcm = Vec::with_capacity(pkt.payload.len() * 2);
                                            state.decoder.decode(&pkt.payload, &mut pcm);
                                            inbound_wire_pcm.extend(pcm);
                                        }
                                        None => {
                                            consecutive_plc_frames = 0;
                                            break;
                                        }
                                    }
                                }
                                if inbound_wire_pcm.len() >= samples_per_frame {
                                    Some(inbound_wire_pcm.drain(..samples_per_frame).collect())
                                } else {
                                    None
                                }
                            } else {
                                None
                            }
                        };
                        if let Some(pcm) = popped {
                            self.push_inbound_pcm(&pcm);
                        } else if self.read_frame_ms > self.ptime_ms {
                            let should_flush = {
                                let q = self.inbound.lock().unwrap();
                                !q.pending_pcm_8k.is_empty()
                                    && now.saturating_sub(q.last_pcm_mono_ms)
                                        >= u64::from(self.read_frame_ms)
                            };
                            if should_flush {
                                self.flush_pending_inbound_pcm();
                            }
                        }
                    }

                    // 2. Outbound pacing (unless passthrough-bridged)
                    if !self.bridge_tx_passthrough.load(Ordering::Acquire) {
                        self.pace_one_outbound_frame(now, samples_per_frame).await;
                    }

                    // 3. Periodic RTCP SR/RR
                    if now.saturating_sub(last_rtcp_mono_ms) >= RTCP_REPORT_INTERVAL_MS {
                        last_rtcp_mono_ms = now;
                        self.send_periodic_rtcp().await;
                    }

                    // 4. Idle timeout watchdog (tracks inbound RTP/RTCP activity)
                    let (idle_for, limit, reason) = {
                        let state = self.state.lock().unwrap();
                        let idle_for = now.saturating_sub(state.last_rx_mono_ms);
                        if state.on_hold || !state.direction.can_recv() {
                            (idle_for, self.hold_timeout_ms, "hold_timeout")
                        } else {
                            (idle_for, self.idle_timeout_ms, "idle_timeout")
                        }
                    };
                    if limit > 0 && idle_for >= limit {
                        close_session(self.id, reason);
                        break;
                    }
                }
            }
        }
    }

    async fn pace_one_outbound_frame(&self, now_mono_ms: u64, samples_per_frame: usize) {
        enum TxPlan {
            Nothing,
            Send {
                remote: SocketAddr,
                wire_bytes: Vec<u8>,
                payload_len: usize,
            },
        }

        let plan = {
            let mut state = self.state.lock().unwrap();
            if !state.direction.can_send() {
                return;
            }
            let Some(remote) = state.remote_addr else {
                return;
            };

            // Advance timestamp across idle gaps so talkspurts keep wall-clock alignment
            let mut talkspurt_marker = false;
            if let Some(prev_ms) = state.last_tx_mono_ms {
                let elapsed_ms = now_mono_ms.saturating_sub(prev_ms);
                let expected_ticks = (elapsed_ms / u64::from(self.ptime_ms)).max(1);
                if expected_ticks > 1 {
                    let gap_samples = ((expected_ticks - 1) * samples_per_frame as u64) as u32;
                    state.tx_timestamp = state.tx_timestamp.wrapping_add(gap_samples);
                    talkspurt_marker = true;
                }
            } else {
                talkspurt_marker = true;
            }

            // Priority 1: RFC 4733 DTMF queue
            if let Some(mut step) = state.dtmf_queue.pop_front() {
                if !step.started {
                    step.started = true;
                    step.timestamp = state.tx_timestamp;
                }
                let mut marker = false;
                let mut end_bit = false;
                if step.elapsed_samples == 0 {
                    marker = true;
                }
                let mut emit_packet = false;
                if step.elapsed_samples < step.total_duration_samples {
                    step.elapsed_samples = step
                        .elapsed_samples
                        .saturating_add(samples_per_frame as u32)
                        .min(step.total_duration_samples);
                    if step.elapsed_samples >= step.total_duration_samples {
                        end_bit = true;
                        step.end_repeats_left = step.end_repeats_left.saturating_sub(1);
                    }
                    emit_packet = true;
                } else if step.end_repeats_left > 0 {
                    end_bit = true;
                    step.end_repeats_left -= 1;
                    emit_packet = true;
                } else if step.gap_ticks_left > 0 {
                    step.gap_ticks_left -= 1;
                    state.tx_timestamp = state.tx_timestamp.wrapping_add(samples_per_frame as u32);
                    state.last_tx_mono_ms = Some(now_mono_ms);
                }

                let finished = step.elapsed_samples >= step.total_duration_samples
                    && step.end_repeats_left == 0
                    && step.gap_ticks_left == 0;

                if emit_packet {
                    let dur_u16 = step.elapsed_samples.min(u32::from(u16::MAX)) as u16;
                    let dtmf_payload = vec![
                        step.event,
                        (if end_bit { 0x80 } else { 0 }) | (step.volume & 0x3F),
                        (dur_u16 >> 8) as u8,
                        (dur_u16 & 0xFF) as u8,
                    ];
                    let pt = state.dtmf_pt.unwrap_or(DEFAULT_DTMF_PT);
                    let seq = state.tx_seq;
                    state.tx_seq = state.tx_seq.wrapping_add(1);
                    let mut hdr = RtpHeader::new(pt, seq, step.timestamp, self.ssrc);
                    hdr.marker = marker;
                    let raw = RtpPacket::new(hdr, dtmf_payload.clone()).to_bytes();
                    let Some(wire_bytes) = state.protect(raw, SrtpContext::protect_rtp) else {
                        return;
                    };
                    if end_bit && step.end_repeats_left == 0 {
                        state.tx_timestamp =
                            state.tx_timestamp.wrapping_add(step.total_duration_samples);
                    }
                    state.last_tx_mono_ms = Some(now_mono_ms);
                    if !finished {
                        state.dtmf_queue.push_front(step);
                    }
                    TxPlan::Send {
                        remote,
                        wire_bytes,
                        payload_len: dtmf_payload.len(),
                    }
                } else {
                    if !finished {
                        state.dtmf_queue.push_front(step);
                    }
                    TxPlan::Nothing
                }
            } else {
                // Priority 2: Outbound audio FIFO
                let payload_opt: Option<Vec<u8>> = {
                    let mut q = self.outbound.lock().unwrap();
                    let out = match &mut *q {
                        OutboundQueue::Encoded { packets, .. } => packets.pop_front(),
                        OutboundQueue::Pcm { samples, .. } => {
                            if samples.is_empty() {
                                if self.comfort_silence && !state.muted {
                                    let silence = vec![0i16; samples_per_frame];
                                    let mut enc = Vec::with_capacity(samples_per_frame);
                                    state.encoder.encode(&silence, &mut enc);
                                    Some(enc)
                                } else {
                                    None
                                }
                            } else {
                                let take = samples_per_frame.min(samples.len());
                                let mut frame: Vec<i16> = samples.drain(..take).collect();
                                if frame.len() < samples_per_frame {
                                    frame.resize(samples_per_frame, 0);
                                }
                                if state.muted {
                                    frame.fill(0);
                                }
                                let mut enc = Vec::with_capacity(samples_per_frame);
                                state.encoder.encode(&frame, &mut enc);
                                Some(enc)
                            }
                        }
                    };
                    drop(q);
                    if out.is_some() {
                        self.outbound_space_notify.notify_waiters();
                    }
                    out
                };

                if let Some(payload) = payload_opt {
                    let seq = state.tx_seq;
                    state.tx_seq = state.tx_seq.wrapping_add(1);
                    let ts = state.tx_timestamp;
                    state.tx_timestamp =
                        state.tx_timestamp.wrapping_add(samples_per_frame as u32);
                    state.last_tx_mono_ms = Some(now_mono_ms);
                    let mut hdr = RtpHeader::new(state.payload_type, seq, ts, self.ssrc);
                    hdr.marker = talkspurt_marker;
                    let payload_len = payload.len();
                    let raw = RtpPacket::new(hdr, payload).to_bytes();
                    let Some(wire_bytes) = state.protect(raw, SrtpContext::protect_rtp) else {
                        return;
                    };
                    TxPlan::Send {
                        remote,
                        wire_bytes,
                        payload_len,
                    }
                } else {
                    TxPlan::Nothing
                }
            }
        };

        if let TxPlan::Send {
            remote,
            wire_bytes,
            payload_len,
        } = plan
        {
            if self.rtp_socket.send_to(&wire_bytes, remote).await.is_ok() {
                self.counters.record_sent(payload_len as u64);
            }
        }
    }

    async fn send_periodic_rtcp(&self) {
        let stats = self.counters.snapshot();
        if stats.packets_sent == 0 && stats.packets_received == 0 {
            return;
        }
        let (target_opt, wire_opt) = {
            let mut state = self.state.lock().unwrap();
            let Some(target) = state.remote_rtcp_addr.or(state.remote_addr) else {
                return;
            };
            let raw = if stats.packets_sent > 0 {
                build_rtcp_sr(
                    self.ssrc,
                    stats.packets_sent as u32,
                    stats.bytes_sent as u32,
                )
            } else {
                build_rtcp_rr(
                    self.ssrc,
                    0,
                    0,
                    stats.packets_lost as u32,
                    stats.extended_highest_seq,
                    (stats.jitter_ms * (WIRE_CLOCK_RATE as f64 / 1000.0)) as u32,
                )
            };
            let wire = state.protect(raw, SrtpContext::protect_rtcp);
            (Some(target), wire)
        };
        if let (Some(target), Some(wire)) = (target_opt, wire_opt) {
            let sock = self.rtcp_socket.as_ref().unwrap_or(&self.rtp_socket);
            let _ = sock.send_to(&wire, target).await;
        }
    }

    async fn send_rtcp_bye(&self) {
        let (target_opt, wire_opt) = {
            let mut state = self.state.lock().unwrap();
            let Some(target) = state.remote_rtcp_addr.or(state.remote_addr) else {
                return;
            };
            let raw = build_rtcp_bye(self.ssrc);
            let wire = state.protect(raw, SrtpContext::protect_rtcp);
            (Some(target), wire)
        };
        if let (Some(target), Some(wire)) = (target_opt, wire_opt) {
            let sock = self.rtcp_socket.as_ref().unwrap_or(&self.rtp_socket);
            let _ = sock.send_to(&wire, target).await;
        }
    }
}

pub fn reserve_session_id() -> u64 {
    next_session_id()
}

pub async fn create_session(
    scope: Option<String>,
    opts: MediaSessionOptions,
) -> Result<MediaSessionMeta, String> {
    create_session_with_id(next_session_id(), scope, opts).await
}

pub async fn create_session_with_id(
    id: u64,
    scope: Option<String>,
    opts: MediaSessionOptions,
) -> Result<MediaSessionMeta, String> {
    let codecs = if let Some(list) = &opts.codecs {
        if list.is_empty() {
            return Err("codecs list cannot be empty".to_string());
        }
        let mut parsed = Vec::with_capacity(list.len());
        for c in list {
            parsed.push(MediaCodec::parse(c).ok_or_else(|| format!("unsupported codec: {c}"))?);
        }
        parsed
    } else if let Some(c) = &opts.codec {
        vec![MediaCodec::parse(c).ok_or_else(|| format!("unsupported codec: {c}"))?]
    } else {
        vec![MediaCodec::Pcmu, MediaCodec::Pcma]
    };
    let primary_codec = codecs[0];

    let format = match &opts.format {
        Some(f) => MediaFormat::parse(f)?,
        None => MediaFormat::PcmS16Le,
    };
    let sample_rate = opts.sample_rate.unwrap_or(DEFAULT_SAMPLE_RATE);
    if !(8000..=96000).contains(&sample_rate) {
        return Err(format!("sampleRate must be between 8000 and 96000, got {sample_rate}"));
    }
    let read_sample_rate = opts.read_sample_rate.unwrap_or(sample_rate);
    if !(8000..=96000).contains(&read_sample_rate) {
        return Err(format!(
            "readSampleRate must be between 8000 and 96000, got {read_sample_rate}"
        ));
    }
    let write_sample_rate = opts.write_sample_rate.unwrap_or(sample_rate);
    if !(8000..=96000).contains(&write_sample_rate) {
        return Err(format!(
            "writeSampleRate must be between 8000 and 96000, got {write_sample_rate}"
        ));
    }
    let ptime_ms = opts.ptime_ms.unwrap_or(DEFAULT_PTIME_MS);
    if ![10, 20, 30, 40, 60].contains(&ptime_ms) {
        return Err(format!("ptimeMs must be 10, 20, 30, 40, or 60, got {ptime_ms}"));
    }
    let read_frame_ms = opts.read_frame_ms.unwrap_or(ptime_ms);
    if read_frame_ms < ptime_ms || read_frame_ms > 1000 || !read_frame_ms.is_multiple_of(ptime_ms) {
        return Err(format!(
            "readFrameMs must be a multiple of ptimeMs ({ptime_ms}) between {ptime_ms} and 1000, got {read_frame_ms}"
        ));
    }
    if format == MediaFormat::Encoded && read_frame_ms != ptime_ms {
        return Err(
            "readFrameMs batching is only supported for PCM formats (pcm_s16le, pcm_f32le)"
                .to_string(),
        );
    }
    let direction = match &opts.direction {
        Some(d) => MediaDirection::parse(d).ok_or_else(|| format!("invalid direction: {d}"))?,
        None => MediaDirection::SendRecv,
    };
    let srtp_mode = match opts.srtp.as_ref().and_then(|s| s.mode.as_deref()) {
        Some(m) => SrtpMode::parse(m).ok_or_else(|| format!("invalid srtp mode: {m}"))?,
        None => SrtpMode::Disabled,
    };
    if let Some(suite) = opts.srtp.as_ref().and_then(|s| s.suite.as_deref()) {
        if !suite.eq_ignore_ascii_case(SRTP_SUITE_AES_CM_128_HMAC_SHA1_80) {
            return Err(format!("unsupported SRTP suite: {suite}"));
        }
    }

    let rtcp_mux = opts.rtcp_mux.unwrap_or(true);
    let symmetric_rtp = opts.symmetric_rtp.unwrap_or(true);
    let allow_any_source = opts.allow_any_source.unwrap_or(false);
    let dtmf_pt = match opts.dtmf_payload_type {
        Some(v) if v < 0 => None,
        Some(v) if (0..=127).contains(&v) => Some(v as u8),
        Some(v) => return Err(format!("invalid dtmfPayloadType: {v}")),
        None => Some(DEFAULT_DTMF_PT),
    };
    let max_inbound_buffered_ms = opts
        .max_inbound_buffered_ms
        .unwrap_or(DEFAULT_MAX_INBOUND_BUFFERED_MS)
        .max(read_frame_ms);
    let max_outbound_buffered_ms = opts
        .max_outbound_buffered_ms
        .unwrap_or(DEFAULT_MAX_OUTBOUND_BUFFERED_MS)
        .max(ptime_ms);
    let idle_timeout_ms = opts.idle_timeout_ms.unwrap_or(DEFAULT_IDLE_TIMEOUT_MS);
    // A session told never to time out does not time out on hold either.
    let hold_timeout_ms = opts.hold_timeout_ms.unwrap_or(match idle_timeout_ms {
        0 => 0,
        idle => idle.max(DEFAULT_HOLD_TIMEOUT_MS),
    });
    let comfort_silence = opts.comfort_silence.unwrap_or(false);

    let remote_addr = match &opts.remote {
        Some(r) => Some(resolve_socket_addr(r).await?),
        None => None,
    };
    let remote_rtcp_addr = remote_addr.map(|a| {
        if rtcp_mux {
            a
        } else {
            SocketAddr::new(a.ip(), a.port().saturating_add(1))
        }
    });

    let srtp_tx = if srtp_mode == SrtpMode::Disabled {
        None
    } else {
        let local_key = opts.srtp.as_ref().and_then(|s| s.local_key.as_deref());
        Some(match local_key {
            Some(key) => SrtpSender::new(key, true)?,
            None => SrtpSender::generate(true)?,
        })
    };
    let srtp_rx = opts
        .srtp
        .as_ref()
        .and_then(|s| s.remote_key.as_deref())
        .map(SrtpReceiver::new)
        .transpose()?;

    let jitter_opt = match opts
        .jitter_buffer
        .as_ref()
        .and_then(|j| j.mode.as_deref())
        .map(str::to_ascii_lowercase)
        .as_deref()
    {
        Some("none") | Some("off") => JitterModeOption::None,
        Some("fixed") => JitterModeOption::Fixed,
        Some("adaptive") | None => JitterModeOption::Adaptive,
        Some(other) => return Err(format!("invalid jitterBuffer.mode: {other}")),
    };
    let jitter = match jitter_opt {
        JitterModeOption::None => None,
        JitterModeOption::Fixed => Some(JitterBuffer::new(JitterConfig {
            mode: JitterMode::Fixed {
                delay_ms: opts
                    .jitter_buffer
                    .as_ref()
                    .and_then(|j| j.min_ms)
                    .unwrap_or(40),
            },
            clock_rate: WIRE_CLOCK_RATE,
            max_packets: 128,
        })),
        JitterModeOption::Adaptive => {
            let min_ms = opts
                .jitter_buffer
                .as_ref()
                .and_then(|j| j.min_ms)
                .unwrap_or(20);
            let max_ms = opts
                .jitter_buffer
                .as_ref()
                .and_then(|j| j.max_ms)
                .unwrap_or(200)
                .max(min_ms);
            Some(JitterBuffer::new(JitterConfig {
                mode: JitterMode::Adaptive {
                    target_ms: min_ms.max(40).min(max_ms),
                    min_ms,
                    max_ms,
                },
                clock_rate: WIRE_CLOCK_RATE,
                max_packets: 128,
            }))
        }
    };

    // Enforce node-wide session limit before binding sockets
    {
        let guard = registry().read().unwrap();
        if guard.sessions.len() >= guard.config.max_sessions_per_node {
            return Err(format!(
                "node media session limit reached ({})",
                guard.config.max_sessions_per_node
            ));
        }
    }

    let BoundMediaSockets {
        rtp_socket,
        rtcp_socket,
        pool_ports,
        listen_addr,
        advertise_addr,
    } = bind_media_sockets(rtcp_mux).await?;
    let bound_rtp = rtp_socket
        .local_addr()
        .map_err(|e| format!("local_addr failed: {e}"))?;
    let local_port = bound_rtp.port();
    let rtcp_port = match &rtcp_socket {
        Some(sock) => sock
            .local_addr()
            .map_err(|e| format!("rtcp local_addr failed: {e}"))?
            .port(),
        None => local_port,
    };
    let explicit_advertise_addr = advertise_addr.filter(|ip| !ip.is_unspecified());
    let local_ip_advertised = if explicit_advertise_addr.is_none() && listen_addr.is_unspecified()
    {
        match remote_addr {
            Some(remote) => probe_local_ip_for_remote(remote)
                .await
                .map(|ip| ip.to_string())
                .unwrap_or_else(|| choose_advertised_ip(listen_addr, advertise_addr, bound_rtp)),
            None => choose_advertised_ip(listen_addr, advertise_addr, bound_rtp),
        }
    } else {
        choose_advertised_ip(listen_addr, advertise_addr, bound_rtp)
    };

    let mut r = crate::asyncrt::rng("media_session");
    let ssrc = r.next_u32();
    let tx_seq = (r.next_u32() & 0xFFFF) as u16;
    let tx_timestamp = r.next_u32();
    let sdp_session_id = r.next_u64() & 0x7FFF_FFFF_FFFF;
    let now_mono = crate::asyncrt::mono_ms();

    let encoder = create_encoder(to_engine_codec(primary_codec))
        .map_err(|e| format!("create encoder: {e}"))?;
    let decoder = create_decoder(to_engine_codec(primary_codec))
        .map_err(|e| format!("create decoder: {e}"))?;

    let max_inbound_frames = (max_inbound_buffered_ms / read_frame_ms).max(1) as usize;
    let max_outbound_packets = (max_outbound_buffered_ms / ptime_ms).max(1) as usize;
    let max_outbound_samples = ((WIRE_CLOCK_RATE * max_outbound_buffered_ms) / 1000).max(160) as usize;
    let outbound = match format {
        MediaFormat::Encoded => OutboundQueue::Encoded {
            packets: VecDeque::new(),
            max_packets: max_outbound_packets,
        },
        MediaFormat::PcmS16Le | MediaFormat::PcmF32Le => OutboundQueue::Pcm {
            samples: VecDeque::new(),
            max_samples: max_outbound_samples,
        },
    };

    let (shutdown_tx, _) = watch::channel(false);
    let handle = Arc::new(MediaSessionHandle {
        id,
        scope: scope.clone(),
        opened_mono_ms: crate::asyncrt::mono_ms(),
        listen_addr,
        explicit_advertise_addr,
        local_port,
        rtcp_port,
        pool_ports,
        rtp_socket,
        rtcp_socket,
        ssrc,
        codecs,
        format,
        sample_rate,
        read_sample_rate,
        write_sample_rate,
        ptime_ms,
        read_frame_ms,
        symmetric_rtp,
        allow_any_source,
        idle_timeout_ms,
        hold_timeout_ms,
        comfort_silence,
        counters: RtpCounters::new(primary_codec.sdp_name()),
        state: Mutex::new(SessionMediaState {
            remote_addr,
            latch: SourceLatch::new(SourcePolicy {
                sdp: remote_addr,
                signaling_ip: None,
                any_sdp_port: !symmetric_rtp,
                any_source: allow_any_source,
            }),
            remote_rtcp_addr,
            codec: primary_codec,
            payload_type: primary_codec.static_payload_type(),
            dtmf_pt,
            offered_dtmf_pt: dtmf_pt,
            rx_audio_pts: [primary_codec.static_payload_type(); 2],
            rx_dtmf_pts: [dtmf_pt; 2],
            direction,
            on_hold: false,
            srtp_mode,
            srtp_tx,
            srtp_rx,
            retired_srtp_keys: Vec::new(),
            rtcp_mux,
            encoder,
            decoder,
            jitter,
            muted: false,
            last_dtmf_rx: None,
            last_tx_mono_ms: None,
            tx_timestamp,
            tx_seq,
            dtmf_queue: VecDeque::new(),
            last_rx_mono_ms: now_mono,
            local_ip_advertised,
            sdp_session_id,
            sdp_session_version: 1,
        }),
        inbound: Mutex::new(InboundQueue {
            frames: VecDeque::new(),
            max_frames: max_inbound_frames,
            dropped: 0,
            pending_pcm_8k: Vec::new(),
            last_pcm_mono_ms: now_mono,
        }),
        inbound_notify: Notify::new(),
        outbound: Mutex::new(outbound),
        outbound_space_notify: Notify::new(),
        events: Mutex::new(VecDeque::new()),
        events_notify: Notify::new(),
        bridge_rx: Mutex::new(None),
        bridge_tx_bridged: AtomicBool::new(false),
        bridge_tx_passthrough: AtomicBool::new(false),
        closed: AtomicBool::new(false),
        shutdown_tx,
    });

    {
        let mut guard = registry().write().unwrap();
        if guard.sessions.len() >= guard.config.max_sessions_per_node {
            if let Some((rtp_p, rtcp_p)) = handle.pool_ports {
                if let Some(pool) = guard.port_pool.as_mut() {
                    pool.release(rtp_p, rtcp_p);
                }
            }
            return Err(format!(
                "node media session limit reached ({})",
                guard.config.max_sessions_per_node
            ));
        }
        guard.sessions.insert(id, handle.clone());
        if let Some(ref cell) = scope {
            guard
                .scope_sessions
                .entry(cell.clone())
                .or_default()
                .push(id);
        }
    }

    handle.spawn_tasks();
    Ok(handle.meta())
}

pub fn get_session(id: u64) -> Option<Arc<MediaSessionHandle>> {
    registry().read().unwrap().sessions.get(&id).cloned()
}

/// Calls whose audio runs through this node.
pub fn session_count() -> usize {
    registry().read().unwrap().sessions.len()
}

/// Tell every session that the node is about to stop.
pub fn announce_draining() {
    for session in registry().read().unwrap().sessions.values() {
        session.push_event(MediaEvent::Draining);
    }
}

pub fn close_session(id: u64, reason: &'static str) -> bool {
    let (handle, rtp, attached_bridges) = {
        let mut guard = registry().write().unwrap();
        let Some(handle) = guard.sessions.remove(&id) else {
            return false;
        };
        let rtp = handle.counters.snapshot();
        guard.totals.add(reason, &rtp);
        if let Some(ref cell) = handle.scope {
            if let Some(list) = guard.scope_sessions.get_mut(cell) {
                list.retain(|sid| *sid != id);
                if list.is_empty() {
                    guard.scope_sessions.remove(cell);
                }
            }
        }
        if let Some((rtp_p, rtcp_p)) = handle.pool_ports {
            if let Some(pool) = guard.port_pool.as_mut() {
                pool.release(rtp_p, rtcp_p);
            }
        }
        let bridge_ids: Vec<u64> = guard
            .bridges
            .iter()
            .filter_map(|(bid, b)| (b.leg_a.id == id || b.leg_b.id == id).then_some(*bid))
            .collect();
        (handle, rtp, bridge_ids)
    };
    handle.log_summary(reason, &rtp);

    for bid in attached_bridges {
        close_bridge(bid);
    }

    handle.flush_pending_inbound_pcm();

    // Removing the registry entry above makes this caller the only closer. Queue `Close`
    // before publishing `closed`, or a reader could see the end of the stream without it.
    if !handle.closed.load(Ordering::Acquire) {
        handle.push_event(MediaEvent::Close {
            reason: reason.to_string(),
        });
        handle.closed.store(true, Ordering::Release);
        let _ = handle.shutdown_tx.send(true);
        handle.inbound_notify.notify_waiters();
        handle.outbound_space_notify.notify_waiters();
        handle.events_notify.notify_waiters();

        let bye_handle = handle.clone();
        crate::asyncrt::spawn(async move {
            bye_handle.send_rtcp_bye().await;
        });

        if let Some(cell) = handle.scope.clone() {
            if let Some(tx) = crate::host_channels::media_pin_tx() {
                let _ = tx.send(crate::host_channels::MediaPinReq::Close { cell, session: id });
            }
        }
    }
    true
}

/// Close all media sessions owned by `cell` (on eviction, reset, fence, or drain) and
/// return the closed session IDs.
pub fn close_scope(cell: &str, reason: &'static str) -> Vec<u64> {
    let ids = {
        let guard = registry().read().unwrap();
        guard
            .scope_sessions
            .get(cell)
            .cloned()
            .unwrap_or_default()
    };
    let mut closed = Vec::with_capacity(ids.len());
    for id in ids {
        if close_session(id, reason) {
            closed.push(id);
        }
    }
    closed
}

pub fn create_bridge(a_id: u64, b_id: u64, opts: BridgeOptions) -> Result<BridgeInfo, String> {
    if a_id == b_id {
        return Err("cannot bridge a MediaSession to itself".to_string());
    }
    let mode_req = match opts.mode.as_deref().map(str::to_ascii_lowercase).as_deref() {
        Some("auto") | None => BridgeMode::Auto,
        Some("passthrough") => BridgeMode::Passthrough,
        Some("transcode") => BridgeMode::Transcode,
        Some(other) => return Err(format!("invalid bridge mode: {other}")),
    };
    let direction = match opts
        .direction
        .as_deref()
        .map(str::to_ascii_lowercase)
        .as_deref()
    {
        Some("both") | None => BridgeDirection::Both,
        Some("a_to_b") => BridgeDirection::AToB,
        Some("b_to_a") => BridgeDirection::BToA,
        Some(other) => return Err(format!("invalid bridge direction: {other}")),
    };

    let (leg_a, leg_b) = {
        let guard = registry().read().unwrap();
        let a = guard
            .sessions
            .get(&a_id)
            .cloned()
            .ok_or_else(|| format!("MediaSession {a_id} not found"))?;
        let b = guard
            .sessions
            .get(&b_id)
            .cloned()
            .ok_or_else(|| format!("MediaSession {b_id} not found"))?;
        (a, b)
    };

    if leg_a.closed.load(Ordering::Acquire) || leg_b.closed.load(Ordering::Acquire) {
        return Err("cannot bridge a closed MediaSession".to_string());
    }

    let (a_codec, b_codec) = (
        leg_a.state.lock().unwrap().codec,
        leg_b.state.lock().unwrap().codec,
    );
    let effective_mode = match mode_req {
        BridgeMode::Auto => {
            if a_codec == b_codec && leg_a.ptime_ms == leg_b.ptime_ms {
                BridgeMode::Passthrough
            } else {
                BridgeMode::Transcode
            }
        }
        BridgeMode::Passthrough => {
            if a_codec != b_codec || leg_a.ptime_ms != leg_b.ptime_ms {
                return Err(format!(
                    "passthrough bridge requires matching codec and ptimeMs ({}:{}ms vs {}:{}ms)",
                    a_codec.as_str(),
                    leg_a.ptime_ms,
                    b_codec.as_str(),
                    leg_b.ptime_ms
                ));
            }
            BridgeMode::Passthrough
        }
        BridgeMode::Transcode => BridgeMode::Transcode,
    };

    let a_sends = matches!(direction, BridgeDirection::Both | BridgeDirection::AToB);
    let b_sends = matches!(direction, BridgeDirection::Both | BridgeDirection::BToA);

    let dec_a = a_sends
        .then(|| create_decoder(to_engine_codec(a_codec)))
        .transpose()
        .map_err(|e| format!("bridge decoder: {e}"))?;
    let dec_b = b_sends
        .then(|| create_decoder(to_engine_codec(b_codec)))
        .transpose()
        .map_err(|e| format!("bridge decoder: {e}"))?;

    let bridge_id = next_bridge_id();
    let counters = Arc::new(BridgeCounters::default());

    // Lock both bridge_rx slots in canonical ID order to prevent lock-order inversion and TOCTOU races.
    {
        let (mut guard_a, mut guard_b) = if leg_a.id < leg_b.id {
            let ga = leg_a.bridge_rx.lock().unwrap();
            let gb = leg_b.bridge_rx.lock().unwrap();
            (ga, gb)
        } else {
            let gb = leg_b.bridge_rx.lock().unwrap();
            let ga = leg_a.bridge_rx.lock().unwrap();
            (ga, gb)
        };
        if (a_sends && (guard_a.is_some() || leg_b.bridge_tx_bridged.load(Ordering::Acquire)))
            || (b_sends && (guard_b.is_some() || leg_a.bridge_tx_bridged.load(Ordering::Acquire)))
        {
            return Err("one or both MediaSessions are already bridged".to_string());
        }

        if let Some(dec) = dec_a {
            *guard_a = Some(BridgePeerLink {
                bridge_id,
                is_leg_a: true,
                mode: effective_mode,
                peer: leg_b.clone(),
                counters: counters.clone(),
                ts_offset: Arc::new(Mutex::new(None)),
                decoder: Arc::new(Mutex::new(dec)),
            });
            leg_b.bridge_tx_bridged.store(true, Ordering::Release);
            if effective_mode == BridgeMode::Passthrough {
                leg_b.bridge_tx_passthrough.store(true, Ordering::Release);
            }
            leg_b.outbound_space_notify.notify_waiters();
            leg_a.inbound_notify.notify_waiters();
        }
        if let Some(dec) = dec_b {
            *guard_b = Some(BridgePeerLink {
                bridge_id,
                is_leg_a: false,
                mode: effective_mode,
                peer: leg_a.clone(),
                counters: counters.clone(),
                ts_offset: Arc::new(Mutex::new(None)),
                decoder: Arc::new(Mutex::new(dec)),
            });
            leg_a.bridge_tx_bridged.store(true, Ordering::Release);
            if effective_mode == BridgeMode::Passthrough {
                leg_a.bridge_tx_passthrough.store(true, Ordering::Release);
            }
            leg_a.outbound_space_notify.notify_waiters();
            leg_b.inbound_notify.notify_waiters();
        }
    }

    let bridge = Arc::new(MediaBridgeHandle {
        id: bridge_id,
        leg_a,
        leg_b,
        effective_mode,
        direction,
        counters,
        closed: AtomicBool::new(false),
    });
    registry().write().unwrap().bridges.insert(bridge_id, bridge);

    let mode_str = match effective_mode {
        BridgeMode::Passthrough => "passthrough",
        BridgeMode::Transcode => "transcode",
        BridgeMode::Auto => unreachable!(),
    };
    let dir_str = match direction {
        BridgeDirection::Both => "both",
        BridgeDirection::AToB => "a_to_b",
        BridgeDirection::BToA => "b_to_a",
    };

    Ok(BridgeInfo {
        id: bridge_id,
        mode: mode_str.to_string(),
        direction: dir_str.to_string(),
    })
}

pub fn bridge_stats(bridge_id: u64) -> Option<BridgeStats> {
    let bridge = registry().read().unwrap().bridges.get(&bridge_id)?.clone();
    Some(BridgeStats {
        id: bridge.id,
        mode: match bridge.effective_mode {
            BridgeMode::Passthrough => "passthrough".to_string(),
            BridgeMode::Transcode => "transcode".to_string(),
            BridgeMode::Auto => "auto".to_string(),
        },
        packets_a_to_b: bridge.counters.packets_a_to_b.load(Ordering::Relaxed),
        packets_b_to_a: bridge.counters.packets_b_to_a.load(Ordering::Relaxed),
        bytes_a_to_b: bridge.counters.bytes_a_to_b.load(Ordering::Relaxed),
        bytes_b_to_a: bridge.counters.bytes_b_to_a.load(Ordering::Relaxed),
        closed: bridge.closed.load(Ordering::Acquire),
    })
}

fn detach_bridge_leg(rx_leg: &MediaSessionHandle, tx_leg: &MediaSessionHandle, bridge_id: u64) {
    let mut guard = rx_leg.bridge_rx.lock().unwrap();
    if guard.as_ref().is_some_and(|l| l.bridge_id == bridge_id) {
        *guard = None;
        tx_leg.bridge_tx_bridged.store(false, Ordering::Release);
        tx_leg.bridge_tx_passthrough.store(false, Ordering::Release);
    }
}

pub fn close_bridge(bridge_id: u64) -> bool {
    let Some(bridge) = registry().write().unwrap().bridges.remove(&bridge_id) else {
        return false;
    };
    if bridge.closed.swap(true, Ordering::AcqRel) {
        return true;
    }
    let a_sends = matches!(
        bridge.direction,
        BridgeDirection::Both | BridgeDirection::AToB
    );
    let b_sends = matches!(
        bridge.direction,
        BridgeDirection::Both | BridgeDirection::BToA
    );
    if a_sends {
        detach_bridge_leg(&bridge.leg_a, &bridge.leg_b, bridge_id);
    }
    if b_sends {
        detach_bridge_leg(&bridge.leg_b, &bridge.leg_a, bridge_id);
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use celld_logic::media::parse_sdp;

    async fn plain_session() -> Arc<MediaSessionHandle> {
        let meta = create_session(None, MediaSessionOptions::default())
            .await
            .expect("create media session");
        get_session(meta.id).expect("registered media session")
    }

    /// A waiter that races `close_session` must see the `Close` event, then the end of the
    /// stream. It must never miss the event or sleep past the close.
    #[test]
    fn close_wakes_racing_event_and_frame_waiters() {
        crate::asyncrt::test_runtime().block_on(async {
            for round in 0..1500u32 {
                let session = plain_session().await;
                let start = Arc::new(tokio::sync::Barrier::new(3));
                let (events, events_start) = (session.clone(), start.clone());
                let first_event = crate::asyncrt::spawn(async move {
                    events_start.wait().await;
                    events.next_event().await
                });
                let (frames, frames_start) = (session.clone(), start.clone());
                let first_frame = crate::asyncrt::spawn(async move {
                    frames_start.wait().await;
                    frames.read_frame().await
                });
                start.wait().await;
                close_session(session.id, "test");

                let limit = Duration::from_secs(5);
                let event = crate::asyncrt::timeout(limit, first_event)
                    .await
                    .unwrap_or_else(|_| panic!("next_event() hung in round {round}"))
                    .unwrap();
                assert!(
                    matches!(event, Some(MediaEvent::Close { .. })),
                    "round {round}: expected Close, got {event:?}"
                );
                let frame = crate::asyncrt::timeout(limit, first_frame)
                    .await
                    .unwrap_or_else(|_| panic!("read_frame() hung in round {round}"))
                    .unwrap();
                assert_eq!(frame.unwrap(), None);
            }
        });
    }

    #[test]
    fn closed_sessions_stay_in_the_metrics() {
        crate::asyncrt::test_runtime().block_on(async {
            let session = plain_session().await;
            for sequence in [1, 2, 5] {
                session.counters.record_received(160, sequence);
            }
            close_session(session.id, "metrics_test");
        });
        let mut totals = ClosedSessions::default();
        totals.add("local", &RtpStats { packets_sent: 7, ..RtpStats::default() });
        totals.add("local", &RtpStats { packets_received: 95, packets_lost: 5, ..RtpStats::default() });
        assert_eq!((totals.packets_sent, totals.packets_received), (7, 95));
        let mut text = Text::default();
        text.histogram("loss", "", [(&[][..], &totals.loss)]);
        let text = format!("{text:?}{}", crate::metrics::render());
        // Silence says nothing about loss.
        for expected in ["loss_count 1", "loss_sum 0.05", "_closed_total{reason=\"metrics_test\"} 1"] {
            assert!(text.contains(expected), "no {expected} in\n{text}");
        }
    }

    const PEER_SSRC: u32 = 0x1111_1111;

    /// A peer on a raw socket, so a test controls every packet.
    struct Peer {
        socket: UdpSocket,
        ssrc: u32,
        sequence: u16,
    }

    impl Peer {
        async fn open() -> Self {
            Self {
                socket: UdpSocket::bind("127.0.0.1:0").await.unwrap(),
                ssrc: PEER_SSRC,
                sequence: 1000,
            }
        }

        fn port(&self) -> u16 {
            self.socket.local_addr().unwrap().port()
        }

        fn packet(&mut self, payload_type: u8, payload: &[u8]) -> Vec<u8> {
            self.sequence = self.sequence.wrapping_add(1);
            let timestamp = u32::from(self.sequence) * 160;
            let header = RtpHeader::new(payload_type, self.sequence, timestamp, self.ssrc);
            RtpPacket::new(header, payload.to_vec()).to_bytes()
        }

        async fn send(&self, session: &MediaSessionHandle, packet: &[u8]) {
            self.socket
                .send_to(packet, ("127.0.0.1", session.local_port))
                .await
                .unwrap();
        }

        async fn talk(&mut self, session: &MediaSessionHandle) {
            let packet = self.packet(0, &[0x55; 160]);
            self.send(session, &packet).await;
        }

        /// The next RTP packet from celld, skipping RTCP.
        async fn hear(&self) -> Option<Vec<u8>> {
            let mut buf = [0u8; 2048];
            crate::asyncrt::timeout(Duration::from_millis(400), async {
                loop {
                    let (n, _) = self.socket.recv_from(&mut buf).await.unwrap();
                    if !is_rtcp_packet(&buf[..n]) {
                        return buf[..n].to_vec();
                    }
                }
            })
            .await
            .ok()
        }
    }

    fn sdp(address: &str, port: u16, lines: &[&str]) -> String {
        let mut out = format!(
            "v=0\r\no=- 1 1 IN IP4 {address}\r\ns=-\r\nc=IN IP4 {address}\r\nt=0 0\r\n\
             m=audio {port} RTP/AVP 0 101\r\na=rtpmap:101 telephone-event/8000\r\n"
        );
        for line in lines {
            out.push_str(line);
            out.push_str("\r\n");
        }
        out
    }

    async fn session_with(opts: MediaSessionOptions) -> Arc<MediaSessionHandle> {
        let meta = create_session(
            None,
            MediaSessionOptions {
                codec: Some("pcmu".to_string()),
                jitter_buffer: Some(JitterBufferOptions {
                    mode: Some("none".to_string()),
                    ..Default::default()
                }),
                ..opts
            },
        )
        .await
        .expect("create media session");
        get_session(meta.id).expect("registered media session")
    }

    fn signaling(address: &str) -> NegotiateOptions {
        NegotiateOptions {
            signaling_address: Some(address.to_string()),
        }
    }

    fn received(session: &MediaSessionHandle) -> u64 {
        session.stats().packets_received
    }

    async fn wait_received(session: &MediaSessionHandle, count: u64) {
        crate::asyncrt::timeout(Duration::from_secs(2), async {
            while received(session) < count {
                crate::asyncrt::sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("received {} of {count} packets", received(session)));
    }

    /// Give a packet that should be ignored time to arrive.
    async fn settle() {
        crate::asyncrt::sleep(Duration::from_millis(60)).await;
    }

    async fn speak(session: &MediaSessionHandle) {
        session.write_bytes(vec![0x10; 320]).await.unwrap();
    }

    #[test]
    fn a_stranger_cannot_take_over_the_audio() {
        crate::asyncrt::test_runtime().block_on(async {
            let session = session_with(MediaSessionOptions::default()).await;
            let (mut peer, mut stranger) = (Peer::open().await, Peer::open().await);
            stranger.ssrc = 0x2222_2222;
            let offer = sdp("127.0.0.1", peer.port(), &[]);
            session
                .accept_offer(&offer, NegotiateOptions::default())
                .await
                .unwrap();

            stranger.talk(&session).await;
            settle().await;
            assert_eq!(received(&session), 0, "a stranger was heard before the peer");

            peer.talk(&session).await;
            wait_received(&session, 1).await;
            stranger.talk(&session).await;
            settle().await;
            assert_eq!(received(&session), 1);
            speak(&session).await;
            assert!(peer.hear().await.is_some());
            assert!(stranger.hear().await.is_none());
            close_session(session.id, "test");
        });
    }

    #[test]
    fn a_stranger_cannot_keep_an_abandoned_session_alive() {
        crate::asyncrt::test_runtime().block_on(async {
            let session = session_with(MediaSessionOptions {
                idle_timeout_ms: Some(300),
                ..Default::default()
            })
            .await;
            let (mut peer, mut stranger) = (Peer::open().await, Peer::open().await);
            stranger.ssrc = 0x2222_2222;
            let offer = sdp("127.0.0.1", peer.port(), &[]);
            session
                .accept_offer(&offer, NegotiateOptions::default())
                .await
                .unwrap();
            peer.talk(&session).await;
            wait_received(&session, 1).await;
            crate::asyncrt::timeout(Duration::from_secs(3), async {
                while get_session(session.id).is_some() {
                    stranger.talk(&session).await;
                    crate::asyncrt::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("the idle timeout must reap the session");
        });
    }

    #[test]
    fn a_refresh_keeps_sending_to_a_peer_behind_a_nat() {
        crate::asyncrt::test_runtime().block_on(async {
            let session = session_with(MediaSessionOptions::default()).await;
            let mut peer = Peer::open().await;
            // The SDP names an address the peer never sends from.
            let offer = sdp("192.0.2.1", 4000, &[]);
            session
                .accept_offer(&offer, signaling("127.0.0.1:5060"))
                .await
                .unwrap();
            peer.talk(&session).await;
            wait_received(&session, 1).await;

            // The refresh omits the option, and no packet arrives after it.
            let (_, meta) = session
                .accept_offer(&offer, NegotiateOptions::default())
                .await
                .unwrap();
            assert_eq!(meta.remote_address, Some(format!("127.0.0.1:{}", peer.port())));
            speak(&session).await;
            assert!(peer.hear().await.is_some());
            close_session(session.id, "test");
        });
    }

    #[test]
    fn a_hold_without_an_address_stops_audio_until_resume() {
        crate::asyncrt::test_runtime().block_on(async {
            let session = session_with(MediaSessionOptions::default()).await;
            let mut peer = Peer::open().await;
            let offer = sdp("127.0.0.1", peer.port(), &[]);
            session
                .accept_offer(&offer, NegotiateOptions::default())
                .await
                .unwrap();
            peer.talk(&session).await;
            wait_received(&session, 1).await;

            let hold = sdp("0.0.0.0", peer.port(), &[]);
            let (answer, meta) = session
                .accept_offer(&hold, NegotiateOptions::default())
                .await
                .unwrap();
            assert!(answer.contains("a=recvonly"), "{answer}");
            assert_eq!(meta.direction, "recvonly");
            peer.talk(&session).await;
            wait_received(&session, 2).await;
            speak(&session).await;
            assert!(peer.hear().await.is_none(), "audio sent during hold");

            session
                .accept_offer(&offer, NegotiateOptions::default())
                .await
                .unwrap();
            speak(&session).await;
            assert!(peer.hear().await.is_some());
            close_session(session.id, "test");
        });
    }

    #[test]
    fn a_new_port_moves_the_audio() {
        crate::asyncrt::test_runtime().block_on(async {
            let session = session_with(MediaSessionOptions::default()).await;
            let (mut old, mut new) = (Peer::open().await, Peer::open().await);
            new.ssrc = 0x2222_2222;
            for peer in [&mut old, &mut new] {
                let offer = sdp("127.0.0.1", peer.port(), &[]);
                session
                    .accept_offer(&offer, signaling("127.0.0.1"))
                    .await
                    .unwrap();
                let before = received(&session);
                peer.talk(&session).await;
                wait_received(&session, before + 1).await;
            }
            old.talk(&session).await;
            settle().await;
            assert_eq!(received(&session), 2);
            speak(&session).await;
            assert!(new.hear().await.is_some());
            assert!(old.hear().await.is_none());
            close_session(session.id, "test");
        });
    }

    #[test]
    fn srtp_from_the_old_port_does_not_pull_the_audio_back() {
        crate::asyncrt::test_runtime().block_on(async {
            let session = srtp_session().await;
            let (mut old, new) = (Peer::open().await, Peer::open().await);
            let mut send = peer_context(PEER_KEY);
            negotiate(&session, &srtp_offer(&old, PEER_KEY)).await;
            talk_srtp(&mut old, &mut send, &session, 1).await;
            // The peer keeps using its old port until our answer arrives.
            negotiate(&session, &srtp_offer(&new, PEER_KEY)).await;
            talk_srtp(&mut old, &mut send, &session, 1).await;
            speak(&session).await;
            assert!(new.hear().await.is_some());
            assert!(old.hear().await.is_none());
            close_session(session.id, "test");
        });
    }

    #[test]
    fn asymmetric_rtp_hears_any_port_but_sends_only_to_the_sdp_address() {
        crate::asyncrt::test_runtime().block_on(async {
            let session = session_with(MediaSessionOptions {
                symmetric_rtp: Some(false),
                ..Default::default()
            })
            .await;
            let (mut sender, receiver) = (Peer::open().await, Peer::open().await);
            let offer = sdp("127.0.0.1", receiver.port(), &[]);
            session
                .accept_offer(&offer, NegotiateOptions::default())
                .await
                .unwrap();
            sender.talk(&session).await;
            wait_received(&session, 1).await;
            speak(&session).await;
            assert!(receiver.hear().await.is_some());
            assert!(sender.hear().await.is_none());
            close_session(session.id, "test");
        });
    }

    #[test]
    fn only_negotiated_payload_types_are_played() {
        crate::asyncrt::test_runtime().block_on(async {
            let session = session_with(MediaSessionOptions::default()).await;
            let mut peer = Peer::open().await;
            let offer = sdp("127.0.0.1", peer.port(), &[]);
            session
                .accept_offer(&offer, NegotiateOptions::default())
                .await
                .unwrap();
            let g729 = peer.packet(18, &[0; 20]);
            peer.send(&session, &g729).await;
            settle().await;
            assert_eq!(received(&session), 0);
            assert_eq!(session.state.lock().unwrap().latch.locked_addr(), None);

            let digit = peer.packet(101, &[5, 0x80 | 10, 0x05, 0x00]);
            peer.send(&session, &digit).await;
            let event = crate::asyncrt::timeout(Duration::from_secs(2), async {
                loop {
                    if let Some(MediaEvent::Dtmf { digit, .. }) = session.next_event().await {
                        return digit;
                    }
                }
            })
            .await
            .expect("telephone-event is negotiated");
            assert_eq!(event, "5");
            close_session(session.id, "test");
        });
    }

    /// RFC 3264: the answerer sends with the numbers from our offer, not from its answer.
    #[test]
    fn an_answer_may_number_telephone_event_differently() {
        crate::asyncrt::test_runtime().block_on(async {
            let session = session_with(MediaSessionOptions::default()).await;
            let mut peer = Peer::open().await;
            session.create_offer(CreateOfferOptions::default());
            // Not every "101", which could be a part of the port.
            let answer = sdp("127.0.0.1", peer.port(), &[])
                .replace("RTP/AVP 0 101", "RTP/AVP 0 96")
                .replace("rtpmap:101", "rtpmap:96");
            // An early answer and the final one both answer the same offer.
            for _ in 0..2 {
                session
                    .apply_answer(&answer, NegotiateOptions::default())
                    .await
                    .unwrap();
            }
            for payload_type in [101, 96] {
                let before = received(&session);
                let digit = peer.packet(payload_type, &[5, 0x80 | 10, 0x05, 0x00]);
                peer.send(&session, &digit).await;
                wait_received(&session, before + 1).await;
            }
            close_session(session.id, "test");
        });
    }

    #[test]
    fn an_unnegotiated_payload_type_is_unheard_but_shows_the_peer_is_alive() {
        crate::asyncrt::test_runtime().block_on(async {
            let session = session_with(MediaSessionOptions {
                idle_timeout_ms: Some(300),
                ..Default::default()
            })
            .await;
            let mut peer = Peer::open().await;
            let offer = sdp("127.0.0.1", peer.port(), &[]);
            session
                .accept_offer(&offer, NegotiateOptions::default())
                .await
                .unwrap();
            peer.talk(&session).await;
            wait_received(&session, 1).await;
            // Comfort noise is often sent without being negotiated. The peer is still there.
            for _ in 0..40 {
                let noise = peer.packet(13, &[0x40]);
                peer.send(&session, &noise).await;
                crate::asyncrt::sleep(Duration::from_millis(20)).await;
            }
            assert!(get_session(session.id).is_some());
            assert_eq!(received(&session), 1);
            close_session(session.id, "test");
        });
    }

    #[test]
    fn a_malformed_signaling_address_changes_nothing() {
        crate::asyncrt::test_runtime().block_on(async {
            let session = session_with(MediaSessionOptions::default()).await;
            let offer = sdp("127.0.0.1", 4000, &[]);
            let error = session
                .accept_offer(&offer, signaling("proxy.example"))
                .await
                .unwrap_err();
            assert!(
                matches!(&error, NegotiateError::Failed(reason) if reason.contains("signalingAddress")),
                "{error:?}"
            );
            assert_eq!(session.meta().remote_address, None);
            close_session(session.id, "test");
        });
    }

    #[test]
    fn a_refused_reinvite_leaves_the_call_as_it_was() {
        crate::asyncrt::test_runtime().block_on(async {
            let mut peer = Peer::open().await;
            let session = talking_session(&mut peer, &[]).await;
            let before = serde_json::to_value(session.meta()).unwrap();
            let t38 = sdp("127.0.0.1", peer.port(), &[]).replace("audio", "image");
            let error = session
                .accept_offer(&t38, NegotiateOptions::default())
                .await
                .unwrap_err();
            assert!(matches!(error, NegotiateError::Unsupported(_)), "{error:?}");
            assert_eq!(serde_json::to_value(session.meta()).unwrap(), before);
            peer.talk(&session).await;
            wait_received(&session, 2).await;
            close_session(session.id, "test");
        });
    }

    #[test]
    fn a_held_call_has_its_own_time_limit() {
        crate::asyncrt::test_runtime().block_on(async {
            let open = || {
                session_with(MediaSessionOptions {
                    idle_timeout_ms: Some(200),
                    hold_timeout_ms: Some(900),
                    ..MediaSessionOptions::default()
                })
            };
            let sleep = |ms| crate::asyncrt::sleep(Duration::from_millis(ms));
            let hold = sdp("127.0.0.1", 4000, &["a=sendonly"]);
            let talk = sdp("127.0.0.1", 4000, &[]);
            let (held, resumed, local) = (open().await, open().await, open().await);
            for session in [&held, &resumed] {
                session.accept_offer(&hold, NegotiateOptions::default()).await.unwrap();
            }
            local.set_direction("inactive").unwrap();

            sleep(500).await;
            let alive = |session: &MediaSessionHandle| get_session(session.id).is_some();
            assert!(alive(&held) && alive(&resumed) && alive(&local));
            // Audio is expected again, so the idle limit counts from here.
            resumed.accept_offer(&talk, NegotiateOptions::default()).await.unwrap();
            local.set_direction("sendrecv").unwrap();

            sleep(100).await;
            assert!(alive(&resumed) && alive(&local));
            sleep(700).await;
            assert!(!alive(&held) && !alive(&resumed) && !alive(&local));
            let closed = serde_json::json!({ "type": "close", "reason": "hold_timeout" });
            assert_eq!(drain_events(&held), [closed]);
        });
    }

    /// Every event so far, by its JavaScript type.
    fn drain_events(session: &MediaSessionHandle) -> Vec<serde_json::Value> {
        let events = session.events.lock().unwrap();
        events
            .iter()
            .map(|event| serde_json::to_value(event).unwrap())
            .filter(|event| event["type"] != "remotechange")
            .collect()
    }

    /// A receiver report followed by a goodbye, as endpoints really send it.
    fn compound_bye(ssrc: u32) -> Vec<u8> {
        let mut packet = build_rtcp_rr(ssrc, 0, 0, 0, 0, 0);
        packet.extend(build_rtcp_bye(ssrc));
        packet
    }

    async fn talking_session(peer: &mut Peer, lines: &[&str]) -> Arc<MediaSessionHandle> {
        let session = session_with(MediaSessionOptions::default()).await;
        let offer = sdp("127.0.0.1", peer.port(), lines);
        session
            .accept_offer(&offer, NegotiateOptions::default())
            .await
            .unwrap();
        peer.talk(&session).await;
        wait_received(&session, 1).await;
        session
    }

    #[test]
    fn a_forged_rtcp_bye_is_ignored() {
        crate::asyncrt::test_runtime().block_on(async {
            for lines in [&["a=rtcp-mux"][..], &[]] {
                let (mut peer, stranger) = (Peer::open().await, Peer::open().await);
                let session = talking_session(&mut peer, lines).await;
                // The stranger shares the peer's IP and even knows its SSRC.
                stranger.send(&session, &build_rtcp_bye(PEER_SSRC)).await;
                stranger.send(&session, &compound_bye(PEER_SSRC)).await;
                // The peer itself says goodbye for some other source.
                peer.send(&session, &build_rtcp_bye(0x9999)).await;
                settle().await;
                assert!(get_session(session.id).is_some());
                assert_eq!(drain_events(&session), [] as [serde_json::Value; 0]);
                close_session(session.id, "test");
            }
        });
    }

    #[test]
    fn the_peers_rtcp_bye_is_reported_once_and_does_not_end_the_call() {
        crate::asyncrt::test_runtime().block_on(async {
            for lines in [&["a=rtcp-mux"][..], &[]] {
                let mut peer = Peer::open().await;
                let session = talking_session(&mut peer, lines).await;
                peer.send(&session, &compound_bye(PEER_SSRC)).await;
                peer.send(&session, &build_rtcp_bye(PEER_SSRC)).await;
                settle().await;
                let byes: Vec<_> = drain_events(&session)
                    .into_iter()
                    .filter(|event| event["type"] != "rtcp")
                    .collect();
                assert_eq!(
                    byes,
                    [serde_json::json!({ "type": "rtcpbye", "ssrc": PEER_SSRC })]
                );
                peer.talk(&session).await;
                wait_received(&session, 2).await;
                close_session(session.id, "test");
            }
        });
    }

    /// Does the idle limit end the session while `peer` sends `packet` every 20ms?
    async fn is_reaped_despite(session: &MediaSessionHandle, peer: &Peer, packet: &[u8]) -> bool {
        for _ in 0..40 {
            peer.send(session, packet).await;
            crate::asyncrt::sleep(Duration::from_millis(20)).await;
            if get_session(session.id).is_none() {
                return true;
            }
        }
        false
    }

    #[test]
    fn only_the_peers_rtcp_keeps_a_session_alive() {
        crate::asyncrt::test_runtime().block_on(async {
            for (from_peer, packet, reaped) in [
                (true, build_rtcp_rr(PEER_SSRC, 0, 0, 0, 0, 0), false),
                (false, build_rtcp_rr(PEER_SSRC, 0, 0, 0, 0, 0), true),
                // A peer that keeps saying goodbye is not staying.
                (true, build_rtcp_bye(PEER_SSRC), true),
            ] {
                // The peer only listens, so RTCP is all it sends.
                let (peer, stranger) = (Peer::open().await, Peer::open().await);
                let session = session_with(MediaSessionOptions {
                    hold_timeout_ms: Some(300),
                    ..Default::default()
                })
                .await;
                let offer = sdp("127.0.0.1", peer.port(), &["a=rtcp-mux", "a=recvonly"]);
                session
                    .accept_offer(&offer, NegotiateOptions::default())
                    .await
                    .unwrap();
                let sender = if from_peer { &peer } else { &stranger };
                assert_eq!(
                    is_reaped_despite(&session, sender, &packet).await,
                    reaped,
                    "from_peer={from_peer} packet={packet:02x?}"
                );
                close_session(session.id, "test");
            }
        });
    }

    const PEER_KEY: SrtpKey = [7; KEYING_MATERIAL_LEN];
    const OTHER_KEY: SrtpKey = [8; KEYING_MATERIAL_LEN];

    fn key_b64(key: SrtpKey) -> String {
        base64::engine::general_purpose::STANDARD.encode(key)
    }

    fn peer_context(key: SrtpKey) -> SrtpContext {
        SrtpContext::from_base64(&key_b64(key)).unwrap()
    }

    fn crypto_line(key: SrtpKey) -> String {
        format!("a=crypto:1 AES_CM_128_HMAC_SHA1_80 inline:{}", key_b64(key))
    }

    fn srtp_offer(peer: &Peer, key: SrtpKey) -> String {
        sdp("127.0.0.1", peer.port(), &["a=rtcp-mux", &crypto_line(key)])
    }

    async fn srtp_session() -> Arc<MediaSessionHandle> {
        session_with(MediaSessionOptions {
            srtp: Some(SrtpOptionsInput {
                mode: Some("optional".to_string()),
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
    }

    /// Our side of an SRTP answer or offer, as the peer sees it.
    fn receive_context(sdp: &str) -> SrtpContext {
        SrtpContext::from_base64(&parse_sdp(sdp).unwrap().cryptos[0].key_b64).unwrap()
    }

    async fn negotiate(session: &MediaSessionHandle, offer: &str) -> String {
        session
            .accept_offer(offer, NegotiateOptions::default())
            .await
            .unwrap()
            .0
    }

    async fn update_srtp(
        session: &MediaSessionHandle,
        srtp: SrtpOptionsInput,
    ) -> Result<MediaSessionMeta, String> {
        session
            .update(MediaUpdatePatch {
                srtp: Some(srtp),
                ..Default::default()
            })
            .await
    }

    /// Send `count` protected packets and wait for each to be played.
    async fn talk_srtp(
        peer: &mut Peer,
        context: &mut SrtpContext,
        session: &MediaSessionHandle,
        count: u64,
    ) {
        for _ in 0..count {
            let before = received(session);
            let packet = context.protect_rtp(&peer.packet(0, &[0x55; 160])).unwrap();
            peer.send(session, &packet).await;
            wait_received(session, before + 1).await;
        }
    }

    /// Have the session say `count` frames and check that the peer can decrypt each one.
    async fn hear_srtp(
        peer: &Peer,
        context: &mut SrtpContext,
        session: &MediaSessionHandle,
        count: usize,
    ) {
        session.write_bytes(vec![0x10; 320 * count]).await.unwrap();
        for i in 0..count {
            let packet = peer.hear().await.expect("audio from the session");
            context
                .unprotect_rtp(&packet)
                .unwrap_or_else(|e| panic!("packet {i} of {count}: {e}"));
        }
    }

    #[test]
    fn srtp_survives_a_refresh_after_the_sequence_wraps() {
        crate::asyncrt::test_runtime().block_on(async {
            let session = srtp_session().await;
            session.state.lock().unwrap().tx_seq = 65_530;
            let mut peer = Peer::open().await;
            peer.sequence = 65_530;
            let mut send = peer_context(PEER_KEY);
            let offer = srtp_offer(&peer, PEER_KEY);
            let answer = negotiate(&session, &offer).await;
            let mut receive = receive_context(&answer);
            talk_srtp(&mut peer, &mut send, &session, 10).await;
            hear_srtp(&peer, &mut receive, &session, 10).await;

            let refreshed = negotiate(&session, &offer).await;
            assert_eq!(
                parse_sdp(&refreshed).unwrap().cryptos,
                parse_sdp(&answer).unwrap().cryptos,
                "the answer must keep our key"
            );
            talk_srtp(&mut peer, &mut send, &session, 3).await;
            hear_srtp(&peer, &mut receive, &session, 3).await;
            close_session(session.id, "test");
        });
    }

    #[test]
    fn srtp_follows_the_sequence_through_a_hold() {
        crate::asyncrt::test_runtime().block_on(async {
            let session = srtp_session().await;
            let mut peer = Peer::open().await;
            peer.sequence = 65_530;
            let mut send = peer_context(PEER_KEY);
            let offer = srtp_offer(&peer, PEER_KEY);
            negotiate(&session, &offer).await;
            talk_srtp(&mut peer, &mut send, &session, 1).await;

            negotiate(&session, &format!("{offer}a=inactive\r\n")).await;
            // The peer keeps sending, so its sequence wraps while nobody listens.
            for _ in 0..10 {
                let packet = send.protect_rtp(&peer.packet(0, &[0x55; 160])).unwrap();
                peer.send(&session, &packet).await;
            }
            settle().await;
            assert_eq!(received(&session), 1);
            // Far enough on that a receiver still before the wrap would guess wrong.
            for _ in 0..33_000 {
                send.protect_rtp(&peer.packet(0, &[0x55; 160])).unwrap();
                if peer.sequence % 1000 == 0 {
                    let packet = send.protect_rtp(&peer.packet(0, &[0x55; 160])).unwrap();
                    peer.send(&session, &packet).await;
                    crate::asyncrt::sleep(Duration::from_millis(2)).await;
                }
            }
            settle().await;
            negotiate(&session, &offer).await;
            talk_srtp(&mut peer, &mut send, &session, 2).await;
            close_session(session.id, "test");
        });
    }

    #[test]
    fn a_replayed_srtp_packet_is_dropped() {
        crate::asyncrt::test_runtime().block_on(async {
            let session = srtp_session().await;
            let (mut peer, stranger) = (Peer::open().await, Peer::open().await);
            let mut send = peer_context(PEER_KEY);
            negotiate(&session, &srtp_offer(&peer, PEER_KEY)).await;
            let first = send.protect_rtp(&peer.packet(0, &[0x55; 160])).unwrap();
            peer.send(&session, &first).await;
            wait_received(&session, 1).await;
            talk_srtp(&mut peer, &mut send, &session, 2).await;

            for replay in [&peer, &stranger] {
                replay.send(&session, &first).await;
            }
            settle().await;
            assert_eq!(received(&session), 3);
            let peer_address = format!("127.0.0.1:{}", peer.port());
            assert_eq!(session.meta().remote_address, Some(peer_address));
            close_session(session.id, "test");
        });
    }

    /// The engine moves its rollover counter back for any authentic packet, so replaying one
    /// from before the wrap would leave the session deaf to the real stream.
    #[test]
    fn a_replay_from_before_the_wrap_does_not_deafen_the_session() {
        crate::asyncrt::test_runtime().block_on(async {
            let session = srtp_session().await;
            let mut peer = Peer::open().await;
            let mut send = peer_context(PEER_KEY);
            negotiate(&session, &srtp_offer(&peer, PEER_KEY)).await;
            peer.sequence = 32_900;
            let old = send.protect_rtp(&peer.packet(0, &[0x55; 160])).unwrap();
            peer.send(&session, &old).await;
            wait_received(&session, 1).await;
            peer.sequence = 65_500;
            talk_srtp(&mut peer, &mut send, &session, 140).await;
            peer.send(&session, &old).await;
            settle().await;
            peer.sequence = peer.sequence.wrapping_add(100);
            talk_srtp(&mut peer, &mut send, &session, 3).await;
            close_session(session.id, "test");
        });
    }

    #[test]
    fn a_packet_reordered_across_the_wrap_is_still_heard() {
        crate::asyncrt::test_runtime().block_on(async {
            let session = srtp_session().await;
            let mut peer = Peer::open().await;
            peer.sequence = 65_533;
            let mut send = peer_context(PEER_KEY);
            negotiate(&session, &srtp_offer(&peer, PEER_KEY)).await;
            talk_srtp(&mut peer, &mut send, &session, 1).await;
            let late = send.protect_rtp(&peer.packet(0, &[0x55; 160])).unwrap();
            talk_srtp(&mut peer, &mut send, &session, 2).await;
            peer.send(&session, &late).await;
            wait_received(&session, 4).await;
            talk_srtp(&mut peer, &mut send, &session, 2).await;
            close_session(session.id, "test");
        });
    }

    #[test]
    fn a_replayed_srtcp_packet_is_dropped() {
        crate::asyncrt::test_runtime().block_on(async {
            let session = srtp_session().await;
            let mut peer = Peer::open().await;
            let mut send = peer_context(PEER_KEY);
            negotiate(&session, &srtp_offer(&peer, PEER_KEY)).await;
            talk_srtp(&mut peer, &mut send, &session, 1).await;
            let report = build_rtcp_rr(PEER_SSRC, 0, 0, 0, 0, 0);
            let (first, second) = (
                send.protect_rtcp(&report).unwrap(),
                send.protect_rtcp(&report).unwrap(),
            );
            for packet in [&second, &first, &first, &second] {
                peer.send(&session, packet).await;
            }
            settle().await;
            assert_eq!(drain_events(&session).len(), 2);
            close_session(session.id, "test");
        });
    }

    #[test]
    fn a_new_stream_on_the_same_key_is_heard() {
        crate::asyncrt::test_runtime().block_on(async {
            let session = srtp_session().await;
            let mut peer = Peer::open().await;
            peer.sequence = 65_530;
            let mut send = peer_context(PEER_KEY);
            negotiate(&session, &srtp_offer(&peer, PEER_KEY)).await;
            talk_srtp(&mut peer, &mut send, &session, 10).await;
            // Each SSRC counts its own rollovers, starting from zero.
            peer.ssrc = 0x3333_3333;
            peer.sequence = 50_000;
            talk_srtp(&mut peer, &mut peer_context(PEER_KEY), &session, 2).await;
            close_session(session.id, "test");
        });
    }

    #[test]
    fn a_new_peer_key_replaces_the_old_one() {
        crate::asyncrt::test_runtime().block_on(async {
            let session = srtp_session().await;
            let mut peer = Peer::open().await;
            let mut old = peer_context(PEER_KEY);
            negotiate(&session, &srtp_offer(&peer, PEER_KEY)).await;
            talk_srtp(&mut peer, &mut old, &session, 2).await;
            negotiate(&session, &srtp_offer(&peer, OTHER_KEY)).await;
            let stale = old.protect_rtp(&peer.packet(0, &[0x55; 160])).unwrap();
            peer.send(&session, &stale).await;
            settle().await;
            assert_eq!(received(&session), 2);
            talk_srtp(&mut peer, &mut peer_context(OTHER_KEY), &session, 2).await;
            close_session(session.id, "test");
        });
    }

    #[test]
    fn the_answer_names_the_crypto_it_chose() {
        crate::asyncrt::test_runtime().block_on(async {
            let session = srtp_session().await;
            let chosen = crypto_line(PEER_KEY).replace("crypto:1", "crypto:7");
            let offer = sdp(
                "127.0.0.1",
                4000,
                &["a=crypto:3 AEAD_AES_256_GCM inline:AAAA", &chosen],
            );
            let answer = negotiate(&session, &offer).await;
            assert_eq!(parse_sdp(&answer).unwrap().cryptos[0].tag, 7, "{answer}");
            close_session(session.id, "test");
        });
    }

    #[test]
    fn setting_the_same_local_key_does_not_restart_its_keystream() {
        crate::asyncrt::test_runtime().block_on(async {
            let session = srtp_session().await;
            let local_key = |key| SrtpOptionsInput {
                local_key: Some(key_b64(key)),
                ..Default::default()
            };
            update_srtp(&session, local_key(PEER_KEY)).await.unwrap();
            session.state.lock().unwrap().tx_seq = 65_530;
            let peer = Peer::open().await;
            negotiate(&session, &srtp_offer(&peer, OTHER_KEY)).await;
            let mut receive = peer_context(PEER_KEY);
            hear_srtp(&peer, &mut receive, &session, 10).await;
            update_srtp(&session, local_key(PEER_KEY)).await.unwrap();
            hear_srtp(&peer, &mut receive, &session, 2).await;

            // Going back to a key that already protected packets would repeat its keystream.
            update_srtp(&session, local_key([9; 30])).await.unwrap();
            let error = update_srtp(&session, local_key(PEER_KEY)).await.unwrap_err();
            assert!(error.contains("already used"), "{error}");
            hear_srtp(&peer, &mut peer_context([9; 30]), &session, 1).await;
            close_session(session.id, "test");
        });
    }

    #[test]
    fn setting_the_same_remote_key_keeps_its_rollover_count() {
        crate::asyncrt::test_runtime().block_on(async {
            let session = srtp_session().await;
            let mut peer = Peer::open().await;
            peer.sequence = 65_530;
            let mut send = peer_context(PEER_KEY);
            negotiate(&session, &srtp_offer(&peer, PEER_KEY)).await;
            talk_srtp(&mut peer, &mut send, &session, 10).await;
            let same_key = SrtpOptionsInput {
                remote_key: Some(key_b64(PEER_KEY)),
                ..Default::default()
            };
            update_srtp(&session, same_key).await.unwrap();
            talk_srtp(&mut peer, &mut send, &session, 2).await;
            close_session(session.id, "test");
        });
    }

    #[test]
    fn an_offer_after_a_plain_spell_advertises_the_key_in_use() {
        crate::asyncrt::test_runtime().block_on(async {
            let session = srtp_session().await;
            let peer = Peer::open().await;
            let secure = srtp_offer(&peer, PEER_KEY);
            let first = negotiate(&session, &secure).await;
            hear_srtp(&peer, &mut receive_context(&first), &session, 1).await;
            negotiate(&session, &sdp("127.0.0.1", peer.port(), &[])).await;
            speak(&session).await;
            assert_eq!(peer.hear().await.unwrap().len(), 172, "plain RTP");

            let offer = session.create_offer(CreateOfferOptions::default());
            assert_ne!(
                parse_sdp(&offer).unwrap().cryptos,
                parse_sdp(&first).unwrap().cryptos,
                "a key that protected packets must not start over"
            );
            session
                .apply_answer(&secure, NegotiateOptions::default())
                .await
                .unwrap();
            hear_srtp(&peer, &mut receive_context(&offer), &session, 2).await;
            close_session(session.id, "test");
        });
    }

    #[test]
    fn an_update_returns_and_moves_the_audio() {
        crate::asyncrt::test_runtime().block_on(async {
            let (mut old, mut new) = (Peer::open().await, Peer::open().await);
            let session = talking_session(&mut old, &[]).await;
            let new_address = format!("127.0.0.1:{}", new.port());
            let updating = session.clone();
            let patch = MediaUpdatePatch {
                remote: Some(new_address.clone()),
                ..Default::default()
            };
            let update = crate::asyncrt::spawn(async move { updating.update(patch).await });
            let meta = crate::asyncrt::timeout(Duration::from_secs(2), update)
                .await
                .expect("update() hung")
                .unwrap()
                .unwrap();
            assert_eq!(meta.remote_address, Some(new_address));
            new.ssrc = 0x2222_2222;
            new.talk(&session).await;
            wait_received(&session, 2).await;
            old.talk(&session).await;
            settle().await;
            assert_eq!(received(&session), 2);
            close_session(session.id, "test");
        });
    }
}
