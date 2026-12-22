// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Process startup primitives shared by the standalone and eventual managed
//! celld adapters.
//!
//! Listener policy is copied from celld's production startup path. Keeping it
//! outside the executor matters: both sockets are reserved before storage or
//! V8 work starts, and the executor receives an already-validated peer
//! address for the internal socket.

use anyhow::{anyhow, Context};
use std::fmt;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use tokio::net::{TcpListener, TcpSocket};
use tracing::warn;

const AUTO_LISTEN_START: u16 = 8080;
const AUTO_LISTEN_END: u16 = 8099;

/// `TcpListener::bind` inherits socket2's historical backlog of 128. That is
/// smaller than a routine reconnect cohort at the target fleet density: 1,200
/// chat clients returning together filled every node's accept queue and
/// produced connection resets while the runtime itself remained healthy.
/// Request the common Linux `somaxconn` default; the kernel still applies its
/// configured ceiling.
const LISTEN_BACKLOG: u32 = 4_096;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Listen {
    AutoLoopback,
    LoopbackEphemeral,
    Explicit(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InternalListenerSettings {
    pub listen: Listen,
    pub advertise: Option<String>,
    pub unsafe_public_advertise: bool,
}

/// How peers should reach this node.
///
/// A hostname is allowed because container and PaaS environments often hand
/// out a stable name and an unstable or ambiguous IP. The name is deliberately
/// not resolved here: reachability is defined from each peer's network.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Advertise {
    Addr(SocketAddr),
    Name { host: String, port: u16 },
}

impl Advertise {
    pub fn scope(&self) -> &'static str {
        match self {
            Self::Addr(address) => advertise_scope(address.ip()),
            Self::Name { .. } => "resolved by each peer",
        }
    }

    pub fn is_public_ip(&self) -> bool {
        matches!(self, Self::Addr(address) if advertise_scope(address.ip()) == "operator-routed network")
    }
}

impl fmt::Display for Advertise {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Addr(address) => write!(formatter, "{address}"),
            Self::Name { host, port } => write!(formatter, "{host}:{port}"),
        }
    }
}

fn advertise_scope(address: IpAddr) -> &'static str {
    match address {
        IpAddr::V4(address) if address.is_loopback() => "same host only",
        IpAddr::V4(address) if address.is_private() || is_shared_overlay(address) => {
            "private network"
        }
        IpAddr::V4(address) if address.is_link_local() => "local link only",
        IpAddr::V6(address) if address.is_loopback() => "same host only",
        IpAddr::V6(address) if address.is_unique_local() => "private network",
        IpAddr::V6(address) if address.is_unicast_link_local() => "local link only",
        _ => "operator-routed network",
    }
}

/// RFC 6598 shared address space is not globally routable. Overlay networks
/// such as Tailscale allocate peer addresses from this exact `100.64.0.0/10`
/// block, so treating it as public rejects the private overlay operators are
/// otherwise instructed to use.
fn is_shared_overlay(address: Ipv4Addr) -> bool {
    let octets = address.octets();
    octets[0] == 100 && (64..=127).contains(&octets[1])
}

#[derive(Debug)]
pub struct BoundListener {
    pub listener: TcpListener,
    pub listen: SocketAddr,
}

#[derive(Debug)]
pub struct BoundInternalListener {
    pub listener: TcpListener,
    pub listen: SocketAddr,
    pub advertise: Advertise,
}

#[derive(Debug)]
pub struct BoundSipListener {
    pub udps: Vec<tokio::net::UdpSocket>,
    pub tcp: TcpListener,
    pub tls: Option<TcpListener>,
    pub udp_listens: Vec<SocketAddr>,
    pub tcp_listen: SocketAddr,
    pub tls_listen: Option<SocketAddr>,
}

impl BoundSipListener {
    /// The addresses, for people to read.
    pub fn describe(&self) -> String {
        let udps: Vec<_> = self.udp_listens.iter().map(ToString::to_string).collect();
        let mut text = format!("udp=[{}] tcp={}", udps.join(", "), self.tcp_listen);
        if let Some(tls) = self.tls_listen {
            text.push_str(&format!(" tls={tls}"));
        }
        text
    }
}

/// Descriptors one resident cell holds: its SQLite database, WAL, and shared-
/// memory file, plus what replication keeps open for them. Measured at ~7 on
/// Linux; budgeted at 8.
const FDS_PER_CELL: u64 = 8;

/// Below this the node cannot reach the density the runtime is designed for,
/// so say so at startup rather than at the failing activation.
const MIN_RESIDENT_CELLS: u64 = 1_000;

/// Raise the descriptor limit to its hard ceiling, and warn when even that
/// bounds residency.
#[cfg(unix)]
pub fn raise_file_limit() {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } != 0 {
        return;
    }
    if limit.rlim_cur < limit.rlim_max {
        let raised = libc::rlimit {
            rlim_cur: limit.rlim_max,
            ..limit
        };
        unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &raised) };
        // Re-read rather than assume the raise took: macOS reports an
        // unlimited hard limit, refuses it as a soft limit, and caps the
        // process at kern.maxfilesperproc.
        if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } != 0 {
            return;
        }
    }
    let cells = limit.rlim_cur / FDS_PER_CELL;
    if cells < MIN_RESIDENT_CELLS {
        warn!(
            event = "file_limit_bounds_residency",
            open_files = limit.rlim_cur,
            resident_cells = cells,
            "the open-file limit caps this node near {cells} resident cells; \
             raise it (ulimit -n {}, or LimitNOFILE= in the unit file)",
            MIN_RESIDENT_CELLS * FDS_PER_CELL
        );
    }
}

#[cfg(not(unix))]
pub fn raise_file_limit() {}

fn bind_tcp_listener(address: SocketAddr) -> std::io::Result<TcpListener> {
    let socket = match address {
        SocketAddr::V4(_) => TcpSocket::new_v4()?,
        SocketAddr::V6(_) => TcpSocket::new_v6()?,
    };
    #[cfg(unix)]
    if matches!(address, SocketAddr::V6(v6) if v6.ip().is_unspecified()) {
        use std::os::fd::AsRawFd as _;
        // Explicitly allow dual-stack IPv4+IPv6 traffic on `[::]` regardless
        // of kernel net.ipv6.bindv6only defaults (needed for Fly Proxy IPv4
        // alongside 6PN IPv6).
        let only: libc::c_int = 0;
        let rc = unsafe {
            libc::setsockopt(
                socket.as_raw_fd(),
                libc::IPPROTO_IPV6,
                libc::IPV6_V6ONLY,
                (&raw const only).cast(),
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            )
        };
        if rc != 0 {
            return Err(std::io::Error::last_os_error());
        }
    }
    #[cfg(unix)]
    socket.set_reuseaddr(true)?;
    socket.bind(address)?;
    socket.listen(LISTEN_BACKLOG)
}

async fn bind_listener(listen: &Listen, option: &str) -> anyhow::Result<BoundListener> {
    let (listener, listen) = match listen {
        Listen::Explicit(address) => {
            let address = parse_socket_address(address, option)?;
            let listener =
                bind_tcp_listener(address).with_context(|| format!("bind {option} {address}"))?;
            let listen = listener.local_addr().context("read bound listen address")?;
            (listener, listen)
        }
        Listen::AutoLoopback => {
            let mut last_error = None;
            let mut bound = None;
            for port in AUTO_LISTEN_START..=AUTO_LISTEN_END {
                let address = SocketAddr::from(([127, 0, 0, 1], port));
                match bind_tcp_listener(address) {
                    Ok(listener) => {
                        bound = Some((listener, address));
                        break;
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::AddrInUse => {
                        last_error = Some(error);
                    }
                    Err(error) => return Err(error).with_context(|| format!("bind {address}")),
                }
            }
            bound.ok_or_else(|| {
                anyhow!(
                    "no free managed demo port in 127.0.0.1:{AUTO_LISTEN_START}-{AUTO_LISTEN_END}: {}",
                    last_error
                        .map(|error| error.to_string())
                        .unwrap_or_else(|| "range exhausted".to_string())
                )
            })?
        }
        Listen::LoopbackEphemeral => {
            let address = SocketAddr::from(([127, 0, 0, 1], 0));
            let listener =
                bind_tcp_listener(address).with_context(|| format!("bind {option} {address}"))?;
            let listen = listener.local_addr().context("read bound listen address")?;
            (listener, listen)
        }
    };

    Ok(BoundListener { listener, listen })
}

pub async fn bind_ingress_listener(listen: &Listen) -> anyhow::Result<BoundListener> {
    bind_listener(listen, "--listen").await
}

pub async fn bind_internal_listener(
    settings: &InternalListenerSettings,
) -> anyhow::Result<BoundInternalListener> {
    let bound = bind_listener(&settings.listen, "--internal-listen").await?;
    let listen = bound.listen;

    let advertise = if let Some(address) = settings.advertise.as_deref() {
        parse_advertise(address)?
    } else if listen.ip().is_unspecified() {
        return Err(anyhow!(
            "--advertise is required when --internal-listen uses an unspecified address ({listen}).\n\
             Give the address peers should dial, for example --advertise \
             {}:{} or --advertise node1.example.com:{}",
            "10.0.0.1",
            listen.port(),
            listen.port()
        ));
    } else {
        Advertise::Addr(listen)
    };
    if advertise.is_public_ip() && !settings.unsafe_public_advertise {
        return Err(anyhow!(
            "--advertise {advertise} is a public IP address; the internal listener \
             has an unauthenticated operator API, and peer HTTP carries application \
             data without built-in TLS. Use a private overlay, or pass \
             --unsafe-public-advertise to accept this exposure explicitly"
        ));
    }

    Ok(BoundInternalListener {
        listener: bound.listener,
        listen,
        advertise,
    })
}

/// Validate a SIP listener specification, accepting either a literal `IP:PORT`
/// (IPv4 or bracketed IPv6) or a `HOST:PORT` DNS name (such as
/// `fly-global-services:5060`).
pub fn validate_sip_listen_spec(value: &str) -> anyhow::Result<()> {
    let trimmed = value.trim();
    if trimmed.parse::<SocketAddr>().is_ok() {
        return Ok(());
    }
    let (host, port_str) = trimmed.rsplit_once(':').ok_or_else(|| {
        anyhow!("invalid SIP listener address {value:?}: expected IP:PORT or HOST:PORT")
    })?;
    let _port: u16 = port_str
        .parse()
        .with_context(|| format!("invalid SIP listener port in {value:?}"))?;
    if !is_dns_name(host) {
        return Err(anyhow!(
            "invalid SIP listener host {host:?} in {value:?}"
        ));
    }
    Ok(())
}

async fn resolve_sip_socket_addr(spec: &str, option: &str) -> anyhow::Result<SocketAddr> {
    let trimmed = spec.trim();
    if let Ok(address) = trimmed.parse::<SocketAddr>() {
        return Ok(address);
    }
    validate_sip_listen_spec(trimmed)?;
    let (host, port_str) = trimmed
        .rsplit_once(':')
        .with_context(|| format!("invalid {option} address {spec:?}"))?;
    let port: u16 = port_str
        .parse()
        .with_context(|| format!("invalid {option} port in {spec:?}"))?;
    let mut addrs = tokio::net::lookup_host((host, port))
        .await
        .with_context(|| format!("resolve {option} address {spec:?}"))?;
    addrs
        .next()
        .ok_or_else(|| anyhow!("resolve {option} address {spec:?}: no addresses returned"))
}

pub async fn bind_sip_listeners(
    udp_specs: &[String],
    tcp_spec: &str,
    tls_spec: Option<&str>,
) -> anyhow::Result<BoundSipListener> {
    anyhow::ensure!(
        !udp_specs.is_empty(),
        "at least one SIP UDP listen address is required"
    );
    let mut udps = Vec::with_capacity(udp_specs.len());
    let mut udp_listens = Vec::with_capacity(udp_specs.len());
    for spec in udp_specs {
        let address = resolve_sip_socket_addr(spec, "--sip-udp-listen").await?;
        let std_udp = std::net::UdpSocket::bind(address)
            .with_context(|| format!("bind SIP UDP listener {address} (from {spec})"))?;
        std_udp
            .set_nonblocking(true)
            .with_context(|| format!("set nonblocking on SIP UDP listener {address}"))?;
        let bound_addr = std_udp
            .local_addr()
            .context("read bound SIP UDP listener address")?;
        let udp = tokio::net::UdpSocket::from_std(std_udp)
            .with_context(|| format!("register SIP UDP listener {bound_addr} with tokio"))?;
        udps.push(udp);
        udp_listens.push(bound_addr);
    }

    let mut tcp_addr = resolve_sip_socket_addr(tcp_spec, "--sip-tcp-listen").await?;
    if udp_specs.len() == 1 && udp_specs[0].trim() == tcp_spec.trim() && tcp_addr.port() == 0 {
        tcp_addr.set_port(udp_listens[0].port());
    }
    let tcp = bind_tcp_listener(tcp_addr)
        .with_context(|| format!("bind SIP TCP listener {tcp_addr} (from {tcp_spec})"))?;
    let tcp_listen = tcp
        .local_addr()
        .context("read bound SIP TCP listener address")?;
    let (mut tls, mut tls_listen) = (None, None);
    if let Some(spec) = tls_spec {
        let address = resolve_sip_socket_addr(spec, "CELLD_SIP_TLS_ADDR").await?;
        let listener = bind_tcp_listener(address)
            .with_context(|| format!("bind SIP TLS listener {address} (from {spec})"))?;
        tls_listen = Some(listener.local_addr().context("read bound SIP TLS listener address")?);
        tls = Some(listener);
    }

    Ok(BoundSipListener {
        udps,
        tcp,
        tls,
        udp_listens,
        tcp_listen,
        tls_listen,
    })
}

fn parse_socket_address(value: &str, option: &str) -> anyhow::Result<SocketAddr> {
    value
        .parse()
        .with_context(|| format!("{option} must be an IP socket address such as 127.0.0.1:8080"))
}

/// Parse `--advertise`, accepting `IP:PORT` or `HOST:PORT`.
pub fn parse_advertise(value: &str) -> anyhow::Result<Advertise> {
    let value = value.trim();
    if let Ok(address) = value.parse::<SocketAddr>() {
        if address.port() == 0 {
            return Err(anyhow!("--advertise must use a nonzero port"));
        }
        if address.ip().is_unspecified() || address.ip().is_multicast() {
            return Err(anyhow!(
                "--advertise must be a concrete unicast address, not {address}"
            ));
        }
        if matches!(address.ip(), IpAddr::V4(ip) if ip.is_broadcast()) {
            return Err(anyhow!("--advertise cannot use the IPv4 broadcast address"));
        }
        return Ok(Advertise::Addr(address));
    }

    let (host, port) = value.rsplit_once(':').ok_or_else(|| {
        anyhow!("--advertise must be HOST:PORT or IP:PORT, such as node1.example.com:8080")
    })?;
    let port: u16 = port.parse().with_context(|| {
        format!("--advertise port {port:?} is not a number between 1 and 65535")
    })?;
    if port == 0 {
        return Err(anyhow!("--advertise must use a nonzero port"));
    }
    if !is_dns_name(host) {
        return Err(anyhow!(
            "--advertise host {host:?} is not a valid hostname or IP address"
        ));
    }
    Ok(Advertise::Name {
        host: host.to_string(),
        port,
    })
}

pub(crate) fn is_dns_name(host: &str) -> bool {
    !host.is_empty()
        && host.len() <= 253
        && host.split('.').all(|label| {
            !label.is_empty()
                && label.len() <= 63
                && !label.starts_with('-')
                && !label.ends_with('-')
                && label
                    .chars()
                    .all(|character| character.is_ascii_alphanumeric() || character == '-')
        })
}

pub fn validate_peer_id(value: &str) -> anyhow::Result<()> {
    crate::machine::validate_node_name(value).map_err(|_| {
        anyhow!("--peer must be one safe node-session ID without a path or whitespace")
    })
}

struct ManagedUdpListener {
    local_addr: SocketAddr,
    std_socket: std::sync::Mutex<Option<std::net::UdpSocket>>,
    idle_timeout_ms: std::sync::atomic::AtomicU64,
    max_pending_bytes: std::sync::atomic::AtomicUsize,
    target: std::sync::Mutex<Option<crate::runtime::StatelessRuntime>>,
    loop_started: std::sync::atomic::AtomicBool,
}

static CLI_UDP_TRIGGERS: std::sync::LazyLock<
    std::sync::Mutex<Vec<crate::protocol::UdpTriggerSpec>>,
> = std::sync::LazyLock::new(|| std::sync::Mutex::new(Vec::new()));

static UDP_LISTENERS: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<SocketAddr, std::sync::Arc<ManagedUdpListener>>>,
> = std::sync::LazyLock::new(|| std::sync::Mutex::new(std::collections::HashMap::new()));

pub fn set_cli_udp_triggers(specs: Vec<crate::protocol::UdpTriggerSpec>) {
    *CLI_UDP_TRIGGERS.lock().unwrap() = specs;
}

pub fn cli_udp_triggers() -> Vec<crate::protocol::UdpTriggerSpec> {
    CLI_UDP_TRIGGERS.lock().unwrap().clone()
}

pub fn bind_std_udp_listener(address: SocketAddr) -> anyhow::Result<std::net::UdpSocket> {
    let sock = std::net::UdpSocket::bind(address)
        .with_context(|| format!("bind UDP listener {address}"))?;
    sock.set_nonblocking(true)
        .with_context(|| format!("set UDP socket nonblocking for {address}"))?;
    Ok(sock)
}

pub fn bind_udp_listener(address: SocketAddr) -> anyhow::Result<tokio::net::UdpSocket> {
    let std_sock = bind_std_udp_listener(address)?;
    tokio::net::UdpSocket::from_std(std_sock)
        .with_context(|| format!("register UDP listener {address} with tokio"))
}

pub fn bind_udp_trigger(
    spec: &crate::protocol::UdpTriggerSpec,
) -> anyhow::Result<crate::engine_api::InboundListenerSpec> {
    let requested: SocketAddr = spec
        .address
        .parse()
        .with_context(|| format!("invalid UDP listener address {:?}", spec.address))?;
    let mut map = UDP_LISTENERS.lock().unwrap();
    if requested.port() != 0 {
        if let Some(existing) = map.get(&requested) {
            existing.idle_timeout_ms.store(
                spec.idle_timeout_ms,
                std::sync::atomic::Ordering::Release,
            );
            existing.max_pending_bytes.store(
                spec.max_pending_bytes,
                std::sync::atomic::Ordering::Release,
            );
            return Ok(crate::engine_api::InboundListenerSpec {
                protocol: "udp".to_string(),
                address: existing.local_addr.ip().to_string(),
                port: existing.local_addr.port(),
            });
        }
    }
    let std_sock = bind_std_udp_listener(requested)?;
    let local_addr = std_sock
        .local_addr()
        .context("read bound UDP listener address")?;
    let managed = std::sync::Arc::new(ManagedUdpListener {
        local_addr,
        std_socket: std::sync::Mutex::new(Some(std_sock)),
        idle_timeout_ms: std::sync::atomic::AtomicU64::new(spec.idle_timeout_ms),
        max_pending_bytes: std::sync::atomic::AtomicUsize::new(spec.max_pending_bytes),
        target: std::sync::Mutex::new(None),
        loop_started: std::sync::atomic::AtomicBool::new(false),
    });
    map.insert(local_addr, managed);
    Ok(crate::engine_api::InboundListenerSpec {
        protocol: "udp".to_string(),
        address: local_addr.ip().to_string(),
        port: local_addr.port(),
    })
}

pub fn resolve_inbound_udp_listeners(
    deployment_triggers: &[crate::protocol::UdpTriggerSpec],
) -> anyhow::Result<Vec<crate::engine_api::InboundListenerSpec>> {
    let mut combined = deployment_triggers.to_vec();
    for cli_spec in cli_udp_triggers() {
        if !combined.iter().any(|item| item.address == cli_spec.address) {
            combined.push(cli_spec);
        }
    }
    let mut resolved = Vec::with_capacity(combined.len());
    for spec in &combined {
        resolved.push(bind_udp_trigger(spec)?);
    }
    Ok(resolved)
}

pub(crate) fn activate_udp_listeners(
    listeners: &[crate::engine_api::InboundListenerSpec],
    runtime: &crate::runtime::StatelessRuntime,
) {
    let map = UDP_LISTENERS.lock().unwrap();
    for spec in listeners {
        if spec.protocol != "udp" {
            continue;
        }
        let Ok(ip) = spec.address.parse::<IpAddr>() else {
            continue;
        };
        let addr = SocketAddr::new(ip, spec.port);
        let Some(managed) = map.get(&addr).cloned() else {
            continue;
        };
        *managed.target.lock().unwrap() = Some(runtime.clone());
        if !managed
            .loop_started
            .swap(true, std::sync::atomic::Ordering::AcqRel)
        {
            let std_sock = managed.std_socket.lock().unwrap().take();
            if let Some(std_sock) = std_sock {
                if let Ok(tokio_sock) = tokio::net::UdpSocket::from_std(std_sock) {
                    spawn_managed_udp_loop(std::sync::Arc::new(tokio_sock), managed);
                }
            }
        }
    }
}

type PeerFlowMap = std::sync::Arc<
    std::sync::Mutex<
        std::collections::HashMap<SocketAddr, (u64, std::sync::Arc<crate::js::udp::InboundUdpFlow>)>,
    >,
>;

fn spawn_managed_udp_loop(
    socket: std::sync::Arc<tokio::net::UdpSocket>,
    managed: std::sync::Arc<ManagedUdpListener>,
) {
    let local_addr_str = managed.local_addr.to_string();
    let flows: PeerFlowMap =
        std::sync::Arc::new(std::sync::Mutex::new(std::collections::HashMap::new()));

    crate::asyncrt::spawn(async move {
        let mut buf = vec![0u8; 65536];
        loop {
            let Ok((n, peer_addr)) = socket.recv_from(&mut buf).await else {
                break;
            };
            let payload = buf[..n].to_vec();
            let existing = flows
                .lock()
                .unwrap()
                .get(&peer_addr)
                .map(|(_, flow)| flow.clone());
            if let Some(flow) = existing {
                if flow.deliver(payload.clone()) {
                    continue;
                }
            }
            let Some(target) = managed.target.lock().unwrap().clone() else {
                continue;
            };
            let idle_timeout_ms = managed
                .idle_timeout_ms
                .load(std::sync::atomic::Ordering::Acquire);
            let max_pending_bytes = managed
                .max_pending_bytes
                .load(std::sync::atomic::Ordering::Acquire);
            let flows_for_unreg = flows.clone();
            let flow_id_slot = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
            let flow_id_for_unreg = flow_id_slot.clone();
            let flow = crate::js::udp::InboundUdpFlow::new(
                socket.clone(),
                peer_addr,
                idle_timeout_ms,
                max_pending_bytes,
                Box::new(move || {
                    let expected_id =
                        flow_id_for_unreg.load(std::sync::atomic::Ordering::Acquire);
                    let mut map = flows_for_unreg.lock().unwrap();
                    if map
                        .get(&peer_addr)
                        .is_some_and(|(id, _)| *id == expected_id)
                    {
                        map.remove(&peer_addr);
                    }
                }),
            );
            let _ = flow.deliver(payload);
            let socket_id = crate::js::udp::register_inbound_flow(flow.clone());
            flow_id_slot.store(socket_id, std::sync::atomic::Ordering::Release);
            flows.lock().unwrap().insert(peer_addr, (socket_id, flow));
            let local_for_connect = local_addr_str.clone();
            crate::asyncrt::spawn(async move {
                let _ = target
                    .connect(
                        None,
                        socket_id,
                        peer_addr.to_string(),
                        local_for_connect,
                    )
                    .await;
            })
            .detach();
        }
    })
    .detach();
}

pub fn spawn_udp_listener_for_stateless(
    socket: std::sync::Arc<tokio::net::UdpSocket>,
    runtime: crate::runtime::StatelessRuntime,
    idle_timeout_ms: u64,
    max_pending_bytes: usize,
) -> anyhow::Result<()> {
    let local_addr = socket
        .local_addr()
        .context("read bound UDP listener address")?;
    let managed = std::sync::Arc::new(ManagedUdpListener {
        local_addr,
        std_socket: std::sync::Mutex::new(None),
        idle_timeout_ms: std::sync::atomic::AtomicU64::new(idle_timeout_ms),
        max_pending_bytes: std::sync::atomic::AtomicUsize::new(max_pending_bytes),
        target: std::sync::Mutex::new(Some(runtime)),
        loop_started: std::sync::atomic::AtomicBool::new(true),
    });
    spawn_managed_udp_loop(socket, managed);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sip_listen_spec_accepts_literal_and_hostname() {
        assert!(validate_sip_listen_spec("127.0.0.1:5060").is_ok());
        assert!(validate_sip_listen_spec("[::]:5060").is_ok());
        assert!(validate_sip_listen_spec("[fdaa:0:1::1]:5060").is_ok());
        assert!(validate_sip_listen_spec("fly-global-services:5060").is_ok());
        assert!(validate_sip_listen_spec("127.0.0.1:0").is_ok());

        assert!(validate_sip_listen_spec("fly-global-services").is_err());
        assert!(validate_sip_listen_spec(":5060").is_err());
        assert!(validate_sip_listen_spec("bad host:5060").is_err());
        assert!(validate_sip_listen_spec("127.0.0.1:99999").is_err());
    }

    #[test]
    fn bind_sip_listeners_supports_multi_udp_and_split_tcp() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let bound = bind_sip_listeners(
                &["127.0.0.1:0".to_string(), "127.0.0.1:0".to_string()],
                "127.0.0.1:0",
                Some("127.0.0.1:0"),
            )
            .await
            .unwrap();
            assert_eq!(bound.udps.len(), 2);
            assert_eq!(bound.udp_listens.len(), 2);
            assert_ne!(bound.udp_listens[0], bound.udp_listens[1]);
            assert_ne!(bound.tcp_listen.port(), 0);
            assert_ne!(bound.tls_listen.unwrap(), bound.tcp_listen);
        });
    }

    #[cfg(unix)]
    #[test]
    fn dual_stack_tcp_listener_accepts_ipv4_on_unspecified_v6() {
        crate::asyncrt::test_runtime().block_on(async {
            let addr: SocketAddr = "[::]:0".parse().unwrap();
            // Another test may listen on 127.0.0.1 with the same port. It then gets
            // the connection, so try again with another one.
            for _ in 0..5 {
                let listener = match bind_tcp_listener(addr) {
                    Ok(l) => l,
                    Err(e) if e.kind() == std::io::ErrorKind::AddrNotAvailable => return,
                    Err(e) => panic!("bind [::]:0 failed: {e}"),
                };
                let port = listener.local_addr().unwrap().port();
                let v4_target = SocketAddr::from(([127, 0, 0, 1], port));
                let _connected = tokio::net::TcpStream::connect(v4_target).await.unwrap();
                let accepted =
                    crate::asyncrt::timeout(std::time::Duration::from_secs(1), listener.accept()).await;
                if let Ok(accepted) = accepted {
                    accepted.unwrap();
                    return;
                }
            }
            panic!("no IPv4 connection arrived");
        });
    }
}
