//! Outbound and inbound UDP host ops for `cloudflare:sockets`, `connect()`
//! UDP handlers, and `node:dgram`.
//!
//! Each UDP endpoint is registered in a process-global table under a numeric ID
//! owned by the `IoContext` of the event that created or received it. When the
//! event retires, `IoContext::close_sockets` frees every UDP endpoint it owns.

use super::*;
use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

/// Maximum UDP payload size in bytes (65,535 IP total length - 20 IPv4 header - 8 UDP header).
pub(crate) const MAX_UDP_PAYLOAD_BYTES: usize = 65_507;

/// Per-datagram queue accounting overhead in bytes, matching workerd's
/// `sizeof(kj::Array<kj::byte>)` (24 bytes) so 0-byte datagrams still consume
/// pending-bytes budget.
const DATAGRAM_QUEUE_OVERHEAD_BYTES: usize = 24;

enum UdpEndpoint {
    Outbound(Arc<tokio::net::UdpSocket>),
    Inbound(Arc<InboundUdpFlow>),
}

struct InboundFlowState {
    queue: VecDeque<Vec<u8>>,
    pending_bytes: usize,
    ended: bool,
    closed: bool,
    last_activity_ms: u64,
}

/// A per-peer inbound UDP flow demultiplexed from a bound UDP listener.
pub(crate) struct InboundUdpFlow {
    listener_socket: Arc<tokio::net::UdpSocket>,
    peer_addr: SocketAddr,
    max_pending_bytes: usize,
    idle_timeout_ms: u64,
    state: Mutex<InboundFlowState>,
    notify: Arc<tokio::sync::Notify>,
    on_unregister: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl InboundUdpFlow {
    pub(crate) fn new(
        listener_socket: Arc<tokio::net::UdpSocket>,
        peer_addr: SocketAddr,
        idle_timeout_ms: u64,
        max_pending_bytes: usize,
        on_unregister: Box<dyn FnOnce() + Send>,
    ) -> Arc<Self> {
        let now_ms = crate::asyncrt::mono_ms();
        let notify = Arc::new(tokio::sync::Notify::new());
        let flow = Arc::new(Self {
            listener_socket,
            peer_addr,
            max_pending_bytes,
            idle_timeout_ms,
            state: Mutex::new(InboundFlowState {
                queue: VecDeque::new(),
                pending_bytes: 0,
                ended: false,
                closed: false,
                last_activity_ms: now_ms,
            }),
            notify: notify.clone(),
            on_unregister: Mutex::new(Some(on_unregister)),
        });
        Self::spawn_idle_timer(Arc::downgrade(&flow), notify);
        flow
    }

    fn spawn_idle_timer(weak: std::sync::Weak<Self>, notify: Arc<tokio::sync::Notify>) {
        crate::asyncrt::spawn(async move {
            loop {
                let Some(flow) = weak.upgrade() else {
                    return;
                };
                let (deadline_ms, done) = {
                    let state = flow.state.lock().unwrap();
                    (
                        state
                            .last_activity_ms
                            .saturating_add(flow.idle_timeout_ms.max(1)),
                        state.ended || state.closed,
                    )
                };
                if done {
                    return;
                }
                let now_ms = crate::asyncrt::mono_ms();
                if now_ms >= deadline_ms {
                    flow.expire_idle();
                    return;
                }
                drop(flow);
                crate::asyncrt::select! {
                    _ = crate::asyncrt::sleep_until(deadline_ms) => {}
                    _ = notify.notified() => {}
                }
            }
        });
    }

    /// Deliver an incoming datagram from the peer to this flow.
    /// Returns `false` if the flow has already ended or closed, indicating that
    /// the listener should open a new flow for this datagram.
    pub(crate) fn deliver(&self, datagram: Vec<u8>) -> bool {
        let mut state = self.state.lock().unwrap();
        if state.ended || state.closed {
            return false;
        }
        state.last_activity_ms = crate::asyncrt::mono_ms();
        let queued_size = datagram.len().saturating_add(DATAGRAM_QUEUE_OVERHEAD_BYTES);
        if queued_size <= self.max_pending_bytes.saturating_sub(state.pending_bytes) {
            state.pending_bytes = state.pending_bytes.saturating_add(queued_size);
            state.queue.push_back(datagram);
            drop(state);
            self.notify.notify_one();
        }
        true
    }

    fn expire_idle(&self) {
        let unregister = {
            let mut state = self.state.lock().unwrap();
            if state.ended || state.closed {
                return;
            }
            state.ended = true;
            self.on_unregister.lock().unwrap().take()
        };
        if let Some(unregister) = unregister {
            unregister();
        }
        self.notify.notify_waiters();
    }

    pub(crate) fn close(&self) {
        let unregister = {
            let mut state = self.state.lock().unwrap();
            state.closed = true;
            state.ended = true;
            state.queue.clear();
            state.pending_bytes = 0;
            self.on_unregister.lock().unwrap().take()
        };
        if let Some(unregister) = unregister {
            unregister();
        }
        self.notify.notify_waiters();
    }

    async fn recv(&self) -> Result<Option<Vec<u8>>, String> {
        loop {
            let notified = {
                let mut state = self.state.lock().unwrap();
                if state.closed {
                    return Ok(None);
                }
                if let Some(packet) = state.queue.pop_front() {
                    let queued_size = packet.len().saturating_add(DATAGRAM_QUEUE_OVERHEAD_BYTES);
                    state.pending_bytes = state.pending_bytes.saturating_sub(queued_size);
                    return Ok(Some(packet));
                }
                if state.ended {
                    return Ok(None);
                }
                self.notify.notified()
            };
            notified.await;
        }
    }

    async fn send(&self, bytes: &[u8]) -> Result<(), String> {
        if self.state.lock().unwrap().closed {
            return Err("UDP socket closed".to_string());
        }
        let written = self
            .listener_socket
            .send_to(bytes, self.peer_addr)
            .await
            .map_err(|error| format!("UDP send failed: {error}"))?;
        if written != bytes.len() {
            return Err("Partial UDP send.".to_string());
        }
        Ok(())
    }
}

fn registry() -> &'static Mutex<HashMap<u64, UdpEndpoint>> {
    static SOCKETS: OnceLock<Mutex<HashMap<u64, UdpEndpoint>>> = OnceLock::new();
    SOCKETS.get_or_init(Default::default)
}

fn cell_owners() -> &'static Mutex<HashMap<u64, String>> {
    static OWNERS: OnceLock<Mutex<HashMap<u64, String>>> = OnceLock::new();
    OWNERS.get_or_init(Default::default)
}

pub(crate) fn next_id() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

/// Register an inbound UDP flow and return its numeric socket ID.
pub(crate) fn register_inbound_flow(flow: Arc<InboundUdpFlow>) -> u64 {
    let id = next_id();
    registry()
        .lock()
        .unwrap()
        .insert(id, UdpEndpoint::Inbound(flow));
    id
}

/// Drop one UDP socket's registry entry. For an inbound flow, this also marks
/// the flow closed and unregisters it from the listener's flow table. If the
/// socket was pinned to a Durable Object cell, notifies the actor.
pub(crate) fn free(id: u64) {
    let removed = registry().lock().unwrap().remove(&id);
    if let Some(UdpEndpoint::Inbound(flow)) = removed {
        flow.close();
    }
    if let Some(cell) = cell_owners().lock().unwrap().remove(&id) {
        if let Some(pin_tx) = crate::host_channels::media_pin_tx() {
            let _ = pin_tx.send(crate::host_channels::MediaPinReq::UdpClose { cell, socket: id });
        }
    }
}

#[derive(serde::Deserialize)]
struct UdpConnectArgs {
    hostname: String,
    port: u16,
}

pub(super) fn op_udp_connect(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    match &actor_runtime_state(scope).egress {
        EgressPolicy::Allow => {}
        EgressPolicy::Deny => {
            return loader_throw(
                scope,
                "This worker is not permitted to access the internet via global functions.",
            );
        }
        EgressPolicy::Broker(_) => {
            return loader_throw(
                scope,
                "A globalOutbound Fetcher cannot broker connect() in celld.",
            );
        }
    }
    let raw = args.get(0).to_rust_string_lossy(scope);
    let request: UdpConnectArgs = match serde_json::from_str(&raw) {
        Ok(request) => request,
        Err(error) => return loader_throw(scope, &format!("connect(): {error}")),
    };
    let id = next_id();
    let context = event_context(scope);
    let cell_scope = current_cell_event(&context)
        .map(|frame| frame.root.map(|r| r.cell).unwrap_or(frame.storage));
    if cell_scope.is_none() || crate::host_channels::media_pin_tx().is_none() {
        current_context().udp_sockets.lock().unwrap().push(id);
    }
    let gate = egress_gate_request(&context, celld_logic::Channel::Udp);
    let async_id = asyncrt::enqueue(async move {
        await_egress_gate(gate).await?;
        let mut resolved = tokio::net::lookup_host((request.hostname.as_str(), request.port))
            .await
            .map_err(|error| {
                format!(
                    "UDP lookup for {}:{} failed: {error}",
                    request.hostname, request.port
                )
            })?;
        let peer_addr = resolved.next().ok_or_else(|| {
            format!(
                "No permitted UDP destination address for {}:{}",
                request.hostname, request.port
            )
        })?;
        let bind_addr: SocketAddr = match peer_addr {
            SocketAddr::V4(_) => SocketAddr::from(([0, 0, 0, 0], 0)),
            SocketAddr::V6(_) => SocketAddr::from(([0u16; 8], 0)),
        };
        let socket = tokio::net::UdpSocket::bind(bind_addr)
            .await
            .map_err(|error| format!("UDP bind failed: {error}"))?;
        socket.connect(peer_addr).await.map_err(|error| {
            format!(
                "UDP connect to {}:{} failed: {error}",
                request.hostname, request.port
            )
        })?;
        let remote = format!("{}:{}", request.hostname, request.port);
        let local = socket.local_addr().map(|a| a.to_string()).ok();
        registry()
            .lock()
            .unwrap()
            .insert(id, UdpEndpoint::Outbound(Arc::new(socket)));
        if let Some(cell) = cell_scope {
            if let Some(pin_tx) = crate::host_channels::media_pin_tx() {
                let (reply, rx) = tokio::sync::oneshot::channel();
                if pin_tx
                    .send(crate::host_channels::MediaPinReq::UdpOpen {
                        cell: cell.clone(),
                        socket: id,
                        reply,
                    })
                    .is_err()
                {
                    free(id);
                    return Err("actor stopped while opening UDP socket".to_string());
                }
                match rx.await {
                    Ok(true) => {
                        cell_owners().lock().unwrap().insert(id, cell);
                    }
                    Ok(false) => {
                        free(id);
                        return Err(
                            "UDP socket refused: the cell is leaving this node, or its UDP/pin budget is spent"
                                .to_string(),
                        );
                    }
                    Err(_) => {
                        free(id);
                        return Err("actor stopped while pinning UDP socket".to_string());
                    }
                }
            }
        }
        Ok::<String, String>(
            serde_json::json!({
                "id": id,
                "remoteAddress": remote,
                "localAddress": local,
            })
            .to_string(),
        )
    });
    rv.set(promise_for(scope, async_id));
}

pub(super) fn op_udp_send(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let id = args.get(0).integer_value(scope).unwrap_or(0) as u64;
    let Some(bytes) = view_bytes(args.get(1)) else {
        return loader_throw(
            scope,
            "This socket's writable stream only accepts Uint8Array values.",
        );
    };
    if bytes.len() > MAX_UDP_PAYLOAD_BYTES {
        return loader_throw(scope, "UDP payload exceeds 65507 bytes.");
    }
    let endpoint = registry().lock().unwrap().get(&id).map(|ep| match ep {
        UdpEndpoint::Outbound(s) => UdpEndpoint::Outbound(s.clone()),
        UdpEndpoint::Inbound(f) => UdpEndpoint::Inbound(f.clone()),
    });
    let gate = egress_gate_request(&event_context(scope), celld_logic::Channel::Udp);
    let async_id = asyncrt::enqueue(async move {
        await_egress_gate(gate).await?;
        let endpoint = endpoint.ok_or("UDP socket closed")?;
        match endpoint {
            UdpEndpoint::Outbound(socket) => {
                let written = socket
                    .send(&bytes)
                    .await
                    .map_err(|error| format!("UDP send failed: {error}"))?;
                if written != bytes.len() {
                    return Err("Partial UDP send.".to_string());
                }
            }
            UdpEndpoint::Inbound(flow) => {
                flow.send(&bytes).await?;
            }
        }
        Ok::<String, String>(String::new())
    });
    rv.set(promise_for(scope, async_id));
}

pub(super) fn op_udp_recv(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let id = args.get(0).integer_value(scope).unwrap_or(0) as u64;
    let endpoint = registry().lock().unwrap().get(&id).map(|ep| match ep {
        UdpEndpoint::Outbound(s) => UdpEndpoint::Outbound(s.clone()),
        UdpEndpoint::Inbound(f) => UdpEndpoint::Inbound(f.clone()),
    });
    let async_id = asyncrt::enqueue(async move {
        let Some(endpoint) = endpoint else {
            return Ok::<asyncrt::OpOut, String>(asyncrt::OpOut::Str(String::new()));
        };
        match endpoint {
            UdpEndpoint::Outbound(socket) => {
                let mut buffer = vec![0u8; 65_536];
                let n = socket
                    .recv(&mut buffer)
                    .await
                    .map_err(|error| format!("UDP receive failed: {error}"))?;
                buffer.truncate(n);
                Ok(asyncrt::OpOut::Bytes(buffer))
            }
            UdpEndpoint::Inbound(flow) => match flow.recv().await? {
                Some(packet) => Ok(asyncrt::OpOut::Bytes(packet)),
                None => Ok(asyncrt::OpOut::Str(String::new())),
            },
        }
    });
    rv.set(promise_for(scope, async_id));
}

pub(super) fn op_udp_close(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let id = args.get(0).integer_value(scope).unwrap_or(0) as u64;
    free(id);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::StatelessRuntime;

    fn test_runtime() -> &'static tokio::runtime::Runtime {
        crate::asyncrt::test_runtime()
    }

    fn start_stateless(src: &str, inbound_listeners: Vec<InboundListenerSpec>) -> StatelessRuntime {
        let config = WorkerConfig::new(WorkerConfigOptions {
            src: src.to_string(),
            script_name: "udp-test".to_string(),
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
        })
        .with_inbound_listeners(inbound_listeners);
        StatelessRuntime::start(Arc::new(config), Arc::from("node-1"), Arc::from("local"))
            .expect("start stateless runtime")
    }

    #[test]
    fn outbound_udp_echo_and_value_mode_chunks() {
        test_runtime().block_on(async {
            let server = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let server_addr = server.local_addr().unwrap();
            crate::asyncrt::spawn(async move {
                let mut buf = vec![0u8; 65536];
                for _ in 0..3 {
                    let (n, peer) = server.recv_from(&mut buf).await.unwrap();
                    server.send_to(&buf[..n], peer).await.unwrap();
                }
            });

            let src = r#"
                import { connect } from "cloudflare:sockets";
                export default {
                    async fetch(req) {
                        const url = new URL(req.url);
                        const addr = url.searchParams.get("addr");
                        const sock = connect(addr, { protocol: "udp" });
                        if (sock.protocol !== "udp") throw new Error("bad protocol: " + sock.protocol);
                        if (sock.upgraded !== false) throw new Error("bad upgraded: " + sock.upgraded);
                        const info = await sock.opened;
                        const writer = sock.writable.getWriter();
                        const reader = sock.readable.getReader();

                        await writer.write(new TextEncoder().encode("alpha"));
                        await writer.write(new TextEncoder().encode("beta-123"));
                        await writer.write(new Uint8Array(0));

                        const c1 = await reader.read();
                        const c2 = await reader.read();
                        const c3 = await reader.read();

                        await sock.close();
                        await sock.closed;

                        return Response.json({
                            remoteAddress: info.remoteAddress,
                            hasLocal: typeof info.localAddress === "string" && info.localAddress.length > 0,
                            m1: new TextDecoder().decode(c1.value),
                            m2: new TextDecoder().decode(c2.value),
                            m3Done: c3.done,
                            m3IsUint8: c3.value instanceof Uint8Array,
                            m3Len: c3.value ? c3.value.byteLength : -1,
                        });
                    }
                };
            "#;
            let runtime = start_stateless(src, Vec::new());
            let resp = runtime
                .fetch(
                    format!("http://localhost/?addr={server_addr}"),
                    "GET".to_string(),
                    RequestBody::Bytes(bytes::Bytes::new()),
                    Vec::new(),
                    None,
                )
                .await
                .unwrap();
            assert_eq!(resp.status, 200, "body: {}", String::from_utf8_lossy(&resp.body));
            let json: serde_json::Value = serde_json::from_slice(&resp.body).unwrap();
            assert_eq!(json["remoteAddress"], server_addr.to_string());
            assert_eq!(json["hasLocal"], true);
            assert_eq!(json["m1"], "alpha");
            assert_eq!(json["m2"], "beta-123");
            assert_eq!(json["m3Done"], false);
            assert_eq!(json["m3IsUint8"], true);
            assert_eq!(json["m3Len"], 0);
        });
    }

    #[test]
    fn outbound_udp_slice_snapshot_and_validation() {
        test_runtime().block_on(async {
            let server = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let server_addr = server.local_addr().unwrap();
            let (tx, rx) = tokio::sync::oneshot::channel();
            crate::asyncrt::spawn(async move {
                let mut buf = vec![0u8; 64];
                let (n, _) = server.recv_from(&mut buf).await.unwrap();
                let _ = tx.send(buf[..n].to_vec());
            });

            let src = r#"
                import { connect } from "cloudflare:sockets";
                export default {
                    async fetch(req) {
                        const addr = new URL(req.url).searchParams.get("addr");
                        const errors = [];
                        try {
                            connect(addr, { protocol: "udp", secureTransport: "on" });
                        } catch (e) {
                            errors.push(e.name + ":" + e.message);
                        }
                        try {
                            connect(addr, { protocol: "udp", allowHalfOpen: true });
                        } catch (e) {
                            errors.push(e.name + ":" + e.message);
                        }

                        const sock = connect(addr, { protocol: "udp" });
                        try {
                            sock.startTls();
                        } catch (e) {
                            errors.push(e.name + ":" + e.message);
                        }

                        const writer = sock.writable.getWriter();
                        // Write a subarray BEFORE awaiting sock.opened, then mutate the backing buffer immediately!
                        const backing = new Uint8Array([0, 1, 10, 20, 30, 40, 2, 3]);
                        const slice = backing.subarray(2, 6);
                        const writePromise = writer.write(slice);
                        backing.fill(99);
                        await writePromise;

                        let oversizeErr = "";
                        try {
                            await writer.write(new Uint8Array(65508));
                        } catch (e) {
                            oversizeErr = e.name + ":" + e.message;
                        }

                        await sock.close();
                        return Response.json({ errors, oversizeErr });
                    }
                };
            "#;
            let runtime = start_stateless(src, Vec::new());
            let resp = runtime
                .fetch(
                    format!("http://localhost/?addr={server_addr}"),
                    "GET".to_string(),
                    RequestBody::Bytes(bytes::Bytes::new()),
                    Vec::new(),
                    None,
                )
                .await
                .unwrap();
            assert_eq!(resp.status, 200, "body: {}", String::from_utf8_lossy(&resp.body));
            let json: serde_json::Value = serde_json::from_slice(&resp.body).unwrap();
            let received = rx.await.unwrap();
            assert_eq!(received, vec![10, 20, 30, 40]);
            let errs = json["errors"].as_array().unwrap();
            assert_eq!(errs.len(), 3);
            assert_eq!(errs[0], "TypeError:UDP does not support TCP socket options.");
            assert_eq!(errs[1], "TypeError:UDP does not support TCP socket options.");
            assert_eq!(errs[2], "TypeError:UDP does not support startTls().");
            assert_eq!(
                json["oversizeErr"],
                "RangeError:UDP payload exceeds 65507 bytes."
            );
        });
    }

    #[test]
    fn inbound_udp_connect_handler_demux_and_idle_timeout() {
        test_runtime().block_on(async {
            let listener = crate::startup::bind_udp_listener("127.0.0.1:0".parse().unwrap()).unwrap();
            let listen_addr = listener.local_addr().unwrap();

            let src = r#"
                let connectCount = 0;
                export default {
                    async connect(socket, env, ctx) {
                        connectCount += 1;
                        const flowNum = connectCount;
                        const reader = socket.readable.getReader();
                        const writer = socket.writable.getWriter();
                        while (true) {
                            const { value, done } = await reader.read();
                            if (done) break;
                            const text = new TextDecoder().decode(value);
                            const reply = new TextEncoder().encode(`flow#${flowNum}:${text}`);
                            await writer.write(reply);
                        }
                        await socket.close();
                    },
                    async fetch() {
                        return Response.json({ connectCount });
                    }
                };
            "#;
            let runtime = start_stateless(src, Vec::new());
            crate::startup::spawn_udp_listener_for_stateless(
                Arc::new(listener),
                runtime.clone(),
                120,
                256,
            )
            .unwrap();

            let peer_a = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let peer_b = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();

            peer_a.send_to(b"hello-a1", listen_addr).await.unwrap();
            let mut buf = [0u8; 128];
            let (n, _) = peer_a.recv_from(&mut buf).await.unwrap();
            assert_eq!(&buf[..n], b"flow#1:hello-a1");

            // Second packet from peer_a reuses the same flow (#1)
            peer_a.send_to(b"hello-a2", listen_addr).await.unwrap();
            let (n, _) = peer_a.recv_from(&mut buf).await.unwrap();
            assert_eq!(&buf[..n], b"flow#1:hello-a2");

            // Packet from peer_b spawns a second connect() invocation (#2)
            peer_b.send_to(b"hello-b1", listen_addr).await.unwrap();
            let (n, _) = peer_b.recv_from(&mut buf).await.unwrap();
            assert_eq!(&buf[..n], b"flow#2:hello-b1");

            // Wait for idle timeout (120ms) to expire both flows
            crate::asyncrt::sleep(std::time::Duration::from_millis(180)).await;

            // Next packet from peer_a spawns a fresh connect() invocation (#3)
            peer_a.send_to(b"after-idle", listen_addr).await.unwrap();
            let (n, _) = peer_a.recv_from(&mut buf).await.unwrap();
            assert_eq!(&buf[..n], b"flow#3:after-idle");
        });
    }

    #[test]
    fn node_dgram_and_cloudflare_node_connect_handler() {
        test_runtime().block_on(async {
            let spec = crate::startup::bind_udp_trigger(&crate::protocol::UdpTriggerSpec {
                address: "127.0.0.1:0".to_string(),
                idle_timeout_ms: 5_000,
                max_pending_bytes: 65_536,
            })
            .unwrap();
            let bound_port = spec.port;
            let listen_addr: SocketAddr = format!("127.0.0.1:{bound_port}").parse().unwrap();

            let src = format!(
                r#"
                import dgram from "node:dgram";
                import {{ connectHandler }} from "cloudflare:node";

                const server = dgram.createSocket("udp4");
                server.on("message", (msg, rinfo) => {{
                    const reply = Buffer.from("dgram:" + msg.toString() + ":" + rinfo.family);
                    server.send(reply, rinfo.port, rinfo.address);
                }});
                server.bind({bound_port}, "127.0.0.1");

                export default {{
                    connect: connectHandler,
                    async fetch() {{
                        const builtin = process.getBuiltinModule("node:dgram");
                        const addr = server.address();

                        // Undeclared port should emit EADDRNOTAVAIL
                        const badCode = await new Promise((resolve) => {{
                            const s2 = dgram.createSocket("udp4");
                            s2.on("error", (err) => resolve(err.code));
                            s2.bind(65431, "127.0.0.1");
                        }});

                        // Duplicate bind without reuseAddr should emit EADDRINUSE
                        const dupCode = await new Promise((resolve) => {{
                            const s3 = dgram.createSocket("udp4");
                            s3.on("error", (err) => resolve(err.code));
                            s3.bind({bound_port}, "127.0.0.1");
                        }});

                        return Response.json({{
                            hasBuiltin: builtin === dgram,
                            addr,
                            badCode,
                            dupCode,
                        }});
                    }}
                }};
            "#
            );

            let runtime = start_stateless(&src, vec![spec]);
            let resp = runtime
                .fetch(
                    "http://localhost/".to_string(),
                    "GET".to_string(),
                    RequestBody::Bytes(bytes::Bytes::new()),
                    Vec::new(),
                    None,
                )
                .await
                .unwrap();
            assert_eq!(resp.status, 200, "body: {}", String::from_utf8_lossy(&resp.body));
            let json: serde_json::Value = serde_json::from_slice(&resp.body).unwrap();
            assert_eq!(json["hasBuiltin"], true);
            assert_eq!(json["addr"]["port"], bound_port);
            assert_eq!(json["addr"]["family"], "IPv4");
            assert_eq!(json["badCode"], "EADDRNOTAVAIL");
            assert_eq!(json["dupCode"], "EADDRINUSE");

            let client = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
            client.send_to(b"ping-dgram", listen_addr).await.unwrap();
            let mut buf = [0u8; 128];
            let (n, _) = client.recv_from(&mut buf).await.unwrap();
            assert_eq!(&buf[..n], b"dgram:ping-dgram:IPv4");
        });
    }
}
