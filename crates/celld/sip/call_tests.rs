// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Call behaviour end to end: a Worker, the actor, and real sockets.
//!
//! Cases that wait on 32-second timers are in `crates/logic/tests/` with a fake
//! clock, and in `examples/sip-load-test/conformance.ts` with SIPp.

use super::tests::{start_stateless_worker, test_runtime, TEST_SIP_SERVER_LOCK};
use super::*;
use std::time::Duration;

/// A UDP peer that reads and writes whole SIP messages.
pub(super) struct Peer {
    pub(super) socket: UdpSocket,
    pub(super) addr: SocketAddr,
}

impl Peer {
    pub(super) async fn bind() -> Self {
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let addr = socket.local_addr().unwrap();
        Self { socket, addr }
    }

    pub(super) async fn send(&self, message: &str, to: SocketAddr) {
        self.socket.send_to(message.as_bytes(), to).await.unwrap();
    }

    /// The next message whose first line contains `start`, skipping others.
    pub(super) async fn expect(&self, start: &str) -> (String, SocketAddr) {
        let mut buf = vec![0u8; 8192];
        let wait = async {
            loop {
                let (n, from) = self.socket.recv_from(&mut buf).await.unwrap();
                let message = String::from_utf8_lossy(&buf[..n]).to_string();
                if message.lines().next().unwrap().contains(start) {
                    return (message, from);
                }
            }
        };
        crate::asyncrt::timeout(Duration::from_secs(5), wait)
            .await
            .unwrap_or_else(|_| panic!("no {start:?} arrived"))
    }

    pub(super) fn request(&self, method: &str, to: SocketAddr, extra: &str) -> String {
        let addr = self.addr;
        format!(
            "{method} sip:worker@{to} SIP/2.0\r\n\
             Via: SIP/2.0/UDP {addr};branch=z9hG4bK-{addr};rport\r\n\
             From: <sip:peer@{addr}>;tag=peer\r\nTo: <sip:worker@{to}>\r\n\
             Call-ID: call-{addr}\r\nCSeq: 1 {method}\r\n\
             Contact: <sip:peer@{addr}>\r\n{extra}Content-Length: 0\r\n\r\n"
        )
    }

    /// A response to `request`, which keeps its Via, From, Call-ID and CSeq.
    pub(super) fn response(&self, request: &str, status: &str) -> String {
        let kept: String = request
            .split("\r\n")
            .filter(|line| ["Via:", "From:", "Call-ID:", "CSeq:"].iter().any(|h| line.starts_with(h)))
            .map(|line| format!("{line}\r\n"))
            .collect();
        let addr = self.addr;
        format!(
            "SIP/2.0 {status}\r\n{kept}To: <sip:peer@{addr}>;tag=callee\r\n\
             Contact: <sip:peer@{addr}>\r\nContent-Length: 0\r\n\r\n"
        )
    }
}

pub(super) fn line<'a>(message: &'a str, name: &str) -> &'a str {
    message
        .split("\r\n")
        .find_map(|line| line.strip_prefix(name)?.strip_prefix(": "))
        .unwrap_or_else(|| panic!("no {name} in {message}"))
}

pub(super) async fn start(
    runtime: Option<crate::runtime::StatelessRuntime>,
    config: SipConfig,
) -> SocketAddr {
    let udp = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
    let addr = udp.local_addr().unwrap();
    let listeners = SipListeners {
        udps: vec![udp],
        tcp: TcpListener::bind(addr).await.unwrap(),
        tls: None,
    };
    let provider: RuntimeProvider = Arc::new(move || runtime.clone());
    start_sip_server_multi(listeners, config, provider).await.unwrap();
    addr
}

/// A Worker with this `sip(request)` body. The test's peer is at
/// `request.headers.get("X-Peer")`.
pub(super) fn worker(sip: &str) -> crate::runtime::StatelessRuntime {
    start_stateless_worker(&format!(
        r#"
        import {{ send, SipDialog, SipRequest, SipResponse, SipUri }} from "celld:sip";
        const invite = (request, extra = {{}}) => {{
            const peer = request.headers.get("X-Peer");
            return new SipRequest("INVITE", `sip:peer@${{peer}}`, {{
                headers: {{
                    From: "<sip:worker@celld.test>;tag=worker",
                    To: `<sip:peer@${{peer}}>`,
                    "Call-ID": `out-${{request.callId}}`,
                    CSeq: "7 INVITE",
                    ...extra,
                }},
            }});
        }};
        export default {{
            async fetch() {{ return new Response("ok"); }},
            async sip(request, env, ctx) {{ {sip} }},
        }};
        "#
    ))
}

/// Run `body` against a server with this [`worker`].
fn with_worker<F>(sip: &str, body: impl FnOnce(Peer, SocketAddr) -> F)
where
    F: std::future::Future<Output = ()>,
{
    test_runtime().block_on(async {
        let _guard = TEST_SIP_SERVER_LOCK.lock().await;
        let server = start(Some(worker(sip)), SipConfig::default()).await;
        body(Peer::bind().await, server).await;
    });
}

#[test]
fn a_sender_cannot_choose_its_received_and_rport_values() {
    let fixed = |via: &str, source: &str| {
        let mut headers = vec![("v".to_string(), via.to_string())];
        let via = top_via(&headers);
        let fixup = sip::via_fixup(&via.host, via.has_rport, source.parse().unwrap());
        apply_wire_via_fixup(&mut headers, &fixup);
        headers.remove(0).1
    };
    assert_eq!(
        fixed("SIP/2.0/UDP 10.0.0.1;received=6.6.6.6;rport=666;branch=z9hG4bK1", "192.0.2.9:40000"),
        "SIP/2.0/UDP 10.0.0.1;branch=z9hG4bK1;received=192.0.2.9;rport=40000"
    );
    // Nothing to correct, but the forged value still goes.
    assert_eq!(
        fixed("SIP/2.0/UDP 192.0.2.9:5060;Received=6.6.6.6;branch=z9hG4bK1", "192.0.2.9:5060"),
        "SIP/2.0/UDP 192.0.2.9:5060;branch=z9hG4bK1"
    );
}

#[test]
fn comma_joined_hops_become_separate_headers() {
    let raw = b"BYE sip:a@b SIP/2.0\r\nv: SIP/2.0/UDP a;branch=z1, SIP/2.0/UDP b;branch=z2\r\n\
        Route: <sip:p1;lr>,<sip:p2;lr>\r\nSubject: one, two\r\n\r\n";
    let Ok(ParsedSipMessage::Request(request)) = parse_wire_message(raw) else {
        panic!("expected a request");
    };
    let vias: Vec<_> = header_values(&request.headers, "via").collect();
    assert_eq!(vias, ["SIP/2.0/UDP a;branch=z1", "SIP/2.0/UDP b;branch=z2"]);
    let routes: Vec<_> = header_values(&request.headers, "route").collect();
    assert_eq!(routes, ["<sip:p1;lr>", "<sip:p2;lr>"]);
    assert_eq!(header(&request.headers, "subject"), Some("one, two"));
}

#[test]
fn advertise_addresses_parse_and_reject_unreachable_ones() {
    let shown = |value: &str| value.parse::<SipAdvertise>().map(|a| a.host_port(5070));
    assert_eq!(shown("203.0.113.7").unwrap(), "203.0.113.7:5070");
    assert_eq!(shown("203.0.113.7:5080").unwrap(), "203.0.113.7:5080");
    assert_eq!(shown("sip.example.com").unwrap(), "sip.example.com:5070");
    assert_eq!(shown("sip.example.com:5080").unwrap(), "sip.example.com:5080");
    assert_eq!(shown("[2001:db8::1]:5080").unwrap(), "[2001:db8::1]:5080");
    assert_eq!(shown("2001:db8::1").unwrap(), "[2001:db8::1]:5070");
    for bad in ["", "0.0.0.0", "[::]:5060", "1.2.3.4:0", "a b", "host:port", "host:0"] {
        assert!(shown(bad).is_err(), "{bad:?} was accepted");
    }
}

#[test]
fn a_wildcard_socket_is_never_advertised_as_such() {
    test_runtime().block_on(async {
        let udp = Arc::new(UdpSocket::bind("0.0.0.0:0").await.unwrap());
        let bound = udp.local_addr().unwrap();
        let mut net = SipNet {
            cmd_tx: mpsc::unbounded_channel().0,
            inbound: inbound_queues().0,
            admission: Arc::new(Mutex::new(Admission::new(Default::default()))),
            udp_pool: Arc::new(Mutex::new(vec![(bound, udp)])),
            connections: Arc::default(),
            advertise: None,
            tcp_listen: bound,
            tls_listen: Some("0.0.0.0:5061".parse().unwrap()),
            tls_connector: tls::connector(None).unwrap(),
        };
        let hop = |addr: &str, transport| Hop {
            addr: addr.parse().unwrap(),
            transport,
            domain: String::new(),
            flow: None,
        };
        let udp = hop("127.0.0.1:5060", SipTransport::Udp);
        let tls = hop("127.0.0.1:5061", SipTransport::Tls);
        assert_eq!(net.sent_by(&udp).unwrap(), format!("127.0.0.1:{}", bound.port()));
        assert_eq!(net.sent_by(&tls).unwrap(), "127.0.0.1:5061");

        net.advertise = Some("203.0.113.7:5080".parse().unwrap());
        assert_eq!(net.sent_by(&udp).unwrap(), "203.0.113.7:5080");
        // The advertised port is that of plain SIP.
        assert_eq!(net.sent_by(&tls).unwrap(), "203.0.113.7:5061");
        // An IPv4 address is no use to an IPv6 peer.
        net.tcp_listen = "[::1]:5060".parse().unwrap();
        let v6 = hop("[::1]:5060", SipTransport::Tcp);
        assert_eq!(net.sent_by(&v6).unwrap(), "[::1]:5060");
    });
}

#[test]
fn requests_without_a_branch_do_not_share_a_transaction() {
    with_worker(
        r#"return request.createResponse(200, "OK", { "X-Call": request.callId });"#,
        |peer, server| async move {
            for call in ["one", "two"] {
                let request = peer
                    .request("OPTIONS", server, "")
                    .replace(&format!(";branch=z9hG4bK-{}", peer.addr), "")
                    .replace("Call-ID: call-", &format!("Call-ID: {call}-"));
                peer.send(&request, server).await;
                let (response, _) = peer.expect("200").await;
                assert!(line(&response, "X-Call").starts_with(call), "{response}");
            }
        },
    );
}

#[test]
fn no_runtime_gets_a_503() {
    test_runtime().block_on(async {
        let _guard = TEST_SIP_SERVER_LOCK.lock().await;
        let server = start(None, SipConfig::default()).await;
        for method in ["INVITE", "OPTIONS"] {
            let peer = Peer::bind().await;
            peer.send(&peer.request(method, server, ""), server).await;
            let (response, _) = peer.expect("SIP/2.0").await;
            assert!(response.starts_with("SIP/2.0 503"), "{response}");
            assert_eq!(line(&response, "Retry-After"), "5");
        }
    });
}

#[test]
fn every_response_to_a_request_has_the_same_to_tag() {
    with_worker(
        r#"
        if (request.method === "CANCEL") return request.createResponse(200);
        await request.reply(180);
        await request.reply(183);
        await new Promise(() => {});
        "#,
        |peer, server| async move {
            peer.send(&peer.request("INVITE", server, ""), server).await;
            let ringing = line(&peer.expect("180").await.0, "To").to_string();
            assert!(ringing.contains(";tag="), "{ringing}");
            assert_eq!(line(&peer.expect("183").await.0, "To"), ringing);
            peer.send(&peer.request("CANCEL", server, ""), server).await;
            // The CANCEL's own 200 leaves first.
            let (ok, _) = peer.expect("SIP/2.0").await;
            assert_eq!(line(&ok, "CSeq"), "1 CANCEL");
            assert_eq!(line(&ok, "To"), ringing);
            assert_eq!(line(&peer.expect("487").await.0, "To"), ringing);
        },
    );
}

#[test]
fn an_answer_after_the_caller_gave_up_is_hung_up() {
    with_worker(
        r#"
        const abort = new AbortController();
        const sending = send(invite(request), {
            signal: abort.signal,
            onProvisional: () => abort.abort(new Error("changed my mind")),
        });
        const error = await sending.then(() => null, (e) => e);
        return request.createResponse(200, "OK", { "X-Error": error?.message });
        "#,
        |peer, server| async move {
            let callee = Peer::bind().await;
            let extra = format!("X-Peer: {}\r\n", callee.addr);
            peer.send(&peer.request("OPTIONS", server, &extra), server).await;
            let (invite, celld) = callee.expect("INVITE").await;
            callee.send(&callee.response(&invite, "180 Ringing"), celld).await;
            // `send()` rejects with the abort reason, without waiting for the peer.
            let (response, _) = peer.expect("200").await;
            assert_eq!(line(&response, "X-Error"), "changed my mind");

            let (cancel, _) = callee.expect("CANCEL").await;
            assert_eq!(line(&cancel, "CSeq"), "7 CANCEL");
            assert_eq!(line(&cancel, "Via"), line(&invite, "Via"));
            // The phone was picked up at the same moment.
            callee.send(&callee.response(&invite, "200 OK"), celld).await;
            let (ack, _) = callee.expect("ACK").await;
            assert_eq!(line(&ack, "CSeq"), "7 ACK");
            assert_ne!(line(&ack, "Via"), line(&invite, "Via"));
            let (bye, _) = callee.expect("BYE").await;
            assert_eq!(line(&bye, "CSeq"), "8 BYE");
            assert!(line(&bye, "To").ends_with(";tag=callee"), "{bye}");
        },
    );
}

#[test]
fn an_invite_is_cancelled_when_its_event_ends() {
    with_worker(
        r#"
        let ringing;
        const rang = new Promise((resolve) => ringing = resolve);
        send(invite(request), { onProvisional: ringing }).catch(() => {});
        await rang;
        return request.createResponse(200);
        "#,
        |peer, server| async move {
            let callee = Peer::bind().await;
            let extra = format!("X-Peer: {}\r\n", callee.addr);
            peer.send(&peer.request("OPTIONS", server, &extra), server).await;
            let (invite, celld) = callee.expect("INVITE").await;
            callee.send(&callee.response(&invite, "180 Ringing"), celld).await;
            peer.expect("200").await;
            callee.expect("CANCEL").await;
        },
    );
}

#[test]
fn an_error_in_on_provisional_cancels_the_call() {
    with_worker(
        r#"
        const error = await send(invite(request), {
            onProvisional: () => { throw new Error("caller is gone"); },
        }).then(() => null, (e) => e);
        return request.createResponse(200, "OK", { "X-Error": error?.message });
        "#,
        |peer, server| async move {
            let callee = Peer::bind().await;
            let extra = format!("X-Peer: {}\r\n", callee.addr);
            peer.send(&peer.request("OPTIONS", server, &extra), server).await;
            let (invite, celld) = callee.expect("INVITE").await;
            callee.send(&callee.response(&invite, "183 Session Progress"), celld).await;
            assert_eq!(line(&peer.expect("200").await.0, "X-Error"), "caller is gone");
            callee.expect("CANCEL").await;
        },
    );
}

#[test]
fn ring_timeout_and_dns_failures_reject_send() {
    with_worker(
        r#"
        const failure = (promise) => promise.then(() => "none", (e) => `${e.name}: ${e.message}`);
        const timeout = await failure(send(invite(request), { ringTimeoutMs: 300 }));
        const started = Date.now();
        const dns = await failure(send(invite(request), { destination: "no-such-host.invalid" }));
        return request.createResponse(200, "OK", {
            "X-Timeout": timeout, "X-Dns": dns, "X-Dns-Ms": String(Date.now() - started),
            "X-Bad": await failure(send(invite(request), { ringTimeoutMs: -1 })),
        });
        "#,
        |peer, server| async move {
            let callee = Peer::bind().await;
            let extra = format!("X-Peer: {}\r\n", callee.addr);
            peer.send(&peer.request("OPTIONS", server, &extra), server).await;
            let (invite, celld) = callee.expect("INVITE").await;
            callee.send(&callee.response(&invite, "180 Ringing"), celld).await;
            callee.expect("CANCEL").await;
            let (response, _) = peer.expect("200").await;
            assert!(line(&response, "X-Timeout").starts_with("TimeoutError: "), "{response}");
            assert!(line(&response, "X-Dns").contains("no-such-host.invalid"), "{response}");
            assert!(line(&response, "X-Bad").starts_with("TypeError: "), "{response}");
        },
    );
}

#[test]
fn a_digest_retry_is_a_new_transaction_under_the_same_ring_limit() {
    with_worker(
        r#"
        const result = await send(
            invite(request, { Via: "SIP/2.0/UDP 127.0.0.1:9;branch=z9hG4bK-mine" }),
            {
                destination: request.headers.get("X-Peer"),
                auth: { username: "u", password: "p" },
                ringTimeoutMs: 1000,
            },
        ).then((r) => String(r.status), (e) => e.name);
        return request.createResponse(200, "OK", { "X-Result": result });
        "#,
        |peer, server| async move {
            let callee = Peer::bind().await;
            let extra = format!("X-Peer: {}\r\n", callee.addr);
            peer.send(&peer.request("OPTIONS", server, &extra), server).await;
            let (first, celld) = callee.expect("INVITE").await;
            crate::asyncrt::sleep(Duration::from_millis(400)).await;
            let challenge = callee.response(&first, "401 Unauthorized").replace(
                "Contact:",
                "WWW-Authenticate: Digest realm=\"r\", nonce=\"n\"\r\nContact:",
            );
            callee.send(&challenge, celld).await;
            callee.expect("ACK").await;
            let (second, _) = callee.expect("INVITE").await;
            let retried = crate::asyncrt::mono_ms();
            assert_ne!(line(&second, "Via"), line(&first, "Via"));
            assert_eq!(line(&second, "CSeq"), "8 INVITE");
            callee.send(&callee.response(&second, "180 Ringing"), celld).await;
            assert_eq!(line(&peer.expect("200").await.0, "X-Result"), "TimeoutError");
            let rang = crate::asyncrt::mono_ms() - retried;
            assert!(rang < 850, "rang for {rang}ms");
        },
    );
}

#[test]
fn dialogs_follow_their_route_set_and_load_without_one() {
    with_worker(
        r#"
        const peer = request.headers.get("X-Peer");
        const saved = {
            callId: "c", localParty: "<sip:w@x>;tag=1", remoteParty: "<sip:p@x>;tag=2",
            remoteTarget: "sip:phone@192.0.2.1:5060", localCSeq: 1,
        };
        const old = SipDialog.fromJSON({ ...saved, destination: peer });
        const loose = SipDialog.fromJSON({
            ...saved, destination: "192.0.2.1:9", transport: "tcp",
            routeSet: [`<sip:${peer};lr>`, "<sip:far.invalid;lr>"],
        });
        const strict = SipDialog.fromJSON({
            ...saved, routeSet: [`<sip:${peer}>`, "<sip:far.invalid;lr>"],
        });
        for (const dialog of [old, loose, strict]) {
            await SipDialog.fromJSON(JSON.parse(JSON.stringify(dialog))).bye();
        }
        const response = new SipResponse(200, {
            headers: [["Record-Route", "<sip:b;lr>"], ["Record-Route", "<sip:a;lr>"]],
        });
        const outbound = SipDialog.fromClientTransaction(invite(request), response);
        const inbound = SipDialog.fromServerTransaction(request, request.createResponse(200));
        return request.createResponse(200, "OK", {
            "X-Outbound": outbound.routeSet.join(), "X-Inbound": inbound.routeSet.join(),
            "X-Remote-CSeq": String(inbound.remoteCSeq),
        });
        "#,
        |peer, server| async move {
            let callee = Peer::bind().await;
            let extra = format!(
                "X-Peer: {}\r\nRecord-Route: <sip:a;lr>, <sip:b;lr>\r\n",
                callee.addr
            );
            peer.send(&peer.request("INVITE", server, &extra), server).await;
            let addr = callee.addr;
            for (start, routes) in [
                ("BYE sip:phone@192.0.2.1:5060 ".to_string(), vec![]),
                (
                    "BYE sip:phone@192.0.2.1:5060 ".to_string(),
                    vec![format!("<sip:{addr};lr>"), "<sip:far.invalid;lr>".to_string()],
                ),
                (
                    format!("BYE sip:{addr} "),
                    vec![
                        "<sip:far.invalid;lr>".to_string(),
                        "<sip:phone@192.0.2.1:5060>".to_string(),
                    ],
                ),
            ] {
                let (bye, celld) = callee.expect("BYE").await;
                assert!(bye.starts_with(&start), "{bye}");
                let sent: Vec<_> = bye
                    .split("\r\n")
                    .filter_map(|line| line.strip_prefix("Route: "))
                    .collect();
                assert_eq!(sent, routes);
                callee.send(&callee.response(&bye, "200 OK"), celld).await;
            }
            let (response, _) = peer.expect("200").await;
            assert_eq!(line(&response, "X-Outbound"), "<sip:a;lr>,<sip:b;lr>");
            assert_eq!(line(&response, "X-Inbound"), "<sip:a;lr>,<sip:b;lr>");
            assert_eq!(line(&response, "X-Remote-CSeq"), "1");
        },
    );
}

#[test]
fn unread_provisionals_are_bounded_and_the_answer_is_kept() {
    test_runtime().block_on(async {
        let guard = OutboundGuard::new();
        let response = |status, reason: usize| SipResponseWire {
            status,
            reason: reason.to_string(),
            headers: Vec::new(),
            body: Vec::new(),
            peer: None,
        };
        for n in 0..100 {
            outbound::deliver(guard.id(), Ok(response(180, n)));
        }
        outbound::deliver(guard.id(), Ok(response(200, 100)));
        outbound::deliver(guard.id(), Ok(response(180, 101)));
        let mut seen = Vec::new();
        while let Ok(event) = next_outbound_response(guard.id()).await {
            seen.push(event.reason);
        }
        assert_eq!(seen.len(), 33);
        assert_eq!((&*seen[0], &*seen[32]), ("68", "100"));
    });
}

#[test]
fn a_cancel_without_an_invite_gets_a_481_and_no_handler() {
    with_worker(
        r#"return request.createResponse(200);"#,
        |peer, server| async move {
            peer.send(&peer.request("CANCEL", server, ""), server).await;
            let (response, _) = peer.expect("SIP/2.0").await;
            assert!(response.starts_with("SIP/2.0 481"), "{response}");
        },
    );
}

#[test]
fn both_branches_of_a_forked_invite_can_be_answered() {
    with_worker(
        r#"if (request.method === "INVITE") return request.createResponse(200);"#,
        |peer, server| async move {
            let mut confirmed = Vec::new();
            for branch in ["one", "two"] {
                let invite = peer.request("INVITE", server, "").replace("z9hG4bK-", &format!("z9hG4bK-{branch}-"));
                peer.send(&invite, server).await;
                confirmed.push(line(&peer.expect("200").await.0, "To").to_string());
            }
            assert_ne!(confirmed[0], confirmed[1]);
            for (n, to) in confirmed.iter().enumerate() {
                let ack = peer
                    .request("ACK", server, "")
                    .replace("z9hG4bK-", &format!("z9hG4bK-ack-{n}-"))
                    .replace(&format!("To: <sip:worker@{server}>"), &format!("To: {to}"));
                peer.send(&ack, server).await;
            }
            // Without its ACK, a 200 is repeated after 500ms. One may have been on
            // its way before the ACKs, so only count what comes after a pause.
            crate::asyncrt::sleep(Duration::from_millis(100)).await;
            let mut buf = vec![0u8; 8192];
            while peer.socket.try_recv_from(&mut buf).is_ok() {}
            let repeat = crate::asyncrt::timeout(
                Duration::from_millis(1200),
                peer.socket.recv_from(&mut buf),
            );
            assert!(repeat.await.is_err(), "a confirmed 200 was repeated");
        },
    );
}

#[test]
fn a_worker_that_answers_a_cancelled_call_is_told_that_it_is_over() {
    with_worker(
        r#"
        if (request.method === "INVITE") {
            await new Promise((resolve) => setTimeout(resolve, 500));
            return request.createResponse(200);
        }
        if (request.method === "BYE" && request.synthetic) {
            await send(new SipRequest("INFO", `sip:peer@${request.headers.get("Via").match(/UDP ([^;]+)/)[1]}`, {
                headers: {
                    From: "<sip:w@x>;tag=1", To: "<sip:p@x>", "Call-ID": "report", CSeq: "1 INFO",
                    "X-Reason": request.headers.get("Reason"),
                },
            }));
        }
        "#,
        |peer, server| async move {
            peer.send(&peer.request("INVITE", server, ""), server).await;
            peer.expect("100").await;
            peer.send(&peer.request("CANCEL", server, ""), server).await;
            peer.expect("487").await;
            let (report, celld) = peer.expect("INFO").await;
            assert!(line(&report, "X-Reason").contains("after the caller gave up"), "{report}");
            peer.send(&peer.response(&report, "200 OK"), celld).await;
        },
    );
}

#[test]
fn a_request_gets_the_headers_that_the_application_left_out() {
    with_worker(
        r#"
        if (request.method === "INFO") {
            const peer = `sip:peer@${request.peer.remoteAddress}`;
            await send(new SipRequest("OPTIONS", peer));
            await send(new SipRequest("MESSAGE", peer, { headers: { CSeq: "7 MESSAGE", i: "mine" } }));
        }
        return request.createResponse(200);
        "#,
        |peer, server| async move {
            peer.send(&peer.request("INFO", server, ""), server).await;
            let (bare, celld) = peer.expect("OPTIONS").await;
            let uri = bare.split(' ').nth(1).unwrap();
            assert_eq!(line(&bare, "To"), format!("<{uri}>"));
            assert!(line(&bare, "From").starts_with("<sip:anonymous@anonymous.invalid>;tag="), "{bare}");
            assert!(!line(&bare, "Call-ID").is_empty());
            assert_eq!(line(&bare, "CSeq"), "1 OPTIONS");
            assert_eq!(line(&bare, "Max-Forwards"), "70");
            peer.send(&peer.response(&bare, "200 OK"), celld).await;
            let (own, _) = peer.expect("MESSAGE").await;
            assert_eq!(line(&own, "CSeq"), "7 MESSAGE");
            // The short name counts too, so there is no second Call-ID.
            assert!(!own.contains("Call-ID"), "{own}");
            let own = own.replace("\ni: ", "\nCall-ID: ");
            peer.send(&peer.response(&own, "200 OK"), celld).await;
        },
    );
}

#[test]
fn metrics_tell_how_calls_end_without_naming_anyone() {
    with_worker(
        r#"
        if (request.method === "INFO") {
            const peer = `sip:12125550123@${request.peer.remoteAddress}`;
            const call = new SipRequest("INVITE", peer, { headers: { Contact: "<sip:w@test>" } });
            const answer = await send(call);
            await send(new SipRequest("ACK", peer, { headers: {
                "Call-ID": answer.headers.get("Call-ID"), CSeq: "1 ACK",
                From: answer.headers.get("From"), To: answer.headers.get("To"),
            } }));
            await send(new SipRequest("INVITE", "sip:x", { headers: { Contact: "<sip:w@test>" } }),
                { destination: "127.0.0.1:1", transport: "tcp" }).catch(() => {});
            return request.createResponse(202);
        }
        if (request.method !== "INVITE") return;
        if (request.toTag === "inside") return request.createResponse(200);
        await request.reply(180);
        return request.createResponse(486);
        "#,
        |peer, server| async move {
            peer.send(&peer.request("INVITE", server, ""), server).await;
            peer.expect("180").await;
            let (busy, _) = peer.expect("486").await;
            let ack = peer.request("ACK", server, "").replace("To: ", &format!("To: {}\r\nX: ", line(&busy, "To")));
            peer.send(&ack, server).await;
            // A re-INVITE is not another call.
            let again = peer.request("INVITE", server, "").replace("\r\nCall-ID", ";tag=inside\r\nCall-ID");
            peer.send(&again.replace("branch=z9hG4bK", "branch=z9hG4bK2"), server).await;
            peer.expect("200").await;

            peer.send(&peer.request("INFO", server, "").replace("branch=z9hG4bK", "branch=z9hG4bK3"), server).await;
            let (invite, celld) = peer.expect("INVITE").await;
            peer.send(&peer.response(&invite, "200 OK"), celld).await;
            peer.expect("SIP/2.0 202").await;

            let metrics = crate::metrics::render();
            for expected in [
                "celld_sip_calls_total{direction=\"inbound\",result=\"busy\"} 1",
                "celld_sip_calls_total{direction=\"outbound\",result=\"answered\"} 1",
                "celld_sip_calls_total{direction=\"outbound\",result=\"failed\"} 1",
                "celld_sip_call_setup_seconds_count{direction=\"inbound\"} 1",
                "celld_sip_call_setup_seconds_count{direction=\"outbound\"} 1",
                "celld_sip_messages_dropped_total{reason=\"malformed\"} 0",
                "celld_sip_active_calls 2",
            ] {
                assert!(metrics.contains(&format!("{expected}\n")), "no {expected} in\n{metrics}");
            }
            assert!(!metrics.contains("result=\"answered\"} 2"), "{metrics}");
            assert!(!metrics.contains("2125550123") && !metrics.contains("call-"), "{metrics}");
        },
    );
}

#[test]
fn a_malformed_request_never_reaches_the_worker() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    with_worker("return request.createResponse(200);", |peer, server| async move {
        let mut phone = tokio::net::TcpStream::connect(server).await.unwrap();
        let good = peer.request("OPTIONS", server, "").replace("SIP/2.0/UDP", "SIP/2.0/TCP");
        let twice = good.replace("CSeq:", "Call-ID: other\r\nCSeq:");
        phone.write_all(twice.as_bytes()).await.unwrap();
        phone.write_all(good.as_bytes()).await.unwrap();
        let mut answers = String::new();
        let both = async {
            while !answers.contains("SIP/2.0 200") {
                let mut buf = [0u8; 4096];
                let n = phone.read(&mut buf).await.unwrap();
                answers.push_str(std::str::from_utf8(&buf[..n]).unwrap());
            }
        };
        crate::asyncrt::timeout(Duration::from_secs(5), both).await.expect("no 200");
        assert!(answers.starts_with("SIP/2.0 400 Bad Request"), "{answers}");
        assert_eq!(stats().unwrap().admission.transactions, 1);
        // A stranger's address may be invented, so there is no answer over UDP.
        peer.send(&peer.request("OPTIONS", server, "X: \r\nTo: <sip:b@b>\r\n"), server).await;
        peer.send(&peer.request("OPTIONS", server, ""), server).await;
        assert!(peer.expect("SIP/2.0").await.0.starts_with("SIP/2.0 200"));
    });
}

#[test]
fn an_unconfirmed_reinvite_is_hung_up_with_the_tag_it_came_with() {
    let raw = b"INVITE sip:a@b SIP/2.0\r\nVia: SIP/2.0/UDP a;branch=z1\r\nFrom: <sip:p@h>;tag=peer\r\n\
        To: <sip:w@h>;tag=ours\r\nCall-ID: c\r\nCSeq: 2 INVITE\r\nContact: <sip:p@phone>\r\n\r\n";
    let Ok(ParsedSipMessage::Request(reinvite)) = parse_wire_message(raw) else {
        panic!("expected a request");
    };
    let (bye, _) = build_ack_timeout_bye(&reinvite).expect("a BYE");
    assert_eq!(bye.uri, "sip:p@phone");
    assert_eq!(header(&bye.headers, "from"), Some("<sip:w@h>;tag=ours"));
    assert_eq!(header(&bye.headers, "to"), Some("<sip:p@h>;tag=peer"));
}
