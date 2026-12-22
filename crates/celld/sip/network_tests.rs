// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! What the open internet does to a node: servers that fail, forged names, and
//! more traffic than it can take.

use super::call_tests::{line, start, worker, Peer};
use super::tests::{test_runtime, TEST_SIP_SERVER_LOCK};
use super::*;
use celld_logic::sip_admission::AdmissionConfig;
use hickory_resolver::proto::op::{Message, ResponseCode};
use hickory_resolver::proto::rr::rdata::{NAPTR, SRV};
use hickory_resolver::proto::rr::{Name, RData, Record};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// Sends `X-Method`, or else OPTIONS, to the URI in `X-To`, and answers with what
/// came of it.
const RELAY: &str = r#"
    const peer = request.headers.get("X-Peer");
    const outbound = new SipRequest(request.headers.get("X-Method") ?? "OPTIONS",
        request.headers.get("X-To"), { headers: {
            From: "<sip:worker@celld.test>;tag=worker", To: "<sip:peer@test>",
            "Call-ID": `out-${request.callId}`,
            CSeq: `7 ${request.headers.get("X-Method") ?? "OPTIONS"}`,
        }, body: "x".repeat(Number(request.headers.get("X-Size") ?? 0)) });
    try {
        const response = await send(outbound, {
            transport: request.headers.get("X-Transport") ?? undefined,
        });
        return request.createResponse(200, "OK", { "X-Result": String(response.status) });
    } catch (error) {
        return request.createResponse(200, "OK", { "X-Result": error.message });
    }
"#;

fn with_config<F>(sip: &str, config: SipConfig, body: impl FnOnce(Peer, SocketAddr) -> F)
where
    F: std::future::Future<Output = ()>,
{
    test_runtime().block_on(async {
        let _guard = TEST_SIP_SERVER_LOCK.lock().await;
        let server = start(Some(worker(sip)), config).await;
        body(Peer::bind().await, server).await;
    });
}

/// Ask the [`RELAY`] to send a request, and return what it got.
async fn relay(peer: &Peer, server: SocketAddr, to: &str, extra: &str) -> String {
    let request = peer.request("OPTIONS", server, &format!("X-To: {to}\r\n{extra}"));
    peer.send(&request, server).await;
    let (response, _) = peer.expect("SIP/2.0 200").await;
    line(&response, "X-Result").to_string()
}

/// A port that refuses connections.
async fn closed_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    listener.local_addr().unwrap().port()
}

/// A DNS server with these records, given as a name and its data.
async fn dns(records: Vec<(&str, RData)>) -> SocketAddr {
    let records: Vec<_> = records
        .into_iter()
        .map(|(name, data)| Record::from_rdata(Name::from_ascii(name).unwrap(), 60, data))
        .collect();
    let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let addr = socket.local_addr().unwrap();
    crate::asyncrt::spawn(async move {
        let mut buf = [0u8; 1500];
        loop {
            let (len, from) = socket.recv_from(&mut buf).await.unwrap();
            let query = Message::from_vec(&buf[..len]).unwrap();
            let mut answer = Message::response(query.metadata.id, query.metadata.op_code);
            answer.metadata.recursion_available = true;
            for question in &query.queries {
                let found = records.iter().filter(|record| {
                    record.name == *question.name() && record.record_type() == question.query_type()
                });
                answer.add_answers(found.cloned().collect::<Vec<_>>());
            }
            if answer.answers.is_empty() {
                answer.metadata.response_code = ResponseCode::NXDomain;
            }
            answer.add_queries(query.queries.clone());
            socket.send_to(&answer.to_vec().unwrap(), from).await.unwrap();
        }
    })
    .detach();
    addr
}

fn srv(priority: u16, port: u16) -> RData {
    // The resolver takes an address for a host name, so no A record is needed.
    RData::SRV(SRV::new(priority, 0, port, Name::from_ascii("127.0.0.1.").unwrap()))
}

fn config_with_dns(server: SocketAddr) -> SipConfig {
    SipConfig {
        dns_server: Some(server),
        ..SipConfig::default()
    }
}

/// Read one message without a body.
async fn read_message(stream: &mut (impl AsyncRead + Unpin)) -> String {
    let mut message = Vec::new();
    let read = async {
        while !message.ends_with(b"\r\n\r\n") {
            message.push(stream.read_u8().await.unwrap());
        }
    };
    crate::asyncrt::timeout(Duration::from_secs(5), read).await.expect("no message arrived");
    String::from_utf8(message).unwrap()
}

#[test]
fn a_request_moves_on_to_the_next_server_with_a_new_branch() {
    test_runtime().block_on(async {
        let _guard = TEST_SIP_SERVER_LOCK.lock().await;
        let busy = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let good = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = |listener: &TcpListener| listener.local_addr().unwrap().port();
        let dns = dns(vec![
            ("_sip._tcp.carrier.test.", srv(3, port(&good))),
            ("_sip._tcp.carrier.test.", srv(1, closed_port().await)),
            ("_sip._tcp.carrier.test.", srv(2, port(&busy))),
        ])
        .await;
        let server = start(Some(worker(RELAY)), config_with_dns(dns)).await;
        let peer = Peer::bind().await;

        let serve = async {
            let (mut busy, _) = busy.accept().await.unwrap();
            let first = read_message(&mut busy).await;
            let refusal = peer.response(&first, "503 Busy");
            busy.write_all(refusal.as_bytes()).await.unwrap();
            let (mut good, _) = good.accept().await.unwrap();
            let second = read_message(&mut good).await;
            good.write_all(peer.response(&second, "200 OK").as_bytes()).await.unwrap();
            (first, second)
        };
        let to = "sip:x@carrier.test;transport=tcp";
        let (result, (first, second)) = tokio::join!(relay(&peer, server, to, ""), serve);
        assert_eq!(result, "200");
        assert_ne!(line(&first, "Via"), line(&second, "Via"));
        assert_eq!(line(&first, "Call-ID"), line(&second, "Call-ID"));
    });
}

#[test]
fn a_ringing_call_never_moves_to_another_server() {
    test_runtime().block_on(async {
        let _guard = TEST_SIP_SERVER_LOCK.lock().await;
        let (first, second) = (Peer::bind().await, Peer::bind().await);
        let dns = dns(vec![
            // NAPTR picks UDP, although TCP has records too.
            (
                "carrier.test.",
                RData::NAPTR(NAPTR::new(
                    1,
                    1,
                    (*b"s").into(),
                    (*b"SIP+D2U").into(),
                    (*b"").into(),
                    Name::from_ascii("_sip._udp.carrier.test.").unwrap(),
                )),
            ),
            ("_sip._udp.carrier.test.", srv(1, first.addr.port())),
            ("_sip._udp.carrier.test.", srv(2, second.addr.port())),
            ("_sip._tcp.carrier.test.", srv(0, closed_port().await)),
        ])
        .await;
        let server = start(Some(worker(RELAY)), config_with_dns(dns)).await;
        let caller = Peer::bind().await;
        let serve = async {
            let (invite, from) = first.expect("INVITE").await;
            first.send(&first.response(&invite, "180 Ringing"), from).await;
            first.send(&first.response(&invite, "503 Busy"), from).await;
            first.expect("ACK").await;
        };
        let relayed = relay(&caller, server, "sip:x@carrier.test", "X-Method: INVITE\r\n");
        let (result, ()) = tokio::join!(relayed, serve);
        assert_eq!(result, "503");
        let mut buf = [0u8; 16];
        assert!(second.socket.try_recv_from(&mut buf).is_err(), "the call was placed twice");
    });
}

#[test]
fn an_unreachable_server_is_reported_at_once() {
    test_runtime().block_on(async {
        let _guard = TEST_SIP_SERVER_LOCK.lock().await;
        let dns = dns(vec![(
            "_sip._udp.closed.test.",
            RData::SRV(SRV::new(0, 0, 0, Name::root())),
        )])
        .await;
        let server = start(Some(worker(RELAY)), config_with_dns(dns)).await;
        let began_ms = crate::asyncrt::mono_ms();
        let port = closed_port().await;
        for (to, extra, expected) in [
            ("sip:x@closed.test".to_string(), "", "closed.test has no SIP service".to_string()),
            (
                format!("sip:x@127.0.0.1:{port};transport=tcp"),
                "",
                format!("connect to 127.0.0.1:{port}"),
            ),
            ("sip:x@127.0.0.1;transport=sctp".to_string(), "", "sctp".to_string()),
            ("sip:x@127.0.0.1".to_string(), "X-Transport: carrier-pigeon\r\n", "pigeon".to_string()),
            ("sips:x@127.0.0.1".to_string(), "X-Transport: udp\r\n", "sips".to_string()),
        ] {
            let result = relay(&Peer::bind().await, server, &to, extra).await;
            assert!(result.contains(&expected), "{to}: {result}");
        }
        assert!(crate::asyncrt::mono_ms() - began_ms < 5_000, "failures took too long");
    });
}

#[test]
fn a_large_request_falls_back_to_udp_when_tcp_is_refused() {
    with_config(RELAY, SipConfig::default(), |caller, server| async move {
        let target = Peer::bind().await;
        let to = format!("sip:x@{}", target.addr);
        let serve = async {
            let (request, from) = target.expect("OPTIONS").await;
            assert!(line(&request, "Via").starts_with("SIP/2.0/UDP"), "{request}");
            target.send(&target.response(&request, "200 OK"), from).await;
        };
        let (result, ()) = tokio::join!(relay(&caller, server, &to, "X-Size: 1500\r\n"), serve);
        assert_eq!(result, "200");
    });
}

fn tls_client(ca: &std::path::Path) -> tokio_rustls::TlsConnector {
    tls::connector(Some(ca)).unwrap()
}

async fn tls_connect(ca: &std::path::Path, addr: SocketAddr) -> impl AsyncRead + AsyncWrite + Unpin {
    let stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    let name = "localhost".to_string().try_into().unwrap();
    tls_client(ca).connect(name, stream).await.unwrap()
}

#[test]
fn a_phone_on_tls_is_answered_and_called_over_the_same_connection() {
    test_runtime().block_on(async {
        let _guard = TEST_SIP_SERVER_LOCK.lock().await;
        let dir = tempfile::tempdir().unwrap();
        let certificate = test_certs::write(dir.path(), "server", "localhost");
        let ca = certificate.cert.clone();
        let udp = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let tls = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = tls.local_addr().unwrap();
        let listeners = SipListeners {
            udps: vec![udp],
            tcp: TcpListener::bind("127.0.0.1:0").await.unwrap(),
            tls: Some(tls),
        };
        let config = SipConfig {
            certificate: Some(certificate),
            ..SipConfig::default()
        };
        // Calls the phone back at the address that it connected from.
        let runtime = worker(
            r#"
            if (request.method === "MESSAGE") return request.createResponse(200);
            const { transport, remoteAddress, localAddress } = request.peer;
            ctx.waitUntil(send(new SipRequest("OPTIONS", `sips:phone@${remoteAddress}`, { headers: {
                From: "<sip:w@test>;tag=w", To: "<sip:p@test>", "Call-ID": "back", CSeq: "1 OPTIONS",
            } })));
            return request.createResponse(200, "OK", { "X-Peer": `${transport} ${localAddress}` });
            "#,
        );
        start_sip_server_multi(listeners, config, Arc::new(move || Some(runtime.clone())))
            .await
            .unwrap();

        let mut phone = tls_connect(&ca, addr).await;
        let request = "OPTIONS sip:w@test SIP/2.0\r\nVia: SIP/2.0/TLS 10.0.0.1;branch=z9hG4bK1;rport\r\n\
            From: <sip:p@test>;tag=p\r\nTo: <sip:w@test>\r\nCall-ID: tls\r\nCSeq: 1 OPTIONS\r\n\
            Content-Length: 0\r\n\r\n";
        phone.write_all(request.as_bytes()).await.unwrap();
        let messages = [read_message(&mut phone).await, read_message(&mut phone).await];
        let response = messages.iter().find(|m| m.starts_with("SIP/2.0 200")).unwrap();
        assert_eq!(line(response, "X-Peer"), format!("tls {addr}"));
        let call = messages.iter().find(|m| m.starts_with("OPTIONS sips:phone")).unwrap();
        assert!(line(call, "Via").starts_with(&format!("SIP/2.0/TLS {addr};")), "{call}");
    });
}

#[test]
fn sips_checks_the_name_and_never_falls_back_to_plaintext() {
    test_runtime().block_on(async {
        let _guard = TEST_SIP_SERVER_LOCK.lock().await;
        let dir = tempfile::tempdir().unwrap();
        for (host, trusted, expected) in
            [("localhost", true, "200"), ("other.test", true, "TLS"), ("localhost", false, "TLS")]
        {
            let certificate = test_certs::write(dir.path(), "peer", host);
            let ca = certificate.cert.clone();
            let config = SipConfig {
                extra_ca: trusted.then_some(ca),
                ..SipConfig::default()
            };
            let server = start(Some(worker(RELAY)), config).await;
            let target = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = target.local_addr().unwrap().port();
            let acceptor = tls::acceptor(certificate).unwrap();
            let caller = Peer::bind().await;
            let serve = async {
                let (stream, _) = target.accept().await.unwrap();
                let mut first = [0u8; 1];
                stream.peek(&mut first).await.unwrap();
                assert_eq!(first[0], 22, "expected a TLS handshake");
                if let Ok(mut stream) = acceptor.accept(stream).await {
                    // A client that rejects the certificate may only say so now.
                    if stream.read_u8().await.is_ok() {
                        let request = format!("O{}", read_message(&mut stream).await);
                        let ok = caller.response(&request, "200 OK");
                        stream.write_all(ok.as_bytes()).await.unwrap();
                    }
                }
            };
            let to = format!("sips:x@localhost:{port}");
            let (result, ()) = tokio::join!(relay(&caller, server, &to, ""), serve);
            assert!(result.contains(expected), "{host} trusted={trusted}: {result}");
        }
    });
}

/// The runtime hangs up when the answer crosses a CANCEL. The Contact in it names no
/// transport, which would mean UDP.
#[test]
fn a_call_that_began_over_tls_is_hung_up_over_tls() {
    let handler = r#"
        const gone = new AbortController();
        const outbound = new SipRequest("INVITE", request.headers.get("X-To"));
        await send(outbound, { signal: gone.signal, onProvisional: () => gone.abort() })
            .catch(() => {});
        return request.createResponse(200, "OK", { "X-Result": "cancelled" });
    "#;
    test_runtime().block_on(async {
        let _guard = TEST_SIP_SERVER_LOCK.lock().await;
        let dir = tempfile::tempdir().unwrap();
        let certificate = test_certs::write(dir.path(), "peer", "localhost");
        let config = SipConfig {
            extra_ca: Some(certificate.cert.clone()),
            ..SipConfig::default()
        };
        let server = start(Some(worker(handler)), config).await;
        let target = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = target.local_addr().unwrap().port();
        let acceptor = tls::acceptor(certificate).unwrap();
        let caller = Peer::bind().await;
        let serve = async {
            let (stream, _) = target.accept().await.unwrap();
            let mut stream = acceptor.accept(stream).await.unwrap();
            let invite = read_message(&mut stream).await;
            let answer = |status: &str| {
                let contact = format!("sip:peer@{}>", caller.addr);
                let here = format!("sip:peer@localhost:{port}>");
                caller.response(&invite, status).replace(&contact, &here)
            };
            stream.write_all(answer("180 Ringing").as_bytes()).await.unwrap();
            assert!(read_message(&mut stream).await.starts_with("CANCEL "));
            stream.write_all(answer("200 OK").as_bytes()).await.unwrap();
            // Each looks the name up for itself, so either can be first.
            let mut both = [read_message(&mut stream).await, read_message(&mut stream).await];
            both.sort();
            assert!(both[0].starts_with("ACK ") && both[1].starts_with("BYE "), "{both:?}");
        };
        let to = format!("sip:x@localhost:{port};transport=tls");
        let (result, ()) = tokio::join!(relay(&caller, server, &to, ""), serve);
        assert_eq!(result, "cancelled");
    });
}

fn dropped(reason: DropReason) -> u64 {
    let dropped = stats().unwrap().admission.dropped;
    dropped.iter().find(|(other, _)| *other == reason).unwrap().1
}

#[test]
fn strangers_cannot_use_up_the_transactions_of_others() {
    test_runtime().block_on(async {
        let _guard = TEST_SIP_SERVER_LOCK.lock().await;
        let udps = vec![
            Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap()),
            Arc::new(UdpSocket::bind("[::1]:0").await.unwrap()),
        ];
        let [v4, v6] = [0, 1].map(|i: usize| udps[i].local_addr().unwrap());
        let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tcp_addr = tcp.local_addr().unwrap();
        let listeners = SipListeners {
            udps,
            tcp,
            tls: None,
        };
        let config = SipConfig {
            admission: AdmissionConfig {
                trusted: vec!["::1".parse().unwrap()],
                max_transactions: 8,
                ..AdmissionConfig::default()
            },
            ..SipConfig::default()
        };
        let runtime = worker(
            r#"return request.createResponse(200, "OK", { "X-Trusted": String(request.peer.trusted) });"#,
        );
        start_sip_server_multi(listeners, config, Arc::new(move || Some(runtime.clone())))
            .await
            .unwrap();

        // A call that is up before the flood starts.
        let caller = Peer::bind().await;
        caller.send(&caller.request("INVITE", v4, ""), v4).await;
        let (answer, _) = caller.expect("200").await;
        assert_eq!(line(&answer, "X-Trusted"), "false");
        assert_eq!(stats().unwrap().active_calls, 1);

        let stranger = Peer::bind().await;
        for call in 0..20 {
            let request = stranger
                .request("OPTIONS", v4, "")
                .replace("branch=z9hG4bK", &format!("branch=z9hG4bK{call}"));
            stranger.send(&request, v4).await;
        }
        for _ in 0..5 {
            stranger.expect("200").await;
        }
        let waited = async {
            while dropped(DropReason::TransactionsFull) < 15 {
                crate::asyncrt::sleep(Duration::from_millis(10)).await;
            }
        };
        crate::asyncrt::timeout(Duration::from_secs(5), waited).await.expect("nothing was dropped");
        // Nobody is told, because the source of a datagram can be invented.
        let mut buf = [0u8; 2048];
        assert!(stranger.socket.try_recv_from(&mut buf).is_err());

        // Over TCP the source is real, so it gets an answer.
        let mut stream = tokio::net::TcpStream::connect(tcp_addr).await.unwrap();
        let request = stranger.request("OPTIONS", tcp_addr, "").replace("/UDP", "/TCP");
        stream.write_all(request.as_bytes()).await.unwrap();
        assert!(read_message(&mut stream).await.starts_with("SIP/2.0 503"));

        // The call can still end, and a trusted network still gets through.
        let tag = line(&answer, "To").split("tag=").nth(1).unwrap();
        let bye = caller
            .request("BYE", v4, "")
            .replace("CSeq: 1", "CSeq: 2")
            .replace("branch=z9hG4bK", "branch=z9hG4bKbye")
            .replace(&format!("To: <sip:worker@{v4}>"), &format!("To: <sip:worker@{v4}>;tag={tag}"));
        caller.send(&bye, v4).await;
        let answered_bye = async {
            while line(&caller.expect("200").await.0, "CSeq") != "2 BYE" {}
        };
        crate::asyncrt::timeout(Duration::from_secs(5), answered_bye).await.expect("BYE dropped");
        assert_eq!(stats().unwrap().active_calls, 0);
        let trunk = UdpSocket::bind("[::1]:0").await.unwrap();
        let trunk = Peer {
            addr: trunk.local_addr().unwrap(),
            socket: trunk,
        };
        trunk.send(&trunk.request("OPTIONS", v6, ""), v6).await;
        assert_eq!(line(&trunk.expect("200").await.0, "X-Trusted"), "true");
    });
}

#[test]
fn one_source_is_held_to_its_rate_and_its_connections() {
    let config = SipConfig {
        admission: AdmissionConfig {
            source_rate: 1,
            source_burst: 3,
            max_connections_per_source: 1,
            ..AdmissionConfig::default()
        },
        ..SipConfig::default()
    };
    with_config("return request.createResponse(200);", config, |peer, server| async move {
        let mut open = tokio::net::TcpStream::connect(server).await.unwrap();
        let request = peer.request("OPTIONS", server, "").replace("/UDP", "/TCP");
        open.write_all(request.as_bytes()).await.unwrap();
        assert!(read_message(&mut open).await.starts_with("SIP/2.0 200"));
        let mut second = tokio::net::TcpStream::connect(server).await.unwrap();
        let mut buf = [0u8; 1];
        let closed = crate::asyncrt::timeout(Duration::from_secs(5), second.read(&mut buf)).await;
        assert!(matches!(closed, Ok(Ok(0) | Err(_))), "a second connection was accepted");
        assert_eq!(dropped(DropReason::ConnectionsFull), 1);

        for call in 0..5 {
            let request = peer
                .request("OPTIONS", server, "")
                .replace("branch=z9hG4bK", &format!("branch=z9hG4bK{call}"));
            peer.send(&request, server).await;
        }
        peer.expect("200").await;
        peer.expect("200").await;
        assert_eq!(dropped(DropReason::RateLimited), 3);
        // A connection is slowed down, not cut off.
        open.write_all(request.replace("branch=", "branch=z9hG4bKx").as_bytes()).await.unwrap();
        assert!(read_message(&mut open).await.starts_with("SIP/2.0 200"));
    });
}

#[test]
fn a_login_earns_a_caller_the_reserved_capacity() {
    let config = SipConfig {
        admission: AdmissionConfig {
            max_dispatches: 4,
            ..AdmissionConfig::default()
        },
        ..SipConfig::default()
    };
    // Every handler hangs, so the three places for strangers fill up.
    with_config("await new Promise(() => {});", config, |peer, server| async move {
        let dispatches = |expected: usize| async move {
            let reached = async {
                while stats().unwrap().admission.dispatches != expected {
                    crate::asyncrt::sleep(Duration::from_millis(5)).await;
                }
            };
            crate::asyncrt::timeout(Duration::from_secs(5), reached)
                .await
                .unwrap_or_else(|_| panic!("{:?}", stats()));
        };
        let send = |call: u32| {
            let request = peer
                .request("INVITE", server, "")
                .replace("branch=z9hG4bK", &format!("branch=z9hG4bK{call}"));
            let peer = &peer;
            async move { peer.send(&request, server).await }
        };
        for call in 1..=3 {
            send(call).await;
            dispatches(call as usize).await;
        }
        send(4).await;
        while dropped(DropReason::DispatchesFull) == 0 {
            crate::asyncrt::sleep(Duration::from_millis(5)).await;
        }

        // Someone else's address in the report changes nothing.
        let handle = SERVICE.read().unwrap().as_ref().unwrap().identity.handle(1);
        report_auth_result(1, &handle, "192.0.2.1:5060", true);
        send(5).await;
        while dropped(DropReason::DispatchesFull) == 1 {
            crate::asyncrt::sleep(Duration::from_millis(5)).await;
        }
        // Nor does a report about a request on another node.
        report_auth_result(1, "elsewhere.1.b", &peer.addr.to_string(), true);
        send(5).await;
        while dropped(DropReason::DispatchesFull) == 2 {
            crate::asyncrt::sleep(Duration::from_millis(5)).await;
        }
        report_auth_result(1, &handle, &peer.addr.to_string(), true);
        send(6).await;
        dispatches(4).await;
    });
}
