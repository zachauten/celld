// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Requests and calls that involve more than one node, and nodes that stop. The
//! other node is played by the test, since a process has only one SIP service.
//! `examples/sip-load-test/conformance.ts` runs two real ones.

use super::call_tests::{line, start, worker, Peer};
use super::flow::{Identity, RequestHandle};
use super::peers::{decode, encode, framed, read, write, FromPeer, PeerResponse, Stream, ToPeer};
use super::tests::{test_runtime, TEST_SIP_SERVER_LOCK};
use super::*;
use futures_util::future::BoxFuture;
use futures_util::FutureExt;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::mpsc;

const LIMIT: Duration = Duration::from_secs(5);

/// The rest of the fleet: node "b", which the test plays, and nobody else.
struct Others {
    answers: mpsc::UnboundedSender<Vec<u8>>,
    streams: mpsc::UnboundedSender<Stream>,
}

impl SipPeers for Others {
    fn respond(&self, node: String, message: Vec<u8>) -> BoxFuture<'static, Result<()>> {
        let answers = self.answers.clone();
        async move {
            anyhow::ensure!(node == "b", "no node {node}");
            answers.send(message)?;
            Ok(())
        }
        .boxed()
    }

    fn connect(&self, node: String) -> BoxFuture<'static, Result<Box<dyn PeerIo>>> {
        let streams = self.streams.clone();
        async move {
            anyhow::ensure!(node == "b", "no node {node}");
            let (ours, theirs) = tokio::io::duplex(64 * 1024);
            streams.send(framed(Box::new(theirs))).ok().context("the test is over")?;
            Ok(Box::new(ours) as Box<dyn PeerIo>)
        }
        .boxed()
    }
}

/// What the test sees as node "b".
struct NodeB {
    answers: mpsc::UnboundedReceiver<Vec<u8>>,
    streams: mpsc::UnboundedReceiver<Stream>,
}

impl NodeB {
    async fn stream(&mut self) -> Stream {
        let stream = crate::asyncrt::timeout(LIMIT, self.streams.recv()).await;
        stream.expect("no stream was opened").unwrap()
    }
}

async fn next<T: serde::de::DeserializeOwned>(stream: &mut Stream) -> (T, Vec<u8>) {
    let deadline_ms = crate::asyncrt::mono_ms() + LIMIT.as_millis() as u64;
    read(stream, deadline_ms).await.unwrap()
}

/// The next message that says more than "I am here".
async fn next_to_peer(stream: &mut Stream) -> (ToPeer, Vec<u8>) {
    loop {
        match next(stream).await {
            (ToPeer::Alive, _) => {}
            message => return message,
        }
    }
}

async fn next_from_peer(stream: &mut Stream) -> (FromPeer, Vec<u8>) {
    loop {
        match next(stream).await {
            (FromPeer::Alive, _) => {}
            message => return message,
        }
    }
}

fn fleet(node: &str) -> (SipFleet, NodeB) {
    let (answers, answers_rx) = mpsc::unbounded_channel();
    let (streams, streams_rx) = mpsc::unbounded_channel();
    let fleet = SipFleet {
        node: node.to_string(),
        key: [7; 32],
        peers: Arc::new(Others { answers, streams }),
    };
    (fleet, NodeB { answers: answers_rx, streams: streams_rx })
}

/// Run `body` against node "a" of a fleet.
fn on_node_a<F>(sip: &str, body: impl FnOnce(Peer, SocketAddr, NodeB) -> F)
where
    F: std::future::Future<Output = ()>,
{
    test_runtime().block_on(async {
        let _guard = TEST_SIP_SERVER_LOCK.lock().await;
        let (fleet, node_b) = fleet("a");
        let config = SipConfig { fleet: Some(fleet), ..SipConfig::default() };
        let server = start(Some(worker(sip)), config).await;
        body(Peer::bind().await, server, node_b).await;
    });
}

/// The flow of a phone that is registered on `node`.
fn flow_on(node: &str, phone: SocketAddr) -> String {
    let local = "127.0.0.1:5060".parse().unwrap();
    let identity = Identity::new(Some(&fleet(node).0));
    identity.flow_token(SipTransport::Udp, phone, Flow::Datagram { local })
}

fn phone_response(status: u16, body: &[u8]) -> SipResponseWire {
    SipResponseWire {
        status,
        reason: "From The Phone".to_string(),
        headers: vec![("To".to_string(), "<sip:phone@test>;tag=phone".to_string())],
        body: body.to_vec(),
        peer: None,
    }
}

async fn send_from_peer(stream: &mut Stream, response: SipResponseWire) {
    let body = response.body.clone();
    let response = SipResponseWire { body: Vec::new(), ..response };
    write(stream, &FromPeer::Response(response), &body).await.unwrap();
}

/// Say as node "b" that the request arrived, and wait until it may go out.
async fn accept(stream: &mut Stream) {
    write(stream, &FromPeer::Alive, &[]).await.unwrap();
    assert!(matches!(next(stream).await, (ToPeer::Alive, _)));
}

/// Calls the flow in `X-Flow`, and answers with what came of it.
const CALL_FLOW: &str = r#"
    const seen = [];
    const outbound = new SipRequest(request.headers.get("X-Method") ?? "INVITE",
        request.headers.get("X-To") ?? "sip:phone@10.0.0.9", { headers: {
            From: "<sip:worker@celld.test>;tag=worker", To: "<sip:phone@test>",
            "Call-ID": `out-${request.callId}`,
            CSeq: `7 ${request.headers.get("X-Method") ?? "INVITE"}`,
        }, body: "offer" });
    const give_up = Number(request.headers.get("X-Give-Up-Ms") ?? 0);
    try {
        const response = await send(outbound, {
            flow: request.headers.get("X-Flow"),
            signal: give_up ? AbortSignal.timeout(give_up) : undefined,
            onProvisional: (response) => { seen.push(response.status); },
        });
        seen.push(response.status, await response.text());
    } catch (error) {
        seen.push(error.code ?? error.name, error.message);
    }
    return request.createResponse(200, "OK", { "X-Result": seen.join(" ") });
"#;

async fn ask(phone: &Peer, server: SocketAddr, call: u32, extra: &str) {
    let request = phone.request("OPTIONS", server, extra);
    let request = request.replace("branch=z9hG4bK", &format!("branch=z9hG4bK{call}"));
    phone.send(&request, server).await;
}

async fn result(phone: &Peer) -> String {
    line(&phone.expect("SIP/2.0 200").await.0, "X-Result").to_string()
}

// ---------------------------------------------------------------------------
// Answers
// ---------------------------------------------------------------------------

const RING_AND_LEAVE: &str = r#"
    if (request.method === "INVITE") {
        await request.reply(180, "Ringing", { "X-Handle": request._handle });
    }
"#;

/// The answer to the ringing `INVITE`, and the handle that the Worker had.
fn answer_to(ringing: &str) -> (RequestHandle, SipResponseWire) {
    let ParsedSipMessage::Response(mut response) = parse_wire_message(ringing.as_bytes()).unwrap()
    else {
        panic!("{ringing}");
    };
    (response.status, response.reason) = (200, "OK".to_string());
    (RequestHandle::parse(line(ringing, "X-Handle")).unwrap(), response)
}

#[test]
fn a_node_answers_for_an_application_on_another_one() {
    on_node_a(RING_AND_LEAVE, |phone, server, _| async move {
        phone.send(&phone.request("INVITE", server, ""), server).await;
        let (handle, response) = answer_to(&phone.expect("180").await.0);
        assert_eq!(handle.node, "a");
        let message = |session: &str, response: SipResponseWire| {
            let response = PeerResponse {
                session: session.to_string(),
                tx_id: handle.tx_id,
                response,
            };
            encode(&response, b"answer").unwrap()
        };
        // The number is right, but it is from before a restart.
        let refused = SipResponseWire { status: 603, ..response.clone() };
        let error = serve_peer_response(&message("before", refused)).await.unwrap_err();
        assert!(error.to_string().contains("restarted"), "{error}");
        serve_peer_response(&message(&handle.session, response)).await.unwrap();
        let (answer, _) = phone.expect("SIP/2.0").await;
        assert!(answer.starts_with("SIP/2.0 200"), "{answer}");
        assert!(answer.ends_with("answer"), "{answer}");
    });
}

#[test]
fn an_answer_goes_to_the_node_that_received_the_request() {
    on_node_a(RING_AND_LEAVE, |phone, server, mut node_b| async move {
        phone.send(&phone.request("INVITE", server, ""), server).await;
        let (handle, response) = answer_to(&phone.expect("180").await.0);
        let on_b = RequestHandle { node: "b".to_string(), ..handle };
        respond_to_request(&on_b.to_string(), phone_response(486, b"busy")).await.unwrap();
        let (message, body): (PeerResponse, _) = decode(&node_b.answers.try_recv().unwrap()).unwrap();
        assert_eq!((message.session, message.tx_id), (on_b.session.clone(), on_b.tx_id));
        assert_eq!((message.response.status, body.as_slice()), (486, b"busy".as_slice()));

        // Never a guess: this node has a request with that number too.
        for (handle, expected) in [
            (String::new(), "does not say which node"),
            (RequestHandle { node: "c".to_string(), ..on_b }.to_string(), "node c"),
        ] {
            let error = respond_to_request(&handle, response.clone()).await.unwrap_err();
            assert!(format!("{error:#}").contains(expected), "{error:#}");
        }
        let silence = phone.expect("SIP/2.0");
        assert!(crate::asyncrt::timeout(Duration::from_millis(100), silence).await.is_err());
    });
}

// ---------------------------------------------------------------------------
// Requests
// ---------------------------------------------------------------------------

#[test]
fn a_request_goes_out_through_the_node_that_has_the_phone() {
    on_node_a(CALL_FLOW, |phone, server, mut node_b| async move {
        let flow = flow_on("b", "192.0.2.7:40000".parse().unwrap());
        let mut stream = None;
        for call in 0..2 {
            ask(&phone, server, call, &format!("X-Flow: {flow}\r\n")).await;
            // The second call uses the stream of the first one.
            let stream = match &mut stream {
                None => stream.insert(node_b.stream().await),
                Some(stream) => stream,
            };
            let (ToPeer::Send { flow: sent, request, .. }, body) = next_to_peer(stream).await else {
                panic!("no request");
            };
            assert_eq!((sent, request.method.as_str()), (flow.clone(), "INVITE"));
            assert_eq!(body, b"offer");
            accept(stream).await;
            send_from_peer(stream, phone_response(180, b"")).await;
            send_from_peer(stream, phone_response(200, b"answer")).await;
            assert!(matches!(next_to_peer(stream).await, (ToPeer::Finish, _)));
            assert_eq!(result(&phone).await, "180 200 answer");
        }
        assert!(node_b.streams.try_recv().is_err());
    });
}

#[test]
fn giving_up_and_losing_the_other_node_both_end_the_request() {
    on_node_a(CALL_FLOW, |phone, server, mut node_b| async move {
        let flow = flow_on("b", "192.0.2.7:40000".parse().unwrap());
        ask(&phone, server, 1, &format!("X-Flow: {flow}\r\nX-Give-Up-Ms: 100\r\n")).await;
        let mut stream = node_b.stream().await;
        assert!(matches!(next_to_peer(&mut stream).await.0, ToPeer::Send { .. }));
        accept(&mut stream).await;
        send_from_peer(&mut stream, phone_response(180, b"")).await;
        assert!(matches!(next_to_peer(&mut stream).await, (ToPeer::Cancel, _)));
        assert!(result(&phone).await.starts_with("180 "));

        // The phone may be ringing, so this is no "did not go out".
        drop(stream);
        ask(&phone, server, 2, &format!("X-Flow: {flow}\r\n")).await;
        let mut stream = node_b.stream().await;
        assert!(matches!(next_to_peer(&mut stream).await.0, ToPeer::Send { .. }));
        accept(&mut stream).await;
        drop(stream);
        assert!(result(&phone).await.starts_with("Error node b"));

        // This one never took the request.
        ask(&phone, server, 3, &format!("X-Flow: {flow}\r\n")).await;
        drop(node_b.stream().await);
        assert!(result(&phone).await.starts_with("SIP_FLOW_CLOSED "));
        let gone = flow_on("c", "192.0.2.7:40000".parse().unwrap());
        ask(&phone, server, 4, &format!("X-Flow: {gone}\r\n")).await;
        assert!(result(&phone).await.starts_with("SIP_FLOW_CLOSED "));
    });
}

#[test]
fn a_node_calls_its_phone_for_another_one_and_hangs_up_when_that_one_vanishes() {
    // Tells the phone its own flow.
    let handler = r#"return request.createResponse(200, "OK", { "X-Result": request.flow });"#;
    on_node_a(handler, |phone, server, _| async move {
        ask(&phone, server, 1, "").await;
        let flow = result(&phone).await;
        for vanish in [false, true] {
            let (ours, theirs) = tokio::io::duplex(64 * 1024);
            crate::asyncrt::spawn(serve_peer_stream(Box::new(theirs))).detach();
            let mut stream = framed(Box::new(ours));
            let request = SipRequestWire {
                method: "INVITE".to_string(),
                uri: "sip:phone@10.0.0.9".to_string(),
                version: "SIP/2.0".to_string(),
                headers: [
                    ("From", "<sip:w@test>;tag=w"),
                    ("To", "<sip:p@test>"),
                    ("Call-ID", if vanish { "vanish" } else { "stay" }),
                    ("CSeq", "1 INVITE"),
                ]
                .map(|(name, value)| (name.to_string(), value.to_string()))
                .to_vec(),
                ..Default::default()
            };
            let send = ToPeer::Send { flow: flow.clone(), request: Box::new(request), ring_timeout_ms: None };
            write(&mut stream, &send, b"offer").await.unwrap();
            assert!(matches!(next(&mut stream).await, (FromPeer::Alive, _)));
            // The other node may have given up on this one by now.
            let early = crate::asyncrt::timeout(Duration::from_millis(50), phone.expect("INVITE"));
            assert!(early.await.is_err());
            write(&mut stream, &ToPeer::Alive, &[]).await.unwrap();
            let (invite, from) = phone.expect("INVITE").await;
            // A NAT lets nothing else in than what comes from there.
            assert_eq!(from, server);
            assert!(invite.ends_with("offer"), "{invite}");
            phone.send(&phone.response(&invite, "180 Ringing"), server).await;
            let (FromPeer::Response(ringing), _) = next_from_peer(&mut stream).await else {
                panic!("no response");
            };
            assert_eq!(ringing.status, 180);
            if vanish {
                drop(stream);
                phone.expect("CANCEL").await;
                continue;
            }
            phone.send(&phone.response(&invite, "200 OK"), server).await;
            let (FromPeer::Response(answer), _) = next_from_peer(&mut stream).await else {
                panic!("no answer");
            };
            assert_eq!(answer.status, 200);
            // By this a dialog on the other node knows how the call began.
            assert_eq!(answer.peer.unwrap().transport, "udp");
            write(&mut stream, &ToPeer::Finish, &[]).await.unwrap();
        }
    });
}

#[test]
fn a_flow_reaches_a_phone_on_tcp_until_it_hangs_up() {
    let handler = format!(
        r#"if (!request.headers.has("X-Flow")) {{
            return request.createResponse(200, "OK", {{ "X-Result": request.flow }});
        }} {CALL_FLOW}"#
    );
    on_node_a(&handler, |caller, server, _| async move {
        let mut phone = tokio::net::TcpStream::connect(server).await.unwrap();
        // Phones on TCP ping with an empty line pair, and expect half of it back.
        phone.write_all(b"\r\n\r\n").await.unwrap();
        let mut pong = [0; 2];
        crate::asyncrt::timeout(LIMIT, phone.read_exact(&mut pong)).await.unwrap().unwrap();
        assert_eq!(&pong, b"\r\n");

        let register = caller.request("OPTIONS", server, "").replace("/UDP", "/TCP");
        phone.write_all(register.as_bytes()).await.unwrap();
        let mut buf = vec![0; 8192];
        let n = crate::asyncrt::timeout(LIMIT, phone.read(&mut buf)).await.unwrap().unwrap();
        let flow = line(std::str::from_utf8(&buf[..n]).unwrap(), "X-Result").to_string();

        let extra = format!("X-Flow: {flow}\r\nX-Method: MESSAGE\r\n");
        ask(&caller, server, 2, &extra).await;
        let n = crate::asyncrt::timeout(LIMIT, phone.read(&mut buf)).await.unwrap().unwrap();
        let message = String::from_utf8_lossy(&buf[..n]).to_string();
        assert!(message.starts_with("MESSAGE sip:phone@10.0.0.9"), "{message}");
        phone.write_all(caller.response(&message, "200 OK").as_bytes()).await.unwrap();
        assert_eq!(result(&caller).await, "200 ");

        drop(phone);
        while stats().unwrap().admission.connections > 0 {
            crate::asyncrt::sleep(Duration::from_millis(5)).await;
        }
        // An ACK gets no response, so nothing else would tell.
        for (call, method) in [(3, "MESSAGE"), (4, "ACK")] {
            let extra = format!("X-Flow: {flow}\r\nX-Method: {method}\r\n");
            ask(&caller, server, call, &extra).await;
            let result = result(&caller).await;
            assert!(result.starts_with("SIP_FLOW_CLOSED "), "{method}: {result}");
        }
    });
}

#[test]
fn a_flow_cannot_be_made_up_or_lead_around_tls() {
    on_node_a(CALL_FLOW, |phone, server, _| async move {
        ask(&phone, server, 1, "X-Flow: made.up\r\n").await;
        let refused = result(&phone).await;
        assert!(refused.contains("not a token"), "{refused}");
        // A token of the same fleet, for a socket that this node does not have.
        let gone = flow_on("a", phone.addr);
        ask(&phone, server, 2, &format!("X-Flow: {gone}\r\n")).await;
        assert!(result(&phone).await.starts_with("SIP_FLOW_CLOSED "));
    });
    let handler = r#"
        const outbound = new SipRequest("OPTIONS", "sips:phone@10.0.0.9", { headers: {
            From: "<sip:w@test>;tag=w", To: "<sip:p@test>", "Call-ID": "x", CSeq: "1 OPTIONS" } });
        const failed = [];
        for (const options of [{}, { transport: "udp" }, { destination: "192.0.2.1" }]) {
            await send(outbound, { flow: request.flow, ...options })
                .catch((error) => failed.push(error.name));
        }
        return request.createResponse(200, "OK", { "X-Result": failed.join(" ") });
    "#;
    on_node_a(handler, |phone, server, _| async move {
        ask(&phone, server, 1, "").await;
        assert_eq!(result(&phone).await, "Error TypeError TypeError");
    });
}

/// The Contact of a phone behind a NAT is an address that only the phone knows.
#[test]
fn a_dialog_reaches_a_phone_behind_a_nat() {
    let handler = r#"
        if (request.method !== "INVITE") return;
        const response = request.createResponse(200);
        const dialog = SipDialog.fromServerTransaction(request, response);
        const load = (changes) =>
            SipDialog.fromJSON({ ...JSON.parse(JSON.stringify(dialog)), ...changes });
        ctx.waitUntil((async () => {
            await load().send("INFO");
            const elsewhere = request.headers.get("X-Elsewhere");
            await load().send("INFO", {}, { destination: elsewhere });
            await load({ routeSet: [`<sip:${elsewhere};lr>`] }).send("INFO");
            // The phone is on no node of the fleet any more.
            const gone = request.headers.get("X-Gone");
            await load({ flow: gone, destination: elsewhere }).bye();
        })());
        return response;
    "#;
    on_node_a(handler, |phone, server, _| async move {
        let elsewhere = Peer::bind().await;
        let gone = flow_on("c", phone.addr);
        let extra = format!("X-Elsewhere: {}\r\nX-Gone: {gone}\r\n", elsewhere.addr);
        let invite = phone
            .request("INVITE", server, &extra)
            .replace(&format!("Contact: <sip:peer@{}>", phone.addr), "Contact: <sip:peer@192.0.2.1>");
        phone.send(&invite, server).await;
        phone.expect("200").await;
        for (peer, method) in
            [(&phone, "INFO"), (&elsewhere, "INFO"), (&elsewhere, "INFO"), (&elsewhere, "BYE")]
        {
            let (request, from) = peer.expect(method).await;
            assert!(request.starts_with(&format!("{method} sip:peer@192.0.2.1 ")), "{request}");
            peer.send(&peer.response(&request, "200 OK"), from).await;
        }
    });
}

#[test]
fn a_dialog_whose_connection_closed_goes_to_the_contact_and_never_below_tls() {
    let handler = r#"
        if (request.method !== "INVITE") return;
        const response = request.createResponse(200);
        const saved = SipDialog.fromServerTransaction(request, response).toJSON();
        const header = (name) => request.headers.get(name);
        const sendTo = (transport, remoteTarget) => SipDialog.fromJSON({
            ...saved, transport, remoteTarget, flow: header("X-Gone"),
            // Where a closed connection came from. Nobody listens there.
            destination: "127.0.0.1:1",
        }).send("INFO");
        ctx.waitUntil((async () => {
            const seen = [];
            const [tcp, udp] = [header("X-Tcp"), `${header("X-Udp")};transport=udp`];
            const named = await sendTo("tcp", `sip:peer@${udp}`);
            seen.push(named.status, (await sendTo("tcp", `sip:peer@${tcp}`)).status);
            // No server speaks TLS there, and the keys of the call must not leak.
            await sendTo("tls", `sip:peer@${udp}`).catch(() => seen.push("refused"));

            const outbound = invite(request);
            const answer = new SipResponse(200, { peer: { transport: "tls" } });
            const dialog = SipDialog.fromClientTransaction(outbound, answer, { flow: "x" });
            seen.push(dialog.transport);
            await send(new SipRequest("OPTIONS", "sip:peer", { headers: {
                "X-Seen": seen.join(" ") } }), { destination: request.peer.remoteAddress });
        })());
        return response;
    "#;
    on_node_a(handler, |phone, server, _| async move {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let contact = Peer::bind().await;
        let gone = flow_on("c", phone.addr);
        let (tcp, udp) = (listener.local_addr().unwrap(), contact.addr);
        let extra = format!("X-Tcp: {tcp}\r\nX-Udp: {udp}\r\nX-Peer: {udp}\r\nX-Gone: {gone}\r\n");
        phone.send(&phone.request("INVITE", server, &extra), server).await;
        phone.expect("200").await;

        let (info, from) = contact.expect("INFO").await;
        contact.send(&contact.response(&info, "202 Accepted"), from).await;

        let accepted = crate::asyncrt::timeout(LIMIT, listener.accept()).await;
        let (mut stream, _) = accepted.expect("no connection").unwrap();
        let mut buf = vec![0; 8192];
        let n = crate::asyncrt::timeout(LIMIT, stream.read(&mut buf)).await.unwrap().unwrap();
        let info = String::from_utf8_lossy(&buf[..n]).to_string();
        assert!(info.starts_with("INFO "), "{info}");
        stream.write_all(contact.response(&info, "200 OK").as_bytes()).await.unwrap();

        let (seen, from) = phone.expect("OPTIONS").await;
        phone.send(&phone.response(&seen, "200 OK"), from).await;
        assert_eq!(line(&seen, "X-Seen"), "202 200 refused tls");
        let mut buf = [0; 16];
        assert!(contact.socket.try_recv_from(&mut buf).is_err(), "it went out in the clear");
    });
}

#[test]
fn a_call_goes_on_over_the_transport_that_it_began_on() {
    let handler = r#"
        const peer = request.headers.get("X-Peer");
        const outbound = new SipRequest("INVITE", `sip:peer@${peer};transport=tcp`);
        const answer = await send(outbound);
        await SipDialog.fromClientTransaction(outbound, answer).ack();

        // Over TLS it stays, whatever the Contact and the proxies on the path say.
        const secured = (headers) => SipDialog.fromClientTransaction(outbound,
            new SipResponse(200, { headers, peer: { transport: "tls" } })).send("INFO");
        const failed = [];
        for (const headers of [
            { Contact: `<sip:peer@${peer};transport=udp>` },
            { Contact: `<sip:peer@${peer}>`, "Record-Route": `<sip:${peer};lr>` },
        ]) {
            await secured(headers).catch(() => failed.push("refused"));
        }
        return request.createResponse(200, "OK", { "X-Result": failed.join(" ") });
    "#;
    on_node_a(handler, |phone, server, _| async move {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        // Whoever wrongly uses UDP ends up here.
        let clear = tokio::net::UdpSocket::bind(addr).await.unwrap();
        ask(&phone, server, 1, &format!("X-Peer: {addr}\r\n")).await;

        let accepted = crate::asyncrt::timeout(LIMIT, listener.accept()).await;
        let (mut stream, _) = accepted.expect("no connection").unwrap();
        let mut buf = vec![0; 8192];
        let n = crate::asyncrt::timeout(LIMIT, stream.read(&mut buf)).await.unwrap().unwrap();
        let invite = String::from_utf8_lossy(&buf[..n]).to_string();
        let answer = phone.response(&invite, "200 OK");
        let contact = format!("Contact: <sip:peer@{}>", phone.addr);
        assert!(answer.contains(&contact), "{answer}");
        let answer = answer.replace(&contact, &format!("Contact: <sip:peer@{addr};transport=tcp>"));
        stream.write_all(answer.as_bytes()).await.unwrap();
        let read = crate::asyncrt::timeout(Duration::from_secs(1), stream.read(&mut buf)).await;
        let n = read.expect("the ACK took another way").unwrap();
        assert!(buf[..n].starts_with(b"ACK "));

        // The connections that it then tries end without TLS.
        drop((stream, listener));
        assert_eq!(result(&phone).await, "refused refused");
        assert!(clear.try_recv_from(&mut buf).is_err(), "it went out in the clear");
    });
}

// ---------------------------------------------------------------------------
// Stopping
// ---------------------------------------------------------------------------

#[test]
fn a_node_that_stops_turns_calls_away_and_waits_for_the_ringing_one() {
    on_node_a(RING_AND_LEAVE, |phone, server, _| async move {
        phone.send(&phone.request("INVITE", server, ""), server).await;
        let (handle, response) = answer_to(&phone.expect("180").await.0);
        let mut drained = Box::pin(drain(60_000));
        assert!((&mut drained).now_or_never().is_none());
        assert!(is_draining());
        for method in ["INVITE", "REGISTER", "OPTIONS"] {
            let caller = Peer::bind().await;
            caller.send(&caller.request(method, server, ""), server).await;
            let (refused, _) = caller.expect("SIP/2.0").await;
            assert!(refused.starts_with("SIP/2.0 503"), "{method}: {refused}");
            if method == "INVITE" {
                caller.send(&ack(&caller, server), server).await;
            }
        }
        assert!((&mut drained).now_or_never().is_none());
        // The call that rang before still gets its answer, and then nothing is left.
        respond_to_request(&handle.to_string(), response).await.unwrap();
        phone.expect("200").await;
        // Without its ACK the answer may be lost, and would have to be repeated.
        assert!((&mut drained).now_or_never().is_none());
        phone.send(&ack(&phone, server), server).await;
        crate::asyncrt::timeout(LIMIT, drained).await.expect("still draining");
    });
}

/// The ACK for the final response to the INVITE of `phone`.
fn ack(phone: &Peer, server: SocketAddr) -> String {
    phone.request("ACK", server, "")
}

#[test]
fn a_call_that_rings_past_the_limit_is_refused_and_the_worker_hears_of_it() {
    let handler = r#"
        if (request.method === "CANCEL") {
            const reason = request.headers.get("Reason");
            await send(new SipRequest("OPTIONS", "sip:peer", { headers: {
                From: "<sip:w@test>;tag=w", To: "<sip:p@test>", "Call-ID": "told",
                CSeq: "1 OPTIONS", "X-Told": `${request.synthetic} ${reason}`,
            } }), { destination: request.headers.get("X-Peer") ?? request.peer.remoteAddress });
            return;
        }
        await request.reply(180);
        await new Promise(() => {});
    "#;
    on_node_a(handler, |phone, server, _| async move {
        phone.send(&phone.request("INVITE", server, ""), server).await;
        phone.expect("180").await;
        let drained = drain(50);
        let conversation = async {
            phone.expect("SIP/2.0 503").await;
            phone.send(&ack(&phone, server), server).await;
            let (told, from) = phone.expect("OPTIONS").await;
            assert!(line(&told, "X-Told").contains("cause=503"), "{told}");
            phone.send(&phone.response(&told, "200 OK"), from).await;
        };
        let both = async { tokio::join!(drained, conversation) };
        crate::asyncrt::timeout(LIMIT, both).await.expect("still draining");
    });
}

#[test]
fn a_node_repeats_its_last_goodbye_until_the_phone_has_it() {
    let handler = r#"
        const bye = new SipRequest("BYE", "sip:peer", { headers: { "Call-ID": "over" } });
        ctx.waitUntil(send(bye, { destination: request.peer.remoteAddress }));
        return request.createResponse(200);
    "#;
    on_node_a(handler, |phone, server, _| async move {
        phone.send(&phone.request("MESSAGE", server, ""), server).await;
        phone.expect("BYE").await;
        // That one got lost. A node that is gone could not repeat it.
        let mut drained = Box::pin(drain(60_000));
        assert!((&mut drained).now_or_never().is_none());
        let (bye, from) = phone.expect("BYE").await;
        assert!((&mut drained).now_or_never().is_none());
        phone.send(&phone.response(&bye, "200 OK"), from).await;
        crate::asyncrt::timeout(LIMIT, drained).await.expect("still draining");
    });
}

#[test]
fn a_call_that_another_node_places_counts_as_ringing() {
    for (limit_ms, answered) in [(60_000, true), (50, false)] {
        on_node_a(CALL_FLOW, |phone, server, mut node_b| async move {
            let flow = flow_on("b", "192.0.2.7:40000".parse().unwrap());
            ask(&phone, server, 1, &format!("X-Flow: {flow}\r\n")).await;
            let mut stream = node_b.stream().await;
            assert!(matches!(next_to_peer(&mut stream).await.0, ToPeer::Send { .. }));
            accept(&mut stream).await;
            send_from_peer(&mut stream, phone_response(180, b"")).await;
            let mut drained = Box::pin(drain(limit_ms));
            assert!((&mut drained).now_or_never().is_none());
            if answered {
                crate::asyncrt::sleep(Duration::from_millis(100)).await;
                assert!((&mut drained).now_or_never().is_none());
                send_from_peer(&mut stream, phone_response(200, b"")).await;
            } else {
                assert!(matches!(next_to_peer(&mut stream).await, (ToPeer::Cancel, _)));
                assert!(result(&phone).await.contains("about to stop"));
            }
            crate::asyncrt::timeout(LIMIT, drained).await.expect("still draining");
        });
    }
}

#[test]
fn an_idle_node_stops_at_once() {
    on_node_a("", |_, _, _| async move {
        crate::asyncrt::timeout(Duration::from_secs(1), drain(60_000)).await.expect("it waited");
    });
}
