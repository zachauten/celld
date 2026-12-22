// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Input from strangers: random bytes, damaged messages, and the kinds of odd or
//! broken messages that RFC 4475 collects. The names of its cases are kept.

use super::*;
use celld_logic::media::{
    build_sdp, parse_rtcp, parse_signaling_ip, Answering, MediaCodec, SdpBuildParams, SdpOffer, SrtpMode,
};
use celld_logic::sip::{frame, DatagramDecision, FrameDecision};
use proptest::prelude::*;
use std::collections::BTreeSet;

const MAX_BYTES: usize = 65_536;

// ---------------------------------------------------------------------------
// Odd and broken messages (RFC 4475)
// ---------------------------------------------------------------------------

/// What the actor does with a datagram, up to the point where a Worker sees it.
fn receive(raw: &str) -> Result<ParsedSipMessage> {
    let message = parse_wire_message(raw.replace('\n', "\r\n").as_bytes())?;
    if let ParsedSipMessage::Request(request) = &message {
        check_wire_request(request)?;
    }
    Ok(message)
}

fn request(raw: &str) -> SipRequestWire {
    match receive(raw) {
        Ok(ParsedSipMessage::Request(request)) => request,
        Ok(_) => panic!("a response: {raw}"),
        Err(err) => panic!("{err:#}: {raw}"),
    }
}

/// A plain INVITE, with `change` to break it.
fn invite(change: impl Fn(String) -> String) -> String {
    change(
        "INVITE sip:bob@example.com SIP/2.0\nVia: SIP/2.0/UDP 192.0.2.1;branch=z9hG4bK1\n\
         From: <sip:a@example.com>;tag=1\nTo: <sip:bob@example.com>\nCall-ID: c@example.com\n\
         CSeq: 1 INVITE\nContact: <sip:a@192.0.2.1>\nContent-Length: 0\n\n"
            .to_string(),
    )
}

#[test]
fn odd_but_valid_messages_are_understood() {
    // wsinv: folded lines, short names, odd case and spacing.
    let wsinv = request(
        "INVITE sip:vivekg@chair.example.com;unknownparam SIP/2.0\nTO :\n sip:vivekg@chair.example.com ;   \
         tag    = 1918181833n\nfrom   : \"J Rosenberg \\\\\\\"\"       <sip:jdrosen@example.com>\n  ;\n  \
         tag = 98asjd8\nMaX-fOrWaRdS: 0068\nCall-ID: wsinv.ndaksdj@192.0.2.1\nCSeq: 0009\n  INVITE\n\
         Via  : SIP  /   2.0\n /UDP\n    192.0.2.2;branch=390skdjuw\ns :\nNewFangledHeader:   newfangled value\n \
         continued newfangled value\nUnknownHeaderWithUnusualValue: ;;,,;;,;\nContent-Type: application/sdp\n\
         Route:\n <sip:services.example.com;lr;unknownwith=value;unknown-no-value>\n\
         v:  SIP  / 2.0  / TCP     spindle.example.com   ;\n  branch  =   z9hG4bK9ikj8  ,\n \
         SIP  /    2.0   / UDP  192.168.255.111   ; branch=\n z9hG4bK30239\n\
         m:\"Quoted string \\\"\\\"\" <sip:jdrosen@example.com> ; newparam =\n      newvalue ;\n  \
         secondparam ; q = 0.33\nl: 3\n\nv=0",
    );
    let via = top_via(&wsinv.headers);
    assert_eq!((via.host.as_str(), via.branch.as_str()), ("192.0.2.2", "390skdjuw"));
    assert_eq!(header_values(&wsinv.headers, "via").count(), 3);
    assert_eq!(header(&wsinv.headers, "to").and_then(tag_param), Some("1918181833n"));
    assert_eq!(header(&wsinv.headers, "from").and_then(tag_param), Some("98asjd8"));
    let ids = extract_wire_call_id_and_cseq_num(&wsinv.headers);
    assert_eq!(ids, Some(("wsinv.ndaksdj@192.0.2.1".to_string(), 9)));
    assert_eq!(wsinv.body, b"v=0");

    // esc01, escnull and semiuri: the application gets the URI as it was sent.
    for uri in ["sip:sips%3Auser%40example.com@example.net", "sip:null-%00-null@example.com", "sip:user;par=u%40example.net@example.com"] {
        assert_eq!(request(&invite(|raw| raw.replace("sip:bob@example.com SIP", &format!("{uri} SIP")))).uri, uri);
    }
    // unkscm: it may know what we do not.
    request(&invite(|raw| raw.replace("sip:bob@example.com SIP", "nobodyKnowsThisScheme:totallyopaquecontent SIP")));
    // dblreq: what follows a message in a datagram is not part of it.
    assert!(request(&invite(|raw| raw + "INVITE sip:joe@example.com SIP/2.0\n\n")).body.is_empty());
    // trws and lwsstart: extra spaces in the start line.
    request(&invite(|raw| raw.replace("SIP/2.0\nVia", "SIP/2.0  \nVia")));
    request(&invite(|raw| raw.replace("INVITE sip", "INVITE  sip")));
    // badinv01: empty parameters.
    request(&invite(|raw| raw.replace("<sip:a@192.0.2.1>", "\"Joe\" <sip:joe@example.org>;;;;")));

    // noreason and unreason.
    for reason in ["", "= 2**3 * 5**2 но сто девяносто девять"] {
        let raw = format!("SIP/2.0 183 {reason}\nVia: SIP/2.0/UDP 192.0.2.1;branch=z9hG4bK1\n\n");
        let Ok(ParsedSipMessage::Response(response)) = receive(&raw) else {
            panic!("refused {raw}");
        };
        assert_eq!((response.status, response.reason.as_str()), (183, reason));
    }

    // inv2543 and badbranch: a request without a unique branch is told apart by the rest.
    let branch = |branch: &str, cseq| sip::transaction_branch(branch, "sip:a@b", "c", "tag", cseq);
    for old in ["", "z9hG4bK"] {
        assert_ne!(branch(old, 1), branch(old, 2), "{old:?}");
    }
    assert_eq!(branch("z9hG4bK77", 1), branch("z9hG4bK77", 2));
}

#[test]
fn broken_messages_are_refused() {
    let broken = [
        ("clerr", "Content-Length: 0", "Content-Length: 9999"),
        ("ncl", "Content-Length: 0", "Content-Length: -999"),
        ("ncl", "Content-Length: 0", "Content-Length: +0"),
        ("mcl01", "Content-Length: 0", "Content-Length: 0\nl: 5"),
        ("scalar02", "CSeq: 1 ", "CSeq: 36893488147419103232 "),
        ("ltgtruri", "sip:bob@example.com SIP", "<sip:bob@example.com> SIP"),
        ("lwsruri", "sip:bob@example.com SIP", "sip:bob@example.com; lr SIP"),
        ("badvers", "SIP/2.0\nVia", "SIP/7.0\nVia"),
        ("mismatch01", "CSeq: 1 INVITE", "CSeq: 1 OPTIONS"),
        ("insuf", "Call-ID: c@example.com\n", ""),
        ("insuf", "Call-ID: c@example.com", "Call-ID:"),
        ("insuf", "CSeq: 1 INVITE\n", ""),
        ("insuf", "From: <sip:a@example.com>;tag=1\n", ""),
        ("insuf", "To: <sip:bob@example.com>\n", ""),
        ("insuf", "Via: SIP/2.0/UDP 192.0.2.1;branch=z9hG4bK1\n", ""),
        ("multi01", "CSeq: 1 INVITE", "CSeq: 1 INVITE\nCSeq: 8 INVITE"),
        ("multi01", "Call-ID: c@example.com", "Call-ID: c@example.com\ni: d@example.com"),
        ("multi01", "To: <sip:bob@example.com>", "To: <sip:bob@example.com>\nt: <sip:b@b>;tag=2"),
        ("multi01", "From: ", "f: <sip:x@example.com>;tag=2\nFrom: "),
    ];
    for (name, from, to) in broken {
        let raw = invite(|raw| {
            assert!(raw.contains(from), "{name}");
            raw.replacen(from, to, 1)
        });
        assert!(receive(&raw).is_err(), "{name} was accepted:\n{raw}");
    }
    assert!(parse_wire_message(b"OPTIONS sip:a@b SIP/2.0\r\nSubject: a\rVia: b\r\n\r\n").is_err());
    // bigcode.
    assert!(receive("SIP/2.0 4294967301 better not break the receiver\n\n").is_err());
}

#[test]
fn a_folded_line_is_no_header_of_its_own() {
    let raw = b"OPTIONS sip:a@b SIP/2.0\r\nSubject: see\r\n l: 5\r\nContent-Length: 0\r\n\r\n";
    assert_eq!(frame(raw, MAX_BYTES), FrameDecision::Message { len: raw.len() });
}

// ---------------------------------------------------------------------------
// Properties
// ---------------------------------------------------------------------------

/// Text that breaks things: separators, quotes, line ends, digits and letters.
fn nasty() -> impl Strategy<Value = String> {
    let piece = prop_oneof![
        prop::sample::select(vec![
            "\r\n", "\r", "\n", " ", "\t", ":", ";", ",", "<", ">", "\"", "\\", "@", "=", "[", "]", "%", "/", "sip:",
            "sips:", "tag=", "branch=z9hG4bK", "rport", "received=", "SIP/2.0", "Via", "l", "é", "\0",
            "99999999999999999999",
        ])
        .prop_map(str::to_string),
        "[a-zA-Z0-9.-]{1,8}",
    ];
    prop::collection::vec(piece, 0..12).prop_map(|pieces| pieces.concat())
}

/// A valid request with some values replaced, some bytes damaged, or cut short.
fn damaged() -> impl Strategy<Value = Vec<u8>> {
    let names = vec!["Via", "From", "To", "Call-ID", "CSeq", "Contact", "Route", "Require", "Content-Length", "l"];
    let line = (prop::sample::select(names), nasty());
    let damage = prop::collection::vec((any::<prop::sample::Index>(), any::<u8>()), 0..4);
    (prop::collection::vec(line, 0..4), damage, any::<prop::sample::Index>(), any::<bool>()).prop_map(
        |(lines, damage, cut, is_cut)| {
            let mut raw = invite(|raw| raw).replace('\n', "\r\n");
            for (name, value) in lines {
                raw = raw.replacen("Contact:", &format!("{name}: {value}\r\nContact:"), 1);
            }
            let mut raw = raw.into_bytes();
            for (at, byte) in damage {
                let at = at.index(raw.len());
                raw[at] = byte;
            }
            if is_cut {
                raw.truncate(cut.index(raw.len()));
            }
            raw
        },
    )
}

/// Everything that runs on a message before a Worker or a transaction judges it.
fn examine(raw: &[u8]) {
    let _ = frame(raw, MAX_BYTES);
    if sip::datagram(raw, MAX_BYTES) != DatagramDecision::Accept {
        return;
    }
    match parse_wire_message(raw) {
        Ok(ParsedSipMessage::Request(mut request)) => {
            if check_wire_request(&request).is_err() {
                return;
            }
            let via = top_via(&request.headers);
            let source = "192.0.2.77:40000".parse().unwrap();
            let fixup = sip::via_fixup(&via.host, via.has_rport, source);
            apply_wire_via_fixup(&mut request.headers, &fixup);
            for route in header_values(&request.headers, "route").chain([request.uri.as_str()]) {
                let _ = sip::request_target(None, Some(route), &request.uri, None, raw.len());
                let _ = sip::request_target(Some(route), None, &request.uri, None, raw.len());
            }
            request.to_tag = Some("ours".to_string());
            let response = build_wire_synthetic_response(&request, 486, &[]);
            let Ok(ParsedSipMessage::Response(response)) = parse_wire_message(&response) else {
                panic!("our own response is broken: {}", String::from_utf8_lossy(&response));
            };
            // A peer that can add a header to our response could send it elsewhere.
            for name in ["via", "from", "call-id", "cseq"] {
                let (theirs, ours) = (header_values(&request.headers, name), header_values(&response.headers, name));
                assert_eq!(theirs.collect::<Vec<_>>(), ours.collect::<Vec<_>>(), "{name}");
            }
            assert_eq!(header_values(&response.headers, "to").count(), 1);
            let _ = build_ack_timeout_bye(&request);
            let _ = build_synthetic_ending(&request, Ending::RingTimeout);
        }
        Ok(ParsedSipMessage::Response(response)) => {
            let _ = extract_wire_response_keys(&response.headers);
            let _ = extract_wire_call_id_and_cseq_num(&response.headers);
            let ours = invite(|raw| raw).replace('\n', "\r\n");
            let _ = build_answer_hangup(ours.as_bytes(), raw);
            let _ = build_ack_for_non_2xx(ours.as_bytes(), raw);
        }
        Err(_) => {}
    }
}

fn target() -> ResponseTarget {
    sip::response_target(SipTransport::Udp, None, None, None, None, None, "192.0.2.1:5060".parse().unwrap())
}

fn hop() -> Hop {
    Hop {
        addr: "192.0.2.1:5060".parse().unwrap(),
        transport: SipTransport::Udp,
        domain: "example.com".to_string(),
        flow: None,
    }
}

fn codecs() -> [(MediaCodec, u8); 1] {
    [(MediaCodec::parse("pcmu").unwrap(), 0)]
}

proptest! {
    #![proptest_config(ProptestConfig { failure_persistence: None, ..ProptestConfig::default() })]

    #[test]
    fn random_bytes_are_harmless(raw in prop::collection::vec(any::<u8>(), 0..600)) {
        examine(&raw);
        let _ = parse_rtcp(&raw);
    }

    #[test]
    fn damaged_messages_are_harmless(raw in damaged()) {
        examine(&raw);
        let response = String::from_utf8_lossy(&raw).replacen("INVITE sip:bob@example.com SIP/2.0", "SIP/2.0 200 OK", 1);
        examine(response.as_bytes());
    }

    #[test]
    fn odd_text_is_harmless(text in nasty()) {
        let _ = (parse_via_host_port(&text), tag_param(&text), sip::split_header_list(&text));
        let _ = (sip::unsupported_extensions([text.as_str()]), parse_signaling_ip(&text));
        let _ = sip::request_target(Some(&text), Some(&text), &text, None, 100);
        let _ = sip::route_request(&[text.clone()], &text);
    }

    /// Whatever comes out of the parser goes back in unchanged.
    #[test]
    fn a_message_survives_being_forwarded(raw in damaged(), body in prop::collection::vec(any::<u8>(), 0..50)) {
        let Ok(ParsedSipMessage::Request(mut request)) = parse_wire_message(&raw) else {
            return Ok(());
        };
        request.body = body;
        let Ok(sent) = serialize_wire_request(&request) else {
            return Ok(());
        };
        let Ok(ParsedSipMessage::Request(received)) = parse_wire_message(&sent) else {
            panic!("unreadable: {}", String::from_utf8_lossy(&sent));
        };
        prop_assert_eq!(&received.body, &request.body);
        prop_assert_eq!((&received.method, &received.uri), (&request.method, &request.uri));
        for name in ["via", "from", "to", "call-id", "cseq", "route"] {
            let values = |request: &SipRequestWire| {
                header_values(&request.headers, name).map(str::to_string).collect::<Vec<_>>()
            };
            prop_assert_eq!(values(&received), values(&request));
        }
    }

    /// An application that passes on what a peer sent cannot be made to send more
    /// than one message.
    #[test]
    fn a_header_value_cannot_add_lines(value in nasty()) {
        let mut request = request(&invite(|raw| raw));
        request.headers.push(("X-Name".to_string(), value));
        let count = request.headers.len();
        if let Ok(sent) = serialize_wire_request(&request) {
            let Ok(ParsedSipMessage::Request(received)) = parse_wire_message(&sent) else {
                panic!("unreadable: {}", String::from_utf8_lossy(&sent));
            };
            prop_assert_eq!(received.headers.len(), count);
        }
    }

    /// TCP may cut the stream anywhere.
    #[test]
    fn a_stream_is_split_into_the_messages_that_were_sent(
        bodies in prop::collection::vec(prop::collection::vec(any::<u8>(), 0..40), 1..5),
        cut in any::<prop::sample::Index>(),
    ) {
        let messages: Vec<Vec<u8>> = bodies.iter().map(|body| {
            let request = SipRequestWire { body: body.clone(), ..request(&invite(|raw| raw)) };
            serialize_wire_request(&request).unwrap()
        }).collect();
        let mut stream = &messages.concat()[..];
        for message in &messages {
            let part = &stream[..cut.index(message.len())];
            prop_assert_eq!(frame(part, MAX_BYTES), FrameDecision::NeedMore);
            prop_assert_eq!(frame(stream, MAX_BYTES), FrameDecision::Message { len: message.len() });
            stream = &stream[message.len()..];
        }
        prop_assert!(stream.is_empty());
    }

    /// Whatever peers and Workers do, a request gets one final response at most, and
    /// its transaction ends once.
    #[test]
    fn server_transactions_end_once(
        steps in prop::collection::vec((0u8..6, 0usize..3, 100u16..700, 0u64..40_000), 1..60),
        reliable in any::<bool>(),
    ) {
        let transport = if reliable { SipTransport::Tcp } else { SipTransport::Udp };
        let mut table = ServerTransactions::new(2, 32_000);
        let (mut now_ms, mut open) = (1_000, BTreeSet::new());
        let (mut answered, mut timed_out) = (BTreeSet::new(), BTreeSet::new());
        let mut run = |table: &mut ServerTransactions, open: &mut BTreeSet<u64>, answered: &BTreeSet<u64>, now_ms| {
            for effect in table.on_tick(now_ms) {
                match effect {
                    ServerTxEffect::Terminated { tx_id } => assert!(open.remove(&tx_id), "ended twice"),
                    ServerTxEffect::TimedOut { tx_id } => {
                        assert!(open.contains(&tx_id) && !answered.contains(&tx_id));
                        assert!(timed_out.insert(tx_id), "timed out twice");
                    }
                    ServerTxEffect::AckTimeout { tx_id } => assert!(answered.contains(&tx_id)),
                    ServerTxEffect::SendResponse { tx_id, .. } => assert!(open.contains(&tx_id)),
                    ServerTxEffect::SendAuto100Trying { tx_id, .. } => {
                        assert!(open.contains(&tx_id) && !answered.contains(&tx_id));
                    }
                }
            }
        };
        for (step, call, status, wait_ms) in steps {
            let branch = format!("z9hG4bK{call}");
            let method = ["INVITE", "ACK", "CANCEL", "BYE"].get(usize::from(step));
            if let Some(method) = method {
                let is_new = table.is_new_request(&branch, "a", method);
                match table.on_request(&branch, "a", method, transport, target(), now_ms) {
                    ServerTxRequestOutcome::New { tx_id, .. } => {
                        assert!(is_new && open.insert(tx_id));
                    }
                    ServerTxRequestOutcome::TableFull => assert!(is_new && open.len() == 2),
                    _ => assert!(!is_new),
                }
            } else if step == 4 {
                for tx_id in open.clone() {
                    let sent = table.on_response(tx_id, status, vec![1], now_ms);
                    let sent = matches!(sent, ServerTxResponseOutcome::Send { .. });
                    assert!(!(sent && answered.contains(&tx_id)), "a second final response");
                    if sent && status >= 200 {
                        answered.insert(tx_id);
                    }
                }
            } else {
                now_ms += wait_ms;
                run(&mut table, &mut open, &answered, now_ms);
            }
            assert_eq!(table.len(), open.len());
        }
        for _ in 0..4 {
            now_ms += 700_000;
            run(&mut table, &mut open, &answered, now_ms);
        }
        assert!(open.is_empty() && table.is_empty(), "left open: {open:?}");
    }

    /// Whoever sends an INVITE learns once how it went, unless they gave it up, and
    /// no phone is left in a call with nobody.
    #[test]
    fn client_transactions_tell_the_outcome_once(
        steps in prop::collection::vec((0u8..5, 100u16..700, 0u8..3, 0u64..40_000), 1..40),
        method in prop::sample::select(vec!["INVITE", "BYE"]),
        ring_timeout_ms in prop::option::of(0u64..100_000),
    ) {
        let mut table = ClientTransactions::new(4);
        let request = ClientRequest {
            branch: "z9hG4bK1".to_string(),
            method: method.to_string(),
            call_id: "c".to_string(),
            cseq: 1,
            target: hop(),
            bytes: vec![1],
            ring_timeout_ms,
            in_dialog: false,
            failover_ms: None,
        };
        let mut now_ms = 1_000;
        table.start(1, request, now_ms).unwrap();
        let (mut told, mut gave_up, mut ended) = (0, false, 0);
        // The tags of the phones that answered, and of those that were hung up on.
        let (mut answers, mut hung_up) = (BTreeSet::new(), 0);
        let mut taken = 0;
        let mut on_effect = |effect: ClientTxEffect, told: &mut i32| match effect {
            ClientTxEffect::Timeout { .. } => *told += 1,
            ClientTxEffect::Terminated { .. } => ended += 1,
            ClientTxEffect::DiscardAnswer { bye: true, .. } => hung_up += 1,
            _ => {}
        };
        let mut steps = steps.into_iter().chain([(4, 0, 0, 700_000); 4]);
        while let Some((step, status, tag, wait_ms)) = steps.next() {
            match step {
                0..=2 => {
                    let is_open = !table.is_empty();
                    let tag = tag.to_string();
                    let (outcome, effect) = table.on_response("z9hG4bK1", method, status, &tag, vec![2], now_ms);
                    let is_answer = method == "INVITE" && (200..300).contains(&status);
                    if is_answer && is_open {
                        answers.insert(tag);
                    }
                    if matches!(outcome, ClientTxResponseOutcome::Final { .. }) {
                        told += 1;
                        taken += i32::from(is_answer);
                    }
                    effect.into_iter().for_each(|effect| on_effect(effect, &mut told));
                }
                3 => {
                    // The caller of an answered INVITE owns the call instead.
                    if told == 0 {
                        gave_up |= method == "INVITE";
                        table.cancel(1, now_ms).into_iter().for_each(|effect| on_effect(effect, &mut told));
                    }
                }
                _ => {
                    now_ms += wait_ms;
                    table.on_tick(now_ms).into_iter().for_each(|effect| on_effect(effect, &mut told));
                }
            }
        }
        drop(on_effect);
        assert!(table.is_empty(), "left open");
        assert_eq!(ended, 1);
        if gave_up {
            assert!(told <= 1, "told {told} times");
        } else {
            assert_eq!(told, 1);
        }
        assert_eq!(answers.len() as i32, taken + hung_up, "a phone is in a call with nobody");
    }

    #[test]
    fn an_answer_has_every_line_of_its_offer_and_nothing_else(
        lines in prop::collection::vec((prop::sample::select(vec!["audio", "video", "image", "x"]), any::<u16>(), nasty()), 0..5),
        extra in nasty(),
    ) {
        let mut sdp = format!("v=0\r\no=- 1 1 IN IP4 192.0.2.1\r\ns=-\r\nc=IN IP4 192.0.2.1\r\nt=0 0\r\na={extra}\r\n");
        for (media, port, attribute) in &lines {
            sdp += &format!("m={media} {port} RTP/AVP 0 8\r\na={attribute}\r\n");
        }
        let Ok(offer) = SdpOffer::parse(&sdp) else {
            return Ok(());
        };
        let codecs = codecs();
        let Ok((accepted, negotiated)) = offer.negotiate(&[codecs[0].0], SrtpMode::Disabled, None, true) else {
            return Ok(());
        };
        let answer = build_sdp(&SdpBuildParams {
            answering: Some(Answering { lines: &offer.lines, accepted }),
            local_ip: "192.0.2.2",
            local_port: 4000,
            rtcp_port: 4001,
            session_id: 1,
            session_version: 1,
            origin_user: "celld",
            session_name: "celld",
            codecs: &codecs,
            dtmf_pt: None,
            srtp_crypto: None,
            ptime_ms: 20,
            rtcp_mux: true,
            direction: negotiated.direction,
        });
        let media = |sdp: &str| {
            let lines = sdp.split("\r\n").filter_map(|line| line.strip_prefix("m="));
            lines.map(|line| line.split(' ').next().unwrap().to_string()).collect::<Vec<_>>()
        };
        let offered: Vec<_> = offer.lines.iter().map(|line| line.media.clone()).collect();
        prop_assert_eq!(media(&answer), offered);
        prop_assert_eq!(answer.matches("\r\na=").count(), 4, "{}", answer);
        prop_assert!(SdpOffer::parse(&answer).is_ok());
    }
}
