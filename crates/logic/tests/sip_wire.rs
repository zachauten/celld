use celld_logic::sip::*;
use std::net::{IpAddr, SocketAddr};

#[test]
fn framing_crlf_keepalives() {
    assert_eq!(
        frame(b"\r\n\r\n", 1024),
        FrameDecision::KeepAlive { len: 4 }
    );
    assert_eq!(
        frame(b"\r\nREST", 1024),
        FrameDecision::KeepAlive { len: 2 }
    );
}

#[test]
fn framing_partial_and_oversize() {
    assert_eq!(frame(b"", 1024), FrameDecision::NeedMore);
    assert_eq!(
        frame(b"INVITE sip:alice@example.com SIP/2.0\r\n", 1024),
        FrameDecision::NeedMore
    );
    // Header without boundary exceeding max_bytes
    let big = vec![b'A'; 200];
    assert_eq!(
        frame(&big, 100),
        FrameDecision::Reject(FrameError::Oversize {
            max: 100,
            actual: 200
        })
    );
}

#[test]
fn framing_content_length_parsing() {
    let req = b"INVITE sip:bob@example.com SIP/2.0\r\nContent-Length: 10\r\n\r\n0123456789";
    assert_eq!(
        frame(req, 1024),
        FrameDecision::Message { len: req.len() }
    );

    // Missing last 2 bytes
    let partial = &req[..req.len() - 2];
    assert_eq!(frame(partial, 1024), FrameDecision::NeedMore);

    // Compact header 'l:'
    let compact = b"OPTIONS sip:bob@example.com SIP/2.0\r\nl: 0\r\n\r\n";
    assert_eq!(
        frame(compact, 1024),
        FrameDecision::Message { len: compact.len() }
    );

    // Conflicting Content-Length
    let conflict = b"INVITE sip:bob@example.com SIP/2.0\r\nContent-Length: 5\r\nContent-Length: 6\r\n\r\n";
    assert_eq!(
        frame(conflict, 1024),
        FrameDecision::Reject(FrameError::ConflictingContentLength)
    );

    // Missing Content-Length on stream
    let missing = b"INVITE sip:bob@example.com SIP/2.0\r\nFrom: <sip:a@b>\r\n\r\n";
    assert_eq!(
        frame(missing, 1024),
        FrameDecision::Reject(FrameError::MissingContentLength)
    );
}

#[test]
fn via_fixup_adds_received_and_rport() {
    let src: SocketAddr = "192.168.1.50:5060".parse().unwrap();

    // Host matches -> no received
    let fix = via_fixup("192.168.1.50", false, src);
    assert_eq!(fix.received, None);
    assert_eq!(fix.rport, None);

    // The client asked for rport -> received is added even though it matches (RFC 3581 §4).
    let fix = via_fixup("192.168.1.50", true, src);
    assert_eq!(fix.received, Some(src.ip()));
    assert_eq!(fix.rport, Some(5060));

    // Host does not match -> received added
    let fix2 = via_fixup("client.internal", true, src);
    assert_eq!(fix2.received, Some("192.168.1.50".parse().unwrap()));
    assert_eq!(fix2.rport, Some(5060));
}

#[test]
fn response_target_by_transport() {
    let src: SocketAddr = "192.168.1.100:5060".parse().unwrap();

    // TCP uses connection id
    assert_eq!(
        response_target(SipTransport::Tcp, Some(42), None, None, None, None, src),
        ResponseTarget::SameConnection(42)
    );

    // UDP uses rport if present
    let rec: IpAddr = "10.0.0.1".parse().unwrap();
    assert_eq!(
        response_target(SipTransport::Udp, None, None, Some(rec), Some(5070), None, src),
        ResponseTarget::Datagram("10.0.0.1:5070".parse().unwrap())
    );

    // UDP fallback to source
    assert_eq!(
        response_target(SipTransport::Udp, None, None, None, None, None, src),
        ResponseTarget::Datagram(src)
    );
}

fn target(uri: &str) -> Result<RequestTarget, TargetError> {
    request_target(None, None, uri, None, 500)
}

#[test]
fn request_targets_keep_what_the_uri_says() {
    use SipTransport::{Tcp, Tls, Udp};
    let cases = [
        ("sip:bob@example.com", "example.com", None, None),
        ("<sip:bob@example.com:5080;lr>", "example.com", Some(5080), None),
        ("SIP:bob@[2001:db8::1]:5070;transport=TCP", "2001:db8::1", Some(5070), Some(Tcp)),
        ("sip:example.com;transport=tls?Subject=a", "example.com", None, Some(Tls)),
        // A user part may contain what separates the other parts.
        ("sip:bob;x=1:pw@example.com;transport=udp", "example.com", None, Some(Udp)),
        ("sips:bob@example.com", "example.com", None, Some(Tls)),
        ("sips:bob@example.com;transport=tcp", "example.com", None, Some(Tls)),
        ("192.0.2.1:5080", "192.0.2.1", Some(5080), None),
        ("2001:db8::1", "2001:db8::1", None, None),
    ];
    for (uri, host, port, transport) in cases {
        let target = target(uri).unwrap();
        assert_eq!((target.host.as_str(), target.port, target.transport), (host, port, transport));
        assert!(!target.large);
    }
    for uri in ["sip:", "sip:bob@", "sip:h:0", "sip:h:99999", "sip:h:5060x", "sip:[::1", "tel:+123"] {
        assert!(matches!(target(uri), Err(TargetError::InvalidUri(_))), "{uri}");
    }
    let large = request_target(None, None, "sip:bob@example.com", None, 1301).unwrap();
    assert!(large.large && large.transport.is_none());
}

#[test]
fn an_unknown_transport_is_an_error_and_never_udp() {
    assert_eq!(
        target("sip:bob@example.com;transport=sctp"),
        Err(TargetError::UnknownTransport("sctp".into()))
    );
}

#[test]
fn a_sips_request_uses_tls_or_nothing() {
    use SipTransport::{Tcp, Tls, Udp};
    let sips = "sips:bob@example.com";
    let send = |dest, route, forced| {
        request_target(dest, route, sips, forced, 500).map(|target| target.transport)
    };
    assert_eq!(send(Some("192.0.2.1:5071"), None, None), Ok(Some(Tls)));
    assert_eq!(send(None, Some("<sip:proxy;lr>"), None), Ok(Some(Tls)));
    assert_eq!(send(None, None, Some(Tls)), Ok(Some(Tls)));
    assert_eq!(send(None, None, Some(Udp)), Err(TargetError::PlaintextSips(Udp)));
    assert_eq!(send(None, None, Some(Tcp)), Err(TargetError::PlaintextSips(Tcp)));
    assert_eq!(
        send(Some("sip:proxy;transport=udp"), None, None),
        Err(TargetError::PlaintextSips(Udp))
    );
    // The route decides too: this hop asked for TLS.
    let routed = request_target(None, Some("<sips:proxy;lr>"), "sip:bob@h", None, 500);
    assert_eq!(routed.unwrap().transport, Some(Tls));
}

#[test]
fn a_huge_content_length_is_rejected() {
    let message = format!("OPTIONS sip:a SIP/2.0\r\nContent-Length: {}\r\n\r\n", usize::MAX);
    assert!(matches!(
        frame(message.as_bytes(), 65_535),
        FrameDecision::Reject(FrameError::Oversize { .. })
    ));
}

#[test]
fn header_lists_split_outside_quotes_and_brackets() {
    let cases: [(&str, &[&str]); 6] = [
        ("SIP/2.0/UDP a;branch=1, SIP/2.0/UDP b;branch=2", &["SIP/2.0/UDP a;branch=1", "SIP/2.0/UDP b;branch=2"]),
        ("<sip:a;lr>,<sip:b;lr>", &["<sip:a;lr>", "<sip:b;lr>"]),
        ("\"Doe, Jane\" <sip:a,b@h;lr>, <sip:c>", &["\"Doe, Jane\" <sip:a,b@h;lr>", "<sip:c>"]),
        (r#""quote \", <" <sip:a>, <sip:b>"#, &[r#""quote \", <" <sip:a>"#, "<sip:b>"]),
        ("<sip:a>", &["<sip:a>"]),
        (" , <sip:a>, ", &["<sip:a>"]),
    ];
    for (input, expected) in cases {
        assert_eq!(split_header_list(input), expected, "{input}");
    }
}

#[test]
fn rfc2543_requests_without_a_magic_branch_get_distinct_keys() {
    let key = |branch: &str, call_id: &str, cseq: u32| {
        transaction_branch(branch, "sip:u@h", call_id, "from-tag", cseq)
    };
    assert_eq!(key("z9hG4bKabc", "c1", 1), "z9hG4bKabc");
    // Unrelated old-style requests never share a transaction...
    assert_ne!(key("", "c1", 1), key("", "c2", 1));
    assert_ne!(key("", "c1", 1), key("", "c1", 2));
    assert_ne!(key("1", "c1", 1), key("2", "c1", 1));
    // ...while a retransmission, and the ACK for a non-2xx, find theirs.
    assert_eq!(key("1", "c1", 1), key("1", "c1", 1));
}

#[test]
fn unsupported_extensions_lists_every_required_option() {
    let none: [&str; 0] = [];
    assert_eq!(unsupported_extensions(none), none);
    assert_eq!(
        unsupported_extensions(["100rel, timer", " path "]),
        ["100rel", "timer", "path"]
    );
}

#[test]
fn a_loose_route_set_keeps_the_target_and_adds_routes() {
    let set = ["<sip:p1.example;lr>".to_string(), "<sip:p2.example;lr>".to_string()];
    let routed = route_request(&set, "sip:phone@10.0.0.5:5060");
    assert_eq!(routed.request_uri, "sip:phone@10.0.0.5:5060");
    assert_eq!(routed.routes, set);
    assert_eq!(routed.next_hop.as_deref(), Some("<sip:p1.example;lr>"));
}

#[test]
fn a_strict_first_route_becomes_the_request_uri() {
    let set = ["<sip:p1.example>".to_string(), "<sip:p2.example;lr>".to_string()];
    let routed = route_request(&set, "sip:phone@10.0.0.5:5060");
    assert_eq!(routed.request_uri, "sip:p1.example");
    assert_eq!(routed.routes, ["<sip:p2.example;lr>", "<sip:phone@10.0.0.5:5060>"]);
    assert_eq!(routed.next_hop.as_deref(), Some("<sip:p1.example>"));
    // `lr` must be a URI parameter of its own.
    let set = ["<sip:p1.example;lrx=1>;lr".to_string()];
    assert_eq!(route_request(&set, "sip:a@b").request_uri, "sip:p1.example;lrx=1");
}

#[test]
fn no_route_set_leaves_the_request_alone() {
    let routed = route_request(&[], "sip:phone@10.0.0.5");
    assert_eq!(routed.request_uri, "sip:phone@10.0.0.5");
    assert!(routed.routes.is_empty());
    assert_eq!(routed.next_hop, None);
}
