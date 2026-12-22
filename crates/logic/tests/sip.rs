use celld_logic::sip::*;

#[test]
fn invite_100_trying_clears_auto_timer_replays_on_retransmit_and_blocks_duplicate_final() {
    let mut stx = ServerTransactions::new(16, 32_000);
    let target = ResponseTarget::Datagram("127.0.0.1:5060".parse().unwrap());

    let ServerTxRequestOutcome::New { tx_id, kind } = stx.on_request(
        "z9hG4bK-inv-1",
        "127.0.0.1:5060",
        "INVITE",
        SipTransport::Udp,
        target.clone(),
        1_000,
    ) else {
        panic!("expected new transaction");
    };
    assert_eq!(kind, ServerTxKind::Invite);

    let trying = b"SIP/2.0 100 Trying\r\nContent-Length: 0\r\n\r\n".to_vec();
    let outcome = stx.on_response(tx_id, 100, trying.clone(), 1_000);
    assert_eq!(
        outcome,
        ServerTxResponseOutcome::Send {
            target: target.clone(),
            response: trying.clone(),
        }
    );

    // Tick past auto-100 Trying deadline: must NOT emit duplicate SendAuto100Trying.
    let effects = stx.on_tick(1_000 + DEFAULT_AUTO_100_TRYING_MS + 100);
    assert!(effects.is_empty(), "unexpected tick effects: {effects:?}");

    // Retransmitted INVITE while Proceeding replays cached 100 Trying.
    let retx = stx.on_request(
        "z9hG4bK-inv-1",
        "127.0.0.1:5060",
        "INVITE",
        SipTransport::Udp,
        target.clone(),
        1_500,
    );
    assert_eq!(retx, ServerTxRequestOutcome::Replay(trying));

    // Final 200 OK moves transaction to Accepted.
    let ok = b"SIP/2.0 200 OK\r\nContent-Length: 0\r\n\r\n".to_vec();
    assert_eq!(
        stx.on_response(tx_id, 200, ok.clone(), 1_600),
        ServerTxResponseOutcome::Send {
            target,
            response: ok,
        }
    );

    // Duplicate final response (e.g. fallback 500 after Worker already replied) is dropped.
    let err_500 = b"SIP/2.0 500 Server Internal Error\r\nContent-Length: 0\r\n\r\n".to_vec();
    assert_eq!(
        stx.on_response(tx_id, 500, err_500, 1_650),
        ServerTxResponseOutcome::Drop
    );
}

#[test]
fn invite_200_ok_retransmits_on_udp_until_stopped_and_never_retransmits_on_tcp() {
    let mut stx = ServerTransactions::new(16, 32_000);
    let target = ResponseTarget::Datagram("127.0.0.1:5060".parse().unwrap());

    // 1. UDP INVITE + 200 OK at t=1_000.
    let ServerTxRequestOutcome::New { tx_id, .. } = stx.on_request(
        "z9hG4bK-udp-200",
        "127.0.0.1:5060",
        "INVITE",
        SipTransport::Udp,
        target.clone(),
        1_000,
    ) else {
        panic!("expected new UDP INVITE tx");
    };
    let ok = b"SIP/2.0 200 OK\r\nContent-Length: 0\r\n\r\n".to_vec();
    assert_eq!(
        stx.on_response(tx_id, 200, ok.clone(), 1_000),
        ServerTxResponseOutcome::Send {
            target: target.clone(),
            response: ok.clone(),
        }
    );

    // Before T1 (500ms): no retransmission yet.
    assert!(stx.on_tick(1_000 + DEFAULT_T1_MS - 1).is_empty());

    // At T1 (+500ms): first 200 OK retransmission fires, interval doubles to 1000ms.
    assert_eq!(
        stx.on_tick(1_000 + DEFAULT_T1_MS),
        vec![ServerTxEffect::SendResponse {
            tx_id,
            target: target.clone(),
            response: ok.clone(),
        }]
    );
    assert!(stx.on_tick(1_500 + 999).is_empty());
    assert_eq!(
        stx.on_tick(1_500 + 1_000),
        vec![ServerTxEffect::SendResponse {
            tx_id,
            target: target.clone(),
            response: ok.clone(),
        }]
    );

    // After ACK arrives (on_ack): ticks stop retransmitting,
    // while late INVITE retransmit still replays cached 200 OK during Timer L.
    stx.on_ack(tx_id);
    assert!(stx.on_tick(5_000).is_empty());
    assert!(stx.on_tick(10_000).is_empty());
    assert_eq!(
        stx.on_request(
            "z9hG4bK-udp-200",
            "127.0.0.1:5060",
            "INVITE",
            SipTransport::Udp,
            target,
            10_100,
        ),
        ServerTxRequestOutcome::Replay(ok.clone())
    );

    // 2. TCP INVITE + 200 OK never schedules Timer G retransmissions.
    let tcp_target = ResponseTarget::SameConnection(42);
    let ServerTxRequestOutcome::New { tx_id: tcp_tx, .. } = stx.on_request(
        "z9hG4bK-tcp-200",
        "127.0.0.1:5060",
        "INVITE",
        SipTransport::Tcp,
        tcp_target.clone(),
        10_200,
    ) else {
        panic!("expected new TCP INVITE tx");
    };
    assert_eq!(
        stx.on_response(tcp_tx, 200, ok.clone(), 10_200),
        ServerTxResponseOutcome::Send {
            target: tcp_target,
            response: ok,
        }
    );
    assert!(stx.on_tick(11_000).is_empty());
    assert!(stx.on_tick(15_000).is_empty());
}

#[test]
fn invite_lifecycle_and_retransmits() {
    let mut stx = ServerTransactions::new(100, 32000);
    let target = ResponseTarget::Datagram("192.168.1.1:5060".parse().unwrap());

    // 1. New INVITE
    let outcome = stx.on_request(
        "z9hG4bK-branch1",
        "192.168.1.1:5060",
        "INVITE",
        SipTransport::Udp,
        target.clone(),
        1000,
    );
    let tx_id = match outcome {
        ServerTxRequestOutcome::New { tx_id, kind } => {
            assert_eq!(kind, ServerTxKind::Invite);
            tx_id
        }
        _ => panic!("expected new transaction"),
    };

    // 2. Submit provisional 180 Ringing
    let resp_180 = b"SIP/2.0 180 Ringing\r\n\r\n".to_vec();
    let resp_outcome = stx.on_response(tx_id, 180, resp_180.clone(), 1100);
    assert_eq!(
        resp_outcome,
        ServerTxResponseOutcome::Send {
            target: target.clone(),
            response: resp_180.clone()
        }
    );

    // 3. Retransmitted INVITE returns last response
    let retx = stx.on_request(
        "z9hG4bK-branch1",
        "192.168.1.1:5060",
        "INVITE",
        SipTransport::Udp,
        target.clone(),
        1200,
    );
    assert_eq!(retx, ServerTxRequestOutcome::Replay(resp_180));

    // 4. Submit 200 OK
    let resp_200 = b"SIP/2.0 200 OK\r\n\r\n".to_vec();
    let _ = stx.on_response(tx_id, 200, resp_200, 1300);

    // 5. ACK for 2xx passes to core
    let ack = stx.on_request(
        "z9hG4bK-branch1",
        "192.168.1.1:5060",
        "ACK",
        SipTransport::Udp,
        target,
        1400,
    );
    assert_eq!(ack, ServerTxRequestOutcome::AckToCore);
}

#[test]
fn server_transaction_non_2xx_ack_absorbed() {
    let mut stx = ServerTransactions::new(100, 32000);
    let target = ResponseTarget::Datagram("192.168.1.1:5060".parse().unwrap());

    let outcome = stx.on_request(
        "z9hG4bK-b2",
        "192.168.1.1",
        "INVITE",
        SipTransport::Udp,
        target.clone(),
        1000,
    );
    let tx_id = match outcome {
        ServerTxRequestOutcome::New { tx_id, .. } => tx_id,
        _ => panic!("expected new"),
    };

    // Send 486 Busy Here
    let resp_486 = b"SIP/2.0 486 Busy Here\r\n\r\n".to_vec();
    let _ = stx.on_response(tx_id, 486, resp_486, 1050);

    // ACK arrives -> absorbed by transaction layer
    let ack = stx.on_request(
        "z9hG4bK-b2",
        "192.168.1.1",
        "ACK",
        SipTransport::Udp,
        target,
        1100,
    );
    assert_eq!(ack, ServerTxRequestOutcome::AckAbsorbed);
}

/// A server with one INVITE received at t=0 and the runtime's own 100 sent.
fn ringing_server(transport: SipTransport) -> (ServerTransactions, u64) {
    let mut stx = ServerTransactions::new(16, 32_000);
    let outcome = on_method(&mut stx, "INVITE", transport, 0);
    let ServerTxRequestOutcome::New { tx_id, .. } = outcome else {
        panic!("expected new transaction, got {outcome:?}");
    };
    assert!(sends(stx.on_response(tx_id, 100, b"100".to_vec(), 0)));
    (stx, tx_id)
}

fn on_method(
    stx: &mut ServerTransactions,
    method: &str,
    transport: SipTransport,
    now_ms: u64,
) -> ServerTxRequestOutcome {
    stx.on_request("z9hG4bK-ring", "h", method, transport, server_target(), now_ms)
}

fn server_target() -> ResponseTarget {
    ResponseTarget::Datagram("127.0.0.1:5060".parse().unwrap())
}

fn sends(outcome: ServerTxResponseOutcome) -> bool {
    matches!(outcome, ServerTxResponseOutcome::Send { .. })
}

#[test]
fn inbound_invite_without_a_ringing_response_expires_after_32s() {
    let (mut stx, tx_id) = ringing_server(SipTransport::Udp);
    // The runtime's own 100 does not count as ringing.
    assert!(stx.on_tick(31_999).is_empty());
    assert_eq!(stx.on_tick(32_000), [ServerTxEffect::TimedOut { tx_id }]);
}

#[test]
fn inbound_invite_can_be_answered_after_35s_of_ringing() {
    let (mut stx, tx_id) = ringing_server(SipTransport::Udp);
    assert!(sends(stx.on_response(tx_id, 180, b"180".to_vec(), 1_000)));
    assert!(stx.on_tick(35_000).is_empty());
    assert!(sends(stx.on_response(tx_id, 200, b"200".to_vec(), 35_000)));
}

#[test]
fn each_ringing_response_restarts_the_180s_limit() {
    let (mut stx, tx_id) = ringing_server(SipTransport::Tcp);
    let timed_out = |effects: Vec<ServerTxEffect>| {
        effects.contains(&ServerTxEffect::TimedOut { tx_id: 1 })
    };
    assert_eq!(tx_id, 1);
    stx.on_response(tx_id, 180, b"180".to_vec(), 1_000);
    assert!(!timed_out(stx.on_tick(180_999)));
    stx.on_response(tx_id, 183, b"183".to_vec(), 180_999);
    assert!(!timed_out(stx.on_tick(360_998)));
    assert!(timed_out(stx.on_tick(360_999)));
}

#[test]
fn ringing_never_outlasts_the_absolute_cap() {
    let mut stx = ServerTransactions::new(16, 32_000).with_max_ring_ms(100_000);
    let ServerTxRequestOutcome::New { tx_id, .. } =
        on_method(&mut stx, "INVITE", SipTransport::Udp, 0)
    else {
        panic!("expected new transaction");
    };
    stx.on_response(tx_id, 180, b"180".to_vec(), 1_000);
    stx.on_response(tx_id, 180, b"180".to_vec(), 90_000);
    assert!(!stx.on_tick(99_999).contains(&ServerTxEffect::TimedOut { tx_id }));
    assert!(stx.on_tick(100_000).contains(&ServerTxEffect::TimedOut { tx_id }));
}

#[test]
fn ringing_is_refreshed_every_minute_with_the_last_18x() {
    let (mut stx, tx_id) = ringing_server(SipTransport::Tcp);
    stx.on_response(tx_id, 180, b"180".to_vec(), 0);
    stx.on_response(tx_id, 183, b"183".to_vec(), 10_000);
    // A stray 100 neither replaces the 183 nor restarts the clock.
    stx.on_response(tx_id, 100, b"100".to_vec(), 20_000);
    let refresh = ServerTxEffect::SendResponse {
        tx_id,
        target: server_target(),
        response: b"183".to_vec(),
    };
    assert!(stx.on_tick(69_999).is_empty());
    assert_eq!(stx.on_tick(70_000), std::slice::from_ref(&refresh));
    assert!(stx.on_tick(129_999).is_empty());
    assert_eq!(stx.on_tick(130_000), [refresh]);
}

#[test]
fn a_408_after_expiry_is_retransmitted_and_its_ack_absorbed() {
    let (mut stx, tx_id) = ringing_server(SipTransport::Udp);
    assert_eq!(stx.on_tick(32_000), [ServerTxEffect::TimedOut { tx_id }]);
    assert!(sends(stx.on_response(tx_id, 408, b"408".to_vec(), 32_000)));
    assert_eq!(
        stx.on_tick(32_500),
        [ServerTxEffect::SendResponse {
            tx_id,
            target: server_target(),
            response: b"408".to_vec(),
        }]
    );
    assert_eq!(
        on_method(&mut stx, "ACK", SipTransport::Udp, 32_600),
        ServerTxRequestOutcome::AckAbsorbed
    );
    assert!(stx.on_tick(33_600).is_empty());
    // The handler's late answer changes nothing.
    assert!(!sends(stx.on_response(tx_id, 200, b"200".to_vec(), 33_700)));
}

#[test]
fn an_expired_invite_nobody_answers_is_reported_once_and_then_removed() {
    let (mut stx, tx_id) = ringing_server(SipTransport::Udp);
    assert_eq!(stx.on_tick(32_000), [ServerTxEffect::TimedOut { tx_id }]);
    assert!(stx.on_tick(32_050).is_empty());
    assert_eq!(stx.on_tick(64_000), [ServerTxEffect::Terminated { tx_id }]);
    assert!(stx.is_empty());
}

#[test]
fn a_failure_over_tcp_waits_for_its_ack() {
    let (mut stx, tx_id) = ringing_server(SipTransport::Tcp);
    stx.on_response(tx_id, 486, b"486".to_vec(), 1_000);
    // No retransmission over a reliable transport, but the ACK must still be absorbed.
    assert!(stx.on_tick(5_000).is_empty());
    assert_eq!(
        on_method(&mut stx, "ACK", SipTransport::Tcp, 5_100),
        ServerTxRequestOutcome::AckAbsorbed
    );
    assert_eq!(stx.on_tick(5_100), [ServerTxEffect::Terminated { tx_id }]);

    // Without an ACK, Timer H ends it.
    let (mut stx, tx_id) = ringing_server(SipTransport::Tcp);
    stx.on_response(tx_id, 486, b"486".to_vec(), 1_000);
    assert_eq!(stx.on_tick(33_000), [ServerTxEffect::Terminated { tx_id }]);
}

#[test]
fn an_answer_without_an_ack_is_reported_on_every_transport() {
    for transport in [SipTransport::Udp, SipTransport::Tcp] {
        let (mut stx, tx_id) = ringing_server(transport);
        stx.on_response(tx_id, 200, b"200".to_vec(), 1_000);
        let effects = stx.on_tick(33_000);
        assert_eq!(
            effects,
            [
                ServerTxEffect::AckTimeout { tx_id },
                ServerTxEffect::Terminated { tx_id }
            ],
            "{transport:?}"
        );

        let (mut stx, tx_id) = ringing_server(transport);
        stx.on_response(tx_id, 200, b"200".to_vec(), 1_000);
        stx.on_ack(tx_id);
        assert_eq!(stx.on_tick(33_000), [ServerTxEffect::Terminated { tx_id }]);
    }
}

#[test]
fn a_challenge_over_udp_is_sent_once_per_invite() {
    for (status, repeats) in [(401, 0), (407, 0), (403, 1)] {
        let mut stx = ServerTransactions::new(10, 0);
        let source = "192.0.2.1:5060".parse().unwrap();
        let invite = |stx: &mut ServerTransactions, now_ms| {
            let target = ResponseTarget::Datagram(source);
            stx.on_request("z9hG4bK1", "h", "INVITE", SipTransport::Udp, target, now_ms)
        };
        let ServerTxRequestOutcome::New { tx_id, .. } = invite(&mut stx, 0) else {
            panic!("expected a new transaction");
        };
        stx.on_response(tx_id, status, b"no".to_vec(), 0);
        assert_eq!(stx.on_tick(600).len(), repeats, "{status}");
        // A lost one is still replaced when the INVITE is repeated.
        assert_eq!(invite(&mut stx, 700), ServerTxRequestOutcome::Replay(b"no".to_vec()));
    }
}

#[test]
fn only_a_request_that_opens_a_transaction_counts_as_new() {
    let (stx, _) = ringing_server(SipTransport::Udp);
    let is_new = |branch, method| stx.is_new_request(branch, "h", method);
    assert!(is_new("z9hG4bK-other", "INVITE"));
    assert!(is_new("z9hG4bK-other", "CANCEL"), "an unmatched CANCEL gets a 481 of its own");
    assert!(is_new("z9hG4bK-ring", "OPTIONS"));
    assert!(!is_new("z9hG4bK-ring", "invite"));
    assert!(!is_new("z9hG4bK-ring", "CANCEL"));
    assert!(!is_new("z9hG4bK-other", "ACK"));
}

#[test]
fn a_final_response_is_unconfirmed_until_its_ack() {
    for status in [200, 486] {
        let (mut stx, invite) = ringing_server(SipTransport::Udp);
        assert_eq!(stx.unconfirmed(), 0);
        stx.on_response(invite, status, b"final".to_vec(), 10);
        assert_eq!(stx.unconfirmed(), 1);
        on_method(&mut stx, "ACK", SipTransport::Udp, 20);
        assert_eq!(stx.unconfirmed(), 0, "{status}");
    }
    // Whoever scans for open servers never confirms a challenge.
    let (mut stx, invite) = ringing_server(SipTransport::Udp);
    stx.on_response(invite, 401, b"401".to_vec(), 10);
    assert_eq!(stx.unconfirmed(), 0);
}

#[test]
fn only_an_invite_without_a_final_response_rings() {
    let (mut stx, invite) = ringing_server(SipTransport::Udp);
    on_method(&mut stx, "OPTIONS", SipTransport::Udp, 0);
    assert_eq!(stx.ringing(), [invite]);
    stx.on_response(invite, 180, b"180".to_vec(), 10);
    assert_eq!(stx.ringing(), [invite]);
    stx.on_response(invite, 486, b"486".to_vec(), 20);
    assert_eq!(stx.ringing(), []);
}
