use celld_logic::sip::{
    ResponseTarget, ServerTransactions, ServerTxEffect, ServerTxKind, ServerTxRequestOutcome,
    ServerTxResponseOutcome, SipTransport, DEFAULT_AUTO_100_TRYING_MS, DEFAULT_T1_MS,
};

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

    // After ACK arrives (stop_retransmit): ticks stop retransmitting,
    // while late INVITE retransmit still replays cached 200 OK during Timer L.
    stx.stop_retransmit(tx_id);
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
