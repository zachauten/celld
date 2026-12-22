use celld_logic::sip::*;

const INVITE: &[u8] = b"INVITE";

fn client_target() -> Hop {
    Hop {
        addr: "10.0.0.1:5060".parse().unwrap(),
        transport: SipTransport::Udp,
        domain: "sip.example.com".into(),
        flow: None,
    }
}

/// Start transaction 7 at t=0.
fn started(method: &str, ring_timeout_ms: Option<u64>) -> ClientTransactions {
    let mut ctx = ClientTransactions::new(100);
    let request = ClientRequest {
        branch: "z9hG4bK-c".into(),
        method: method.into(),
        call_id: "call".into(),
        cseq: 1,
        target: client_target(),
        bytes: method.as_bytes().to_vec(),
        ring_timeout_ms,
        in_dialog: false,
        failover_ms: None,
    };
    ctx.start(7, request, 0).unwrap();
    ctx
}

fn receive(
    ctx: &mut ClientTransactions,
    method: &str,
    status: u16,
    to_tag: &str,
    now_ms: u64,
) -> (ClientTxResponseOutcome, Option<ClientTxEffect>) {
    let response = format!("{status}/{to_tag}").into_bytes();
    ctx.on_response("z9hG4bK-c", method, status, to_tag, response, now_ms)
}

fn invite_cancel() -> ClientTxEffect {
    ClientTxEffect::SendCancel {
        target: client_target(),
        invite: INVITE.to_vec(),
    }
}

fn discard(response: &str, bye: bool) -> ClientTxEffect {
    ClientTxEffect::DiscardAnswer {
        tx_id: 7,
        target: client_target(),
        invite: INVITE.to_vec(),
        response: response.as_bytes().to_vec(),
        bye,
    }
}

const TIMEOUT: ClientTxEffect = ClientTxEffect::Timeout { tx_id: 7 };
const TERMINATED: ClientTxEffect = ClientTxEffect::Terminated { tx_id: 7 };

fn without_retransmits(effects: Vec<ClientTxEffect>) -> Vec<ClientTxEffect> {
    effects
        .into_iter()
        .filter(|e| !matches!(e, ClientTxEffect::SendRequest { .. }))
        .collect()
}

#[test]
fn a_non_invite_gets_its_final_response() {
    let mut ctx = started("OPTIONS", None);
    assert_eq!(
        receive(&mut ctx, "OPTIONS", 200, "t", 100),
        (
            ClientTxResponseOutcome::Final {
                tx_id: 7,
                response: b"200/t".to_vec()
            },
            None
        )
    );
}

#[test]
fn a_branch_in_use_is_refused() {
    let mut ctx = started("OPTIONS", None);
    let request = ClientRequest {
        branch: "z9hG4bK-c".into(),
        method: "OPTIONS".into(),
        call_id: "other".into(),
        cseq: 1,
        target: client_target(),
        bytes: Vec::new(),
        ring_timeout_ms: None,
        in_dialog: false,
        failover_ms: None,
    };
    assert!(ctx.start(8, request, 0).is_err());
    assert_eq!(ctx.len(), 1);
}

#[test]
fn outbound_invite_can_be_answered_after_35s_of_ringing() {
    let mut ctx = started("INVITE", None);
    receive(&mut ctx, "INVITE", 180, "t", 1_000);
    assert!(ctx.on_tick(35_000).is_empty());
    let (outcome, effect) = receive(&mut ctx, "INVITE", 200, "t", 35_000);
    assert!(matches!(outcome, ClientTxResponseOutcome::Final { tx_id: 7, .. }));
    assert_eq!(effect, None);
}

#[test]
fn outbound_invite_without_any_response_times_out_after_32s() {
    let mut ctx = started("INVITE", None);
    assert_eq!(without_retransmits(ctx.on_tick(31_999)), []);
    assert_eq!(without_retransmits(ctx.on_tick(32_000)), [TIMEOUT]);
    // Nothing answered, so there is nothing to CANCEL, and the INVITE is not resent.
    assert!(ctx.on_tick(40_000).is_empty());
    assert_eq!(ctx.on_tick(64_000), [TERMINATED]);
}

#[test]
fn each_outbound_ringing_response_restarts_the_180s_limit() {
    let mut ctx = started("INVITE", None);
    receive(&mut ctx, "INVITE", 100, "", 1_000);
    receive(&mut ctx, "INVITE", 180, "t", 100_000);
    // A 100 only says a proxy is there, so it does not restart the limit.
    receive(&mut ctx, "INVITE", 100, "", 200_000);
    assert!(ctx.on_tick(279_999).is_empty());
    // Expiry reports the timeout and also stops the far end ringing.
    assert_eq!(ctx.on_tick(280_000), [TIMEOUT, invite_cancel()]);
    assert_eq!(ctx.on_tick(312_000), [TERMINATED]);
}

#[test]
fn ring_timeout_overrides_the_limit_and_is_not_restarted() {
    let mut ctx = started("INVITE", Some(20_000));
    receive(&mut ctx, "INVITE", 180, "t", 15_000);
    assert!(ctx.on_tick(19_999).is_empty());
    assert_eq!(ctx.on_tick(20_000), [TIMEOUT, invite_cancel()]);

    let mut ctx = started("INVITE", Some(400_000));
    receive(&mut ctx, "INVITE", 180, "t", 1_000);
    assert!(ctx.on_tick(399_999).is_empty());

    // It never extends the wait for a first response.
    let mut ctx = started("INVITE", Some(400_000));
    assert_eq!(without_retransmits(ctx.on_tick(32_000)), [TIMEOUT]);
}

#[test]
fn cancel_waits_for_the_first_provisional() {
    let mut ctx = started("INVITE", None);
    assert_eq!(ctx.cancel(7, 100), None);
    // The INVITE may have been lost, so it is still retransmitted.
    assert_eq!(ctx.on_tick(500).len(), 1);
    assert_eq!(
        receive(&mut ctx, "INVITE", 180, "t", 600),
        (ClientTxResponseOutcome::Absorbed, Some(invite_cancel()))
    );
    // Only once.
    assert_eq!(receive(&mut ctx, "INVITE", 180, "t", 700).1, None);
    assert_eq!(ctx.cancel(7, 800), None);
}

#[test]
fn cancel_after_a_provisional_is_immediate_and_waits_32s_for_the_487() {
    let mut ctx = started("INVITE", None);
    receive(&mut ctx, "INVITE", 180, "t", 1_000);
    assert_eq!(ctx.cancel(7, 2_000), Some(invite_cancel()));
    // Further ringing does not extend it.
    receive(&mut ctx, "INVITE", 180, "t", 3_000);
    assert!(ctx.on_tick(33_999).is_empty());
    // The caller already knows, so there is no timeout to report.
    assert_eq!(ctx.on_tick(34_000), [TERMINATED]);
}

#[test]
fn a_487_after_cancel_is_acked_but_not_delivered() {
    let mut ctx = started("INVITE", None);
    receive(&mut ctx, "INVITE", 180, "t", 1_000);
    ctx.cancel(7, 2_000);
    let (outcome, effect) = receive(&mut ctx, "INVITE", 487, "t", 2_100);
    assert_eq!(outcome, ClientTxResponseOutcome::Absorbed);
    assert!(matches!(effect, Some(ClientTxEffect::SendAck { .. })));
}

#[test]
fn a_200_after_cancel_is_discarded_with_a_bye() {
    let mut ctx = started("INVITE", None);
    receive(&mut ctx, "INVITE", 180, "t", 1_000);
    ctx.cancel(7, 2_000);
    assert_eq!(
        receive(&mut ctx, "INVITE", 200, "t", 2_100),
        (ClientTxResponseOutcome::Absorbed, Some(discard("200/t", true)))
    );
    // The peer repeats the 200 until it sees the ACK. One BYE is enough.
    assert_eq!(receive(&mut ctx, "INVITE", 200, "t", 2_600).1, Some(discard("200/t", false)));
}

#[test]
fn a_200_after_a_timeout_is_discarded_with_a_bye() {
    let mut ctx = started("INVITE", None);
    assert_eq!(without_retransmits(ctx.on_tick(32_000)), [TIMEOUT]);
    assert_eq!(
        receive(&mut ctx, "INVITE", 200, "t", 40_000),
        (ClientTxResponseOutcome::Absorbed, Some(discard("200/t", true)))
    );
}

#[test]
fn a_200_from_a_second_fork_is_discarded_with_a_bye() {
    let mut ctx = started("INVITE", None);
    let (first, _) = receive(&mut ctx, "INVITE", 200, "one", 1_000);
    assert!(matches!(first, ClientTxResponseOutcome::Final { .. }));
    assert_eq!(
        receive(&mut ctx, "INVITE", 200, "two", 1_100),
        (ClientTxResponseOutcome::Absorbed, Some(discard("200/two", true)))
    );
}

#[test]
fn a_repeated_200_resends_the_stored_ack() {
    let mut ctx = started("INVITE", None);
    receive(&mut ctx, "INVITE", 200, "t", 1_000);
    // Not acknowledged by the application yet: nothing to resend.
    assert_eq!(
        receive(&mut ctx, "INVITE", 200, "t", 1_500),
        (ClientTxResponseOutcome::Absorbed, None)
    );
    // An ACK for another call or another fork does not match.
    ctx.on_app_ack("other", 1, "t", client_target(), b"no".to_vec());
    ctx.on_app_ack("call", 2, "t", client_target(), b"no".to_vec());
    ctx.on_app_ack("call", 1, "x", client_target(), b"no".to_vec());
    ctx.on_app_ack("call", 1, "t", client_target(), b"ACK".to_vec());
    assert_eq!(
        receive(&mut ctx, "INVITE", 200, "t", 2_500),
        (
            ClientTxResponseOutcome::Absorbed,
            Some(ClientTxEffect::SendRequest {
                target: client_target(),
                request: b"ACK".to_vec()
            })
        )
    );
    assert!(ctx.on_tick(32_999).is_empty());
    assert_eq!(ctx.on_tick(33_000), [TERMINATED]);
}

#[test]
fn an_answer_nobody_collected_is_discarded_on_cancel() {
    // The 200 raced the caller going away.
    let mut ctx = started("INVITE", None);
    receive(&mut ctx, "INVITE", 200, "t", 1_000);
    assert_eq!(ctx.cancel(7, 1_100), Some(discard("200/t", true)));
    assert_eq!(ctx.cancel(7, 1_200), None);

    // Once the application has sent its ACK, the call is its own to end.
    let mut ctx = started("INVITE", None);
    receive(&mut ctx, "INVITE", 200, "t", 1_000);
    ctx.on_app_ack("call", 1, "t", client_target(), b"ACK".to_vec());
    assert_eq!(ctx.cancel(7, 1_100), None);
}

#[test]
fn a_late_provisional_does_not_reopen_an_answered_call() {
    let mut ctx = started("INVITE", None);
    receive(&mut ctx, "INVITE", 200, "t", 1_000);
    assert_eq!(
        receive(&mut ctx, "INVITE", 180, "t", 1_100),
        (ClientTxResponseOutcome::Absorbed, None)
    );
    assert_eq!(ctx.on_tick(33_000), [TERMINATED]);
}

#[test]
fn a_non_invite_cannot_be_cancelled_and_reports_its_timeout() {
    let mut ctx = started("OPTIONS", None);
    assert_eq!(ctx.cancel(7, 100), None);
    assert_eq!(without_retransmits(ctx.on_tick(32_000)), [TIMEOUT, TERMINATED]);
    assert!(ctx.is_empty());
}

#[test]
fn giving_up_a_reinvite_does_not_end_its_call() {
    let mut ctx = ClientTransactions::new(100);
    let request = ClientRequest {
        branch: "z9hG4bK-c".into(),
        method: "INVITE".into(),
        call_id: "call".into(),
        cseq: 2,
        target: client_target(),
        bytes: INVITE.to_vec(),
        ring_timeout_ms: None,
        in_dialog: true,
        failover_ms: None,
    };
    ctx.start(7, request, 0).unwrap();
    receive(&mut ctx, "INVITE", 100, "", 100);
    ctx.cancel(7, 1_000);
    assert_eq!(receive(&mut ctx, "INVITE", 200, "t", 1_100).1, Some(discard("200/t", false)));
}

#[test]
fn a_cancel_outlives_a_short_ring_timeout() {
    let mut ctx = started("INVITE", Some(5_000));
    assert_eq!(ctx.cancel(7, 4_900), None);
    assert_eq!(without_retransmits(ctx.on_tick(5_000)), []);
    // The phone wakes up slowly, and has to stop ringing.
    assert_eq!(receive(&mut ctx, "INVITE", 180, "t", 6_000).1, Some(invite_cancel()));
}

#[test]
fn a_non_invite_is_repeated_slowly_after_a_100() {
    let mut ctx = started("OPTIONS", None);
    receive(&mut ctx, "OPTIONS", 100, "", 100);
    assert!(ctx.on_tick(4_099).is_empty());
    assert_eq!(ctx.on_tick(4_100).len(), 1);
    assert!(ctx.on_tick(8_099).is_empty());
    assert_eq!(ctx.on_tick(8_100).len(), 1);
}

#[test]
fn a_peer_cannot_make_us_answer_endless_forks() {
    let mut ctx = started("INVITE", None);
    let sent = (0..100)
        .filter(|n| receive(&mut ctx, "INVITE", 200, &format!("fork-{n}"), 1_000).1.is_some())
        .count();
    assert_eq!(sent, 15);
}

#[test]
fn a_silent_server_is_reported_once_and_can_be_given_up() {
    for method in ["INVITE", "OPTIONS"] {
        let mut ctx = ClientTransactions::new(100);
        let request = ClientRequest {
            branch: "z9hG4bK-c".into(),
            method: method.into(),
            call_id: "call".into(),
            cseq: 1,
            target: client_target(),
            bytes: method.as_bytes().to_vec(),
            ring_timeout_ms: None,
            in_dialog: false,
            failover_ms: Some(8_000),
        };
        ctx.start(7, request, 0).unwrap();
        assert_eq!(without_retransmits(ctx.on_tick(7_999)), []);
        assert_eq!(
            without_retransmits(ctx.on_tick(8_000)),
            [ClientTxEffect::Unanswered { tx_id: 7 }]
        );
        assert!(ctx.is_unanswered(7));
        assert_eq!(ctx.abandon(7, 8_000), None);
        assert_eq!(ctx.on_tick(8_050).contains(&TERMINATED), method == "OPTIONS");
        if method == "INVITE" {
            // The slow server wakes up after all. Its call must not stay open.
            let (outcome, effect) = receive(&mut ctx, "INVITE", 200, "late", 9_000);
            assert_eq!(outcome, ClientTxResponseOutcome::Absorbed);
            assert_eq!(effect, Some(discard("200/late", true)));
        }
    }
}

#[test]
fn any_response_stops_the_failover_timer() {
    let mut ctx = ClientTransactions::new(100);
    let request = ClientRequest {
        branch: "z9hG4bK-c".into(),
        method: "INVITE".into(),
        call_id: "call".into(),
        cseq: 1,
        target: client_target(),
        bytes: INVITE.to_vec(),
        ring_timeout_ms: None,
        in_dialog: false,
        failover_ms: Some(8_000),
    };
    ctx.start(7, request, 0).unwrap();
    receive(&mut ctx, "INVITE", 100, "", 7_000);
    assert!(!ctx.is_unanswered(7));
    assert_eq!(ctx.on_tick(8_000), []);
}

#[test]
fn an_invite_rings_until_its_final_response() {
    let mut ctx = started("INVITE", None);
    assert_eq!(ctx.ringing(), 1);
    receive(&mut ctx, "INVITE", 180, "a", 10);
    assert_eq!(ctx.ringing(), 1);
    receive(&mut ctx, "INVITE", 200, "a", 20);
    assert_eq!(ctx.ringing(), 0);
    assert_eq!(started("BYE", None).ringing(), 0);
}

#[test]
fn a_bye_is_unconfirmed_until_its_response() {
    let mut ctx = started("BYE", None);
    assert_eq!(ctx.unconfirmed(), 1);
    receive(&mut ctx, "BYE", 200, "a", 10);
    assert_eq!(ctx.unconfirmed(), 0);
    assert_eq!(started("INVITE", None).unconfirmed(), 0);
}

#[test]
fn a_cancelled_invite_rings_until_the_far_end_confirms() {
    let mut ctx = started("INVITE", None);
    receive(&mut ctx, "INVITE", 180, "a", 10);
    ctx.cancel(7, 20);
    assert_eq!(ctx.ringing(), 1);
    receive(&mut ctx, "INVITE", 487, "a", 30);
    assert_eq!(ctx.ringing(), 0);

    // A server that never reacted cannot be told, so nothing is left to wait for.
    let mut ctx = started("INVITE", None);
    ctx.cancel(7, 20);
    assert_eq!(ctx.ringing(), 0);
}
