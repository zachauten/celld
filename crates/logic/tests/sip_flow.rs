// Copyright 2026 Deno Land Inc. Apache-2.0 license.

use celld_logic::sip_flow::{
    registration_ttl_s, Drain, DrainStep, Keepalives, Registration, DRAIN_GRACE_MS, KEEPALIVE_MS,
};
use std::net::SocketAddr;

fn addr(text: &str) -> SocketAddr {
    text.parse().unwrap()
}

fn phone(port: u16) -> (SocketAddr, SocketAddr) {
    (addr("0.0.0.0:5060"), SocketAddr::new(addr("198.51.100.7:1").ip(), port))
}

#[test]
fn a_registered_phone_gets_a_packet_every_25_seconds_until_it_expires() {
    let mut keepalives = Keepalives::new(10);
    keepalives.register(phone(1000), 60_000, 0);

    let mut sent = Vec::new();
    for now_ms in (0..=120_000).step_by(1_000) {
        for flow in keepalives.on_tick(now_ms) {
            assert_eq!(flow, phone(1000));
            sent.push(now_ms);
        }
    }
    assert_eq!(sent, [KEEPALIVE_MS, 2 * KEEPALIVE_MS]);
    assert_eq!(keepalives.len(), 0);
}

#[test]
fn registering_again_extends_the_time_without_sending_more_often() {
    let mut keepalives = Keepalives::new(10);
    // Phones behind strict NATs register again every few seconds. That alone keeps
    // the mapping, so the next packet may wait.
    for now_ms in [0, 10_000, 20_000] {
        keepalives.register(phone(1000), 60_000, now_ms);
    }
    assert_eq!(keepalives.len(), 1);
    assert_eq!(keepalives.on_tick(20_000 + KEEPALIVE_MS - 1).len(), 0);
    assert_eq!(keepalives.on_tick(20_000 + KEEPALIVE_MS), [phone(1000)]);
    assert_eq!(keepalives.on_tick(20_000 + 2 * KEEPALIVE_MS), [phone(1000)]);
}

#[test]
fn unregistering_stops_the_packets() {
    let mut keepalives = Keepalives::new(10);
    keepalives.register(phone(1000), 60_000, 0);
    keepalives.register(phone(1000), 0, 1_000);
    assert_eq!(keepalives.len(), 0);
    assert_eq!(keepalives.on_tick(60_000).len(), 0);
}

#[test]
fn a_full_list_turns_new_phones_away_and_keeps_the_known_ones() {
    let mut keepalives = Keepalives::new(2);
    assert!(keepalives.register(phone(1), 60_000, 0));
    assert!(keepalives.register(phone(2), 60_000, 0));
    assert!(!keepalives.register(phone(3), 60_000, 0));
    assert!(keepalives.register(phone(2), 60_000, 10));
    assert_eq!(keepalives.len(), 2);
}

fn registration<'a>(contacts: &'a [&'a str], expires: Option<&'a str>) -> Registration<'a> {
    Registration { contacts, expires }
}

#[test]
fn the_registrar_decides_how_long_a_registration_lasts() {
    let mine = ["<sip:alice@10.0.0.5:5060>"];
    let request = registration(&mine, Some("3600"));
    let granted = |contacts: &[&str], expires| {
        registration_ttl_s(request, registration(contacts, expires))
    };
    // The response lists every phone of the user. Only ours counts.
    let answer = ["<sip:alice@10.9.9.9>;expires=900", "<sip:alice@10.0.0.5:5060>;expires=60"];
    assert_eq!(granted(&answer, None), Some(60));
    assert_eq!(granted(&mine, Some("120")), Some(120));
    assert_eq!(granted(&[], None), Some(3600));
}

#[test]
fn removing_a_registration_ends_it_whatever_else_the_answer_lists() {
    let other = ["<sip:alice@10.9.9.9>;expires=900"];
    let response = registration(&other, None);
    for request in [
        registration(&["*"], Some("0")),
        registration(&["<sip:alice@10.0.0.5>"], Some("0")),
        registration(&["\"Al, ice\" <sip:alice@10.0.0.5>;q=0.5;Expires=0"], Some("600")),
    ] {
        assert_eq!(registration_ttl_s(request, response), Some(0), "{request:?}");
    }
}

#[test]
fn a_registration_without_a_contact_only_asks() {
    let other = ["<sip:alice@10.9.9.9>;expires=900"];
    assert_eq!(registration_ttl_s(registration(&[], None), registration(&other, None)), None);
}

#[test]
fn an_absurd_registration_time_is_capped() {
    let contact = ["<sip:a@10.0.0.5>"];
    let ttl_s = |asked| {
        registration_ttl_s(registration(&contact, Some(asked)), registration(&[], None))
    };
    assert_eq!(ttl_s("99999999999"), Some(86_400));
    assert_eq!(ttl_s("soon"), Some(3_600));
}

#[test]
fn a_node_without_calls_drains_at_once() {
    assert_eq!(Drain::new(240_000, 0).step(0, 0, 0, 0), DrainStep::Done);
}

#[test]
fn a_drain_waits_for_ringing_and_live_calls() {
    let mut drain = Drain::new(240_000, 1_000);
    assert_eq!(drain.step(1, 1, 0, 1_000), DrainStep::Wait);
    assert_eq!(drain.step(0, 1, 0, 200_000), DrainStep::Wait);
    assert_eq!(drain.step(1, 0, 0, 200_000), DrainStep::Wait);
    assert_eq!(drain.step(0, 0, 0, 200_001), DrainStep::Done);
}

#[test]
fn at_the_limit_the_calls_are_ended_once_and_get_a_moment_for_it() {
    let mut drain = Drain::new(240_000, 0);
    assert_eq!(drain.step(1, 1, 0, 239_999), DrainStep::Wait);
    assert_eq!(drain.step(1, 1, 0, 240_000), DrainStep::EndCalls);
    assert_eq!(drain.step(0, 1, 0, 240_050), DrainStep::Wait);
    assert_eq!(drain.step(0, 1, 0, 240_000 + DRAIN_GRACE_MS), DrainStep::Done);

    let mut drain = Drain::new(240_000, 0);
    assert_eq!(drain.step(0, 1, 0, 240_000), DrainStep::EndCalls);
    assert_eq!(drain.step(0, 0, 0, 240_100), DrainStep::Done);
}

#[test]
fn the_last_goodbye_gets_a_moment_to_arrive() {
    let mut drain = Drain::new(240_000, 0);
    assert_eq!(drain.step(0, 1, 1, 1_000), DrainStep::Wait);
    assert_eq!(drain.step(0, 0, 1, 2_000), DrainStep::Wait);
    assert_eq!(drain.step(0, 0, 0, 2_050), DrainStep::Done);

    // A peer that never confirms holds the node for no longer than that.
    let mut drain = Drain::new(240_000, 0);
    assert_eq!(drain.step(0, 0, 1, 2_000), DrainStep::Wait);
    assert_eq!(drain.step(0, 0, 1, 2_000 + DRAIN_GRACE_MS), DrainStep::Done);

    // A call that begins to ring in the meantime counts as before.
    let mut drain = Drain::new(240_000, 0);
    assert_eq!(drain.step(0, 0, 1, 2_000), DrainStep::Wait);
    assert_eq!(drain.step(1, 0, 1, 3_000), DrainStep::Wait);
    assert_eq!(drain.step(0, 0, 1, 100_000), DrainStep::Wait);

    // The goodbyes said at the limit fit into the time after it.
    let mut drain = Drain::new(240_000, 0);
    assert_eq!(drain.step(0, 1, 0, 240_000), DrainStep::EndCalls);
    assert_eq!(drain.step(0, 0, 1, 241_000), DrainStep::Wait);
    assert_eq!(drain.step(0, 0, 1, 240_000 + DRAIN_GRACE_MS), DrainStep::Done);
}
