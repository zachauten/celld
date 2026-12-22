// Copyright 2026 Deno Land Inc. Apache-2.0 license.

use celld_logic::sip_admission::*;
use std::net::{IpAddr, Ipv4Addr};

fn ip(value: &str) -> IpAddr {
    value.parse().unwrap()
}

fn list(value: &str) -> Vec<Cidr> {
    Cidr::parse_list(value).unwrap()
}

fn small() -> AdmissionConfig {
    AdmissionConfig {
        trusted: list("198.51.100.0/24"),
        source_rate: 10,
        source_burst: 5,
        max_sources: 100,
        max_transactions: 100,
        max_dispatches: 40,
        max_connections: 8,
        max_connections_per_source: 2,
        ..Default::default()
    }
}

fn accepts(admission: &mut Admission, source: &str, now_ms: u64) -> bool {
    matches!(admission.on_message(ip(source), now_ms), MessageDecision::Accept(_))
}

fn dropped(admission: &Admission, reason: DropReason) -> u64 {
    let stats = admission.stats();
    stats.dropped.iter().find(|(r, _)| *r == reason).unwrap().1
}

#[test]
fn ranges_match_their_own_addresses() {
    let [v4, v6, host, all] = list("10.0.0.0/8, 2001:db8::/32, 192.0.2.1, 0.0.0.0/0")[..] else {
        panic!("expected four ranges");
    };
    assert!(v4.contains(ip("10.255.0.1")) && !v4.contains(ip("11.0.0.1")));
    // A dual-stack socket reports IPv4 peers in this form.
    assert!(v4.contains(ip("::ffff:10.1.2.3")));
    assert!(v6.contains(ip("2001:db8:1::9")) && !v6.contains(ip("2001:db9::1")));
    assert!(host.contains(ip("192.0.2.1")) && !host.contains(ip("192.0.2.2")));
    assert!(all.contains(ip("8.8.8.8")) && !all.contains(ip("2001:db8::1")));
    assert!(list("::/0")[0].contains(ip("2001:db8::1")));
    assert!(list(" , ").is_empty());
    for bad in ["10.0.0.0/33", "10.0.0.1/8", "10.0.0/8", "example.com", "::/129", "10.0.0.0/"] {
        assert!(Cidr::parse_list(bad).is_err(), "{bad} was accepted");
    }
}

#[test]
fn deny_beats_trusted_and_an_allow_list_excludes_the_rest() {
    let mut admission = Admission::new(AdmissionConfig {
        allow: list("203.0.113.0/24"),
        deny: list("198.51.100.66,203.0.113.66"),
        ..small()
    });
    assert!(accepts(&mut admission, "203.0.113.1", 0));
    assert!(accepts(&mut admission, "198.51.100.1", 0), "trusted needs no allow entry");
    for source in ["198.51.100.66", "203.0.113.66", "8.8.8.8"] {
        assert_eq!(admission.on_message(ip(source), 0), MessageDecision::Denied);
        assert_eq!(admission.open_connection(ip(source)), Err(DropReason::Denied));
    }
    assert_eq!(dropped(&admission, DropReason::Denied), 6);
}

#[test]
fn a_source_gets_its_burst_and_then_its_rate() {
    let mut admission = Admission::new(small());
    for _ in 0..5 {
        assert!(accepts(&mut admission, "192.0.2.1", 0));
    }
    assert_eq!(
        admission.on_message(ip("192.0.2.1"), 0),
        MessageDecision::RateLimited { retry_after_ms: 100 }
    );
    assert!(accepts(&mut admission, "192.0.2.2", 0), "another source is not affected");
    assert!(!accepts(&mut admission, "192.0.2.1", 99));
    assert!(accepts(&mut admission, "192.0.2.1", 100));
    // Idle time never saves up more than one burst.
    let later = 1_000_000_000;
    let accepted = (0..20).filter(|_| accepts(&mut admission, "192.0.2.1", later)).count();
    assert_eq!(accepted, 5);
    // Trusted sources have no such limit.
    assert!((0..1000).all(|_| accepts(&mut admission, "198.51.100.1", 0)));
}

#[test]
fn one_ipv6_customer_is_one_source() {
    let mut admission = Admission::new(small());
    let accepted = (0..50)
        .filter(|n| accepts(&mut admission, &format!("2001:db8:1:2::{n}"), 0))
        .count();
    assert_eq!(accepted, 5);
    assert!(accepts(&mut admission, "2001:db8:1:3::1", 0));
}

#[test]
fn a_new_fake_source_per_packet_keeps_the_tables_bounded() {
    let mut admission = Admission::new(small());
    admission.on_auth_result(ip("192.0.2.9"), true, 0);
    for n in 0..100_000u32 {
        admission.on_message(Ipv4Addr::from_bits(0x0b00_0000 + n).into(), u64::from(n));
        // A source that keeps talking is not forgotten in the middle of a flood.
        if n % 25 == 0 {
            assert_eq!(
                admission.on_message(ip("192.0.2.9"), u64::from(n) * 10),
                MessageDecision::Accept(SourceClass::Authenticated)
            );
        }
    }
    assert!(admission.stats().sources <= 100);
}

#[test]
fn strangers_cannot_use_the_reserved_capacity() {
    let mut admission = Admission::new(small());
    for _ in 0..30 {
        assert_eq!(admission.check_request(SourceClass::Unknown, 1), Ok(()));
        admission.open_transaction(SourceClass::Unknown, 1);
        admission.open_dispatch(SourceClass::Unknown);
    }
    assert_eq!(
        admission.check_request(SourceClass::Unknown, 1),
        Err(DropReason::DispatchesFull)
    );
    for class in [SourceClass::Trusted, SourceClass::Authenticated, SourceClass::InCall] {
        assert_eq!(admission.check_request(class, 1), Ok(()));
    }
    for _ in 0..30 {
        admission.close_dispatch(SourceClass::Unknown);
    }
    // 30 slots are still open, and 75 of 100 are for everyone.
    assert_eq!(admission.check_request(SourceClass::Unknown, 45), Ok(()));
    assert_eq!(
        admission.check_request(SourceClass::Unknown, 46),
        Err(DropReason::TransactionsFull)
    );
    assert_eq!(admission.check_request(SourceClass::Trusted, 70), Ok(()));
    assert_eq!(
        admission.check_request(SourceClass::Trusted, 71),
        Err(DropReason::TransactionsFull)
    );
}

#[test]
fn a_large_request_takes_more_slots() {
    assert_eq!(transaction_slots(600), 1);
    assert_eq!(transaction_slots(65_535), 64);
}

#[test]
fn authentication_lasts_an_hour_and_ends_with_a_bad_password() {
    let mut admission = Admission::new(small());
    let source = ip("192.0.2.1");
    let authenticated = MessageDecision::Accept(SourceClass::Authenticated);
    let unknown = MessageDecision::Accept(SourceClass::Unknown);
    assert_eq!(admission.on_message(source, 0), unknown);
    admission.on_auth_result(source, true, 0);
    assert_eq!(admission.on_message(source, 3_599_999), authenticated);
    assert_eq!(admission.on_message(source, 3_600_000), unknown);

    admission.on_auth_result(source, true, 4_000_000);
    admission.on_auth_result(source, false, 4_000_000);
    // Ten messages' worth of a five-message burst: five more, plus the next one.
    assert_eq!(
        admission.on_message(source, 4_000_000),
        MessageDecision::RateLimited { retry_after_ms: 600 }
    );
    assert_eq!(admission.on_message(source, 4_000_600), unknown);
    // The debt is bounded, so a mistake never locks a phone out for long.
    for _ in 0..1000 {
        admission.on_auth_result(source, false, 4_000_600);
    }
    assert_eq!(admission.on_message(source, 4_001_200), unknown);
}

#[test]
fn connections_are_limited_per_source_and_in_total() {
    let mut admission = Admission::new(small());
    let open = |admission: &mut Admission, source: &str| admission.open_connection(ip(source));
    let full = Err(DropReason::ConnectionsFull);
    assert_eq!(open(&mut admission, "192.0.2.1"), Ok(()));
    assert_eq!(open(&mut admission, "192.0.2.1"), Ok(()));
    assert_eq!(open(&mut admission, "192.0.2.1"), full);
    admission.close_connection(ip("192.0.2.1"));
    assert_eq!(open(&mut admission, "192.0.2.1"), Ok(()));
    for n in 2..6 {
        assert_eq!(open(&mut admission, &format!("192.0.2.{n}")), Ok(()));
    }
    // Two of eight are kept for trusted networks.
    assert_eq!(open(&mut admission, "192.0.2.9"), full);
    assert_eq!(open(&mut admission, "198.51.100.1"), Ok(()));
    assert_eq!(open(&mut admission, "198.51.100.1"), Ok(()));
    assert_eq!(open(&mut admission, "198.51.100.1"), full);
    assert_eq!(admission.stats().connections, 8);
}

#[test]
fn active_calls_are_bounded_and_expire() {
    let mut calls = ActiveCalls::new(3);
    for n in 0..5u64 {
        calls.insert(&format!("call-{n}"), "tag", n);
        calls.insert(&format!("call-{n}"), "tag", n);
    }
    assert_eq!(calls.len(), 3);
    assert!(!calls.contains("call-1", "tag") && calls.contains("call-2", "tag"));
    assert!(!calls.contains("call-2", "guess"));
    calls.remove("call-2", "tag");
    calls.remove("call-2", "tag");
    assert_eq!(calls.len(), 2);
    calls.insert("next-day", "tag", 24 * 3_600_000 + 3);
    assert!(!calls.contains("call-3", "tag") && calls.contains("call-4", "tag"));
}
