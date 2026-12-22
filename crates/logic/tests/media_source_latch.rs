// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Who may send audio into a call, and who gets ours back.

use celld_logic::media::{
    MediaCodec, MediaDirection, RTP_SILENCE_BEFORE_MOVE_MS, RtpArrival, SourceLatch, SourcePolicy,
    SrtpMode, negotiate_offer, parse_sdp, parse_signaling_ip,
};
use std::net::SocketAddr;

const SDP: &str = "198.51.100.2:4000";
const SIGNALING: &str = "203.0.113.7";
const NATTED: &str = "203.0.113.7:61000";
const ATTACKER: &str = "192.0.2.66:4000";
const PEER_SSRC: u32 = 0x1111;
const OTHER_SSRC: u32 = 0x2222;

fn addr(s: &str) -> SocketAddr {
    s.parse().unwrap()
}

fn policy(sdp: &str) -> SourcePolicy {
    SourcePolicy {
        sdp: Some(addr(sdp)),
        signaling_ip: Some(SIGNALING.parse().unwrap()),
        ..SourcePolicy::default()
    }
}

fn rtp(src: &str, ssrc: u32, sequence: u16) -> RtpArrival {
    RtpArrival {
        src: addr(src),
        ssrc,
        sequence,
        authenticated: false,
    }
}

fn srtp(src: &str, ssrc: u32, sequence: u16) -> RtpArrival {
    RtpArrival {
        authenticated: true,
        ..rtp(src, ssrc, sequence)
    }
}

/// A latch locked to `src` by packet 100 at t=0.
fn locked_to(src: &str) -> SourceLatch {
    let mut latch = SourceLatch::new(policy(SDP));
    assert!(latch.accept_rtp(rtp(src, PEER_SSRC, 100), 0));
    assert_eq!(latch.locked_addr(), Some(addr(src)));
    latch
}

#[test]
fn before_locking_only_the_negotiated_sources_are_heard() {
    let mut latch = SourceLatch::new(policy(SDP));
    assert!(!latch.accept_rtp(rtp(ATTACKER, PEER_SSRC, 1), 0));
    // The SDP address is exact: another port on that host is somebody else.
    assert!(!latch.accept_rtp(rtp("198.51.100.2:4001", PEER_SSRC, 1), 0));
    assert_eq!(latch.locked_addr(), None);

    assert!(latch.accept_rtp(rtp(SDP, PEER_SSRC, 1), 0));
    assert_eq!(latch.locked_addr(), Some(addr(SDP)));

    // A NAT picks the port, so any port will do on the signalling address.
    locked_to(NATTED);
}

#[test]
fn with_no_known_address_nothing_is_heard() {
    let mut latch = SourceLatch::new(SourcePolicy::default());
    assert!(!latch.accept_rtp(rtp(SDP, PEER_SSRC, 1), 0));
    assert_eq!(latch.locked_addr(), None);
}

#[test]
fn any_source_widens_only_the_first_lock() {
    let mut latch = SourceLatch::new(SourcePolicy {
        any_source: true,
        ..policy(SDP)
    });
    assert!(latch.accept_rtp(rtp("192.0.2.10:9000", PEER_SSRC, 1), 0));
    assert!(!latch.accept_rtp(rtp(ATTACKER, OTHER_SSRC, 1), 5));
    assert!(!latch.accept_rtp(rtp(SDP, OTHER_SSRC, 1), 10));
    assert_eq!(latch.locked_addr(), Some(addr("192.0.2.10:9000")));
}

#[test]
fn any_sdp_port_covers_peers_that_send_from_another_port() {
    let mut latch = SourceLatch::new(SourcePolicy {
        any_sdp_port: true,
        ..policy(SDP)
    });
    assert!(!latch.accept_rtp(rtp(ATTACKER, PEER_SSRC, 1), 0));
    assert!(latch.accept_rtp(rtp("198.51.100.2:7777", PEER_SSRC, 1), 0));
}

#[test]
fn a_locked_latch_refuses_other_sources() {
    let mut latch = locked_to(SDP);
    // Even the right SSRC and sequence cannot take over while the peer is talking.
    assert!(!latch.accept_rtp(rtp(ATTACKER, PEER_SSRC, 101), 20));
    // Nor can another port on the signalling address.
    assert!(!latch.accept_rtp(rtp(NATTED, OTHER_SSRC, 1), 20));
    assert!(latch.accept_rtp(rtp(SDP, PEER_SSRC, 101), 20));
    assert_eq!(latch.locked_addr(), Some(addr(SDP)));
}

#[test]
fn the_locked_source_may_start_a_new_stream() {
    let mut latch = locked_to(SDP);
    assert!(latch.accept_rtp(rtp(SDP, OTHER_SSRC, 40_000), 20));
    // The move rule now follows the new stream, not the old one.
    let later = 20 + RTP_SILENCE_BEFORE_MOVE_MS;
    assert!(!latch.accept_rtp(rtp(NATTED, PEER_SSRC, 101), later));
    assert!(latch.accept_rtp(rtp(NATTED, OTHER_SSRC, 40_001), later));
}

#[test]
fn a_silent_peer_may_reappear_elsewhere_with_the_same_stream() {
    let silent = RTP_SILENCE_BEFORE_MOVE_MS;
    let mut latch = locked_to(SDP);
    assert!(!latch.accept_rtp(rtp(ATTACKER, PEER_SSRC, 101), silent - 1));
    assert!(!latch.accept_rtp(rtp(ATTACKER, OTHER_SSRC, 101), silent));
    // Not a continuation: a repeat, a packet from the past, a jump too far ahead.
    assert!(!latch.accept_rtp(rtp(ATTACKER, PEER_SSRC, 100), silent));
    assert!(!latch.accept_rtp(rtp(ATTACKER, PEER_SSRC, 99), silent));
    assert!(!latch.accept_rtp(rtp(ATTACKER, PEER_SSRC, 20_000), silent));

    let moved = "198.51.100.9:5555";
    assert!(latch.accept_rtp(rtp(moved, PEER_SSRC, 101), silent));
    assert_eq!(latch.locked_addr(), Some(addr(moved)));
    assert!(!latch.accept_rtp(rtp(SDP, PEER_SSRC, 102), silent + 20));
}

#[test]
fn a_silent_peer_may_reappear_across_a_sequence_wrap() {
    let mut latch = SourceLatch::new(policy(SDP));
    assert!(latch.accept_rtp(rtp(SDP, PEER_SSRC, 65_535), 0));
    assert!(latch.accept_rtp(rtp(NATTED, PEER_SSRC, 3), RTP_SILENCE_BEFORE_MOVE_MS));
}

#[test]
fn rejected_packets_do_not_count_as_the_peer_talking() {
    let mut latch = locked_to(SDP);
    for t in (0..RTP_SILENCE_BEFORE_MOVE_MS).step_by(20) {
        assert!(!latch.accept_rtp(rtp(ATTACKER, OTHER_SSRC, 1), t));
    }
    assert!(latch.accept_rtp(rtp(NATTED, PEER_SSRC, 101), RTP_SILENCE_BEFORE_MOVE_MS));
}

#[test]
fn authenticated_packets_lock_and_move_from_anywhere() {
    let moved = "192.0.2.10:9000";
    let mut latch = SourceLatch::new(policy(SDP));
    assert!(latch.accept_rtp(srtp("192.0.2.9:1", PEER_SSRC, 100), 0));
    assert!(latch.accept_rtp(srtp(moved, PEER_SSRC, 101), 20));
    assert_eq!(latch.locked_addr(), Some(addr(moved)));
}

#[test]
fn a_late_authenticated_packet_is_heard_but_does_not_move_the_latch_back() {
    let moved = "192.0.2.10:9000";
    let mut latch = locked_to(SDP);
    assert!(latch.accept_rtp(srtp(moved, PEER_SSRC, 102), 20));
    assert!(latch.accept_rtp(srtp(SDP, PEER_SSRC, 101), 21));
    assert_eq!(latch.locked_addr(), Some(addr(moved)));
}

#[test]
fn renegotiating_the_same_address_keeps_the_lock() {
    // The lock is on a NATted address, which never equals the SDP one.
    let mut latch = locked_to(NATTED);
    latch.renegotiate(policy(SDP), 20);
    assert_eq!(latch.locked_addr(), Some(addr(NATTED)));
    assert!(!latch.accept_rtp(rtp("203.0.113.7:5", OTHER_SSRC, 1), 25));
    assert!(!latch.accept_rtp(rtp(ATTACKER, OTHER_SSRC, 1), 25));
    assert!(latch.accept_rtp(rtp(NATTED, PEER_SSRC, 101), 25));
}

#[test]
fn renegotiating_to_where_the_peer_already_is_keeps_the_lock() {
    let mut latch = locked_to(NATTED);
    latch.renegotiate(policy(NATTED), 20);
    assert_eq!(latch.locked_addr(), Some(addr(NATTED)));
}

#[test]
fn a_new_address_reopens_the_latch_to_the_negotiated_sources_only() {
    let mut latch = locked_to(SDP);
    let new_sdp = "198.51.100.2:6000";
    latch.renegotiate(policy(new_sdp), 20);
    assert_eq!(latch.locked_addr(), None);
    assert!(!latch.accept_rtp(rtp(ATTACKER, PEER_SSRC, 101), 25));
    assert!(latch.accept_rtp(rtp(new_sdp, OTHER_SSRC, 1), 25));
    assert_eq!(latch.locked_addr(), Some(addr(new_sdp)));
}

#[test]
fn packets_in_flight_from_the_old_port_do_not_win_the_reopened_latch() {
    // Both ports are on the signalling address, so only the timing tells them apart.
    let new = "203.0.113.7:62000";
    let mut latch = locked_to(NATTED);
    latch.renegotiate(policy("198.51.100.2:6000"), 20);
    assert!(!latch.accept_rtp(rtp(NATTED, PEER_SSRC, 101), 25));
    assert!(latch.accept_rtp(rtp(new, OTHER_SSRC, 1), 60));
    assert_eq!(latch.locked_addr(), Some(addr(new)));
}

#[test]
fn a_peer_that_never_left_its_old_port_is_heard_again() {
    let mut latch = locked_to(NATTED);
    let new_sdp = "198.51.100.2:6000";
    latch.renegotiate(policy(new_sdp), 0);
    let later = RTP_SILENCE_BEFORE_MOVE_MS;
    assert!(!latch.accept_rtp(rtp(NATTED, PEER_SSRC, 150), later - 1));
    assert!(latch.accept_rtp(rtp(NATTED, PEER_SSRC, 151), later));
    // It holds the latch only until the address the peer promised comes alive.
    assert!(!latch.accept_rtp(rtp("203.0.113.7:62000", OTHER_SSRC, 1), later + 1));
    assert!(latch.accept_rtp(rtp(new_sdp, OTHER_SSRC, 1), later + 2));
    assert!(!latch.accept_rtp(rtp(NATTED, PEER_SSRC, 152), later + 3));
}

#[test]
fn a_slow_switch_behind_a_nat_still_finds_the_new_port() {
    let mut latch = locked_to(NATTED);
    latch.renegotiate(policy("198.51.100.2:6000"), 0);
    let later = RTP_SILENCE_BEFORE_MOVE_MS;
    assert!(latch.accept_rtp(rtp(NATTED, PEER_SSRC, 151), later));
    assert!(!latch.accept_rtp(rtp(ATTACKER, OTHER_SSRC, 1), later * 2));
    assert!(latch.accept_rtp(rtp("203.0.113.7:62000", OTHER_SSRC, 1), later * 2));
}

#[test]
fn a_hold_without_an_address_keeps_the_lock_through_resume() {
    let hold = SourcePolicy {
        sdp: None,
        ..policy(SDP)
    };
    let mut latch = locked_to(NATTED);
    latch.renegotiate(hold, 20);
    assert_eq!(latch.locked_addr(), Some(addr(NATTED)));
    latch.renegotiate(policy(SDP), 5_000);
    assert_eq!(latch.locked_addr(), Some(addr(NATTED)));

    latch.renegotiate(hold, 6_000);
    latch.renegotiate(policy("198.51.100.2:6000"), 7_000);
    assert_eq!(latch.locked_addr(), None, "resumed on a new port");
}

#[test]
fn a_dual_stack_socket_sees_the_same_peer() {
    let mut latch = SourceLatch::new(policy(SDP));
    let mapped = "[::ffff:198.51.100.2]:4000";
    assert!(latch.accept_rtp(rtp(mapped, PEER_SSRC, 1), 0));
    // Replies must use the form the socket understands.
    assert_eq!(latch.locked_addr(), Some(addr(mapped)));
}

#[test]
fn signaling_addresses_parse_with_or_without_a_port() {
    let v4 = "203.0.113.7".parse().unwrap();
    let v6 = "2001:db8::1".parse().unwrap();
    assert_eq!(parse_signaling_ip("203.0.113.7:5060"), Ok(v4));
    assert_eq!(parse_signaling_ip(" 203.0.113.7 "), Ok(v4));
    assert_eq!(parse_signaling_ip("[2001:db8::1]:5060"), Ok(v6));
    assert_eq!(parse_signaling_ip("[2001:db8::1]"), Ok(v6));
    assert_eq!(parse_signaling_ip("2001:db8::1"), Ok(v6));
    assert!(parse_signaling_ip("proxy.example:5060").is_err());
    assert!(parse_signaling_ip("").is_err());
}

#[test]
fn an_unspecified_connection_address_is_a_hold() {
    for (connection, offered, expected) in [
        ("IP4 0.0.0.0", "sendrecv", MediaDirection::RecvOnly),
        ("IP6 ::", "sendrecv", MediaDirection::RecvOnly),
        ("IP4 0.0.0.0", "recvonly", MediaDirection::Inactive),
        ("IP4 0.0.0.0", "inactive", MediaDirection::Inactive),
    ] {
        let sdp =
            format!("v=0\r\nc=IN {connection}\r\nm=audio 4000 RTP/AVP 0\r\na={offered}\r\n");
        let negotiated = negotiate_offer(
            &parse_sdp(&sdp).unwrap(),
            &[MediaCodec::Pcmu],
            SrtpMode::Disabled,
            None,
            true,
        )
        .unwrap();
        assert_eq!(negotiated.remote_addr, None, "{sdp}");
        assert_eq!(negotiated.remote_rtcp_addr, None, "{sdp}");
        assert_eq!(negotiated.direction, expected, "{sdp}");
    }
}

#[test]
fn an_authenticated_packet_from_the_old_port_is_heard_but_does_not_relock() {
    let new_sdp = "198.51.100.2:6000";
    let mut latch = locked_to(SDP);
    latch.renegotiate(policy(new_sdp), 20);
    assert!(latch.accept_rtp(srtp(SDP, PEER_SSRC, 101), 25));
    assert_eq!(latch.locked_addr(), None);

    // The new stream has its own SSRC, so sequence numbers cannot show which is older.
    assert!(latch.accept_rtp(srtp(new_sdp, OTHER_SSRC, 1), 40));
    assert!(latch.accept_rtp(srtp(SDP, PEER_SSRC, 102), 45));
    assert_eq!(latch.locked_addr(), Some(addr(new_sdp)));
}

#[test]
fn returning_to_the_previous_address_is_not_barred() {
    let mut latch = locked_to(SDP);
    latch.renegotiate(policy("198.51.100.2:6000"), 20);
    latch.renegotiate(policy(SDP), 40);
    assert!(latch.accept_rtp(rtp(SDP, PEER_SSRC, 101), 45));
}

#[test]
fn unplayable_packets_from_the_locked_stream_break_its_silence() {
    let silent = RTP_SILENCE_BEFORE_MOVE_MS;
    let mut latch = locked_to(SDP);
    assert!(!latch.note_unplayable(rtp(ATTACKER, PEER_SSRC, 101), 500));
    assert!(!latch.note_unplayable(rtp(SDP, OTHER_SSRC, 101), 500));
    assert!(latch.note_unplayable(rtp(SDP, PEER_SSRC, 101), 500));
    assert!(!latch.accept_rtp(rtp(ATTACKER, PEER_SSRC, 102), silent));
    assert!(latch.accept_rtp(rtp(NATTED, PEER_SSRC, 102), 500 + silent));

    let mut latch = SourceLatch::new(policy(SDP));
    assert!(!latch.note_unplayable(rtp(SDP, PEER_SSRC, 1), 0));
    assert_eq!(latch.locked_addr(), None);
}
