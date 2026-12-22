// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Which RTCP counts as the peer's, and when it may say goodbye.

use celld_logic::media::{
    RtcpArrival, RtcpSummary, RtpArrival, SourceLatch, SourcePolicy, parse_rtcp,
};
use std::net::SocketAddr;

const SDP: &str = "198.51.100.2:4000";
const SDP_RTCP: &str = "198.51.100.2:4010";
const NATTED: &str = "203.0.113.7:61000";
const PEER_SSRC: u32 = 0x1111;
const OTHER_SSRC: u32 = 0x2222;

fn addr(s: &str) -> SocketAddr {
    s.parse().unwrap()
}

fn unlocked() -> SourceLatch {
    SourceLatch::new(SourcePolicy {
        sdp: Some(addr(SDP)),
        signaling_ip: Some("203.0.113.7".parse().unwrap()),
        ..SourcePolicy::default()
    })
}

fn locked_to(src: &str) -> SourceLatch {
    let mut latch = unlocked();
    let first = RtpArrival {
        src: addr(src),
        ssrc: PEER_SSRC,
        sequence: 100,
        authenticated: false,
    };
    assert!(latch.accept_rtp(first, 0));
    latch
}

fn report(src: &str) -> RtcpArrival {
    RtcpArrival {
        src: addr(src),
        sender_ssrc: PEER_SSRC,
        has_bye: false,
        authenticated: false,
        rtcp_mux: false,
        negotiated_rtcp: Some(addr(SDP_RTCP)),
    }
}

fn bye(src: &str) -> RtcpArrival {
    RtcpArrival {
        has_bye: true,
        ..report(src)
    }
}

fn muxed(packet: RtcpArrival) -> RtcpArrival {
    RtcpArrival {
        rtcp_mux: true,
        ..packet
    }
}

#[test]
fn before_locking_rtcp_shows_a_listening_peer_is_there() {
    let mut latch = unlocked();
    assert!(latch.accept_rtcp(report(SDP_RTCP)));
    assert!(latch.accept_rtcp(report("203.0.113.7:9999")));
    assert!(!latch.accept_rtcp(report("192.0.2.66:4010")));
    // Without RTP there is no SSRC to match, so nobody can say goodbye.
    assert_eq!(latch.take_bye(&[PEER_SSRC]), None);
}

#[test]
fn muxed_rtcp_must_come_from_the_locked_address() {
    let mut latch = locked_to(SDP);
    assert!(latch.accept_rtcp(muxed(bye(SDP))));
    assert!(!latch.accept_rtcp(muxed(report("198.51.100.2:4001"))));
    assert!(!latch.accept_rtcp(muxed(report(SDP_RTCP))));
}

#[test]
fn separate_rtcp_comes_from_the_next_port_or_the_negotiated_one() {
    for port in ["4000", "4001", "4010"] {
        let mut latch = locked_to(SDP);
        assert!(latch.accept_rtcp(bye(&format!("198.51.100.2:{port}"))), "{port}");
    }
    let mut latch = locked_to(SDP);
    assert!(!latch.accept_rtcp(report("192.0.2.66:4001")));
}

#[test]
fn a_nat_may_pick_the_rtcp_port_but_a_bye_never_introduces_it() {
    let rtcp = "203.0.113.7:61999";
    let mut latch = locked_to(NATTED);
    assert!(!latch.accept_rtcp(bye(rtcp)));
    let wrong_ssrc = RtcpArrival {
        sender_ssrc: OTHER_SSRC,
        ..report(rtcp)
    };
    assert!(!latch.accept_rtcp(wrong_ssrc));

    assert!(latch.accept_rtcp(report(rtcp)));
    assert!(latch.accept_rtcp(bye(rtcp)));
    // Once known, it is the only one.
    assert!(!latch.accept_rtcp(report("203.0.113.7:62000")));
}

#[test]
fn a_peer_seen_on_its_own_rtcp_port_has_no_other() {
    let mut latch = locked_to(NATTED);
    assert!(latch.accept_rtcp(report("203.0.113.7:61001")));
    assert!(!latch.accept_rtcp(report("203.0.113.7:61999")));
}

#[test]
fn moving_the_latch_forgets_the_learned_rtcp_port() {
    let mut latch = locked_to(NATTED);
    assert!(latch.accept_rtcp(report("203.0.113.7:61999")));
    let moved = RtpArrival {
        src: addr("203.0.113.7:50000"),
        ssrc: PEER_SSRC,
        sequence: 101,
        authenticated: true,
    };
    assert!(latch.accept_rtp(moved, 20));
    assert!(latch.accept_rtcp(report("203.0.113.7:50999")));
}

#[test]
fn authenticated_rtcp_may_come_from_anywhere() {
    let mut latch = locked_to(SDP);
    let packet = RtcpArrival {
        authenticated: true,
        ..muxed(bye("192.0.2.10:9000"))
    };
    assert!(latch.accept_rtcp(packet));
}

#[test]
fn a_bye_must_name_the_peer_and_counts_once() {
    let mut latch = locked_to(SDP);
    assert_eq!(latch.take_bye(&[]), None);
    assert_eq!(latch.take_bye(&[OTHER_SSRC]), None);
    assert_eq!(latch.take_bye(&[OTHER_SSRC, PEER_SSRC]), Some(PEER_SSRC));
    assert_eq!(latch.take_bye(&[PEER_SSRC]), None);

    let next_stream = RtpArrival {
        src: addr(SDP),
        ssrc: OTHER_SSRC,
        sequence: 1,
        authenticated: false,
    };
    assert!(latch.accept_rtp(next_stream, 20));
    assert_eq!(latch.take_bye(&[PEER_SSRC]), None);
    assert_eq!(latch.take_bye(&[OTHER_SSRC]), Some(OTHER_SSRC));
}

fn rtcp(count: u8, packet_type: u8, words: &[u32]) -> Vec<u8> {
    let mut out = vec![0x80 | count, packet_type];
    out.extend_from_slice(&(words.len() as u16).to_be_bytes());
    for word in words {
        out.extend_from_slice(&word.to_be_bytes());
    }
    out
}

#[test]
fn a_bye_is_found_at_the_end_of_a_compound_packet() {
    let mut packet = rtcp(0, 200, &[PEER_SSRC, 0, 0, 0, 0, 0]);
    packet.extend(rtcp(1, 202, &[PEER_SSRC, 0]));
    packet.extend(rtcp(2, 203, &[PEER_SSRC, OTHER_SSRC, 0x0362_7965]));
    assert_eq!(
        parse_rtcp(&packet),
        Some(RtcpSummary {
            sender_ssrc: PEER_SSRC,
            has_report: true,
            bye_ssrcs: vec![PEER_SSRC, OTHER_SSRC],
        })
    );
}

#[test]
fn a_bare_bye_or_feedback_packet_is_valid() {
    let summary = parse_rtcp(&rtcp(1, 203, &[PEER_SSRC])).unwrap();
    assert_eq!(summary.bye_ssrcs, [PEER_SSRC]);
    assert!(!summary.has_report);
    let summary = parse_rtcp(&rtcp(1, 206, &[PEER_SSRC, OTHER_SSRC])).unwrap();
    assert_eq!(summary.sender_ssrc, PEER_SSRC);
    assert!(summary.bye_ssrcs.is_empty());
}

#[test]
fn malformed_rtcp_is_refused_whole() {
    let good = rtcp(0, 201, &[PEER_SSRC]);
    let mut trailing = good.clone();
    trailing.extend([0x81, 203, 0]);
    let mut wrong_version = good.clone();
    wrong_version.extend([0x01, 203, 0, 1, 0, 0, 0x11, 0x11]);
    let mut overlong = good.clone();
    overlong[3] = 9;
    for packet in [
        Vec::new(),
        vec![0x80, 201, 0, 0],
        trailing,
        wrong_version,
        overlong,
        // Two sources claimed, one present.
        rtcp(2, 203, &[PEER_SSRC]),
        // Not an RTCP type.
        rtcp(0, 100, &[PEER_SSRC]),
    ] {
        assert_eq!(parse_rtcp(&packet), None, "{packet:02x?}");
    }
}
