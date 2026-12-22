// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! The SRTP replay window (RFC 3711 section 3.3.2).

use celld_logic::media::ReplayWindow;

fn window(indices: &[u64]) -> ReplayWindow {
    let mut window = ReplayWindow::default();
    for &index in indices {
        assert!(window.is_fresh(index), "{index}");
        window.record(index);
    }
    window
}

#[test]
fn a_new_stream_accepts_any_first_packet() {
    let window = ReplayWindow::default();
    assert_eq!(window.rtp_index(40_000), Some(40_000));
    assert!(window.is_fresh(40_000));
}

#[test]
fn each_packet_counts_once_in_any_order() {
    let window = window(&[100, 102, 101, 163]);
    for seen in [100, 101, 102, 163] {
        assert!(!window.is_fresh(seen), "{seen}");
    }
    assert!(window.is_fresh(103));
    assert!(window.is_fresh(164));
}

#[test]
fn only_the_last_64_packets_may_be_late() {
    let window = window(&[1000]);
    assert!(window.is_fresh(1000 - 63));
    assert!(!window.is_fresh(1000 - 64));
}

#[test]
fn a_long_jump_forgets_nothing_it_should_refuse() {
    let window = window(&[1000, 1064, 5000]);
    assert!(!window.is_fresh(1000));
    assert!(!window.is_fresh(1064));
    assert!(!window.is_fresh(5000));
    assert!(window.is_fresh(4999));
}

#[test]
fn sequence_numbers_extend_across_a_wrap_in_both_directions() {
    let mut window = window(&[65_534]);
    assert_eq!(window.rtp_index(65_535), Some(65_535));
    assert_eq!(window.rtp_index(2), Some(65_538));
    window.record(65_538);
    assert_eq!(window.rtp_index(65_535), Some(65_535));
    assert_eq!(window.rtp_index(3), Some(65_539));
}

#[test]
fn a_sequence_number_has_no_index_before_the_stream_or_half_a_cycle_ahead() {
    let window = window(&[5]);
    assert_eq!(window.rtp_index(65_535), None);
    assert_eq!(window.rtp_index(5 + 32_000), Some(32_005));
    assert_eq!(window.rtp_index(5 + 32_700), None);
}
