// Copyright 2026 Deno Land Inc. Apache-2.0 license.

use celld_logic::media::{
    MediaCodec, MediaDirection, PortPoolState, SdpBuildParams, SrtpMode, build_sdp,
    negotiate_answer, negotiate_offer, parse_sdp,
};
use celld_logic::{
    CasOutcome, Config, Effect, Event, RequestId, RestoreOutcome, State, on_event,
};

#[test]
fn sdp_parse_and_negotiate_offer_pcma_and_srtp() {
    let offer = [
        "v=0",
        "o=alice 100 1 IN IP4 198.51.100.1",
        "s=Call",
        "c=IN IP4 198.51.100.2",
        "t=0 0",
        "m=audio 4000 RTP/SAVP 8 0 101",
        "a=rtpmap:8 PCMA/8000",
        "a=rtpmap:0 PCMU/8000",
        "a=rtpmap:101 telephone-event/8000",
        "a=crypto:1 AES_CM_128_HMAC_SHA1_80 inline:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA|2^20|1:32",
        "a=ptime:20",
        "a=rtcp-mux",
        "a=sendonly",
        "",
    ]
    .join("\r\n");

    let parsed = parse_sdp(&offer).expect("parse offer");
    assert_eq!(parsed.connection.as_deref(), Some("198.51.100.2"));
    assert_eq!(parsed.audio_port, 4000);
    assert_eq!(parsed.proto, "RTP/SAVP");
    assert_eq!(parsed.direction, MediaDirection::SendOnly);
    assert!(parsed.rtcp_mux);
    assert_eq!(parsed.cryptos.len(), 1);
    assert_eq!(
        parsed.cryptos[0].key_b64,
        "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
    );

    let negotiated = negotiate_offer(
        &parsed,
        &[MediaCodec::Pcma, MediaCodec::Pcmu],
        SrtpMode::Optional,
        Some(101),
        true,
    )
    .expect("negotiate offer");

    assert_eq!(negotiated.codec, MediaCodec::Pcma);
    assert_eq!(negotiated.payload_type, 8);
    assert_eq!(negotiated.dtmf_payload_type, Some(101));
    assert!(negotiated.srtp_active);
    assert!(negotiated.rtcp_mux);
    assert_eq!(negotiated.direction, MediaDirection::RecvOnly);
    assert_eq!(negotiated.remote_addr.as_deref(), Some("198.51.100.2:4000"));
    assert_eq!(
        negotiated.remote_rtcp_addr.as_deref(),
        Some("198.51.100.2:4000")
    );
}

#[test]
fn sdp_parse_ipv6_and_separate_rtcp_port() {
    let offer = [
        "v=0",
        "o=- 1 1 IN IP6 2001:db8::1",
        "s=-",
        "c=IN IP6 2001:db8::10",
        "t=0 0",
        "m=audio 5004 RTP/AVP 0",
        "a=rtcp:5005",
        "a=sendrecv",
        "",
    ]
    .join("\r\n");

    let parsed = parse_sdp(&offer).expect("parse ipv6 sdp");
    let negotiated = negotiate_offer(
        &parsed,
        &[MediaCodec::Pcmu],
        SrtpMode::Disabled,
        Some(101),
        true,
    )
    .expect("negotiate ipv6");
    assert_eq!(negotiated.remote_addr.as_deref(), Some("[2001:db8::10]:5004"));
    assert_eq!(
        negotiated.remote_rtcp_addr.as_deref(),
        Some("[2001:db8::10]:5005")
    );
    assert!(!negotiated.rtcp_mux);
    assert_eq!(negotiated.dtmf_payload_type, None);
}

#[test]
fn sdp_srtp_required_rejects_plain_offer() {
    let offer = [
        "v=0",
        "o=- 1 1 IN IP4 127.0.0.1",
        "s=-",
        "c=IN IP4 127.0.0.1",
        "t=0 0",
        "m=audio 5004 RTP/AVP 0",
        "",
    ]
    .join("\r\n");
    let parsed = parse_sdp(&offer).unwrap();
    let err = negotiate_offer(
        &parsed,
        &[MediaCodec::Pcmu],
        SrtpMode::Required,
        Some(101),
        true,
    )
    .unwrap_err();
    assert!(err.contains("SRTP required"), "unexpected err: {err}");
}

#[test]
fn sdp_build_and_roundtrip_answer() {
    let built = build_sdp(&SdpBuildParams {
        origin_user: "celld",
        session_id: 42,
        session_version: 1,
        session_name: "celld-media",
        local_ip: "127.0.0.1",
        local_port: 12000,
        rtcp_port: 12001,
        rtcp_mux: true,
        codecs: &[(MediaCodec::Pcmu, 0), (MediaCodec::Pcma, 8)],
        dtmf_pt: Some(101),
        ptime_ms: 20,
        direction: MediaDirection::SendRecv,
        srtp_crypto: Some((1, "BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB")),
        answering: None,
    });
    let parsed = parse_sdp(&built).expect("parse built sdp");
    let ans = negotiate_answer(
        &parsed,
        &[MediaCodec::Pcmu, MediaCodec::Pcma],
        SrtpMode::Required,
        Some(101),
        true,
    )
    .expect("negotiate built sdp");
    assert_eq!(ans.codec, MediaCodec::Pcmu);
    assert!(ans.srtp_active);
    assert!(ans.rtcp_mux);
    assert_eq!(ans.dtmf_payload_type, Some(101));
    assert_eq!(ans.remote_addr.as_deref(), Some("127.0.0.1:12000"));
}

#[test]
fn port_pool_single_and_even_pairs() {
    let mut pool = PortPoolState::new(10000, 10005).unwrap();
    assert_eq!(pool.allocate(true), Some((10000, Some(10001))));
    assert_eq!(pool.allocate(true), Some((10002, Some(10003))));
    assert_eq!(pool.allocate(true), Some((10004, Some(10005))));
    assert_eq!(pool.allocate(true), None);
    assert_eq!(pool.in_use_count(), 6);

    pool.release(10002, Some(10003));
    assert_eq!(pool.allocate(false), Some((10002, None)));
    assert_eq!(pool.allocate(false), Some((10003, None)));
    assert_eq!(pool.allocate(false), None);
}

fn make_resident_state(cell: &str, max_media_sessions: usize) -> State {
    let mut state = State::new(
        "node-1",
        Config {
            max_media_sessions,
            require_node_lease: false,
            ..Config::default()
        },
    );
    let req: RequestId = 1;
    let effects = on_event(
        &mut state,
        Event::Request {
            request: req,
            cell: cell.to_string(),
        },
    );
    let owner_read_op = effects
        .iter()
        .find_map(|e| match e {
            Effect::ReadOwner { op, .. } => Some(*op),
            _ => None,
        })
        .expect("ReadOwner");
    let effects = on_event(
        &mut state,
        Event::OwnerRead {
            op: owner_read_op,
            now_ms: 100,
            result: Ok(None),
        },
    );
    let cas_op = effects
        .iter()
        .find_map(|e| match e {
            Effect::CasOwner { op, .. } => Some(*op),
            _ => None,
        })
        .expect("CasOwner");
    let effects = on_event(
        &mut state,
        Event::OwnerCasCompleted {
            op: cas_op,
            result: Ok(CasOutcome::Applied),
        },
    );
    let restore_op = effects
        .iter()
        .find_map(|e| match e {
            Effect::Restore { op, .. } => Some(*op),
            _ => None,
        })
        .expect("Restore");
    let effects = on_event(
        &mut state,
        Event::RestoreCompleted {
            op: restore_op,
            result: Ok(RestoreOutcome {
                restored: false,
                alarm: None,
            }),
        },
    );
    let start_op = effects
        .iter()
        .find_map(|e| match e {
            Effect::StartRuntime { op, .. } => Some(*op),
            _ => None,
        })
        .expect("StartRuntime");
    let effects = on_event(
        &mut state,
        Event::RuntimeStarted {
            op: start_op,
            isolate: None,
            generation: 1,
            result: Ok(()),
        },
    );
    let pub_op = effects
        .iter()
        .find_map(|e| match e {
            Effect::Publish { op, .. } => Some(*op),
            _ => None,
        })
        .expect("Publish");
    let _ = on_event(
        &mut state,
        Event::Published {
            op: pub_op,
            result: Ok(()),
        },
    );
    let _ = on_event(&mut state, Event::ActivityFinished { request: req });
    state.validate().unwrap();
    state
}

#[test]
fn state_media_session_pins_cell_and_enforces_limit() {
    let cell = "call:1".to_string();
    let mut state = make_resident_state(&cell, 2);
    assert!(state.is_hibernatable(&cell));

    let effects = on_event(
        &mut state,
        Event::MediaSessionOpened {
            cell: cell.clone(),
            session: 10,
        },
    );
    assert!(effects.is_empty());
    assert!(state.holds_media_session(&cell, 10));
    assert!(state.is_active(&cell));
    assert!(!state.is_hibernatable(&cell));
    state.validate().unwrap();

    // Evict attempt while media session is live must NOT evict the cell.
    let effects = on_event(&mut state, Event::Evict { cell: cell.clone() });
    assert!(
        !effects
            .iter()
            .any(|e| matches!(e, Effect::EnsureDurable { .. } | Effect::StopRuntime { .. })),
        "evict must not run while media session is open"
    );

    // Second session allowed up to limit=2
    let effects = on_event(
        &mut state,
        Event::MediaSessionOpened {
            cell: cell.clone(),
            session: 11,
        },
    );
    assert!(effects.is_empty());
    assert_eq!(state.media_session_count(&cell), 2);

    // Third session exceeds max_media_sessions=2 -> CloseMediaSession
    let effects = on_event(
        &mut state,
        Event::MediaSessionOpened {
            cell: cell.clone(),
            session: 12,
        },
    );
    assert!(effects.iter().any(|e| matches!(
        e,
        Effect::CloseMediaSession { cell: c, session: 12 } if c == &cell
    )));
    assert!(!state.holds_media_session(&cell, 12));

    // Close both sessions -> cell becomes hibernatable again
    let _ = on_event(
        &mut state,
        Event::MediaSessionClosed {
            cell: cell.clone(),
            session: 10,
        },
    );
    assert!(state.is_active(&cell));
    let _ = on_event(
        &mut state,
        Event::MediaSessionClosed {
            cell: cell.clone(),
            session: 11,
        },
    );
    assert!(!state.is_active(&cell));
    assert!(state.is_hibernatable(&cell));
    state.validate().unwrap();

    // Also test quiescing refusal on drain
    let _ = on_event(
        &mut state,
        Event::MediaSessionOpened {
            cell: cell.clone(),
            session: 13,
        },
    );
    let effects = on_event(&mut state, Event::ReleaseAll);
    assert!(effects.iter().any(|e| matches!(
        e,
        Effect::CancelCellActivity { cell: c, media_sessions, .. }
        if c == &cell && media_sessions == &vec![13]
    )));
    let effects = on_event(
        &mut state,
        Event::MediaSessionOpened {
            cell: cell.clone(),
            session: 14,
        },
    );
    assert!(effects.iter().any(|e| matches!(
        e,
        Effect::CloseMediaSession { cell: c, session: 14 } if c == &cell
    )));
    state.validate().unwrap();
}
