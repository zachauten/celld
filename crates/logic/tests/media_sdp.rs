// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Choosing, refusing and answering the media lines of an SDP offer.

use celld_logic::media::{
    Answering, MediaCodec, MediaDirection, OfferError, SdpBuildParams, SdpOffer, SrtpMode,
    build_sdp, negotiate_offer, parse_sdp,
};

const G711: &[MediaCodec] = &[MediaCodec::Pcmu, MediaCodec::Pcma];
const KEY: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

fn sdp(lines: &[&str]) -> String {
    let mut all = vec!["v=0", "o=- 1 1 IN IP4 192.0.2.1", "s=-", "c=IN IP4 192.0.2.1", "t=0 0"];
    all.extend(lines);
    all.join("\r\n") + "\r\n"
}

fn refusal(lines: &[&str], srtp: SrtpMode) -> OfferError {
    SdpOffer::parse(&sdp(lines))
        .and_then(|offer| offer.negotiate(G711, srtp, Some(101), true).map(|_| ()))
        .expect_err("a refused offer")
}

fn answer(offer: &str, srtp: SrtpMode, key: Option<&str>) -> String {
    let offer = SdpOffer::parse(offer).expect("an offer");
    let (line, negotiated) = offer.negotiate(G711, srtp, Some(101), true).expect("an answer");
    build_sdp(&SdpBuildParams {
        origin_user: "celld",
        session_id: 1,
        session_version: 1,
        session_name: "-",
        local_ip: "192.0.2.9",
        local_port: 12000,
        rtcp_port: 12001,
        rtcp_mux: negotiated.rtcp_mux,
        codecs: &[(negotiated.codec, negotiated.payload_type)],
        dtmf_pt: negotiated.dtmf_payload_type,
        ptime_ms: 20,
        direction: negotiated.direction,
        srtp_crypto: key.map(|key| (1, key)),
        answering: Some(Answering { lines: &offer.lines, accepted: line }),
    })
}

fn media_lines(sdp: &str) -> Vec<&str> {
    sdp.lines().filter(|line| line.starts_with("m=")).collect()
}

#[test]
fn an_offer_without_usable_audio_is_unsupported() {
    for lines in [
        &["m=audio 4000 RTP/AVP 18", "a=rtpmap:18 G729/8000"][..],
        &["m=image 4000 udptl t38"],
        &["m=audio 0 RTP/AVP 0", "m=image 4000 udptl t38"],
        // Payload type 0 with another meaning.
        &["m=audio 4000 RTP/AVP 0", "a=rtpmap:0 opus/48000"],
        &["m=audio 4000 RTP/SAVP 0"],
        &[],
    ] {
        let error = refusal(lines, SrtpMode::Disabled);
        assert!(matches!(error, OfferError::Unsupported(_)), "{lines:?}: {error:?}");
    }
    let error = refusal(&["m=audio 4000 RTP/AVP 0"], SrtpMode::Required);
    assert!(matches!(error, OfferError::Unsupported(_)), "{error:?}");
}

#[test]
fn a_broken_offer_is_malformed() {
    for line in ["m=audio port RTP/AVP 0", "m=audio 4000", "c=IN"] {
        let error = refusal(&[line], SrtpMode::Disabled);
        assert!(matches!(error, OfferError::Malformed(_)), "{line}: {error:?}");
    }
}

#[test]
fn every_offered_line_is_answered_in_order() {
    let answer = answer(
        &sdp(&[
            "m=video 5000 RTP/AVP 96 97",
            "m=audio 4000 RTP/AVP 0",
            "m=image 6000 udptl t38",
            "m=audio 4002 RTP/AVP 8",
        ]),
        SrtpMode::Disabled,
        None,
    );
    assert_eq!(
        media_lines(&answer),
        [
            "m=video 0 RTP/AVP 96 97",
            "m=audio 12000 RTP/AVP 0",
            "m=image 0 udptl t38",
            "m=audio 0 RTP/AVP 8",
        ]
    );
    // The attributes belong to the accepted line.
    let audio = answer.split("m=").nth(2).unwrap();
    assert!(audio.contains("a=rtpmap:0 PCMU/8000") && audio.contains("a=sendrecv"), "{answer}");
}

#[test]
fn a_later_audio_line_is_used_when_the_first_cannot_be() {
    let crypto = format!("a=crypto:1 AES_CM_128_HMAC_SHA1_80 inline:{KEY}");
    let offer = sdp(&["m=audio 4000 RTP/SAVP 0", &crypto, "m=audio 4002 RTP/AVP 0"]);

    let plain = answer(&offer, SrtpMode::Disabled, None);
    assert_eq!(media_lines(&plain), ["m=audio 0 RTP/SAVP 0", "m=audio 12000 RTP/AVP 0"]);

    let secure = answer(&offer, SrtpMode::Optional, Some(KEY));
    assert_eq!(media_lines(&secure), ["m=audio 12000 RTP/SAVP 0", "m=audio 0 RTP/AVP 0"]);
}

#[test]
fn the_answer_repeats_the_offered_transport() {
    let crypto = format!("a=crypto:1 AES_CM_128_HMAC_SHA1_80 inline:{KEY}");
    for proto in ["RTP/AVP", "RTP/SAVP", "RTP/SAVPF"] {
        let line = format!("m=audio 4000 {proto} 0");
        let answer = answer(&sdp(&[&line, &crypto]), SrtpMode::Optional, Some(KEY));
        assert_eq!(media_lines(&answer), [format!("m=audio 12000 {proto} 0")]);
        assert!(answer.contains("a=crypto:1 "), "{answer}");
    }
}

#[test]
fn another_lines_attributes_do_not_reach_the_audio() {
    let parsed = parse_sdp(&sdp(&[
        "m=video 5000 RTP/AVP 96",
        "c=IN IP4 203.0.113.7",
        "a=inactive",
        "m=audio 4000 RTP/AVP 0",
    ]))
    .unwrap();
    assert_eq!(parsed.connection.as_deref(), Some("192.0.2.1"));
    assert_eq!(parsed.direction, MediaDirection::SendRecv);
}

#[test]
fn a_peer_that_stops_sending_is_on_hold() {
    let hold = |lines: &[&str]| {
        let parsed = parse_sdp(&sdp(lines)).unwrap();
        negotiate_offer(&parsed, G711, SrtpMode::Disabled, None, true).unwrap().on_hold
    };
    let audio = "m=audio 4000 RTP/AVP 0";
    assert!(!hold(&[audio]));
    assert!(hold(&[audio, "a=inactive"]));
    assert!(hold(&[audio, "a=sendonly"]));
    assert!(hold(&[audio, "a=recvonly"]));
    assert!(hold(&[audio, "c=IN IP4 0.0.0.0"]));
}
