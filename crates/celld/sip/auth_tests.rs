// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Digest authentication in `celld:sip`, run through a Worker.
//!
//! The digests here are computed in Rust, so that a mistake in `js/sip.js`
//! cannot agree with itself.

use super::tests::{start_stateless_worker, test_runtime};
use super::*;
use crate::runtime::StatelessRuntime;

fn request(method: &str, headers: &[(&str, &str)]) -> SipRequestWire {
    let mut all = vec![
        ("Via", "SIP/2.0/UDP 192.0.2.1:5060;branch=z9hG4bK1"),
        ("From", "<sip:alice@celld.test>;tag=a"),
        ("To", "<sip:bob@celld.test>"),
        ("Call-ID", "call-1"),
    ];
    all.extend(headers);
    SipRequestWire {
        method: method.to_string(),
        uri: "sip:bob@celld.test".to_string(),
        version: "SIP/2.0".to_string(),
        headers: all.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(),
        tx_id: 7,
        ..Default::default()
    }
}

fn peer(remote: &str) -> SipPeerWire {
    SipPeerWire {
        transport: "udp".to_string(),
        remote_address: remote.to_string(),
        local_address: "192.0.2.9:5060".to_string(),
        trusted: false,
    }
}

/// Start a Worker with this module-level code and `sip(request)` body, and give
/// it to `body`.
fn with_worker<F>(module: &str, sip: &str, body: impl FnOnce(StatelessRuntime) -> F)
where
    F: std::future::Future<Output = ()>,
{
    let src = format!(
        r#"
        import * as sip from "celld:sip";
        {module}
        export default {{
            async fetch() {{ return new Response("ok"); }},
            async sip(request) {{ {sip} }},
        }};
        "#
    );
    test_runtime().block_on(async { body(start_stateless_worker(&src)).await });
}

#[test]
fn only_the_runtime_decides_that_a_peer_is_trusted() {
    with_worker(
        "",
        r#"return request.createResponse(200, String(request.peer.trusted));"#,
        |worker| async move {
            let claims = request("INVITE", &[("X-Trusted", "true"), ("Trusted", "true")]);
            for trusted in [false, true] {
                let peer = SipPeerWire { trusted, ..peer("192.0.2.1:5060") };
                let response = worker.sip(None, claims.clone(), peer).await.unwrap().unwrap();
                assert_eq!(response.reason, trusted.to_string());
            }
        },
    );
}
