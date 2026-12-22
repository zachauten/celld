// Copyright 2026 Deno Land Inc. Apache-2.0 license.

use super::*;
use crate::js::{Compat, RequestBody, WorkerConfig, WorkerConfigOptions};
use crate::runtime::StatelessRuntime;
use tokio::io::AsyncWriteExt;

pub(super) fn test_runtime() -> &'static tokio::runtime::Runtime {
    crate::asyncrt::test_runtime()
}

pub(super) static TEST_SIP_SERVER_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

pub(super) fn start_stateless_worker(src: &str) -> StatelessRuntime {
    let config = WorkerConfig::new(WorkerConfigOptions {
        src: src.to_string(),
        script_name: "sip-test".to_string(),
        do_classes: Vec::new(),
        bindings: Vec::new(),
        r2_bindings: Vec::new(),
        d1_bindings: Vec::new(),
        kv_bindings: Vec::new(),
        queue_bindings: Vec::new(),
        queue_consumers: Vec::new(),
        workflow_bindings: Vec::new(),
        vars: Vec::new(),
        node: "node-1".to_string(),
        modules: Vec::new(),
        compat: Compat::default(),
    });
    StatelessRuntime::start(Arc::new(config), Arc::from("node-1"), Arc::from("local"))
        .expect("start stateless runtime")
}

#[test]
fn test_sip_wire_codec_roundtrip() {
    let raw_req = b"INVITE sip:alice@example.com SIP/2.0\r\nVia: SIP/2.0/UDP 10.0.0.1:5060;branch=z9hG4bK-abc\r\nFrom: <sip:bob@example.com>;tag=111\r\nTo: <sip:alice@example.com>\r\nCall-ID: call-123\r\nCSeq: 1 INVITE\r\nContent-Length: 4\r\n\r\nping";
    let msg = parse_message(raw_req).unwrap();
    match msg {
        rsip::SipMessage::Request(req) => {
            let wire = request_to_wire(&req, 42);
            assert_eq!(wire.method, "INVITE");
            assert_eq!(wire.uri, "sip:alice@example.com");
            assert_eq!(wire.tx_id, 42);
            assert_eq!(wire.body, b"ping");

            let restored = wire_to_request(&wire).unwrap();
            assert_eq!(restored.method, rsip::Method::Invite);
            assert_eq!(restored.body, b"ping");
        }
        _ => panic!("expected request"),
    }

    let raw_res = b"SIP/2.0 200 OK\r\nVia: SIP/2.0/UDP 10.0.0.1:5060;branch=z9hG4bK-abc\r\nFrom: <sip:bob@example.com>;tag=111\r\nTo: <sip:alice@example.com>;tag=222\r\nCall-ID: call-123\r\nCSeq: 1 INVITE\r\nContent-Length: 4\r\n\r\npong";
    let msg = parse_message(raw_res).unwrap();
    match msg {
        rsip::SipMessage::Response(res) => {
            let wire = response_to_wire(&res);
            assert_eq!(wire.status, 200);
            assert_eq!(wire.body, b"pong");

            let restored = wire_to_response(&wire).unwrap();
            assert_eq!(restored.status_code.code(), 200);
            assert_eq!(restored.body, b"pong");
        }
        _ => panic!("expected response"),
    }
}

#[test]
fn test_sip_udp_ingress_worker() {
    test_runtime().block_on(async {
        let _sip_guard = TEST_SIP_SERVER_LOCK.lock().await;
        let src = r#"
            import { SipResponse } from "celld:sip";
            export default {
                async fetch() {
                    return new Response("ok");
                },
                async sip(req) {
                    return new SipResponse(200, {
                        headers: {
                            "Via": req.headers.get("Via"),
                            "From": req.headers.get("From"),
                            "To": req.headers.get("To") + ";tag=server-tag-123",
                            "Call-ID": req.headers.get("Call-ID"),
                            "CSeq": req.headers.get("CSeq"),
                            "X-Handled-By": "sip-worker",
                        },
                        body: "worker-response-body",
                    });
                }
            };
        "#;
        let runtime = start_stateless_worker(src);
        let runtime_clone = runtime.clone();
        let runtime_provider: Arc<dyn Fn() -> Option<StatelessRuntime> + Send + Sync> =
            Arc::new(move || Some(runtime_clone.clone()));

        let udp = Arc::new(tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let listen_addr = udp.local_addr().unwrap();
        let tcp = tokio::net::TcpListener::bind(listen_addr).await.unwrap();

        start_sip_server(udp.clone(), tcp, runtime_provider).await.unwrap();

        // Client sending UDP request
        let client = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let client_addr = client.local_addr().unwrap();
        let sip_msg = format!(
            "OPTIONS sip:server@{} SIP/2.0\r\nVia: SIP/2.0/UDP {};branch=z9hG4bK-udp-test-1;rport\r\nFrom: <sip:client@test>;tag=client-tag\r\nTo: <sip:server@test>\r\nCall-ID: call-udp-test\r\nCSeq: 100 OPTIONS\r\nContent-Length: 0\r\n\r\n",
            listen_addr, client_addr
        );

        client.send_to(sip_msg.as_bytes(), listen_addr).await.unwrap();

        let mut buf = vec![0u8; 4096];
        let (n, _) = crate::asyncrt::timeout(
            std::time::Duration::from_secs(3),
            client.recv_from(&mut buf),
        )
        .await
        .expect("timed out waiting for SIP UDP response")
        .unwrap();

        let response_str = String::from_utf8_lossy(&buf[..n]);
        assert!(response_str.starts_with("SIP/2.0 200"), "response: {response_str}");
        assert!(response_str.to_ascii_lowercase().contains("x-handled-by: sip-worker"), "response: {response_str}");
        assert!(response_str.contains("worker-response-body"), "response: {response_str}");
    });
}

#[test]
fn test_sip_tcp_ingress_worker() {
    test_runtime().block_on(async {
        let _sip_guard = TEST_SIP_SERVER_LOCK.lock().await;
        let src = r#"
            import { SipResponse } from "celld:sip";
            export default {
                async fetch() {
                    return new Response("ok");
                },
                async sip(req) {
                    return new SipResponse(200, {
                        headers: {
                            "Via": req.headers.get("Via"),
                            "From": req.headers.get("From"),
                            "To": req.headers.get("To") + ";tag=tcp-tag-456",
                            "Call-ID": req.headers.get("Call-ID"),
                            "CSeq": req.headers.get("CSeq"),
                            "X-Transport": "TCP",
                        },
                        body: "tcp-pong",
                    });
                }
            };
        "#;
        let runtime = start_stateless_worker(src);
        let runtime_clone = runtime.clone();
        let runtime_provider: Arc<dyn Fn() -> Option<StatelessRuntime> + Send + Sync> =
            Arc::new(move || Some(runtime_clone.clone()));

        let udp = Arc::new(tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let listen_addr = udp.local_addr().unwrap();
        let tcp = tokio::net::TcpListener::bind(listen_addr).await.unwrap();

        start_sip_server(udp.clone(), tcp, runtime_provider).await.unwrap();

        let mut stream = tokio::net::TcpStream::connect(listen_addr).await.unwrap();
        let client_addr = stream.local_addr().unwrap();

        let body = b"tcp-ping";
        let sip_msg = format!(
            "INVITE sip:alice@{} SIP/2.0\r\nVia: SIP/2.0/TCP {};branch=z9hG4bK-tcp-test-2\r\nFrom: <sip:bob@test>;tag=bob-tag\r\nTo: <sip:alice@test>\r\nCall-ID: call-tcp-test\r\nCSeq: 200 INVITE\r\nContent-Length: {}\r\n\r\ntcp-ping",
            listen_addr, client_addr, body.len()
        );

        stream.write_all(sip_msg.as_bytes()).await.unwrap();

        let response_str =
            recv_tcp_final_sip_response(&mut stream, std::time::Duration::from_secs(3)).await;
        assert!(response_str.starts_with("SIP/2.0 200"), "response: {response_str}");
        assert!(response_str.contains("tcp-pong"), "response: {response_str}");
    });
}

#[test]
fn test_sip_outbound_send() {
    test_runtime().block_on(async {
        let _sip_guard = TEST_SIP_SERVER_LOCK.lock().await;
        // Mock remote SIP peer listening on UDP
        let peer = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let peer_addr = peer.local_addr().unwrap();

        crate::asyncrt::spawn(async move {
            let mut buf = vec![0u8; 4096];
            if let Ok((n, source)) = peer.recv_from(&mut buf).await {
                let req_str = String::from_utf8_lossy(&buf[..n]);
                assert!(req_str.contains("MESSAGE"));
                assert!(req_str.contains("hello-outbound"));

                // Respond 200 OK
                let ok_resp = format!(
                    "SIP/2.0 200 OK\r\nVia: SIP/2.0/UDP {source};branch=z9hG4bK-outbound-test\r\nFrom: <sip:alice@test>;tag=1\r\nTo: <sip:bob@test>;tag=2\r\nCall-ID: outbound-call-id\r\nCSeq: 1 MESSAGE\r\nContent-Length: 12\r\n\r\nacknowledged"
                );
                let _ = peer.send_to(ok_resp.as_bytes(), source).await;
            }
        })
        .detach();

        let src = format!(
            r#"
            import {{ SipRequest, send }} from "celld:sip";
            export default {{
                async fetch(req) {{
                    const sipReq = new SipRequest("sip:bob@{peer_addr}", {{
                        method: "MESSAGE",
                        headers: {{
                            "Via": "SIP/2.0/UDP 127.0.0.1:5060;branch=z9hG4bK-outbound-test",
                            "From": "<sip:alice@test>;tag=1",
                            "To": "<sip:bob@test>",
                            "Call-ID": "outbound-call-id",
                            "CSeq": "1 MESSAGE",
                        }},
                        body: "hello-outbound",
                    }});
                    const resp = await send(sipReq);
                    return Response.json({{
                        status: resp.status,
                        text: await resp.text(),
                        peer: resp.peer,
                    }});
                }}
            }};
            "#
        );

        let runtime = start_stateless_worker(&src);
        let runtime_clone = runtime.clone();
        let runtime_provider: Arc<dyn Fn() -> Option<StatelessRuntime> + Send + Sync> =
            Arc::new(move || Some(runtime_clone.clone()));

        let udp = Arc::new(tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let listen_addr = udp.local_addr().unwrap();
        let tcp = tokio::net::TcpListener::bind(listen_addr).await.unwrap();

        start_sip_server(udp.clone(), tcp, runtime_provider).await.unwrap();

        let http_res = runtime
            .fetch(
                "http://localhost/test".to_string(),
                "GET".to_string(),
                RequestBody::Bytes(bytes::Bytes::new()),
                Vec::new(),
                None,
            )
            .await
            .unwrap();

        assert_eq!(http_res.status, 200, "error: {}", String::from_utf8_lossy(&http_res.body));
        let json: serde_json::Value = serde_json::from_slice(&http_res.body).unwrap();
        assert_eq!(json["status"], 200);
        assert_eq!(json["text"], "acknowledged");
        assert_eq!(json["peer"]["remoteAddress"], peer_addr.to_string());
        assert_eq!(json["peer"]["localAddress"], listen_addr.to_string());
        assert_eq!(json["peer"]["transport"], "udp");
    });
}

#[test]
fn test_stateless_runtime_sip_direct() {
    test_runtime().block_on(async {
        let src = r#"
            import { SipResponse } from "celld:sip";
            export default {
                async fetch() { return new Response("ok"); },
                async sip(req) {
                    return new SipResponse(200, {
                        headers: {
                            "X-Echo-URI": req.uri,
                            "X-Echo-Method": req.method,
                            "X-Echo-Header": req.headers.get("X-Foo"),
                        },
                        body: "direct-sip-success",
                    });
                }
            };
        "#;
        let runtime = start_stateless_worker(src);
        let req = SipRequestWire {
            method: "NOTIFY".to_string(),
            uri: "sip:alice@celld.test".to_string(),
            version: "SIP/2.0".to_string(),
            headers: vec![("X-Foo".to_string(), "BarValue".to_string())],
            body: b"ping-payload".to_vec(),
            tx_id: 999,
            ..Default::default()
        };
        let peer = SipPeerWire {
            transport: "udp".to_string(),
            remote_address: "10.0.0.1:5060".to_string(),
            local_address: "10.0.0.2:5060".to_string(),
            trusted: false,
        };

        let resp = runtime.sip(None, req, peer).await.unwrap().expect("expected response");
        assert_eq!(resp.status, 200);
        assert_eq!(resp.body, b"direct-sip-success");
        let x_uri = resp.headers.iter().find(|(k, _)| k.eq_ignore_ascii_case("X-Echo-URI")).map(|(_, v)| v.as_str());
        assert_eq!(x_uri, Some("sip:alice@celld.test"));
        let x_foo = resp.headers.iter().find(|(k, _)| k.eq_ignore_ascii_case("X-Echo-Header")).map(|(_, v)| v.as_str());
        assert_eq!(x_foo, Some("BarValue"));
    });
}

#[test]
fn test_named_entrypoint_sip() {
    test_runtime().block_on(async {
        let src = r#"
            import { SipResponse } from "celld:sip";
            import { WorkerEntrypoint } from "cloudflare:workers";
            export class MySipService extends WorkerEntrypoint {
                async sip(req) {
                    return new SipResponse(200, {
                        headers: { "X-Service": "MySipService" },
                        body: "service-handled",
                    });
                }
            }
            export default {
                async fetch() { return new Response("ok"); },
            };
        "#;
        let runtime = start_stateless_worker(src);
        let req = SipRequestWire {
            method: "INVITE".to_string(),
            uri: "sip:service@celld.test".to_string(),
            version: "SIP/2.0".to_string(),
            headers: Vec::new(),
            body: Vec::new(),
            tx_id: 1,
            ..Default::default()
        };
        let peer = SipPeerWire {
            transport: "tcp".to_string(),
            remote_address: "10.0.0.1:5060".to_string(),
            local_address: "10.0.0.2:5060".to_string(),
            trusted: false,
        };

        let resp = runtime.sip(Some("MySipService".to_string()), req, peer).await.unwrap().expect("expected response");
        assert_eq!(resp.status, 200);
        assert_eq!(resp.body, b"service-handled");
    });
}

#[test]
fn test_sip_b2bua_invite_ack_bye_forwarding() {
    test_runtime().block_on(async {
        let _sip_guard = TEST_SIP_SERVER_LOCK.lock().await;
        // Downstream B-leg UAS peer
        let b_leg = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let b_leg_addr = b_leg.local_addr().unwrap();
        let (ack_tx, ack_rx) = tokio::sync::oneshot::channel::<bool>();

        crate::asyncrt::spawn(async move {
            let mut ack_tx = Some(ack_tx);
            let mut buf = vec![0u8; 4096];
            for _ in 0..3 {
                let Ok((n, source)) = b_leg.recv_from(&mut buf).await else {
                    break;
                };
                let Ok(rsip::SipMessage::Request(req)) = parse_message(&buf[..n]) else {
                    continue;
                };
                let method = req.method.to_string();
                if method == "INVITE" || method == "BYE" {
                    let resp_bytes = build_synthetic_response(
                        &req,
                        200,
                        &[("Contact", "<sip:uas@127.0.0.1:5070>")],
                    );
                    let _ = b_leg.send_to(&resp_bytes, source).await;
                } else if method == "ACK" {
                    if let Some(tx) = ack_tx.take() {
                        let _ = tx.send(true);
                    }
                }
            }
        })
        .detach();

        let src = format!(
            r#"
            import {{ SipRequest, send }} from "celld:sip";
            export default {{
                async fetch() {{ return new Response("ok"); }},
                async sip(req) {{
                    const callId = req.headers.get("Call-ID") || "b2b-1";
                    const cseq = req.headers.get("CSeq") || `1 ${{req.method}}`;
                    const outReq = new SipRequest(req.method, "sip:uas@{b_leg_addr}", {{
                        headers: {{
                            "From": req.headers.get("From") || "<sip:a@test>;tag=1",
                            "To": req.headers.get("To") || "<sip:b@test>",
                            "Call-ID": `b2b-${{callId}}`,
                            "CSeq": cseq,
                        }},
                        body: req.body,
                    }});
                    const outRes = await send(outReq);
                    if (req.method === "ACK") {{
                        return;
                    }}
                    return req.createResponse(outRes.status, outRes.reason, {{
                        "Contact": "<sip:b2bua@127.0.0.1:5060>",
                    }}, outRes.body);
                }}
            }};
            "#
        );

        let runtime = start_stateless_worker(&src);
        let runtime_clone = runtime.clone();
        let runtime_provider: Arc<dyn Fn() -> Option<StatelessRuntime> + Send + Sync> =
            Arc::new(move || Some(runtime_clone.clone()));

        let udp = Arc::new(tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let listen_addr = udp.local_addr().unwrap();
        let tcp = tokio::net::TcpListener::bind(listen_addr).await.unwrap();

        start_sip_server(udp.clone(), tcp, runtime_provider).await.unwrap();

        let uac = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let uac_addr = uac.local_addr().unwrap();
        let mut buf = vec![0u8; 4096];

        // 1. Send INVITE
        let invite = format!(
            "INVITE sip:b2bua@{listen_addr} SIP/2.0\r\nVia: SIP/2.0/UDP {uac_addr};branch=z9hG4bK-b2b-inv;rport\r\nFrom: <sip:caller@test>;tag=uac1\r\nTo: <sip:b2bua@test>\r\nCall-ID: call-b2b-1\r\nCSeq: 1 INVITE\r\nContent-Length: 0\r\n\r\n"
        );
        uac.send_to(invite.as_bytes(), listen_addr).await.unwrap();
        let inv_resp =
            recv_udp_final_sip_response(&uac, std::time::Duration::from_secs(3)).await;
        assert!(inv_resp.starts_with("SIP/2.0 200"), "unexpected INVITE resp: {inv_resp}");

        // 2. Send ACK (forwarded via send() to B-leg without hanging)
        let ack = format!(
            "ACK sip:b2bua@{listen_addr} SIP/2.0\r\nVia: SIP/2.0/UDP {uac_addr};branch=z9hG4bK-b2b-ack;rport\r\nFrom: <sip:caller@test>;tag=uac1\r\nTo: <sip:b2bua@test>;tag=uas1\r\nCall-ID: call-b2b-1\r\nCSeq: 1 ACK\r\nContent-Length: 0\r\n\r\n"
        );
        uac.send_to(ack.as_bytes(), listen_addr).await.unwrap();
        let ack_received = crate::asyncrt::timeout(std::time::Duration::from_secs(3), ack_rx)
            .await
            .expect("B-leg ACK timeout")
            .unwrap();
        assert!(ack_received);

        // 3. Send BYE
        let bye = format!(
            "BYE sip:b2bua@{listen_addr} SIP/2.0\r\nVia: SIP/2.0/UDP {uac_addr};branch=z9hG4bK-b2b-bye;rport\r\nFrom: <sip:caller@test>;tag=uac1\r\nTo: <sip:b2bua@test>;tag=uas1\r\nCall-ID: call-b2b-1\r\nCSeq: 2 BYE\r\nContent-Length: 0\r\n\r\n"
        );
        uac.send_to(bye.as_bytes(), listen_addr).await.unwrap();
        let (n, _) = crate::asyncrt::timeout(
            std::time::Duration::from_secs(3),
            uac.recv_from(&mut buf),
        )
        .await
        .expect("BYE 200 OK timeout")
        .unwrap();
        let bye_resp = String::from_utf8_lossy(&buf[..n]);
        assert!(bye_resp.starts_with("SIP/2.0 200"), "unexpected BYE resp: {bye_resp}");
    });
}

#[test]
fn test_estimate_wire_request_len_and_wire_via_branch() {
    let with_via = SipRequestWire {
        method: "INVITE".to_string(),
        uri: "sip:bob@127.0.0.1:5060".to_string(),
        version: "SIP/2.0".to_string(),
        headers: vec![
            ("Via".to_string(), "SIP/2.0/UDP 127.0.0.1:5060;branch=z9hG4bK-test-1;rport".to_string()),
            ("From".to_string(), "<sip:alice@test>;tag=1".to_string()),
            ("To".to_string(), "<sip:bob@test>".to_string()),
            ("Call-ID".to_string(), "call-len-1".to_string()),
            ("CSeq".to_string(), "1 INVITE".to_string()),
        ],
        body: b"v=0\r\no=- 1 1 IN IP4 127.0.0.1\r\n".to_vec(),
        tx_id: 0,
        ..Default::default()
    };
    assert_eq!(
        extract_wire_via_branch(&with_via.headers).as_deref(),
        Some("z9hG4bK-test-1")
    );
    let actual_len = serialize_request(&wire_to_request(&with_via).unwrap()).len();
    assert_eq!(estimate_wire_request_len(&with_via), actual_len);

    let compact_via = vec![
        ("v".to_string(), "SIP/2.0/UDP 127.0.0.1:5060;Branch=z9hG4bK-compact".to_string()),
    ];
    assert_eq!(
        extract_wire_via_branch(&compact_via).as_deref(),
        Some("z9hG4bK-compact")
    );
    let missing_branch = vec![
        ("Via".to_string(), "SIP/2.0/UDP 127.0.0.1:5060;rport".to_string()),
    ];
    assert_eq!(extract_wire_via_branch(&missing_branch), None);
}

#[test]
fn test_sip_binary_non_utf8_dispatch_roundtrip() {
    test_runtime().block_on(async {
        let src = r#"
            import { SipResponse } from "celld:sip";
            export default {
                async fetch() { return new Response("ok"); },
                async sip(req) {
                    const raw = req.bytes();
                    const echoed = new Uint8Array(raw.length);
                    echoed.set(raw);
                    return new SipResponse(200, {
                        headers: { "X-Body-Len": String(raw.length) },
                        body: echoed,
                    });
                }
            };
        "#;
        let runtime = start_stateless_worker(src);
        let payload = vec![0x00, 0x01, 0xfe, 0xff, 0x42, 0x80];
        let req = SipRequestWire {
            method: "MESSAGE".to_string(),
            uri: "sip:binary@celld.test".to_string(),
            version: "SIP/2.0".to_string(),
            headers: vec![("Call-ID".to_string(), "bin-dispatch-1".to_string())],
            body: payload.clone(),
            tx_id: 42,
            ..Default::default()
        };
        let peer = SipPeerWire {
            transport: "udp".to_string(),
            remote_address: "10.0.0.1:5060".to_string(),
            local_address: "10.0.0.2:5060".to_string(),
            trusted: false,
        };

        let resp = runtime.sip(None, req, peer).await.unwrap().expect("expected response");
        assert_eq!(resp.status, 200);
        assert_eq!(resp.body, payload);
    });
}

#[test]
fn test_sip_binary_body_framing_roundtrip() {
    test_runtime().block_on(async {
        let _sip_guard = TEST_SIP_SERVER_LOCK.lock().await;
        let peer = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let peer_addr = peer.local_addr().unwrap();

        crate::asyncrt::spawn(async move {
            let mut buf = vec![0u8; 4096];
            for i in 0..2 {
                let (n, source) = peer.recv_from(&mut buf).await.unwrap();
                let msg = parse_message(&buf[..n]).expect("valid outbound SIP msg");
                let rsip::SipMessage::Request(req) = msg else {
                    panic!("expected request");
                };
                let via_branch = req
                    .headers
                    .iter()
                    .find_map(|h| match h {
                        rsip::Header::Via(v) => extract_branch_param(&v.to_string()),
                        _ => None,
                    })
                    .expect("generated Via branch");
                assert!(
                    via_branch.starts_with("z9hG4bK"),
                    "unexpected branch: {via_branch}"
                );
                let via = req
                    .headers
                    .iter()
                    .find_map(|h| match h {
                        rsip::Header::Via(v) => Some(v.to_string()),
                        _ => None,
                    })
                    .unwrap();
                let from = req
                    .headers
                    .iter()
                    .find_map(|h| match h {
                        rsip::Header::From(v) => Some(v.to_string()),
                        _ => None,
                    })
                    .unwrap();
                let to = req
                    .headers
                    .iter()
                    .find_map(|h| match h {
                        rsip::Header::To(v) => Some(v.to_string()),
                        _ => None,
                    })
                    .unwrap();
                let call_id = req
                    .headers
                    .iter()
                    .find_map(|h| match h {
                        rsip::Header::CallId(v) => Some(v.to_string()),
                        _ => None,
                    })
                    .unwrap();
                let cseq = req
                    .headers
                    .iter()
                    .find_map(|h| match h {
                        rsip::Header::CSeq(v) => Some(v.to_string()),
                        _ => None,
                    })
                    .unwrap();

                let resp_body = if i == 0 {
                    assert_eq!(req.body, b"inbound-sdp-0\r\n");
                    b"outbound-reply-0".to_vec()
                } else {
                    assert!(req.body.is_empty());
                    Vec::new()
                };
                let resp_wire = SipResponseWire {
                    status: 200,
                    reason: "OK".to_string(),
                    headers: vec![
                        ("Via".to_string(), via),
                        ("From".to_string(), from),
                        ("To".to_string(), format!("{to};tag=peer1")),
                        ("Call-ID".to_string(), call_id),
                        ("CSeq".to_string(), cseq),
                    ],
                    body: resp_body,
                    peer: None,
                };
                let resp_bytes = serialize_response(&wire_to_response(&resp_wire).unwrap());
                peer.send_to(&resp_bytes, source).await.unwrap();
            }
        })
        .detach();

        let src = format!(
            r#"
            import {{ SipRequest, send }} from "celld:sip";
            export default {{
                async fetch() {{ return new Response("ok"); }},
                async sip(req) {{
                    const outReq = new SipRequest("sip:peer@{peer_addr}", {{
                        method: "MESSAGE",
                        headers: {{
                            "From": req.headers.get("From"),
                            "To": req.headers.get("To"),
                            "Call-ID": req.headers.get("Call-ID"),
                            "CSeq": req.headers.get("CSeq"),
                        }},
                        body: req.bytes(),
                    }});
                    const outResp = await send(outReq);
                    const resp = req.createResponse(outResp.status, outResp.reason, {{}}, outResp.bytes());
                    await req.respond(resp);
                }}
            }};
            "#
        );

        let runtime = start_stateless_worker(&src);
        let runtime_clone = runtime.clone();
        let runtime_provider: Arc<dyn Fn() -> Option<StatelessRuntime> + Send + Sync> =
            Arc::new(move || Some(runtime_clone.clone()));

        let udp = Arc::new(tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let listen_addr = udp.local_addr().unwrap();
        let tcp = tokio::net::TcpListener::bind(listen_addr).await.unwrap();
        start_sip_server(udp.clone(), tcp, runtime_provider)
            .await
            .unwrap();

        let uac = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let uac_addr = uac.local_addr().unwrap();
        let mut buf = vec![0u8; 4096];

        // 1. Non-empty body: begin_sip -> send() (generated Via, binary frame) -> req.respond()
        let body1 = "inbound-sdp-0\r\n";
        let msg1 = format!(
            "MESSAGE sip:srv@{listen_addr} SIP/2.0\r\nVia: SIP/2.0/UDP {uac_addr};branch=z9hG4bK-bin-1;rport\r\nFrom: <sip:uac@test>;tag=a1\r\nTo: <sip:srv@test>\r\nCall-ID: call-bin-1\r\nCSeq: 1 MESSAGE\r\nContent-Length: {}\r\n\r\n{body1}",
            body1.len()
        );
        uac.send_to(msg1.as_bytes(), listen_addr).await.unwrap();
        let (n, _) = crate::asyncrt::timeout(
            std::time::Duration::from_secs(3),
            uac.recv_from(&mut buf),
        )
        .await
        .expect("binary roundtrip 1 timeout")
        .unwrap();
        let rsip::SipMessage::Response(resp1) = parse_message(&buf[..n]).unwrap() else {
            panic!("expected response 1");
        };
        assert_eq!(resp1.status_code.code(), 200);
        assert_eq!(resp1.body, b"outbound-reply-0");

        // 2. Empty body through both send() and req.respond()
        let msg2 = format!(
            "MESSAGE sip:srv@{listen_addr} SIP/2.0\r\nVia: SIP/2.0/UDP {uac_addr};branch=z9hG4bK-bin-2;rport\r\nFrom: <sip:uac@test>;tag=a2\r\nTo: <sip:srv@test>\r\nCall-ID: call-bin-2\r\nCSeq: 2 MESSAGE\r\nContent-Length: 0\r\n\r\n"
        );
        uac.send_to(msg2.as_bytes(), listen_addr).await.unwrap();
        let (n, _) = crate::asyncrt::timeout(
            std::time::Duration::from_secs(3),
            uac.recv_from(&mut buf),
        )
        .await
        .expect("binary roundtrip 2 timeout")
        .unwrap();
        let rsip::SipMessage::Response(resp2) = parse_message(&buf[..n]).unwrap() else {
            panic!("expected response 2");
        };
        assert_eq!(resp2.status_code.code(), 200);
        assert!(resp2.body.is_empty());
    });
}

#[test]
fn test_sip_multi_udp_replies_use_originating_socket_and_split_tcp() {
    test_runtime().block_on(async {
        let _sip_guard = TEST_SIP_SERVER_LOCK.lock().await;
        let src = r#"
            import { SipResponse } from "celld:sip";
            export default {
                async fetch() { return new Response("ok"); },
                async sip(req) {
                    return req.createResponse(200, "OK", {
                        "X-Local": req.peer ? req.peer.localAddress : "none",
                    });
                }
            };
        "#;
        let runtime = start_stateless_worker(src);
        let runtime_clone = runtime.clone();
        let runtime_provider: Arc<dyn Fn() -> Option<StatelessRuntime> + Send + Sync> =
            Arc::new(move || Some(runtime_clone.clone()));

        let udp_a = Arc::new(tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let udp_b = Arc::new(tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let addr_a = udp_a.local_addr().unwrap();
        let addr_b = udp_b.local_addr().unwrap();
        let tcp = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tcp_addr = tcp.local_addr().unwrap();
        assert_ne!(addr_a, addr_b);
        assert_ne!(tcp_addr, addr_a);

        start_sip_server_multi(
            SipListeners {
                udps: vec![udp_a.clone(), udp_b.clone()],
                tcp,
                tls: None,
            },
            SipConfig::default(),
            runtime_provider,
        )
        .await
        .unwrap();

        let client = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let client_addr = client.local_addr().unwrap();
        let mut buf = vec![0u8; 4096];

        for (idx, target_addr) in [addr_a, addr_b].into_iter().enumerate() {
            let msg = format!(
                "OPTIONS sip:srv@{target_addr} SIP/2.0\r\nVia: SIP/2.0/UDP {client_addr};branch=z9hG4bK-multi-{idx};rport\r\nFrom: <sip:c@test>;tag=t{idx}\r\nTo: <sip:srv@test>\r\nCall-ID: multi-{idx}\r\nCSeq: 1 OPTIONS\r\nContent-Length: 0\r\n\r\n"
            );
            client.send_to(msg.as_bytes(), target_addr).await.unwrap();
            let (n, from_addr) = crate::asyncrt::timeout(
                std::time::Duration::from_secs(3),
                client.recv_from(&mut buf),
            )
            .await
            .expect("multi-udp response timeout")
            .unwrap();
            assert_eq!(
                from_addr, target_addr,
                "response must exit through originating UDP socket"
            );
            let text = String::from_utf8_lossy(&buf[..n]);
            assert!(text.starts_with("SIP/2.0 200"), "resp: {text}");
            assert!(
                text.contains(&format!("{target_addr}")),
                "expected localAddress={target_addr} in {text}"
            );
        }

        // Also verify split TCP port serves independently
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let mut stream = tokio::net::TcpStream::connect(tcp_addr).await.unwrap();
        let local_tcp = stream.local_addr().unwrap();
        let tcp_msg = format!(
            "OPTIONS sip:srv@{tcp_addr} SIP/2.0\r\nVia: SIP/2.0/TCP {local_tcp};branch=z9hG4bK-split-tcp\r\nFrom: <sip:c@test>;tag=ttcp\r\nTo: <sip:srv@test>\r\nCall-ID: split-tcp-1\r\nCSeq: 1 OPTIONS\r\nContent-Length: 0\r\n\r\n"
        );
        stream.write_all(tcp_msg.as_bytes()).await.unwrap();
        let n = crate::asyncrt::timeout(
            std::time::Duration::from_secs(3),
            stream.read(&mut buf),
        )
        .await
        .expect("split-tcp response timeout")
        .unwrap();
        let tcp_text = String::from_utf8_lossy(&buf[..n]);
        assert!(tcp_text.starts_with("SIP/2.0 200"), "tcp resp: {tcp_text}");
        assert!(tcp_text.contains(&format!("{tcp_addr}")), "tcp resp: {tcp_text}");
    });
}

#[test]
fn test_sip_ipv6_wire_codec_and_b2bua_roundtrip() {
    // 1. Verify exact Fly 6PN IPv6 REGISTER packet parses cleanly
    let raw_6pn = concat!(
        "REGISTER sip:[fdaa:0:4693:a7b:82e:aa6c:99a7:2]:5060 SIP/2.0\r\n",
        "Via: SIP/2.0/UDP [fdaa:0:4693:a7b:823:8417:e945:2]:16999;branch=z9hG4bK-783-1-0;rport\r\n",
        "From: user1 <sip:user1@[fdaa:0:4693:a7b:82e:aa6c:99a7:2]:5060>;tag=783SIPpTag011\r\n",
        "To: stateless-reg <sip:stateless-reg@[fdaa:0:4693:a7b:82e:aa6c:99a7:2]:5060>\r\n",
        "Call-ID: 1-783@fdaa:0:4693:a7b:823:8417:e945:2\r\n",
        "CSeq: 1 REGISTER\r\n",
        "Contact: <sip:user1@[fdaa:0:4693:a7b:823:8417:e945:2]:16999;transport=UDP>\r\n",
        "Expires: 3600\r\n",
        "Content-Length: 0\r\n\r\n"
    );
    let ParsedSipMessage::Request(parsed) = parse_wire_message(raw_6pn.as_bytes()).unwrap() else {
        panic!("expected SIP request");
    };
    assert_eq!(parsed.method, "REGISTER");
    assert_eq!(parsed.uri, "sip:[fdaa:0:4693:a7b:82e:aa6c:99a7:2]:5060");
    let TopVia { host, port, has_rport, branch } = top_via(&parsed.headers);
    assert_eq!(host, "[fdaa:0:4693:a7b:823:8417:e945:2]");
    assert_eq!(port, Some(16999));
    assert!(has_rport);
    assert_eq!(branch, "z9hG4bK-783-1-0");

    // 2. End-to-end [::1] IPv6 UDP + TCP + B2BUA send() test
    test_runtime().block_on(async {
        let _sip_guard = TEST_SIP_SERVER_LOCK.lock().await;
        let Ok(b_leg) = tokio::net::UdpSocket::bind("[::1]:0").await else {
            return; // skip socket portion if IPv6 loopback disabled
        };
        let b_leg_addr = b_leg.local_addr().unwrap();
        crate::asyncrt::spawn(async move {
            let mut buf = vec![0u8; 4096];
            if let Ok((n, source)) = b_leg.recv_from(&mut buf).await {
                if let Ok(ParsedSipMessage::Request(req)) = parse_wire_message(&buf[..n]) {
                    let resp = build_wire_synthetic_response(
                        &req,
                        200,
                        &[("Contact", &format!("<sip:uas@{b_leg_addr}>"))],
                    );
                    let _ = b_leg.send_to(&resp, source).await;
                }
            }
        })
        .detach();

        let src = format!(
            r#"
            import {{ SipRequest, send }} from "celld:sip";
            export default {{
                async fetch() {{ return new Response("ok"); }},
                async sip(req) {{
                    if (req.method === "INVITE") {{
                        const outReq = new SipRequest("INVITE", "sip:uas@{b_leg_addr}", {{
                            headers: {{
                                "From": req.headers.get("From"),
                                "To": "<sip:uas@{b_leg_addr}>",
                                "Call-ID": "b2b-v6-" + req.headers.get("Call-ID"),
                                "CSeq": req.headers.get("CSeq"),
                            }}
                        }});
                        const outRes = await send(outReq);
                        return req.createResponse(outRes.status, outRes.reason, {{}});
                    }}
                    return req.createResponse(200, "OK", {{}});
                }}
            }};
            "#
        );
        let runtime = start_stateless_worker(&src);
        let runtime_clone = runtime.clone();
        let runtime_provider: Arc<dyn Fn() -> Option<StatelessRuntime> + Send + Sync> =
            Arc::new(move || Some(runtime_clone.clone()));

        let udp = Arc::new(tokio::net::UdpSocket::bind("[::1]:0").await.unwrap());
        let listen_addr = udp.local_addr().unwrap();
        let tcp = tokio::net::TcpListener::bind(listen_addr).await.unwrap();
        start_sip_server(udp, tcp, runtime_provider).await.unwrap();

        // IPv6 UDP INVITE -> B2BUA send() -> 200 OK
        let uac = tokio::net::UdpSocket::bind("[::1]:0").await.unwrap();
        let uac_addr = uac.local_addr().unwrap();
        let invite = format!(
            "INVITE sip:b2b@{listen_addr} SIP/2.0\r\nVia: SIP/2.0/UDP {uac_addr};branch=z9hG4bK-v6-1;rport\r\nFrom: <sip:uac@{uac_addr}>;tag=u1\r\nTo: <sip:b2b@{listen_addr}>\r\nCall-ID: call-v6-1\r\nCSeq: 1 INVITE\r\nContent-Length: 0\r\n\r\n"
        );
        uac.send_to(invite.as_bytes(), listen_addr).await.unwrap();
        let resp_txt =
            recv_udp_final_sip_response(&uac, std::time::Duration::from_secs(3)).await;
        assert!(resp_txt.starts_with("SIP/2.0 200"), "resp: {resp_txt}");

        let mut buf = vec![0u8; 4096];

        // IPv6 TCP REGISTER -> 200 OK
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let mut stream = tokio::net::TcpStream::connect(listen_addr).await.unwrap();
        let local_tcp = stream.local_addr().unwrap();
        let reg = format!(
            "REGISTER sip:{listen_addr} SIP/2.0\r\nVia: SIP/2.0/TCP {local_tcp};branch=z9hG4bK-v6-tcp\r\nFrom: <sip:uac@{local_tcp}>;tag=t2\r\nTo: <sip:reg@{listen_addr}>\r\nCall-ID: call-v6-tcp\r\nCSeq: 1 REGISTER\r\nContent-Length: 0\r\n\r\n"
        );
        stream.write_all(reg.as_bytes()).await.unwrap();
        let n = crate::asyncrt::timeout(
            std::time::Duration::from_secs(3),
            stream.read(&mut buf),
        )
        .await
        .expect("IPv6 TCP REGISTER response timeout")
        .unwrap();
        let tcp_txt = String::from_utf8_lossy(&buf[..n]);
        assert!(tcp_txt.starts_with("SIP/2.0 200"), "tcp resp: {tcp_txt}");
    });
}

async fn recv_udp_final_sip_response(
    sock: &tokio::net::UdpSocket,
    timeout: std::time::Duration,
) -> String {
    let mut buf = vec![0u8; 4096];
    let deadline = crate::asyncrt::mono_ms() + timeout.as_millis() as u64;
    loop {
        let rem_ms = deadline.saturating_sub(crate::asyncrt::mono_ms()).max(1);
        let (n, _) = crate::asyncrt::timeout(
            std::time::Duration::from_millis(rem_ms),
            sock.recv_from(&mut buf),
        )
        .await
        .expect("SIP UDP final response timeout")
        .unwrap();
        let txt = String::from_utf8_lossy(&buf[..n]).into_owned();
        if txt.starts_with("SIP/2.0 1") {
            continue;
        }
        return txt;
    }
}

async fn recv_tcp_final_sip_response(
    stream: &mut tokio::net::TcpStream,
    timeout: std::time::Duration,
) -> String {
    use tokio::io::AsyncReadExt as _;
    let mut acc = Vec::new();
    let mut buf = [0u8; 4096];
    let deadline = crate::asyncrt::mono_ms() + timeout.as_millis() as u64;
    loop {
        // Drain any complete provisional (1xx) frames buffered at the front of `acc`.
        while let Some(hdr_end) = acc.windows(4).position(|w| w == b"\r\n\r\n") {
            let hdr_bytes = &acc[..hdr_end + 4];
            let hdr_str = String::from_utf8_lossy(hdr_bytes);
            let cl: usize = hdr_str
                .lines()
                .find_map(|line| {
                    let (k, v) = line.split_once(':')?;
                    if k.trim().eq_ignore_ascii_case("content-length") {
                        v.trim().parse().ok()
                    } else {
                        None
                    }
                })
                .unwrap_or(0);
            let total_len = hdr_end + 4 + cl;
            if acc.len() < total_len {
                break;
            }
            if hdr_str.starts_with("SIP/2.0 1") {
                acc.drain(..total_len);
                continue;
            }
            let frame = String::from_utf8_lossy(&acc[..total_len]).into_owned();
            return frame;
        }
        let rem_ms = deadline.saturating_sub(crate::asyncrt::mono_ms()).max(1);
        let n = crate::asyncrt::timeout(
            std::time::Duration::from_millis(rem_ms),
            stream.read(&mut buf),
        )
        .await
        .expect("SIP TCP final response timeout")
        .unwrap();
        assert!(n > 0, "SIP TCP connection closed before final response");
        acc.extend_from_slice(&buf[..n]);
    }
}

#[test]
fn test_sip_invite_100_trying_retransmit_replay_and_handler_error_500() {
    test_runtime().block_on(async {
        let _sip_guard = TEST_SIP_SERVER_LOCK.lock().await;
        let src = r#"
            import { SipResponse } from "celld:sip";
            export default {
                async fetch() { return new Response("ok"); },
                async sip(req) {
                    const action = req.headers.get("X-Test-Action") || "ok";
                    if (action === "throw") {
                        throw new Error("boom in sip handler");
                    }
                    await new Promise(resolve => setTimeout(resolve, 600));
                    return new SipResponse(200, "OK", {}, "done");
                }
            };
        "#;
        let runtime = start_stateless_worker(src);
        let runtime_clone = runtime.clone();
        let runtime_provider: Arc<dyn Fn() -> Option<StatelessRuntime> + Send + Sync> =
            Arc::new(move || Some(runtime_clone.clone()));

        let udp = Arc::new(tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let listen_addr = udp.local_addr().unwrap();
        let tcp = tokio::net::TcpListener::bind(listen_addr).await.unwrap();
        start_sip_server(udp, tcp, runtime_provider)
            .await
            .unwrap();

        let uac = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let uac_addr = uac.local_addr().unwrap();
        let mut buf = vec![0u8; 4096];

        // 1. Slow INVITE: 100 Trying must arrive after about 200 ms, before the handler ends.
        let invite_ok = format!(
            "INVITE sip:slow@{listen_addr} SIP/2.0\r\nVia: SIP/2.0/UDP {uac_addr};branch=z9hG4bK-100-1;rport\r\nFrom: <sip:uac@test>;tag=u1\r\nTo: <sip:slow@test>\r\nCall-ID: call-100-1\r\nCSeq: 1 INVITE\r\nContent-Length: 0\r\n\r\n"
        );
        uac.send_to(invite_ok.as_bytes(), listen_addr).await.unwrap();
        let (n, _) = crate::asyncrt::timeout(
            std::time::Duration::from_millis(500),
            uac.recv_from(&mut buf),
        )
        .await
        .expect("expected 100 Trying while the handler runs")
        .unwrap();
        let first = String::from_utf8_lossy(&buf[..n]);
        assert!(first.starts_with("SIP/2.0 100"), "expected 100 Trying, got: {first}");

        // Retransmitted INVITE while Proceeding must replay cached 100 Trying before 200 OK.
        uac.send_to(invite_ok.as_bytes(), listen_addr).await.unwrap();
        let (n, _) = crate::asyncrt::timeout(
            std::time::Duration::from_secs(2),
            uac.recv_from(&mut buf),
        )
        .await
        .expect("expected replayed 100 Trying on INVITE retransmit")
        .unwrap();
        let replayed = String::from_utf8_lossy(&buf[..n]);
        assert!(replayed.starts_with("SIP/2.0 100"), "expected replayed 100 Trying, got: {replayed}");

        let final_ok = recv_udp_final_sip_response(&uac, std::time::Duration::from_secs(3)).await;
        assert!(final_ok.starts_with("SIP/2.0 200"), "expected 200 OK, got: {final_ok}");

        // 2. Throwing handler must return 500 Server Internal Error after 100 Trying.
        let invite_err = format!(
            "INVITE sip:err@{listen_addr} SIP/2.0\r\nVia: SIP/2.0/UDP {uac_addr};branch=z9hG4bK-err-1;rport\r\nFrom: <sip:uac@test>;tag=u2\r\nTo: <sip:err@test>\r\nCall-ID: call-err-1\r\nCSeq: 1 INVITE\r\nX-Test-Action: throw\r\nContent-Length: 0\r\n\r\n"
        );
        uac.send_to(invite_err.as_bytes(), listen_addr).await.unwrap();
        let err_resp = recv_udp_final_sip_response(&uac, std::time::Duration::from_secs(3)).await;
        assert!(err_resp.starts_with("SIP/2.0 500"), "expected 500 on handler error, got: {err_resp}");
    });
}

#[test]
fn test_sip_udp_200_ok_retransmits_until_ack_with_different_branch() {
    test_runtime().block_on(async {
        let _sip_guard = TEST_SIP_SERVER_LOCK.lock().await;
        let src = r#"
            import { SipResponse } from "celld:sip";
            export default {
                async fetch() { return new Response("ok"); },
                async sip(req) {
                    if (req.method === "ACK") {
                        return;
                    }
                    return new SipResponse(200, "OK", {}, "ok");
                }
            };
        "#;
        let runtime = start_stateless_worker(src);
        let runtime_clone = runtime.clone();
        let runtime_provider: Arc<dyn Fn() -> Option<StatelessRuntime> + Send + Sync> =
            Arc::new(move || Some(runtime_clone.clone()));

        let udp = Arc::new(tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let listen_addr = udp.local_addr().unwrap();
        let tcp = tokio::net::TcpListener::bind(listen_addr).await.unwrap();
        start_sip_server(udp, tcp, runtime_provider)
            .await
            .unwrap();

        let uac = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let uac_addr = uac.local_addr().unwrap();
        let invite = format!(
            "INVITE sip:uas@{listen_addr} SIP/2.0\r\nVia: SIP/2.0/UDP {uac_addr};branch=z9hG4bK-retx-inv;rport\r\nFrom: <sip:uac@test>;tag=uac1\r\nTo: <sip:uas@test>\r\nCall-ID: call-retx-200\r\nCSeq: 1 INVITE\r\nContent-Length: 0\r\n\r\n"
        );
        uac.send_to(invite.as_bytes(), listen_addr).await.unwrap();

        // Receive initial 200 OK (after 100 Trying).
        let ok1 = recv_udp_final_sip_response(&uac, std::time::Duration::from_secs(3)).await;
        assert!(ok1.starts_with("SIP/2.0 200"), "expected 200 OK, got: {ok1}");

        // Do not send ACK yet -> UAS must retransmit 200 OK at T1 (~500ms).
        let mut buf = vec![0u8; 4096];
        // Nodes of earlier tests may still repeat something to a port that is ours now.
        let own_message = async {
            loop {
                let (n, _) = uac.recv_from(&mut buf).await.unwrap();
                let message = String::from_utf8_lossy(&buf[..n]).to_string();
                if message.contains("call-retx-200") {
                    return message;
                }
            }
        };
        let ok2 = crate::asyncrt::timeout(std::time::Duration::from_millis(1200), own_message)
            .await
            .expect("expected 200 OK retransmission when ACK withheld");
        assert!(ok2.starts_with("SIP/2.0 200"), "expected retransmitted 200 OK, got: {ok2}");

        // The Worker returned a bare `SipResponse`. The runtime adds what a peer
        // needs to match it, including our tag.
        let to = ok1.lines().find_map(|line| line.strip_prefix("To: ")).expect("a To header");
        assert!(to.starts_with("<sip:uas@test>;tag="), "{to}");
        assert!(ok1.contains("branch=z9hG4bK-retx-inv"), "{ok1}");

        // Send end-to-end 2xx ACK with a NEW Via branch (RFC 3261 §13.2.2.4).
        let ack = format!(
            "ACK sip:uas@{listen_addr} SIP/2.0\r\nVia: SIP/2.0/UDP {uac_addr};branch=z9hG4bK-retx-ack;rport\r\nFrom: <sip:uac@test>;tag=uac1\r\nTo: {to}\r\nCall-ID: call-retx-200\r\nCSeq: 1 ACK\r\nContent-Length: 0\r\n\r\n"
        );
        uac.send_to(ack.as_bytes(), listen_addr).await.unwrap();

        // Give the actor loop a moment to consume the ACK and stop Timer G,
        // draining any retransmit already in flight, then verify silence.
        crate::asyncrt::sleep(std::time::Duration::from_millis(100)).await;
        while uac.try_recv_from(&mut buf).is_ok() {}
        let after_ack = crate::asyncrt::timeout(
            std::time::Duration::from_millis(1200),
            uac.recv_from(&mut buf),
        )
        .await;
        assert!(
            after_ack.is_err(),
            "expected no 200 OK retransmissions after ACK"
        );
    });
}
