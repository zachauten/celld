// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! V8 host ops for `celld:media`: `MediaSession`, `ReadableStream<ArrayBuffer>`,
//! `WritableStream<ArrayBuffer | ArrayBufferView>`, SDP helpers, and `MediaBridge`.

use super::*;
use crate::media::{
    BridgeOptions, CreateOfferOptions, DtmfSendOptions, MediaSessionOptions, MediaUpdatePatch,
    NegotiateError, NegotiateOptions,
};

/// The JSON for a finished negotiation. JavaScript throws `unsupported` as a typed error.
fn negotiated(
    result: Result<serde_json::Value, NegotiateError>,
) -> Result<String, String> {
    match result {
        Ok(value) => Ok(value.to_string()),
        Err(NegotiateError::Unsupported(reason)) => {
            Ok(serde_json::json!({ "unsupported": reason }).to_string())
        }
        Err(NegotiateError::Failed(reason)) => Err(reason),
    }
}

fn check_egress(scope: &mut v8::PinScope) -> bool {
    match &actor_runtime_state(scope).egress {
        EgressPolicy::Allow => true,
        EgressPolicy::Deny => {
            loader_throw(
                scope,
                "This worker is not permitted to access the internet via global functions.",
            );
            false
        }
        EgressPolicy::Broker(_) => {
            loader_throw(
                scope,
                "A globalOutbound Fetcher cannot broker celld:media in celld.",
            );
            false
        }
    }
}

pub(super) fn op_media_create(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    if !check_egress(scope) {
        return;
    }
    let raw = args.get(0).to_rust_string_lossy(scope);
    let opts: MediaSessionOptions = match serde_json::from_str(&raw) {
        Ok(opts) => opts,
        Err(err) => return loader_throw(scope, &format!("createMediaSession(): {err}")),
    };
    let context = event_context(scope);
    let cell_scope = current_cell_event(&context)
        .map(|frame| frame.root.map(|r| r.cell).unwrap_or(frame.storage));
    let id = crate::media::reserve_session_id();
    if cell_scope.is_none() {
        context.media_sessions.lock().unwrap().push(id);
    }
    let gate = opts
        .remote
        .is_some()
        .then(|| egress_gate_request(&context, celld_logic::Channel::Media));
    let async_id = asyncrt::enqueue(async move {
        if let Some(gate) = gate {
            await_egress_gate(gate).await?;
        }
        let meta = crate::media::create_session_with_id(id, cell_scope.clone(), opts).await?;
        if let Some(cell) = cell_scope {
            if let Some(pin_tx) = crate::host_channels::media_pin_tx() {
                let (reply, rx) = tokio::sync::oneshot::channel();
                if pin_tx
                    .send(crate::host_channels::MediaPinReq::Open {
                        cell,
                        session: meta.id,
                        reply,
                    })
                    .is_err()
                {
                    crate::media::close_session(meta.id, "actor_unavailable");
                    return Err("actor stopped while opening MediaSession".to_string());
                }
                match rx.await {
                    Ok(true) => {}
                    Ok(false) => {
                        crate::media::close_session(meta.id, "refused");
                        return Err(
                            "media session refused: the cell is leaving this node, or its media/pin budget is spent"
                                .to_string(),
                        );
                    }
                    Err(_) => {
                        crate::media::close_session(meta.id, "refused");
                        return Err("actor stopped while pinning MediaSession".to_string());
                    }
                }
            }
        }
        serde_json::to_string(&meta).map_err(|e| e.to_string())
    });
    rv.set(promise_for(scope, async_id));
}

pub(super) fn op_media_create_offer(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let id = args.get(0).integer_value(scope).unwrap_or(0) as u64;
    let raw = args.get(1).to_rust_string_lossy(scope);
    let opts: CreateOfferOptions = match serde_json::from_str(&raw) {
        Ok(opts) => opts,
        Err(err) => return loader_throw(scope, &format!("createOffer(): {err}")),
    };
    let Some(session) = crate::media::get_session(id) else {
        return loader_throw(scope, "MediaSession is closed");
    };
    let sdp = session.create_offer(opts);
    rv.set(v8::String::new(scope, &sdp).unwrap().into());
}

pub(super) fn op_media_accept_offer(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    if !check_egress(scope) {
        return;
    }
    let id = args.get(0).integer_value(scope).unwrap_or(0) as u64;
    let offer_sdp = args.get(1).to_rust_string_lossy(scope);
    let raw = args.get(2).to_rust_string_lossy(scope);
    let opts: NegotiateOptions = match serde_json::from_str(&raw) {
        Ok(opts) => opts,
        Err(err) => return loader_throw(scope, &format!("acceptOffer(): {err}")),
    };
    let gate = egress_gate_request(&event_context(scope), celld_logic::Channel::Media);
    let async_id = asyncrt::enqueue(async move {
        await_egress_gate(gate).await?;
        let session = crate::media::get_session(id).ok_or("MediaSession is closed")?;
        let result = session.accept_offer(&offer_sdp, opts).await;
        negotiated(result.map(|(answer_sdp, meta)| {
            serde_json::json!({
                "answerSdp": answer_sdp,
                "meta": meta,
            })
        }))
    });
    rv.set(promise_for(scope, async_id));
}

pub(super) fn op_media_apply_answer(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    if !check_egress(scope) {
        return;
    }
    let id = args.get(0).integer_value(scope).unwrap_or(0) as u64;
    let answer_sdp = args.get(1).to_rust_string_lossy(scope);
    let raw = args.get(2).to_rust_string_lossy(scope);
    let opts: NegotiateOptions = match serde_json::from_str(&raw) {
        Ok(opts) => opts,
        Err(err) => return loader_throw(scope, &format!("applyAnswer(): {err}")),
    };
    let gate = egress_gate_request(&event_context(scope), celld_logic::Channel::Media);
    let async_id = asyncrt::enqueue(async move {
        await_egress_gate(gate).await?;
        let session = crate::media::get_session(id).ok_or("MediaSession is closed")?;
        let result = session.apply_answer(&answer_sdp, opts).await;
        negotiated(result.map(|meta| serde_json::json!({ "meta": meta })))
    });
    rv.set(promise_for(scope, async_id));
}

pub(super) fn op_media_update(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    if !check_egress(scope) {
        return;
    }
    let id = args.get(0).integer_value(scope).unwrap_or(0) as u64;
    let raw = args.get(1).to_rust_string_lossy(scope);
    let patch: MediaUpdatePatch = match serde_json::from_str(&raw) {
        Ok(p) => p,
        Err(err) => return loader_throw(scope, &format!("update(): {err}")),
    };
    let gate = egress_gate_request(&event_context(scope), celld_logic::Channel::Media);
    let async_id = asyncrt::enqueue(async move {
        await_egress_gate(gate).await?;
        let session = crate::media::get_session(id).ok_or("MediaSession is closed")?;
        let meta = session.update(patch).await?;
        serde_json::to_string(&meta).map_err(|e| e.to_string())
    });
    rv.set(promise_for(scope, async_id));
}

pub(super) fn op_media_parse_sdp(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let raw = args.get(0).to_rust_string_lossy(scope);
    let parsed = match celld_logic::media::parse_sdp(&raw) {
        Ok(p) => p,
        Err(err) => return loader_throw(scope, &err),
    };
    let json = serde_json::json!({
        "origin": parsed.origin,
        "sessionName": parsed.session_name,
        "connection": parsed.connection,
        "audioPort": parsed.audio_port,
        "proto": parsed.proto,
        "payloadTypes": parsed.payload_types,
        "rtpmaps": parsed.rtpmaps.iter().map(|r| serde_json::json!({
            "pt": r.pt,
            "name": r.name,
            "clockRate": r.clock_rate,
        })).collect::<Vec<_>>(),
        "cryptos": parsed.cryptos.iter().map(|c| serde_json::json!({
            "tag": c.tag,
            "suite": c.suite,
            "keyBase64": c.key_b64,
        })).collect::<Vec<_>>(),
        "ptimeMs": parsed.ptime_ms,
        "rtcpMux": parsed.rtcp_mux,
        "rtcpPort": parsed.rtcp_port,
        "direction": parsed.direction.as_str(),
    })
    .to_string();
    rv.set(v8::String::new(scope, &json).unwrap().into());
}

pub(super) fn op_media_read(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let id = args.get(0).integer_value(scope).unwrap_or(0) as u64;
    let session = crate::media::get_session(id);
    let async_id = asyncrt::enqueue_io_context(async move {
        let Some(session) = session else {
            return Ok(asyncrt::OpOut::Str(String::new()));
        };
        match session.read_frame().await? {
            Some(frame) => Ok(asyncrt::OpOut::ArrayBuffer(frame)),
            None => Ok(asyncrt::OpOut::Str(String::new())),
        }
    });
    rv.set(promise_for(scope, async_id));
}

pub(super) fn op_media_write(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let id = args.get(0).integer_value(scope).unwrap_or(0) as u64;
    let gate = egress_gate_request(&event_context(scope), celld_logic::Channel::Media);
    if !gate.is_gated() {
        let Some(outcome) = with_buffer_source_slice(args.get(1), |slice| {
            let Some(session) = crate::media::get_session(id) else {
                return Err("MediaSession is closed".to_string());
            };
            session.try_write_bytes(slice)
        }) else {
            return loader_throw(
                scope,
                "MediaSession writable stream only accepts ArrayBuffer or ArrayBufferView values.",
            );
        };
        match outcome {
            Ok(crate::media::TryWriteOutcome::Written) => return,
            Ok(crate::media::TryWriteOutcome::WouldBlock(pending)) => {
                let async_id = asyncrt::enqueue(async move {
                    let session = crate::media::get_session(id).ok_or("MediaSession is closed")?;
                    session.write_pending(pending).await?;
                    Ok::<String, String>(String::new())
                });
                rv.set(promise_for(scope, async_id));
                return;
            }
            Err(err) => {
                loader_throw(scope, &err);
                return;
            }
        }
    }
    let Some(bytes) = buffer_source_bytes(args.get(1)) else {
        return loader_throw(
            scope,
            "MediaSession writable stream only accepts ArrayBuffer or ArrayBufferView values.",
        );
    };
    let async_id = asyncrt::enqueue(async move {
        await_egress_gate(gate).await?;
        let session = crate::media::get_session(id).ok_or("MediaSession is closed")?;
        session.write_bytes(bytes).await?;
        Ok::<String, String>(String::new())
    });
    rv.set(promise_for(scope, async_id));
}

pub(super) fn op_media_clear_output(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let id = args.get(0).integer_value(scope).unwrap_or(0) as u64;
    if let Some(session) = crate::media::get_session(id) {
        session.clear_output();
    }
}

pub(super) fn op_media_set_muted(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let id = args.get(0).integer_value(scope).unwrap_or(0) as u64;
    let muted = args.get(1).boolean_value(scope);
    if let Some(session) = crate::media::get_session(id) {
        session.set_muted(muted);
    }
}

pub(super) fn op_media_set_direction(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let id = args.get(0).integer_value(scope).unwrap_or(0) as u64;
    let dir = args.get(1).to_rust_string_lossy(scope);
    let async_id = asyncrt::enqueue(async move {
        let session = crate::media::get_session(id).ok_or("MediaSession is closed")?;
        let meta = session.set_direction(&dir)?;
        serde_json::to_string(&meta).map_err(|e| e.to_string())
    });
    rv.set(promise_for(scope, async_id));
}

pub(super) fn op_media_send_dtmf(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let id = args.get(0).integer_value(scope).unwrap_or(0) as u64;
    let digits = args.get(1).to_rust_string_lossy(scope);
    let raw_opts = args.get(2).to_rust_string_lossy(scope);
    let opts: DtmfSendOptions = match serde_json::from_str(&raw_opts) {
        Ok(o) => o,
        Err(err) => return loader_throw(scope, &format!("sendDtmf(): {err}")),
    };
    let gate = egress_gate_request(&event_context(scope), celld_logic::Channel::Media);
    let async_id = asyncrt::enqueue(async move {
        await_egress_gate(gate).await?;
        let session = crate::media::get_session(id).ok_or("MediaSession is closed")?;
        session.send_dtmf(&digits, opts)?;
        Ok::<String, String>(String::new())
    });
    rv.set(promise_for(scope, async_id));
}

pub(super) fn op_media_stats(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let id = args.get(0).integer_value(scope).unwrap_or(0) as u64;
    let async_id = asyncrt::enqueue(async move {
        let session = crate::media::get_session(id).ok_or("MediaSession is closed")?;
        serde_json::to_string(&session.stats()).map_err(|e| e.to_string())
    });
    rv.set(promise_for(scope, async_id));
}

pub(super) fn op_media_next_event(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let id = args.get(0).integer_value(scope).unwrap_or(0) as u64;
    let session = crate::media::get_session(id);
    let async_id = asyncrt::enqueue_unrefed(async move {
        let Some(session) = session else {
            return Ok(String::new());
        };
        match session.next_event().await {
            Some(ev) => serde_json::to_string(&ev).map_err(|e| e.to_string()),
            None => Ok(String::new()),
        }
    });
    rv.set(promise_for(scope, async_id));
}

pub(super) fn op_media_close(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let id = args.get(0).integer_value(scope).unwrap_or(0) as u64;
    let async_id = asyncrt::enqueue(async move {
        crate::media::close_session(id, "local");
        Ok::<String, String>(String::new())
    });
    rv.set(promise_for(scope, async_id));
}

pub(super) fn op_media_bridge_create(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    if !check_egress(scope) {
        return;
    }
    let id_a = args.get(0).integer_value(scope).unwrap_or(0) as u64;
    let id_b = args.get(1).integer_value(scope).unwrap_or(0) as u64;
    let raw = args.get(2).to_rust_string_lossy(scope);
    let opts: BridgeOptions = match serde_json::from_str(&raw) {
        Ok(o) => o,
        Err(err) => return loader_throw(scope, &format!("bridge(): {err}")),
    };
    let gate = egress_gate_request(&event_context(scope), celld_logic::Channel::Media);
    let async_id = asyncrt::enqueue(async move {
        await_egress_gate(gate).await?;
        let info = crate::media::create_bridge(id_a, id_b, opts)?;
        serde_json::to_string(&info).map_err(|e| e.to_string())
    });
    rv.set(promise_for(scope, async_id));
}

pub(super) fn op_media_bridge_stats(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let bridge_id = args.get(0).integer_value(scope).unwrap_or(0) as u64;
    let async_id = asyncrt::enqueue(async move {
        let stats = crate::media::bridge_stats(bridge_id)
            .ok_or("MediaBridge is closed or not found")?;
        serde_json::to_string(&stats).map_err(|e| e.to_string())
    });
    rv.set(promise_for(scope, async_id));
}

pub(super) fn op_media_bridge_close(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let bridge_id = args.get(0).integer_value(scope).unwrap_or(0) as u64;
    let async_id = asyncrt::enqueue(async move {
        crate::media::close_bridge(bridge_id);
        Ok::<String, String>(String::new())
    });
    rv.set(promise_for(scope, async_id));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::StatelessRuntime;

    fn test_runtime() -> &'static tokio::runtime::Runtime {
        crate::asyncrt::test_runtime()
    }

    fn start_stateless(src: &str) -> StatelessRuntime {
        let config = WorkerConfig::new(WorkerConfigOptions {
            src: src.to_string(),
            script_name: "media-test".to_string(),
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
    fn media_arraybuffer_loopback_pcmu_and_pcma() {
        test_runtime().block_on(async {
            let src = r#"
                import { createMediaSession } from "celld:media";
                export default {
                    async fetch() {
                        const a = await createMediaSession({
                            codec: "pcmu",
                            format: "pcm_s16le",
                            sampleRate: 8000,
                            jitterBuffer: { mode: "none" },
                        });
                        const b = await createMediaSession({
                            codec: "pcmu",
                            format: "pcm_s16le",
                            sampleRate: 8000,
                            jitterBuffer: { mode: "none" },
                        });
                        const offer = a.createOffer();
                        const answer = await b.acceptOffer(offer);
                        await a.applyAnswer(answer);

                        const input = new Int16Array(160);
                        for (let i = 0; i < 160; i++) {
                            input[i] = Math.round(Math.sin((2 * Math.PI * i) / 16) * 12000);
                        }
                        const writer = a.writable.getWriter();
                        const reader = b.readable.getReader();

                        // Write ArrayBuffer directly (and mutate input after write to verify snapshot)
                        const copyBuf = input.buffer.slice(0);
                        await writer.write(copyBuf);
                        new Int16Array(copyBuf).fill(0);

                        const res = await reader.read();
                        const outView = new Int16Array(res.value);
                        let maxAbs = 0;
                        let corr = 0;
                        for (let i = 0; i < outView.length; i++) {
                            maxAbs = Math.max(maxAbs, Math.abs(outView[i]));
                            corr += Math.abs(outView[i] - input[i]);
                        }
                        const avgErr = corr / outView.length;

                        await a.close();
                        await b.close();

                        return Response.json({
                            isArrayBuffer: res.value instanceof ArrayBuffer,
                            byteLength: res.value.byteLength,
                            maxAbs,
                            avgErr,
                            codecA: a.codec,
                            codecB: b.codec,
                        });
                    }
                };
            "#;
            let runtime = start_stateless(src);
            let resp = runtime
                .fetch(
                    "http://localhost/".to_string(),
                    "GET".to_string(),
                    RequestBody::Bytes(bytes::Bytes::new()),
                    Vec::new(),
                    None,
                )
                .await
                .unwrap();
            assert_eq!(resp.status, 200, "body: {}", String::from_utf8_lossy(&resp.body));
            let json: serde_json::Value = serde_json::from_slice(&resp.body).unwrap();
            assert_eq!(json["isArrayBuffer"], true);
            assert_eq!(json["byteLength"], 320);
            assert!(json["maxAbs"].as_i64().unwrap() > 8000);
            // G.711 mu-law quantization error is small (< 350 on amplitude 12000)
            assert!(json["avgErr"].as_f64().unwrap() < 400.0);
        });
    }

    #[test]
    fn media_srtp_required_and_wire_encryption() {
        test_runtime().block_on(async {
            let src = r#"
                import { createMediaSession, parseSdp } from "celld:media";
                export default {
                    async fetch() {
                        const a = await createMediaSession({
                            codecs: ["pcma", "pcmu"],
                            srtp: "required",
                            jitterBuffer: { mode: "none" },
                        });
                        const b = await createMediaSession({
                            codecs: ["pcma", "pcmu"],
                            srtp: "optional",
                            jitterBuffer: { mode: "none" },
                        });
                        const offer = a.createOffer();
                        const parsedOffer = parseSdp(offer);
                        const answer = await b.acceptOffer(offer);
                        await a.applyAnswer(answer);

                        const pcm = new Int16Array(160);
                        pcm.fill(4096);
                        await a.writable.getWriter().write(pcm);
                        const got = await b.readable.getReader().read();

                        const statsA = await a.getStats();
                        const statsB = await b.getStats();

                        // Also inject a bogus plaintext RTP packet into B; SRTP must reject it
                        const sock = await import("cloudflare:sockets");
                        const udp = sock.connect(b.localAddress, { protocol: "udp" });
                        const uw = udp.writable.getWriter();
                        const fakeRtp = new Uint8Array(172);
                        fakeRtp[0] = 0x80;
                        fakeRtp[1] = 8; // PCMA
                        await uw.write(fakeRtp);
                        await udp.close();

                        await new Promise(r => setTimeout(r, 40));
                        const statsBAfter = await b.getStats();

                        await a.close();
                        await b.close();

                        return Response.json({
                            offerProto: parsedOffer.proto,
                            offerCryptoCount: parsedOffer.cryptos.length,
                            srtpA: a.srtpActive,
                            srtpB: b.srtpActive,
                            codecA: a.codec,
                            codecB: b.codec,
                            gotBytes: got.value.byteLength,
                            packetsRecvBeforeFake: statsB.packetsReceived,
                            packetsRecvAfterFake: statsBAfter.packetsReceived,
                            packetsSentA: statsA.packetsSent,
                        });
                    }
                };
            "#;
            let runtime = start_stateless(src);
            let resp = runtime
                .fetch(
                    "http://localhost/".to_string(),
                    "GET".to_string(),
                    RequestBody::Bytes(bytes::Bytes::new()),
                    Vec::new(),
                    None,
                )
                .await
                .unwrap();
            assert_eq!(resp.status, 200, "body: {}", String::from_utf8_lossy(&resp.body));
            let json: serde_json::Value = serde_json::from_slice(&resp.body).unwrap();
            assert_eq!(json["offerProto"], "RTP/SAVP");
            assert_eq!(json["offerCryptoCount"], 1);
            assert_eq!(json["srtpA"], true);
            assert_eq!(json["srtpB"], true);
            assert_eq!(json["codecA"], "pcma");
            assert_eq!(json["codecB"], "pcma");
            assert_eq!(json["gotBytes"], 320);
            assert_eq!(json["packetsRecvBeforeFake"], 1);
            assert_eq!(json["packetsRecvAfterFake"], 1);
        });
    }

    #[test]
    fn media_resampling_f32_dtmf_and_barge_in() {
        test_runtime().block_on(async {
            let src = r#"
                import { createMediaSession } from "celld:media";
                export default {
                    async fetch() {
                        const a = await createMediaSession({
                            codec: "pcmu",
                            format: "pcm_f32le",
                            sampleRate: 24000,
                            jitterBuffer: { mode: "none" },
                        });
                        const b = await createMediaSession({
                            codec: "pcmu",
                            format: "pcm_s16le",
                            sampleRate: 16000,
                            jitterBuffer: { mode: "none" },
                        });
                        await a.applyAnswer(await b.acceptOffer(a.createOffer()));

                        // Queue 1 second of outbound audio, then clearOutput() for barge-in
                        const longBuf = new Float32Array(24000);
                        longBuf.fill(0.25);
                        const writer = a.writable.getWriter();
                        await writer.write(longBuf);
                        a.clearOutput();
                        const statsAfterClear = await a.getStats();

                        // Now write one 20ms frame at 24kHz f32le (480 samples = 1920 bytes)
                        const frame24k = new Float32Array(480);
                        for (let i = 0; i < 480; i++) frame24k[i] = 0.5;
                        await writer.write(frame24k.buffer);

                        // The pacer may put a few frames of the long buffer on the wire before
                        // clearOutput() runs. Skip those; barge-in means the rest never arrives.
                        const average = (pcm) => pcm.reduce((s, x) => s + x, 0) / pcm.length;
                        const reader = b.readable.getReader();
                        let staleFrames = 0;
                        let readRes = await reader.read();
                        while (average(new Int16Array(readRes.value)) < 12000 && staleFrames < 50) {
                            staleFrames++;
                            readRes = await reader.read();
                        }
                        const samples16k = new Int16Array(readRes.value);

                        // Send RFC 4733 DTMF digit and listen on B
                        const dtmfEvents = [];
                        b.addEventListener("dtmf", (e) => {
                            dtmfEvents.push({ digit: e.digit, durationMs: e.durationMs });
                        });
                        await a.sendDtmf("7#", { durationMs: 80, gapMs: 20 });

                        const deadline = Date.now() + 2000;
                        while (dtmfEvents.length < 2 && Date.now() < deadline) {
                            await new Promise(r => setTimeout(r, 20));
                        }

                        await a.close();
                        await b.close();

                        return Response.json({
                            clearedBufferedMs: statsAfterClear.outboundBufferedMs,
                            outIsArrayBuffer: readRes.value instanceof ArrayBuffer,
                            outSamples16k: samples16k.length,
                            sampleAvg: average(samples16k),
                            staleFrames,
                            dtmfEvents,
                        });
                    }
                };
            "#;
            let runtime = start_stateless(src);
            let resp = runtime
                .fetch(
                    "http://localhost/".to_string(),
                    "GET".to_string(),
                    RequestBody::Bytes(bytes::Bytes::new()),
                    Vec::new(),
                    None,
                )
                .await
                .unwrap();
            assert_eq!(resp.status, 200, "body: {}", String::from_utf8_lossy(&resp.body));
            let json: serde_json::Value = serde_json::from_slice(&resp.body).unwrap();
            assert_eq!(json["clearedBufferedMs"], 0);
            assert_eq!(json["outIsArrayBuffer"], true);
            assert_eq!(json["outSamples16k"], 320); // 20ms at 16kHz = 320 samples
            assert!(json["sampleAvg"].as_f64().unwrap() > 14000.0, "{json}");
            // One second is 50 frames; clearing must drop nearly all of them.
            assert!(json["staleFrames"].as_u64().unwrap() < 25, "{json}");
            assert_eq!(json["dtmfEvents"][0]["digit"], "7");
            assert_eq!(json["dtmfEvents"][1]["digit"], "#");
        });
    }

    #[test]
    fn media_bridge_passthrough_and_transcode_fast_paths() {
        test_runtime().block_on(async {
            let src = r#"
                import { createMediaSession, bridge } from "celld:media";
                export default {
                    async fetch() {
                        // Scenario 1: Passthrough bridge (callerA SRTP PCMU <-> b2bA <-> b2bB <-> calleeB plain PCMU)
                        const callerA = await createMediaSession({ codec: "pcmu", srtp: "required", jitterBuffer: { mode: "none" } });
                        const b2bA = await createMediaSession({ codec: "pcmu", srtp: "optional", jitterBuffer: { mode: "none" } });
                        const b2bB = await createMediaSession({ codec: "pcmu", srtp: "disabled", jitterBuffer: { mode: "none" } });
                        const calleeB = await createMediaSession({ codec: "pcmu", srtp: "disabled", jitterBuffer: { mode: "none" } });

                        await callerA.applyAnswer(await b2bA.acceptOffer(callerA.createOffer()));
                        await b2bB.applyAnswer(await calleeB.acceptOffer(b2bB.createOffer()));

                        const ptBridge = await bridge(b2bA, b2bB);
                        const pcm = new Int16Array(160);
                        pcm.fill(9000);
                        await callerA.writable.getWriter().write(pcm);
                        const gotB = await calleeB.readable.getReader().read();
                        const ptStats = await ptBridge.getStats();

                        // Unbridge cleanly without closing legs
                        await ptBridge.close();
                        const ptStatsAfter = await ptBridge.getStats().catch(() => null);

                        // Scenario 2: Transcode bridge (PCMU <-> PCMA)
                        const legX = await createMediaSession({ codec: "pcmu", jitterBuffer: { mode: "none" } });
                        const gwX = await createMediaSession({ codec: "pcmu", jitterBuffer: { mode: "none" } });
                        const gwY = await createMediaSession({ codec: "pcma", jitterBuffer: { mode: "none" } });
                        const legY = await createMediaSession({ codec: "pcma", jitterBuffer: { mode: "none" } });

                        await legX.applyAnswer(await gwX.acceptOffer(legX.createOffer()));
                        await gwY.applyAnswer(await legY.acceptOffer(gwY.createOffer()));

                        const tcBridge = await bridge(gwX, gwY);
                        const pcmX = new Int16Array(160);
                        pcmX.fill(-7000);
                        await legX.writable.getWriter().write(pcmX);
                        const gotY = await legY.readable.getReader().read();
                        const tcStats = await tcBridge.getStats();

                        await tcBridge.close();
                        for (const s of [callerA, b2bA, b2bB, calleeB, legX, gwX, gwY, legY]) {
                            await s.close();
                        }

                        return Response.json({
                            ptMode: ptBridge.mode,
                            ptPackets: ptStats.packetsAToB,
                            ptClosedStatsNull: ptStatsAfter === null,
                            gotBSample0: new Int16Array(gotB.value)[0],
                            tcMode: tcBridge.mode,
                            tcPackets: tcStats.packetsAToB,
                            gotYSample0: new Int16Array(gotY.value)[0],
                        });
                    }
                };
            "#;
            let runtime = start_stateless(src);
            let resp = runtime
                .fetch(
                    "http://localhost/".to_string(),
                    "GET".to_string(),
                    RequestBody::Bytes(bytes::Bytes::new()),
                    Vec::new(),
                    None,
                )
                .await
                .unwrap();
            assert_eq!(resp.status, 200, "body: {}", String::from_utf8_lossy(&resp.body));
            let json: serde_json::Value = serde_json::from_slice(&resp.body).unwrap();
            assert_eq!(json["ptMode"], "passthrough");
            assert_eq!(json["ptPackets"], 1);
            assert_eq!(json["ptClosedStatsNull"], true);
            assert!(json["gotBSample0"].as_i64().unwrap() > 8000);
            assert_eq!(json["tcMode"], "transcode");
            assert_eq!(json["tcPackets"], 1);
            assert!(json["gotYSample0"].as_i64().unwrap() < -6000);
        });
    }

    #[test]
    fn media_sip_offer_answer_and_worker_iocontext_cleanup() {
        test_runtime().block_on(async {
            let src = r#"
                import { SipResponse } from "celld:sip";
                import { createMediaSession } from "celld:media";

                export default {
                    async sip(request, env, ctx) {
                        if (request.method === "INVITE") {
                            const session = await createMediaSession({
                                codec: "pcmu",
                                jitterBuffer: { mode: "none" },
                            });
                            const answerSdp = await session.acceptOffer(await request.text());
                            ctx.waitUntil((async () => {
                                const r = session.readable.getReader();
                                const w = session.writable.getWriter();
                                const first = await r.read();
                                if (!first.done) {
                                    await w.write(first.value);
                                }
                                await new Promise(res => setTimeout(res, 60));
                                await session.close();
                            })());
                            return request.createResponse(200, "OK", {
                                "Content-Type": "application/sdp",
                            }, answerSdp);
                        }
                        return request.createResponse(200, "OK");
                    },
                    async fetch() {
                        // Open a session without explicit close(); IoContext retirement must close it.
                        const leaked = await createMediaSession({ codec: "pcmu" });
                        return Response.json({ id: leaked.id, port: leaked.localPort });
                    }
                };
            "#;
            let runtime = start_stateless(src);

            // 1. Verify Worker IoContext cleanup closes unclosed session after fetch returns.
            let resp = runtime
                .fetch(
                    "http://localhost/".to_string(),
                    "GET".to_string(),
                    RequestBody::Bytes(bytes::Bytes::new()),
                    Vec::new(),
                    None,
                )
                .await
                .unwrap();
            assert_eq!(resp.status, 200);
            let json: serde_json::Value = serde_json::from_slice(&resp.body).unwrap();
            let leaked_id = json["id"].as_u64().unwrap();
            // The reply is sent before the same turn retires the request, so the caller can
            // observe the response a moment before the session closes.
            crate::asyncrt::timeout(std::time::Duration::from_secs(2), async {
                while crate::media::get_session(leaked_id).is_some() {
                    crate::asyncrt::sleep(std::time::Duration::from_millis(1)).await;
                }
            })
            .await
            .expect("worker request retirement must close MediaSession");

            // 2. Verify celld:sip INVITE with SDP offer -> 200 OK SDP answer -> RTP echo!
            let caller = crate::media::create_session(
                None,
                MediaSessionOptions {
                    codec: Some("pcmu".to_string()),
                    jitter_buffer: Some(crate::media::JitterBufferOptions {
                        mode: Some("none".to_string()),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
            let caller_handle = crate::media::get_session(caller.id).unwrap();
            let offer_sdp = caller_handle.create_offer(CreateOfferOptions::default());

            let sip_req = crate::sip::SipRequestWire {
                method: "INVITE".to_string(),
                uri: "sip:echo@celld.test".to_string(),
                version: "SIP/2.0".to_string(),
                headers: vec![
                    ("Via".to_string(), "SIP/2.0/UDP 127.0.0.1:5060;branch=z9hG4bK-m1".to_string()),
                    ("From".to_string(), "<sip:caller@celld.test>;tag=c1".to_string()),
                    ("To".to_string(), "<sip:echo@celld.test>".to_string()),
                    ("Call-ID".to_string(), "call-media-1".to_string()),
                    ("CSeq".to_string(), "1 INVITE".to_string()),
                    ("Content-Type".to_string(), "application/sdp".to_string()),
                ],
                body: offer_sdp.into_bytes(),
                tx_id: 1,
                ..Default::default()
            };
            let peer = crate::sip::SipPeerWire {
                transport: "udp".to_string(),
                remote_address: "127.0.0.1:5060".to_string(),
                local_address: "127.0.0.1:5060".to_string(),
                trusted: false,
            };
            let sip_resp = runtime
                .sip(None, sip_req, peer)
                .await
                .unwrap()
                .expect("200 OK");
            assert_eq!(sip_resp.status, 200);
            let answer_sdp = String::from_utf8(sip_resp.body).unwrap();
            caller_handle
                .apply_answer(&answer_sdp, NegotiateOptions::default())
                .await
                .unwrap();

            let mut pcm = Vec::with_capacity(320);
            for _ in 0..160 {
                pcm.extend_from_slice(&5000i16.to_le_bytes());
            }
            caller_handle.write_bytes(pcm).await.unwrap();
            let echoed = crate::asyncrt::timeout(
                std::time::Duration::from_secs(2),
                caller_handle.read_frame(),
            )
            .await
            .expect("echo timeout")
            .expect("read_frame")
            .expect("expected echoed frame");
            assert_eq!(echoed.len(), 320);
            let sample0 = i16::from_le_bytes([echoed[0], echoed[1]]);
            assert!(sample0 > 4000, "expected echoed sample > 4000, got {sample0}");
            crate::media::close_session(caller.id, "test");
        });
    }

    #[test]
    fn unsupported_media_is_a_typed_error() {
        test_runtime().block_on(async {
            let src = r#"
                import { createMediaSession, UnsupportedMediaError } from "celld:media";
                const sdp = (...media) => [
                    "v=0", "o=- 1 1 IN IP4 127.0.0.1", "s=-", "c=IN IP4 127.0.0.1", "t=0 0",
                    ...media, "",
                ].join("\r\n");
                const caught = (promise) => promise.then(
                    () => null,
                    (error) => ({
                        name: error.name,
                        message: error.message,
                        typed: error instanceof UnsupportedMediaError,
                    }),
                );
                export default {
                    async fetch() {
                        const s = await createMediaSession();
                        s.createOffer();
                        const g729 = sdp("m=audio 4000 RTP/AVP 18");
                        const result = {
                            offer: await caught(s.acceptOffer(g729)),
                            answer: await caught(s.applyAnswer(g729)),
                            broken: await caught(s.acceptOffer(sdp("m=audio x RTP/AVP 0"))),
                            fallback: await s.acceptOffer(
                                sdp("m=video 5000 RTP/AVP 96", "m=audio 4000 RTP/AVP 0")),
                        };
                        await s.close();
                        return Response.json(result);
                    }
                };
            "#;
            let runtime = start_stateless(src);
            let resp = runtime
                .fetch(
                    "http://localhost/".to_string(),
                    "GET".to_string(),
                    RequestBody::Bytes(bytes::Bytes::new()),
                    Vec::new(),
                    None,
                )
                .await
                .unwrap();
            let json: serde_json::Value = serde_json::from_slice(&resp.body).unwrap();
            for key in ["offer", "answer"] {
                assert_eq!(json[key]["name"], "UnsupportedMediaError", "{json}");
                assert_eq!(json[key]["typed"], true, "{json}");
                let message = json[key]["message"].as_str().unwrap();
                assert!(message.contains("PCMU"), "{json}");
            }
            assert_eq!(json["broken"]["typed"], false, "{json}");
            let answer = json["fallback"].as_str().unwrap();
            assert!(answer.contains("m=video 0 RTP/AVP 96"), "{json}");
        });
    }

    #[test]
    fn media_source_options_from_js() {
        test_runtime().block_on(async {
            let src = r#"
                import { createMediaSession } from "celld:media";
                import { connect } from "cloudflare:sockets";
                const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
                const hidden = [
                    "v=0", "o=- 1 1 IN IP4 192.0.2.1", "s=-", "c=IN IP4 192.0.2.1", "t=0 0",
                    "m=audio 4000 RTP/AVP 0", "",
                ].join("\r\n");
                // Does a session hear a peer whose SDP names an address it does not use?
                async function hears(create, negotiate) {
                    const s = await createMediaSession({ codec: "pcmu", ...create });
                    try {
                        await negotiate(s);
                        const udp = connect(`127.0.0.1:${s.localPort}`, { protocol: "udp" });
                        const packet = new Uint8Array(172);
                        packet[0] = 0x80;
                        await udp.writable.getWriter().write(packet);
                        let received = 0;
                        for (let i = 0; i < 20 && !received; i++) {
                            await sleep(10);
                            received = (await s.getStats()).packetsReceived;
                        }
                        await udp.close();
                        return received;
                    } finally {
                        await s.close();
                    }
                }
                export default {
                    async fetch() {
                        const signalingAddress = "127.0.0.1:5060";
                        return Response.json({
                            plain: await hears({}, (s) => s.acceptOffer(hidden)),
                            offer: await hears({}, (s) =>
                                s.acceptOffer(hidden, { signalingAddress })),
                            answer: await hears({}, (s) => {
                                s.createOffer();
                                return s.applyAnswer(hidden, { signalingAddress });
                            }),
                            anySource: await hears({ allowAnySource: true }, (s) =>
                                s.acceptOffer(hidden)),
                            malformed: await hears({}, (s) =>
                                s.acceptOffer(hidden, { signalingAddress: "nowhere" }),
                            ).catch((err) => String(err)),
                        });
                    }
                };
            "#;
            let runtime = start_stateless(src);
            let resp = runtime
                .fetch(
                    "http://localhost/".to_string(),
                    "GET".to_string(),
                    RequestBody::Bytes(bytes::Bytes::new()),
                    Vec::new(),
                    None,
                )
                .await
                .unwrap();
            assert_eq!(resp.status, 200, "body: {}", String::from_utf8_lossy(&resp.body));
            let json: serde_json::Value = serde_json::from_slice(&resp.body).unwrap();
            assert_eq!(json["plain"], 0, "{json}");
            assert_eq!(json["offer"], 1, "{json}");
            assert_eq!(json["answer"], 1, "{json}");
            assert_eq!(json["anySource"], 1, "{json}");
            let malformed = json["malformed"].as_str().unwrap_or_default();
            assert!(malformed.contains("signalingAddress"), "{json}");
        });
    }

    #[test]
    fn media_do_cross_request_persistence_and_eviction_cleanup() {
        test_runtime().block_on(async {
            let src = r#"
                import { DurableObject } from "cloudflare:workers";
                import { createMediaSession } from "celld:media";

                export class MediaCall extends DurableObject {
                    media = null;

                    async fetch(req) {
                        const url = new URL(req.url);
                        if (url.pathname === "/open") {
                            this.media = await createMediaSession({ codec: "pcmu" });
                            return Response.json({
                                id: this.media.id,
                                localPort: this.media.localPort,
                            });
                        }
                        if (url.pathname === "/stats") {
                            if (!this.media) {
                                return Response.json({ active: false }, { status: 404 });
                            }
                            const stats = await this.media.getStats();
                            return Response.json({
                                active: true,
                                id: this.media.id,
                                codec: stats.codec,
                            });
                        }
                        return new Response("not found", { status: 404 });
                    }
                }
                export default { fetch() { return new Response("ok"); } };
            "#;

            let config = Arc::new(WorkerConfig::new(WorkerConfigOptions {
                src: src.to_string(),
                script_name: "media-do-test".to_string(),
                do_classes: vec!["MediaCall".to_string()],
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
            }));

            let dir = tempfile::tempdir().expect("tempdir");
            let db_path = dir.path().join("do.sqlite");
            let namespace = crate::engine_api::namespace_key("media-do-test", "MediaCall");
            let id = durable_object_id_for_name(&namespace, "do-1");
            let scope = format!("MediaCall:{}", durable_object_id_hex(&id));
            let mut worker = Worker::load_config(config).expect("load DO worker");
            worker
                .own_cell(
                    &scope,
                    Some(CellStorage {
                        path: db_path.to_str().unwrap(),
                        epoch: 1,
                        replicated_wake: false,
                        vfs: None,
                    }),
                )
                .expect("own cell");
            let slot = crate::pool::Slot::loaded_worker(worker);

            // Request 1: /open creates and stores MediaSession on DO instance
            let (tx1, rx1) = tokio::sync::oneshot::channel();
            crate::asyncrt::spawn(crate::runtime::drive_cell(
                slot.affiliate(),
                CellJob::Fetch {
                    request_id: None,
                    scope: scope.clone(),
                    name: Some("do-1".to_string()),
                    url: "http://do/open".to_string(),
                    method: "POST".to_string(),
                    body: RequestBody::Bytes(bytes::Bytes::new()),
                    headers: Vec::new(),
                    reply: tx1,
                    order: None,
                },
                None,
                None,
            ));
            let resp1 = rx1.await.unwrap().unwrap();
            assert_eq!(resp1.status, 200, "body: {}", String::from_utf8_lossy(&resp1.body));
            let open_json: serde_json::Value = serde_json::from_slice(&resp1.body).unwrap();
            let session_id = open_json["id"].as_u64().unwrap();

            // Must still be alive after request 1 finished!
            assert!(
                crate::media::get_session(session_id).is_some(),
                "DO MediaSession must survive across requests"
            );

            // Request 2: /stats reaches the same persisted MediaSession
            let (tx2, rx2) = tokio::sync::oneshot::channel();
            crate::asyncrt::spawn(crate::runtime::drive_cell(
                slot.affiliate(),
                CellJob::Fetch {
                    request_id: None,
                    scope: scope.clone(),
                    name: Some("do-1".to_string()),
                    url: "http://do/stats".to_string(),
                    method: "GET".to_string(),
                    body: RequestBody::Bytes(bytes::Bytes::new()),
                    headers: Vec::new(),
                    reply: tx2,
                    order: None,
                },
                None,
                None,
            ));
            let resp2 = rx2.await.unwrap().unwrap();
            assert_eq!(resp2.status, 200, "body: {}", String::from_utf8_lossy(&resp2.body));
            let stats_json: serde_json::Value = serde_json::from_slice(&resp2.body).unwrap();
            assert_eq!(stats_json["active"], true);
            assert_eq!(stats_json["id"], session_id);
            assert_eq!(stats_json["codec"], "pcmu");

            // Eviction cleanup closes the cell's media sessions
            let closed = crate::media::close_scope(&scope, "cell_evicted");
            assert_eq!(closed, vec![session_id]);
            assert!(crate::media::get_session(session_id).is_none());
        });
    }

    #[test]
    fn media_plc_bounded_and_idle_timeout_tracks_inbound() {
        test_runtime().block_on(async {
            let src = r#"
                import { createMediaSession } from "celld:media";
                const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
                export default {
                    async fetch() {
                        // Part 1: Bounded PLC across silence/DTX gaps & talkspurt resumption
                        const a = await createMediaSession({
                            codec: "pcmu",
                            format: "pcm_s16le",
                            sampleRate: 8000,
                            jitterBuffer: { mode: "fixed", minMs: 20 },
                            idleTimeoutMs: 0,
                        });
                        const b = await createMediaSession({
                            codec: "pcmu",
                            format: "pcm_s16le",
                            sampleRate: 8000,
                            jitterBuffer: { mode: "fixed", minMs: 20 },
                            idleTimeoutMs: 0,
                        });
                        await a.applyAnswer(await b.acceptOffer(a.createOffer()));

                        const tone = new Int16Array(160);
                        for (let i = 0; i < 160; i++) {
                            tone[i] = Math.round(Math.sin((2 * Math.PI * i) / 16) * 10000);
                        }

                        const writer = a.writable.getWriter();
                        const received = [];
                        const pump = (async () => {
                            try {
                                for await (const frame of b.readable) {
                                    received.push(new Int16Array(frame));
                                }
                            } catch {}
                        })();

                        // Send 3 non-silent 20 ms frames, then go silent for 300 ms
                        for (let i = 0; i < 3; i++) {
                            await writer.write(tone.buffer.slice(0));
                        }
                        await sleep(300);
                        const burst1Frames = received.length;

                        // After PLC stops, no more silence frames should be emitted
                        await sleep(140);
                        const afterQuietFrames = received.length;

                        // Second talkspurt resumes cleanly after jitter reset
                        for (let i = 0; i < 3; i++) {
                            await writer.write(tone.buffer.slice(0));
                        }
                        const t2End = Date.now() + 250;
                        while (Date.now() < t2End && received.length <= afterQuietFrames) {
                            await sleep(20);
                        }
                        await sleep(60);
                        const burst2NonZero = received
                            .slice(afterQuietFrames)
                            .filter((view) => view.some((s) => Math.abs(s) > 1000)).length;

                        await a.close();
                        await b.close();
                        await pump;

                        // Part 2: Continuous outbound writes must NOT keep idleTimeoutMs alive without inbound RTP/RTCP
                        const silentPeer = await createMediaSession({
                            codec: "pcmu",
                            direction: "inactive",
                            idleTimeoutMs: 0,
                        });
                        const c = await createMediaSession({
                            codec: "pcmu",
                            remote: silentPeer.localAddress,
                            idleTimeoutMs: 200,
                        });

                        let closeReason = null;
                        c.addEventListener("close", (ev) => {
                            closeReason = ev.reason;
                        });

                        const cWriter = c.writable.getWriter();
                        const started = Date.now();
                        while (closeReason === null && Date.now() - started < 1500) {
                            try {
                                await cWriter.write(tone.buffer.slice(0));
                            } catch {
                                break;
                            }
                            await sleep(20);
                        }
                        await Promise.race([
                            c.closed,
                            sleep(500).then(() => {
                                throw new Error("c.closed did not resolve");
                            }),
                        ]);
                        const idleElapsedMs = Date.now() - started;
                        await silentPeer.close();

                        return Response.json({
                            burst1Frames,
                            quietTimedOut: afterQuietFrames === burst1Frames,
                            burst2NonZero,
                            closeReason,
                            idleElapsedMs,
                        });
                    }
                };
            "#;
            let runtime = start_stateless(src);
            let resp = runtime
                .fetch(
                    "http://localhost/".to_string(),
                    "GET".to_string(),
                    RequestBody::Bytes(bytes::Bytes::new()),
                    Vec::new(),
                    None,
                )
                .await
                .unwrap();
            assert_eq!(resp.status, 200, "body: {}", String::from_utf8_lossy(&resp.body));
            let json: serde_json::Value = serde_json::from_slice(&resp.body).unwrap();
            let burst1 = json["burst1Frames"].as_u64().unwrap();
            assert!(
                (3..=9).contains(&burst1),
                "expected 3 real frames + <=5 PLC frames during 300ms silence gap, got {burst1}: {json}"
            );
            assert_eq!(json["quietTimedOut"], true, "unexpected frame after PLC cap: {json}");
            assert!(json["burst2NonZero"].as_u64().unwrap() >= 1, "expected talkspurt 2 resumption: {json}");
            assert_eq!(json["closeReason"], "idle_timeout", "expected idle_timeout even with continuous TX: {json}");
            assert!(json["idleElapsedMs"].as_u64().unwrap() < 1500, "idle timeout took too long: {json}");
        });
    }

    #[test]
    fn media_sub_ptime_10ms_inbound_streams_continuously() {
        test_runtime().block_on(async {
            let peer = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let peer_addr = peer.local_addr().unwrap();

            let src = format!(
                r#"
                import {{ createMediaSession }} from "celld:media";
                export default {{
                    async fetch(request, env, ctx) {{
                        const s = await createMediaSession({{
                            codecs: ["pcmu"],
                            format: "pcm_s16le",
                            sampleRate: 16000,
                            remote: "{peer_addr}",
                            idleTimeoutMs: 0,
                        }});
                        ctx.waitUntil((async () => {{
                            const writer = s.writable.getWriter();
                            const timer = setTimeout(() => s.close(), 2200);
                            try {{
                                for await (const frame of s.readable) {{
                                    await writer.write(frame);
                                }}
                            }} catch {{}} finally {{
                                clearTimeout(timer);
                            }}
                        }})());
                        return Response.json({{ localAddress: s.localAddress }});
                    }}
                }};
                "#
            );

            let runtime = start_stateless(&src);
            let resp = runtime
                .fetch(
                    "http://localhost/".to_string(),
                    "GET".to_string(),
                    RequestBody::Bytes(bytes::Bytes::new()),
                    Vec::new(),
                    None,
                )
                .await
                .unwrap();
            assert_eq!(resp.status, 200, "body: {}", String::from_utf8_lossy(&resp.body));
            let json: serde_json::Value = serde_json::from_slice(&resp.body).unwrap();
            let target: std::net::SocketAddr =
                json["localAddress"].as_str().unwrap().parse().unwrap();

            // Send 160 x 10ms (80-byte) PCMU RTP packets at 10ms cadence (1.6s total)
            let mut echoed_total = 0usize;
            let mut echoed_final_window = 0usize;
            let mut recv_buf = [0u8; 2048];
            let mut interval = crate::asyncrt::interval(std::time::Duration::from_millis(10));
            for seq in 0u16..160 {
                interval.tick().await;
                let ts = u32::from(seq) * 80;
                let mut pkt = Vec::with_capacity(12 + 80);
                pkt.push(0x80);
                pkt.push(0); // PT=0 PCMU
                pkt.extend_from_slice(&seq.to_be_bytes());
                pkt.extend_from_slice(&ts.to_be_bytes());
                pkt.extend_from_slice(&0x1122_3344u32.to_be_bytes());
                pkt.extend(std::iter::repeat_n(0x55u8, 80));
                peer.send_to(&pkt, target).await.unwrap();

                while let Ok((n, _)) = peer.try_recv_from(&mut recv_buf) {
                    if n >= 12 && (recv_buf[1] & 0x7F) == 0 {
                        echoed_total += 1;
                        if seq >= 120 {
                            echoed_final_window += 1;
                        }
                    }
                }
            }
            for _ in 0..15 {
                crate::asyncrt::sleep(std::time::Duration::from_millis(20)).await;
                while let Ok((n, _)) = peer.try_recv_from(&mut recv_buf) {
                    if n >= 12 && (recv_buf[1] & 0x7F) == 0 {
                        echoed_total += 1;
                        echoed_final_window += 1;
                    }
                }
            }
            assert!(
                echoed_total >= 55,
                "expected continuous echo of 10ms stream (>= 55 20ms packets), got {echoed_total}"
            );
            assert!(
                echoed_final_window >= 10,
                "expected echo to remain alive in final 400ms window, got {echoed_final_window}"
            );
        });
    }

    #[test]
    fn media_read_frame_ms_batching_and_partial_flush() {
        test_runtime().block_on(async {
            let src = r#"
                import { createMediaSession } from "celld:media";
                const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
                export default {
                    async fetch() {
                        const invalidErrors = [];
                        for (const opts of [
                            { readFrameMs: 15 },
                            { readFrameMs: 30 },
                            { readFrameMs: 1200 },
                            { format: "encoded", readFrameMs: 100 },
                        ]) {
                            try {
                                await createMediaSession(opts);
                            } catch (e) {
                                invalidErrors.push(String(e.message || e));
                            }
                        }

                        const a = await createMediaSession({
                            codec: "pcmu",
                            format: "pcm_s16le",
                            sampleRate: 8000,
                            jitterBuffer: { mode: "none" },
                            idleTimeoutMs: 0,
                        });
                        const b = await createMediaSession({
                            codec: "pcmu",
                            format: "pcm_s16le",
                            sampleRate: 16000,
                            readFrameMs: 100,
                            jitterBuffer: { mode: "none" },
                            idleTimeoutMs: 0,
                        });
                        await a.applyAnswer(await b.acceptOffer(a.createOffer()));

                        const frames = [];
                        const pump = (async () => {
                            for await (const frame of b.readable) {
                                frames.push(frame.byteLength);
                            }
                        })();

                        const tone = new Int16Array(160);
                        for (let i = 0; i < 160; i++) {
                            tone[i] = Math.round(Math.sin((2 * Math.PI * i) / 16) * 10000);
                        }
                        const writer = a.writable.getWriter();

                        // 1) Full 100ms batch (5 x 20ms) -> 3200 bytes at 16kHz s16le
                        for (let i = 0; i < 5; i++) {
                            await writer.write(tone.buffer.slice(0));
                        }
                        await sleep(160);

                        // 2) Partial 60ms talkspurt (3 x 20ms) -> flushes on silence gap (>=100ms)
                        for (let i = 0; i < 3; i++) {
                            await writer.write(tone.buffer.slice(0));
                        }
                        await sleep(220);

                        // 3) Trailing 40ms (2 x 20ms) -> flushes on close()
                        for (let i = 0; i < 2; i++) {
                            await writer.write(tone.buffer.slice(0));
                        }
                        await sleep(80);
                        await b.close();
                        await a.close();
                        await pump;

                        return Response.json({
                            invalidCount: invalidErrors.length,
                            readFrameMsProp: b.readFrameMs,
                            frames,
                        });
                    }
                };
            "#;
            let runtime = start_stateless(src);
            let resp = runtime
                .fetch(
                    "http://localhost/".to_string(),
                    "GET".to_string(),
                    RequestBody::Bytes(bytes::Bytes::new()),
                    Vec::new(),
                    None,
                )
                .await
                .unwrap();
            assert_eq!(resp.status, 200, "body: {}", String::from_utf8_lossy(&resp.body));
            let json: serde_json::Value = serde_json::from_slice(&resp.body).unwrap();
            assert_eq!(json["invalidCount"], 4, "json: {json}");
            assert_eq!(json["readFrameMsProp"], 100, "json: {json}");
            let frames: Vec<u64> = json["frames"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_u64().unwrap())
                .collect();
            assert_eq!(frames, vec![3200, 1920, 1280], "json: {json}");
        });
    }

    #[test]
    fn media_write_sync_fast_path_backpressure_and_pipelined_mutation_safety() {
        test_runtime().block_on(async {
            let src = r#"
                import { createMediaSession } from "celld:media";
                const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
                export default {
                    async fetch() {
                        const a = await createMediaSession({
                            codec: "pcmu",
                            format: "pcm_s16le",
                            sampleRate: 8000,
                            maxOutboundBufferedMs: 40,
                            jitterBuffer: { mode: "none" },
                            idleTimeoutMs: 0,
                        });
                        const b = await createMediaSession({
                            codec: "pcmu",
                            format: "pcm_s16le",
                            sampleRate: 8000,
                            jitterBuffer: { mode: "none" },
                            idleTimeoutMs: 0,
                        });
                        await a.applyAnswer(await b.acceptOffer(a.createOffer()));

                        const received = [];
                        const pump = (async () => {
                            for await (const frame of b.readable) {
                                received.push(new Int16Array(frame));
                            }
                        })();

                        const makeTone = (amp) => {
                            const arr = new Int16Array(160);
                            for (let i = 0; i < 160; i++) {
                                arr[i] = Math.round(Math.sin((2 * Math.PI * i) / 16) * amp);
                            }
                            return arr;
                        };

                        const writer = a.writable.getWriter();

                        // 1) Pipelined writes followed by immediate caller-side buffer zeroing
                        const b1 = makeTone(10000).buffer;
                        const b2 = makeTone(10000).buffer;
                        const p1 = writer.write(b1);
                        const p2 = writer.write(b2);
                        new Int16Array(b1).fill(0);
                        new Int16Array(b2).fill(0);
                        await Promise.all([p1, p2]);
                        await sleep(100);

                        const pipelinedNonZero = received.filter((v) =>
                            v.some((s) => Math.abs(s) > 4000)
                        ).length;

                        // 2) Backpressure when chunk exceeds maxOutboundBufferedMs (100ms > 40ms)
                        const longBuf = new Int16Array(800);
                        for (let i = 0; i < 800; i++) {
                            longBuf[i] = Math.round(Math.sin((2 * Math.PI * i) / 16) * 8000);
                        }
                        const beforeLong = received.length;
                        let longSettled = false;
                        const pLong = writer.write(longBuf).then(() => {
                            longSettled = true;
                        });
                        await sleep(10);
                        const blockedAt10ms = !longSettled;
                        await pLong;
                        await sleep(140);
                        const longFrames = received.length - beforeLong;

                        // 3) Invalid chunk type and closed session rejections
                        let badTypeRejected = false;
                        try {
                            await writer.write("not-a-buffer");
                        } catch {
                            badTypeRejected = true;
                        }

                        await a.close();
                        await b.close();
                        await pump;

                        const c = await createMediaSession({ codec: "pcmu", idleTimeoutMs: 0 });
                        await c.close();
                        let closedRejected = false;
                        try {
                            await c.writable.getWriter().write(new Uint8Array(320));
                        } catch {
                            closedRejected = true;
                        }

                        return Response.json({
                            pipelinedNonZero,
                            blockedAt10ms,
                            longFrames,
                            badTypeRejected,
                            closedRejected,
                        });
                    }
                };
            "#;
            let runtime = start_stateless(src);
            let resp = runtime
                .fetch(
                    "http://localhost/".to_string(),
                    "GET".to_string(),
                    RequestBody::Bytes(bytes::Bytes::new()),
                    Vec::new(),
                    None,
                )
                .await
                .unwrap();
            assert_eq!(resp.status, 200, "body: {}", String::from_utf8_lossy(&resp.body));
            let json: serde_json::Value = serde_json::from_slice(&resp.body).unwrap();
            assert_eq!(json["pipelinedNonZero"], 2, "json: {json}");
            assert_eq!(json["blockedAt10ms"], true, "json: {json}");
            assert_eq!(json["longFrames"], 5, "json: {json}");
            assert_eq!(json["badTypeRejected"], true, "json: {json}");
            assert_eq!(json["closedRejected"], true, "json: {json}");
        });
    }

    #[test]
    fn media_asymmetric_sample_rates_output_queue_and_read_frames_detach() {
        test_runtime().block_on(async {
            let src = r#"
                import { createMediaSession, bridge } from "celld:media";
                const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
                export default {
                    async fetch() {
                        let invalidCount = 0;
                        for (const bad of [{ readSampleRate: 4000 }, { writeSampleRate: 100000 }]) {
                            try {
                                await createMediaSession(bad);
                            } catch {
                                invalidCount++;
                            }
                        }

                        // a writes at 24 kHz and reads at 16 kHz; b echoes at 8 kHz
                        const a = await createMediaSession({
                            codec: "pcmu",
                            format: "pcm_s16le",
                            readSampleRate: 16000,
                            writeSampleRate: 24000,
                            jitterBuffer: { mode: "none" },
                            idleTimeoutMs: 0,
                        });
                        const b = await createMediaSession({
                            codec: "pcmu",
                            format: "pcm_s16le",
                            sampleRate: 8000,
                            jitterBuffer: { mode: "none" },
                            idleTimeoutMs: 0,
                        });
                        await a.applyAnswer(await b.acceptOffer(a.createOffer()));

                        const echoAbort = new AbortController();
                        const echoDone = b.readFrames(async (frame) => {
                            const w = b.writable.getWriter();
                            try {
                                await w.write(frame);
                            } finally {
                                w.releaseLock();
                            }
                        }, { signal: echoAbort.signal });

                        const receivedLengths = [];
                        const aAbort = new AbortController();
                        const aReadDone = a.readFrames((frame) => {
                            receivedLengths.push(frame.byteLength);
                        }, { signal: aAbort.signal });

                        const outQ = a.createOutputQueue();
                        // 20 ms at 24 kHz s16le = 480 samples = 960 bytes
                        const chunk24k = new Int16Array(480);
                        for (let i = 0; i < 480; i++) {
                            chunk24k[i] = Math.round(Math.sin((2 * Math.PI * i) / 48) * 12000);
                        }
                        outQ.enqueue(chunk24k);
                        outQ.enqueue(chunk24k);

                        await sleep(160);
                        outQ.interrupt();
                        const qStats = outQ.stats;

                        // Detach readers & output queue, then verify streams are unlocked
                        // and fast-path bridge(a, b) succeeds cleanly.
                        aAbort.abort();
                        echoAbort.abort();
                        await Promise.all([aReadDone, echoDone, outQ.detach()]);

                        const aReadableLockedAfter = a.readable.locked;
                        const aWritableLockedAfter = a.writable.locked;
                        const mediaBridge = await bridge(a, b, { mode: "auto" });
                        const bridgeMode = mediaBridge.mode;
                        await mediaBridge.close();
                        await a.close();
                        await b.close();

                        return Response.json({
                            invalidCount,
                            readSampleRate: a.readSampleRate,
                            writeSampleRate: a.writeSampleRate,
                            receivedCount: receivedLengths.length,
                            allFrames16k20ms:
                                receivedLengths.length > 0 &&
                                receivedLengths.every((n) => n === 640),
                            qChunksOut: qStats.chunksOut,
                            qInterruptions: qStats.interruptions,
                            aReadableLockedAfter,
                            aWritableLockedAfter,
                            bridgeMode,
                        });
                    }
                };
            "#;
            let runtime = start_stateless(src);
            let resp = runtime
                .fetch(
                    "http://localhost/".to_string(),
                    "GET".to_string(),
                    RequestBody::Bytes(bytes::Bytes::new()),
                    Vec::new(),
                    None,
                )
                .await
                .unwrap();
            assert_eq!(resp.status, 200, "body: {}", String::from_utf8_lossy(&resp.body));
            let json: serde_json::Value = serde_json::from_slice(&resp.body).unwrap();
            assert_eq!(json["invalidCount"], 2, "json: {json}");
            assert_eq!(json["readSampleRate"], 16000, "json: {json}");
            assert_eq!(json["writeSampleRate"], 24000, "json: {json}");
            assert!(json["receivedCount"].as_u64().unwrap() >= 1, "json: {json}");
            assert_eq!(json["allFrames16k20ms"], true, "json: {json}");
            assert!(json["qChunksOut"].as_u64().unwrap() >= 1, "json: {json}");
            assert_eq!(json["qInterruptions"], 1, "json: {json}");
            assert_eq!(json["aReadableLockedAfter"], false, "json: {json}");
            assert_eq!(json["aWritableLockedAfter"], false, "json: {json}");
            assert_eq!(json["bridgeMode"], "passthrough", "json: {json}");
        });
    }

    #[test]
    fn sip_uri_dialog_and_digest_auth_helpers() {
        test_runtime().block_on(async {
            let src = r#"
                import {
                    SipRequest,
                    SipResponse,
                    SipUri,
                    SipDialog,
                    parseDigestChallenge,
                    buildDigestAuthHeader,
                } from "celld:sip";
                export default {
                    async fetch() {
                        const named = new SipUri('"Alice" <sip:alice@pbx.example.com:5062;transport=tcp>;tag=abc123');
                        const ipv6 = new SipUri("sips:bob@[::1]");
                        const invalidParsed = SipUri.parse("not-a-sip-uri");

                        // Digest auth challenge parsing + MD5/SHA-256 auth header
                        const challenge = 'Digest realm="celld.local", nonce="deadbeef", qop="auth", algorithm=SHA-256, opaque="xyz"';
                        const parsedChallenge = parseDigestChallenge(challenge);
                        const authHeader = await buildDigestAuthHeader({
                            challengeHeader: challenge,
                            username: "alice",
                            password: "secret",
                            method: "INVITE",
                            uri: "sip:bob@celld.local",
                        });

                        // UAS dialog fromServerTransaction + BYE request + JSON round-trip
                        const inInvite = new SipRequest("INVITE", "sip:bot@127.0.0.1:5060", {
                            headers: {
                                Via: "SIP/2.0/UDP 10.0.0.5:5060;branch=z9hG4bK1",
                                From: '"Caller" <sip:caller@10.0.0.5>;tag=caller1',
                                To: "<sip:bot@127.0.0.1:5060>",
                                "Call-ID": "call-123",
                                CSeq: "1 INVITE",
                                Contact: "<sip:caller@10.0.0.5:5070>",
                            },
                            remoteAddress: "10.0.0.5:5070",
                            transport: "udp",
                        });
                        const okRes = inInvite.createResponse(200, "OK", {
                            Contact: "<sip:bot@127.0.0.1:5060>",
                        });
                        const aDialog = SipDialog.fromServerTransaction(inInvite, okRes);
                        const restored = SipDialog.fromJSON(aDialog.toJSON());
                        const aBye = restored.createRequest("BYE");

                        // UAC dialog fromClientTransaction + ACK (keeps invite CSeq) + BYE (increments)
                        const outInvite = new SipRequest("INVITE", "sip:agent@10.0.0.9:5060", {
                            headers: {
                                From: `<sip:bot@127.0.0.1>;tag=${SipDialog.generateTag("b2b")}`,
                                To: "<sip:agent@10.0.0.9:5060>",
                                "Call-ID": "b2b-call-123",
                                CSeq: "1 INVITE",
                            },
                        });
                        const bOk = new SipResponse(200, "OK", {
                            From: outInvite.headers.get("From"),
                            To: "<sip:agent@10.0.0.9:5060>;tag=agent9",
                            "Call-ID": "b2b-call-123",
                            CSeq: "2 INVITE", // simulates Digest auth retry bumping CSeq to 2
                            Contact: "<sip:agent@10.0.0.9:5090>",
                        });
                        const bDialog = SipDialog.fromClientTransaction(outInvite, bOk, {
                            destination: "10.0.0.9:5060",
                        });
                        const bAck = bDialog.createRequest("ACK");
                        const bBye = bDialog.createRequest("BYE");

                        return Response.json({
                            named: {
                                scheme: named.scheme,
                                user: named.user,
                                host: named.host,
                                port: named.port,
                                hostPort: named.hostPort,
                                displayName: named.displayName,
                                tag: named.tag,
                                transport: named.uriParams.transport,
                            },
                            ipv6: {
                                scheme: ipv6.scheme,
                                user: ipv6.user,
                                host: ipv6.host,
                                port: ipv6.port,
                                hostPort: ipv6.hostPort,
                            },
                            invalidParsed,
                            parsedRealm: parsedChallenge?.realm,
                            authStartsDigest: authHeader?.startsWith("Digest "),
                            authHasQop: authHeader?.includes("qop=auth"),
                            authHasOpaque: authHeader?.includes('opaque="xyz"'),
                            aByeUri: aBye.uri,
                            aByeFromHasTag: aBye.headers.get("From")?.includes(";tag="),
                            aByeTo: aBye.headers.get("To"),
                            aByeCSeq: aBye.headers.get("CSeq"),
                            bAckUri: bAck.uri,
                            bAckCSeq: bAck.headers.get("CSeq"),
                            bByeCSeq: bBye.headers.get("CSeq"),
                        });
                    }
                };
            "#;
            let runtime = start_stateless(src);
            let resp = runtime
                .fetch(
                    "http://localhost/".to_string(),
                    "GET".to_string(),
                    RequestBody::Bytes(bytes::Bytes::new()),
                    Vec::new(),
                    None,
                )
                .await
                .unwrap();
            assert_eq!(resp.status, 200, "body: {}", String::from_utf8_lossy(&resp.body));
            let json: serde_json::Value = serde_json::from_slice(&resp.body).unwrap();
            assert_eq!(json["named"]["scheme"], "sip", "json: {json}");
            assert_eq!(json["named"]["user"], "alice", "json: {json}");
            assert_eq!(json["named"]["host"], "pbx.example.com", "json: {json}");
            assert_eq!(json["named"]["port"], 5062, "json: {json}");
            assert_eq!(json["named"]["hostPort"], "pbx.example.com:5062", "json: {json}");
            assert_eq!(json["named"]["displayName"], "Alice", "json: {json}");
            assert_eq!(json["named"]["tag"], "abc123", "json: {json}");
            assert_eq!(json["named"]["transport"], "tcp", "json: {json}");
            assert_eq!(json["ipv6"]["scheme"], "sips", "json: {json}");
            assert_eq!(json["ipv6"]["host"], "[::1]", "json: {json}");
            assert_eq!(json["ipv6"]["port"], 5061, "json: {json}");
            assert_eq!(json["ipv6"]["hostPort"], "[::1]:5061", "json: {json}");
            assert!(json["invalidParsed"].is_null(), "json: {json}");
            assert_eq!(json["parsedRealm"], "celld.local", "json: {json}");
            assert_eq!(json["authStartsDigest"], true, "json: {json}");
            assert_eq!(json["authHasQop"], true, "json: {json}");
            assert_eq!(json["authHasOpaque"], true, "json: {json}");
            assert_eq!(json["aByeUri"], "sip:caller@10.0.0.5:5070", "json: {json}");
            assert_eq!(json["aByeFromHasTag"], true, "json: {json}");
            assert_eq!(json["aByeTo"], "\"Caller\" <sip:caller@10.0.0.5>;tag=caller1", "json: {json}");
            assert_eq!(json["aByeCSeq"], "1 BYE", "json: {json}");
            assert_eq!(json["bAckUri"], "sip:agent@10.0.0.9:5090", "json: {json}");
            assert_eq!(json["bAckCSeq"], "2 ACK", "json: {json}");
            assert_eq!(json["bByeCSeq"], "3 BYE", "json: {json}");
        });
    }
}
