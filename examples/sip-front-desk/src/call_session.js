import { DurableObject } from "cloudflare:workers";
import { SipRequest, SipUri, SipDialog, send } from "celld:sip";
import { createMediaSession, bridge } from "celld:media";
import { SpritesClient } from "./sprites.js";
import { normalizeDid } from "./tenant_registry.js";
import { callTag, dialled } from "../../sip-common/auth.js";

const ALLOW = "INVITE, ACK, CANCEL, BYE, OPTIONS, REGISTER";
const DEFAULT_GEMINI_WS_ENDPOINT =
  "wss://generativelanguage.googleapis.com/ws/google.ai.generativelanguage.v1beta.GenerativeService.BidiGenerateContent";
const GEMINI_INPUT_SAMPLE_RATE = 16000;
const GEMINI_OUTPUT_SAMPLE_RATE = 24000;
const MAX_TRANSCRIPT_ENTRIES = 80;
const MAX_CALL_DURATION_MS = 3600 * 1000;

function bytesToBase64(bytes) {
  let binary = "";
  const chunkSize = 0x8000;
  for (let i = 0; i < bytes.length; i += chunkSize) {
    binary += String.fromCharCode(...bytes.subarray(i, i + chunkSize));
  }
  return btoa(binary);
}

function base64ToBytes(b64) {
  const binary = atob(b64);
  const bytes = new Uint8Array(binary.length);
  for (let i = 0; i < binary.length; i++) {
    bytes[i] = binary.charCodeAt(i);
  }
  return bytes;
}

function decodeWsMessage(data) {
  if (typeof data === "string") return data;
  if (data instanceof ArrayBuffer) return new TextDecoder().decode(data);
  if (ArrayBuffer.isView(data)) {
    return new TextDecoder().decode(new Uint8Array(data.buffer, data.byteOffset, data.byteLength));
  }
  if (data && typeof data.text === "function") return data.text();
  return String(data ?? "");
}

function normalizeModelName(model) {
  const trimmed = String(model || "gemini-2.5-flash-native-audio-preview-12-2025").trim();
  return trimmed.startsWith("models/") ? trimmed : `models/${trimmed}`;
}

function buildGeminiTools() {
  return [
    {
      functionDeclarations: [
        {
          name: "run_backoffice_tool",
          description:
            "Execute a back-office tool inside this customer's isolated Fly.io Sprite workspace. " +
            "Use 'lookup_order' with {\"order_id\":\"1042\"}, 'create_ticket' with {\"customer\":\"...\",\"subject\":\"...\",\"priority\":\"normal|high\",\"details\":\"...\"}, " +
            "or 'generate_quote' with {\"plan\":\"starter|business|enterprise\",\"seats\":25}.",
          parameters: {
            type: "OBJECT",
            properties: {
              tool: {
                type: "STRING",
                enum: ["lookup_order", "create_ticket", "generate_quote"],
                description: "Name of the back-office script to execute in the tenant's Sprite.",
              },
              params_json: {
                type: "STRING",
                description: "JSON-encoded object of parameters for the selected tool.",
              },
            },
            required: ["tool", "params_json"],
          },
        },
        {
          name: "transfer_to_human",
          description:
            "Warm-transfer the active phone call directly to a human specialist over SIP using celld:media bridge(). " +
            "Call this IMMEDIATELY whenever the caller asks for a live agent or human escalation—do not ask for confirmation or read a long summary aloud first; put the concise summary in the `summary` argument.",
          parameters: {
            type: "OBJECT",
            properties: {
              department: {
                type: "STRING",
                description: "Target department (e.g. billing, technical_support, sales).",
              },
              summary: {
                type: "STRING",
                description: "One-sentence handoff summary passed in the X-AI-Summary SIP header.",
              },
            },
            required: ["department", "summary"],
          },
        },
        {
          name: "schedule_callback",
          description:
            "Schedule a follow-up callback record for the caller if they prefer to be called back later.",
          parameters: {
            type: "OBJECT",
            properties: {
              delay_seconds: {
                type: "INTEGER",
                description: "How many seconds from now to schedule the callback (e.g. 300).",
              },
              caller_note: {
                type: "STRING",
                description: "Short note describing why the caller wants a callback.",
              },
            },
            required: ["delay_seconds", "caller_note"],
          },
        },
      ],
    },
  ];
}

export class FrontDeskCall extends DurableObject {
  aMedia = null;
  bMedia = null;
  mediaBridge = null;
  aOutput = null;
  aInboundAbort = null;
  aPumpInDone = null;
  aDialog = null;
  bDialog = null;
  ws = null;
  tenant = null;
  startedAt = null;
  transferredTo = null;

  callPhase = "idle"; // idle | ai_active | transferring | bridged | ended
  geminiState = "idle";
  geminiReady = false;
  transferring = false;
  cancelledToolIds = new Set();

  lastError = null;
  transcript = [];
  toolCalls = [];
  summary = "";

  stats = {
    callerAudioFramesIn: 0,
    callerAudioBytesIn: 0,
    turnsCompleted: 0,
    toolCallsExecuted: 0,
  };

  #registry() {
    return this.env.TENANTS.getByName("global");
  }

  async sip(request) {
    try {
      const method = request.method;
      const rawCallId = request.headers.get("Call-ID") || "";
      const isBLeg = rawCallId.startsWith("b2b-");

      if (method === "INVITE") {
        if (isBLeg) {
          // The agent's phone may ask to change its media. Refusing keeps the call.
          return this.bDialog
            ? request.createResponse(488, "Not Acceptable Here")
            : request.createResponse(481, "Call/Transaction Does Not Exist");
        }

        const isNew = !this.aMedia;
        const inCall = Boolean(SipUri.parse(request.headers.get("To"))?.tag);
        if (isNew === inCall) {
          return inCall
            ? request.createResponse(481)
            // Someone else's call with the same Call-ID, or the same one twice.
            : request.createResponse(482, "Loop Detected");
        }
        const did = normalizeDid(dialled(request));
        const tenant = await this.#registry().getTenantByDid(did, { fallbackDefault: true });
        if (!tenant) {
          return request.createResponse(404, "Not Found", {}, "Unknown DID tenant\r\n");
        }
        this.tenant = tenant;

        const offerSdp = await request.text();
        if (isNew) {
          this.aMedia = await createMediaSession({
            codecs: ["pcmu", "pcma"],
            format: "pcm_s16le",
            readSampleRate: GEMINI_INPUT_SAMPLE_RATE,
            writeSampleRate: GEMINI_OUTPUT_SAMPLE_RATE,
            srtp: "optional",
          });

          this.aMedia.addEventListener("dtmf", (ev) => {
            if (this.callPhase !== "ai_active") return;
            if (ev.digit === "#") {
              this.aOutput?.interrupt();
              return;
            }
            if (ev.digit === "0") {
              this.ctx.waitUntil(
                this.#transferToHuman("operator", "Caller pressed DTMF 0 for a human agent"),
              );
              return;
            }
            if (this.geminiReady && this.ws?.readyState === WebSocket.OPEN) {
              this.ws.send(
                JSON.stringify({
                  realtimeInput: { text: `[Caller pressed DTMF key ${ev.digit}]` },
                }),
              );
            }
          });

          this.aMedia.addEventListener("close", () => {
            if (this.callPhase !== "ended") {
              this.#cleanup("media_closed").catch(() => {});
            }
          });
        }

        let answerSdp;
        try {
          answerSdp = await this.aMedia.acceptOffer(offerSdp, {
            // A caller behind a NAT sends audio from this IP, not the one in its SDP.
            signalingAddress: request.peer?.remoteAddress,
          });
        } catch (err) {
          console.error("[FrontDeskCall.sip] acceptOffer failed:", err);
          if (isNew) await this.#cleanup("accept_offer_failed");
          // A refused re-INVITE leaves the call and its audio as they were.
          return err.name === "UnsupportedMediaError"
            ? request.createResponse(488, "Not Acceptable Here")
            : request.createResponse(500, "Server Internal Error");
        }

        const contactHost = request.peer?.localAddress || "127.0.0.1:5060";
        const okHeaders = {
          "Content-Type": "application/sdp",
          Contact: `<sip:${tenant.did}@${contactHost}>`,
          Allow: ALLOW,
        };
        const okRes = request.createResponse(200, "OK", okHeaders, answerSdp);

        if (isNew) {
          this.startedAt = Date.now();
          this.callPhase = "ai_active";
          this.aDialog = SipDialog.fromServerTransaction(request, okRes);

          await this.ctx.storage.setAlarm(this.startedAt + MAX_CALL_DURATION_MS);
          await this.#persistCdr("active");

          if (this.env.GEMINI_API_KEY) {
            this.aOutput = this.aMedia.createOutputQueue({
              onError: (err) => console.error("[FrontDeskCall] outbound audio pump error:", err),
            });
            this.aInboundAbort = new AbortController();
            this.#connectGemini(tenant);
            this.aPumpInDone = this.aMedia
              .readFrames((frame) => this.#onCallerFrame(frame), {
                signal: this.aInboundAbort.signal,
              })
              .catch((err) => {
                if (this.aMedia && !this.aInboundAbort?.signal.aborted) {
                  console.error("[FrontDeskCall] inbound audio pump error:", err);
                }
              });
            this.ctx.waitUntil(this.aPumpInDone);
          } else {
            this.geminiState = "missing_api_key";
            console.warn(
              "[FrontDeskCall] GEMINI_API_KEY not set; SIP/RTP session active without Gemini Live",
            );
          }
        }

        return okRes;
      }

      if (method === "ACK") {
        return;
      }

      // A CANCEL with a To tag ends a re-INVITE. The call goes on.
      if (method === "CANCEL" && SipUri.parse(request.headers.get("To"))?.tag) {
        return;
      }

      if (method === "BYE" || method === "CANCEL") {
        if (isBLeg && this.aDialog) {
          // Human agent hung up -> send BYE to caller A-leg
          await this.aDialog.bye().catch(() => {});
          await this.#cleanup("human_bye");
          return request.createResponse(200, "OK");
        }

        if (!isBLeg && this.bDialog) {
          // Caller hung up while bridged -> send BYE to human B-leg
          await this.bDialog.bye().catch(() => {});
        }

        await this.#cleanup(method === "CANCEL" ? "sip_cancel" : "sip_bye");
        return request.createResponse(200, "OK");
      }

      return request.createResponse(405, "Method Not Allowed", { Allow: ALLOW });
    } catch (err) {
      console.error("[FrontDeskCall.sip] ERROR:", err);
      this.lastError = String(err?.message || err);
      return request.createResponse(500, "Server Internal Error");
    }
  }

  async alarm() {
    if (this.callPhase !== "ended" && this.aDialog) {
      await this.bDialog?.bye().catch(() => {});
      await this.aDialog.bye().catch(() => {});
      await this.#cleanup("max_duration_timeout");
    }
  }

  async fetch() {
    const sprites = new SpritesClient(this.env);
    return Response.json({
      active: Boolean(this.aMedia),
      callPhase: this.callPhase,
      did: this.tenant?.did || null,
      companyName: this.tenant?.companyName || null,
      spriteName: this.tenant?.spriteName || null,
      spriteMode: sprites.mode,
      geminiState: this.geminiState,
      transferredTo: this.transferredTo,
      aMedia: this.aMedia
        ? {
            localAddress: this.aMedia.localAddress,
            remoteAddress: this.aMedia.remoteAddress,
            codec: this.aMedia.codec,
            srtpActive: this.aMedia.srtpActive,
            stats: await this.aMedia.getStats().catch(() => null),
          }
        : null,
      bMedia: this.bMedia
        ? {
            localAddress: this.bMedia.localAddress,
            remoteAddress: this.bMedia.remoteAddress,
            codec: this.bMedia.codec,
            srtpActive: this.bMedia.srtpActive,
            stats: await this.bMedia.getStats().catch(() => null),
          }
        : null,
      stats: this.#combinedStats(),
      toolCalls: this.toolCalls,
      transcript: this.transcript,
      summary: this.summary,
      lastError: this.lastError,
    });
  }

  #connectGemini(tenant) {
    const endpoint = this.env.GEMINI_WS_ENDPOINT || DEFAULT_GEMINI_WS_ENDPOINT;
    const sep = endpoint.includes("?") ? "&" : "?";
    const wsUrl = `${endpoint}${sep}key=${encodeURIComponent(this.env.GEMINI_API_KEY)}`;

    this.geminiState = "connecting";
    this.geminiReady = false;
    this.lastError = null;

    const ws = new WebSocket(wsUrl);
    ws.binaryType = "arraybuffer";
    this.ws = ws;

    ws.addEventListener("open", () => {
      if (this.ws !== ws) return;
      const setup = {
        model: normalizeModelName(tenant.model || this.env.GEMINI_MODEL),
        generationConfig: {
          responseModalities: ["AUDIO"],
          speechConfig: {
            voiceConfig: {
              prebuiltVoiceConfig: {
                voiceName: tenant.voice || this.env.GEMINI_VOICE || "Aoede",
              },
            },
          },
        },
        systemInstruction: {
          parts: [{ text: tenant.systemInstruction }],
        },
        tools: buildGeminiTools(),
        inputAudioTranscription: {},
        outputAudioTranscription: {},
      };
      ws.send(JSON.stringify({ setup }));
    });

    ws.addEventListener("message", (event) => {
      if (this.ws !== ws) return;
      try {
        const decoded = decodeWsMessage(event.data);
        if (decoded && typeof decoded.then === "function") {
          decoded
            .then((text) => this.#handleGeminiText(ws, text))
            .catch((err) => {
              this.lastError = String(err?.message || err);
            });
        } else {
          this.#handleGeminiText(ws, decoded);
        }
      } catch (err) {
        this.lastError = String(err?.message || err);
      }
    });

    ws.addEventListener("error", (event) => {
      if (this.ws !== ws) return;
      this.geminiReady = false;
      this.geminiState = "error";
      this.lastError = event?.message || "Gemini Live WebSocket error";
      console.error("[FrontDeskCall] Gemini WebSocket error:", this.lastError);
    });

    ws.addEventListener("close", (event) => {
      if (this.ws !== ws) return;
      this.geminiReady = false;
      if (this.geminiState !== "error") this.geminiState = "closed";
      if (event.code !== 1000 && event.code !== 1001 && this.callPhase === "ai_active") {
        this.lastError = `WebSocket closed (${event.code}): ${event.reason || "no reason"}`;
        console.warn("[FrontDeskCall] Gemini WebSocket closed unexpectedly:", {
          code: event.code,
          reason: event.reason,
          callPhase: this.callPhase,
        });
      }
      this.ws = null;
    });
  }

  #handleGeminiText(ws, text) {
    if (!text || this.ws !== ws) return;
    const msg = JSON.parse(text);

    if (msg.setupComplete !== undefined) {
      this.geminiReady = true;
      this.geminiState = "ready";
      const greeting = (this.tenant?.greeting || "").trim();
      if (greeting && ws.readyState === WebSocket.OPEN) {
        ws.send(
          JSON.stringify({
            clientContent: {
              turns: [{ role: "user", parts: [{ text: greeting }] }],
              turnComplete: true,
            },
          }),
        );
      }
      return;
    }

    if (msg.toolCallCancellation?.ids && Array.isArray(msg.toolCallCancellation.ids)) {
      for (const id of msg.toolCallCancellation.ids) {
        this.cancelledToolIds.add(id);
      }
      console.warn("[FrontDeskCall] Gemini toolCallCancellation:", msg.toolCallCancellation.ids);
      return;
    }

    if (msg.goAway) {
      console.warn("[FrontDeskCall] Gemini goAway:", msg.goAway);
    }

    if (msg.toolCall?.functionCalls && Array.isArray(msg.toolCall.functionCalls)) {
      console.log(
        "[FrontDeskCall] Gemini toolCall:",
        msg.toolCall.functionCalls.map((c) => ({ id: c.id, name: c.name, args: c.args })),
      );
      this.ctx.waitUntil(this.#handleToolCalls(ws, msg.toolCall.functionCalls));
      return;
    }

    const sc = msg.serverContent;
    if (!sc) return;

    if (sc.interrupted) {
      this.aOutput?.interrupt();
    }
    if (sc.inputTranscription?.text) {
      this.#pushTranscript("caller", sc.inputTranscription.text);
    }
    if (sc.outputTranscription?.text) {
      this.#pushTranscript("agent", sc.outputTranscription.text);
    }

    const parts = sc.modelTurn?.parts;
    if (Array.isArray(parts)) {
      for (const part of parts) {
        const inline = part?.inlineData;
        if (!inline?.data || !String(inline.mimeType || "").startsWith("audio/pcm")) continue;
        this.aOutput?.enqueue(base64ToBytes(inline.data));
      }
    }

    if (sc.turnComplete) {
      this.stats.turnsCompleted += 1;
    }
  }

  async #handleToolCalls(ws, functionCalls) {
    const sprites = new SpritesClient(this.env);
    const registry = this.#registry();
    const responses = [];

    for (const call of functionCalls) {
      const startedAt = Date.now();
      const args = call.args || {};
      let responsePayload;

      try {
        if (call.name === "run_backoffice_tool") {
          let parsedParams = {};
          if (typeof args.params_json === "string" && args.params_json.trim()) {
            parsedParams = JSON.parse(args.params_json);
          } else if (args.params && typeof args.params === "object") {
            parsedParams = args.params;
          }

          const execRes = await sprites.runBackofficeTool(
            this.tenant.spriteName,
            args.tool,
            parsedParams,
            (t, p) => registry.simulateBackofficeTool(this.tenant.did, t, p),
          );
          responsePayload = execRes.result;
          this.toolCalls.push({
            id: call.id,
            name: call.name,
            tool: args.tool,
            args: parsedParams,
            mode: execRes.mode,
            latencyMs: execRes.latencyMs,
            result: execRes.result,
            at: startedAt,
          });
        } else if (call.name === "transfer_to_human") {
          const department = String(args.department || "support");
          const summary = String(args.summary || "Caller requested human assistance");
          const transferRes = await this.#transferToHuman(department, summary);
          responsePayload = transferRes;
          this.toolCalls.push({
            id: call.id,
            name: call.name,
            args: { department, summary },
            mode: "sip_bridge",
            latencyMs: Date.now() - startedAt,
            result: transferRes,
            at: startedAt,
          });
        } else if (call.name === "schedule_callback") {
          const cbRes = await registry.recordCallback({
            did: this.tenant.did,
            callId: this.aDialog?.callId || "",
            callerUri: this.aDialog?.remoteParty || "",
            callerNote: args.caller_note || "",
            delaySeconds: args.delay_seconds || 300,
          });
          responsePayload = cbRes;
          this.toolCalls.push({
            id: call.id,
            name: call.name,
            args,
            mode: "do_sqlite",
            latencyMs: Date.now() - startedAt,
            result: cbRes,
            at: startedAt,
          });
        } else {
          responsePayload = { error: `Unknown tool: ${call.name}` };
        }
      } catch (err) {
        responsePayload = { error: String(err?.message || err) };
        this.toolCalls.push({
          id: call.id,
          name: call.name,
          args,
          mode: sprites.mode,
          latencyMs: Date.now() - startedAt,
          error: responsePayload.error,
          at: startedAt,
        });
      }

      this.stats.toolCallsExecuted += 1;
      if (!this.cancelledToolIds.delete(call.id)) {
        responses.push({
          id: call.id,
          name: call.name,
          response: responsePayload,
        });
      }
    }

    if (responses.length > 0 && this.ws === ws && ws.readyState === WebSocket.OPEN) {
      ws.send(JSON.stringify({ toolResponse: { functionResponses: responses } }));
    }
    await this.#persistCdr(this.callPhase);
  }

  async #transferToHuman(department, summary) {
    if (this.transferring || this.callPhase === "bridged") {
      return { transferred: false, reason: "Transfer already in progress or completed" };
    }
    const targetUriRaw = (this.tenant?.transferUri || this.env.DEFAULT_TRANSFER_URI || "").trim();
    if (!targetUriRaw) {
      return { transferred: false, reason: "No transfer URI configured for this DID" };
    }

    this.transferring = true;
    this.callPhase = "transferring";
    this.summary = summary;

    const target = new SipUri(/^sips?:/i.test(targetUriRaw) ? targetUriRaw : `sip:${targetUriRaw}`);
    const contactHost = this.aDialog?.contactHost || "127.0.0.1:5060";
    const localHost = SipUri.parse(`sip:${contactHost}`)?.host || "127.0.0.1";
    const bCallId = `b2b-${this.aDialog.callId}`;
    // The front door knows the agent's requests by this tag.
    const bFrom = `<sip:${this.tenant.did}@${localHost}>;tag=${await callTag(this.env, bCallId)}`;

    let bMedia = null;
    try {
      bMedia = await createMediaSession({
        codecs: [this.aMedia?.codec || "pcmu"],
        format: "pcm_s16le",
        sampleRate: 8000,
        srtp: "optional",
      });
      const offerSdp = await bMedia.createOffer();

      const auth =
        this.tenant.transferUser && this.tenant.transferPassword
          ? { username: this.tenant.transferUser, password: this.tenant.transferPassword }
          : undefined;
      const sendOpts = { destination: target.hostPort, auth };

      const bInvite = new SipRequest("INVITE", target.uri, {
        headers: {
          From: bFrom,
          To: `<${target.uri}>`,
          "Call-ID": bCallId,
          CSeq: "1 INVITE",
          "Max-Forwards": "70",
          Contact: `<sip:${this.tenant.did}@${contactHost}>`,
          "Content-Type": "application/sdp",
          "X-AI-Department": department,
          "X-AI-Summary": summary.slice(0, 200),
        },
        body: offerSdp,
      });

      const bRes = await send(bInvite, sendOpts);
      if (!bRes.ok) {
        await bMedia.close().catch(() => {});
        this.transferring = false;
        this.callPhase = "ai_active";
        return {
          transferred: false,
          status: bRes.status,
          reason: `Human target responded ${bRes.status} ${bRes.reason}`,
        };
      }

      const answerSdp = typeof bRes.text === "function" ? await bRes.text() : String(bRes.body || "");
      const bDialog = SipDialog.fromClientTransaction(bInvite, bRes, {
        destination: target.hostPort,
      });
      await bDialog.ack();
      try {
        await bMedia.applyAnswer(answerSdp, {
          signalingAddress: bRes.peer?.remoteAddress,
        });
      } catch (err) {
        // The agent has already picked up, so hang up.
        await bDialog.bye().catch(() => {});
        throw err;
      }

      // Tear down Gemini Live WS and JS audio pumps before handing aMedia to Rust bridge()
      await this.#stopGeminiAndPumps();
      this.aMedia?.clearOutput();

      this.bMedia = bMedia;
      this.bDialog = bDialog;
      this.transferredTo = target.uri;

      this.mediaBridge = await bridge(this.aMedia, this.bMedia, { mode: "auto" });
      this.callPhase = "bridged";
      this.transferring = false;
      await this.#persistCdr("bridged");

      return {
        transferred: true,
        targetUri: target.uri,
        department,
        mode: "rust_fast_path_bridge",
      };
    } catch (err) {
      if (bMedia) await bMedia.close().catch(() => {});
      this.transferring = false;
      this.callPhase = "ai_active";
      this.lastError = `Transfer failed: ${err?.message || err}`;
      return { transferred: false, error: this.lastError };
    }
  }

  async #stopGeminiAndPumps() {
    this.geminiReady = false;

    const ws = this.ws;
    this.ws = null;
    if (ws) {
      try {
        ws.close(1000, "transferred to human");
      } catch {}
    }
    this.geminiState = "transferred";

    this.aInboundAbort?.abort();
    this.aInboundAbort = null;

    const output = this.aOutput;
    this.aOutput = null;

    await Promise.allSettled([
      this.aPumpInDone,
      output?.detach(),
    ].filter(Boolean));
    this.aPumpInDone = null;
  }

  #combinedStats() {
    const out = this.aOutput?.stats || { chunksOut: 0, bytesOut: 0, interruptions: 0 };
    return {
      ...this.stats,
      geminiAudioChunksOut: out.chunksOut,
      geminiAudioBytesOut: out.bytesOut,
      interruptions: out.interruptions,
    };
  }

  #onCallerFrame(frame) {
    if (!this.geminiReady || this.transferring || this.ws?.readyState !== WebSocket.OPEN) return;
    const pcm16k = new Uint8Array(frame);
    this.ws.send(
      JSON.stringify({
        realtimeInput: {
          audio: {
            mimeType: `audio/pcm;rate=${GEMINI_INPUT_SAMPLE_RATE}`,
            data: bytesToBase64(pcm16k),
          },
        },
      }),
    );
    this.stats.callerAudioFramesIn += 1;
    this.stats.callerAudioBytesIn += pcm16k.byteLength;
  }

  #pushTranscript(speaker, text) {
    const trimmed = String(text || "").trim();
    if (!trimmed) return;
    const last = this.transcript[this.transcript.length - 1];
    if (last && last.speaker === speaker) {
      last.text += ` ${trimmed}`;
      return;
    }
    this.transcript.push({ speaker, text: trimmed, at: Date.now() });
    if (this.transcript.length > MAX_TRANSCRIPT_ENTRIES) {
      this.transcript.shift();
    }
  }

  async #persistCdr(status) {
    if (!this.aDialog) return;
    const sprites = new SpritesClient(this.env);
    const now = Date.now();
    const endedAt = status === "ended" ? now : null;
    const startedAt = this.startedAt || now;
    const durationSec = Number(((now - startedAt) / 1000).toFixed(2));
    await this.#registry()
      .recordCall({
        callId: this.aDialog.callId,
        did: this.tenant?.did || "",
        callerUri: this.aDialog.remoteParty,
        status,
        startedAt,
        endedAt,
        durationSec,
        transferredTo: this.transferredTo || "",
        spriteMode: sprites.mode,
        toolCalls: this.toolCalls,
        transcript: this.transcript,
        summary: this.summary,
      })
      .catch((err) => console.error("[FrontDeskCall] CDR persist error:", err));
  }

  async #cleanup(_reason) {
    this.callPhase = "ended";
    await this.#stopGeminiAndPumps();

    const activeBridge = this.mediaBridge;
    this.mediaBridge = null;
    if (activeBridge) {
      await Promise.resolve(activeBridge.close()).catch(() => {});
    }

    const aMedia = this.aMedia;
    this.aMedia = null;
    if (aMedia) await aMedia.close().catch(() => {});

    const bMedia = this.bMedia;
    this.bMedia = null;
    if (bMedia) await bMedia.close().catch(() => {});

    await this.ctx.storage.deleteAlarm().catch(() => {});
    await this.#persistCdr("ended");
  }
}
