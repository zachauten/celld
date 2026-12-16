import { DurableObject } from "cloudflare:workers";
import { SipRequest, send } from "celld:sip";
import { createMediaSession, bridge } from "celld:media";
import { SpritesClient } from "./sprites.js";
import { normalizeDid } from "./tenant_registry.js";

const ALLOW = "INVITE, ACK, CANCEL, BYE, OPTIONS, REGISTER";
const DEFAULT_GEMINI_WS_ENDPOINT =
  "wss://generativelanguage.googleapis.com/ws/google.ai.generativelanguage.v1beta.GenerativeService.BidiGenerateContent";
const GEMINI_INPUT_SAMPLE_RATE = 16000;
const GEMINI_OUTPUT_SAMPLE_RATE = 24000;
const MAX_TRANSCRIPT_ENTRIES = 80;
const MAX_CALL_DURATION_MS = 3600 * 1000;
const textEncoder = new TextEncoder();

function generateHex(bytes = 4) {
  const buf = new Uint8Array(bytes);
  crypto.getRandomValues(buf);
  return Array.from(buf, (b) => b.toString(16).padStart(2, "0")).join("");
}

function extractSipUri(raw) {
  if (!raw) return "";
  const str = String(raw).trim();
  const angle = str.match(/<([^>]+)>/);
  if (angle) return angle[1].trim();
  const semi = str.indexOf(";");
  return (semi >= 0 ? str.slice(0, semi) : str).trim();
}

function extractHostPortFromUri(uri) {
  const cleaned = extractSipUri(uri)
    .replace(/^sips?:/i, "")
    .split(";")[0]
    .split("?")[0];
  const atIdx = cleaned.indexOf("@");
  const hostPart = atIdx >= 0 ? cleaned.slice(atIdx + 1) : cleaned;
  if (!hostPart) return "127.0.0.1:5060";
  if (hostPart.startsWith("[")) {
    return /\]:\d+$/.test(hostPart) ? hostPart : `${hostPart}:5060`;
  }
  return /:\d+$/.test(hostPart) ? hostPart : `${hostPart}:5060`;
}

function stripPort(hostPort) {
  const s = String(hostPort || "").trim();
  if (s.startsWith("[")) {
    const end = s.indexOf("]");
    return end >= 0 ? s.slice(0, end + 1) : s;
  }
  const colon = s.lastIndexOf(":");
  return colon > 0 ? s.slice(0, colon) : s;
}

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

function parsePcmRate(mimeType, fallbackRate = GEMINI_OUTPUT_SAMPLE_RATE) {
  const match = /rate=(\d+)/i.exec(String(mimeType || ""));
  if (!match) return fallbackRate;
  const parsed = Number(match[1]);
  return Number.isFinite(parsed) && parsed > 0 ? parsed : fallbackRate;
}

function resamplePcm16(bytes, fromRate, toRate) {
  if (fromRate === toRate || bytes.byteLength < 2) return bytes;
  const inSamples = Math.floor(bytes.byteLength / 2);
  if (inSamples === 0) return new Uint8Array(0);
  const outSamples = Math.max(1, Math.round((inSamples * toRate) / fromRate));
  const inView = new DataView(bytes.buffer, bytes.byteOffset, inSamples * 2);
  const out = new Uint8Array(outSamples * 2);
  const outView = new DataView(out.buffer);
  const ratio = fromRate / toRate;

  for (let i = 0; i < outSamples; i++) {
    const pos = i * ratio;
    const idx = Math.floor(pos);
    const frac = pos - idx;
    const s0 = inView.getInt16(idx * 2, true);
    const s1 = idx + 1 < inSamples ? inView.getInt16((idx + 1) * 2, true) : s0;
    const sample = Math.max(-32768, Math.min(32767, Math.round(s0 + (s1 - s0) * frac)));
    outView.setInt16(i * 2, sample, true);
  }
  return out;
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

async function hashHex(algorithm, input) {
  const norm = String(algorithm || "MD5").toUpperCase().replace(/-SESS$/, "");
  const subtleAlg = norm === "SHA-256" || norm === "SHA256" ? "SHA-256" : "MD5";
  const digest = await crypto.subtle.digest(subtleAlg, textEncoder.encode(input));
  return Array.from(new Uint8Array(digest), (b) => b.toString(16).padStart(2, "0")).join("");
}

function parseDigestChallenge(headerVal) {
  if (!headerVal || !/^digest\s+/i.test(String(headerVal).trim())) return null;
  const rest = String(headerVal).trim().replace(/^digest\s+/i, "");
  const params = {};
  const re = /([a-zA-Z0-9_-]+)\s*=\s*(?:"([^"]*)"|([^,\s]+))/g;
  let m;
  while ((m = re.exec(rest)) !== null) {
    params[m[1].toLowerCase()] = m[2] !== undefined ? m[2] : m[3];
  }
  return params;
}

async function buildDigestAuthHeader({ challengeHeader, username, password, method, uri }) {
  const params = parseDigestChallenge(challengeHeader);
  if (!params?.realm || !params?.nonce) return null;
  const rawAlg = (params.algorithm || "MD5").toUpperCase();
  const isSess = rawAlg.endsWith("-SESS");
  let ha1 = await hashHex(rawAlg, `${username}:${params.realm}:${password}`);
  const ha2 = await hashHex(rawAlg, `${method}:${uri}`);
  const useAuthQop = (params.qop || "")
    .split(",")
    .map((q) => q.trim().toLowerCase())
    .includes("auth");
  const cnonce = generateHex(4);
  const nc = "00000001";
  if (isSess) ha1 = await hashHex(rawAlg, `${ha1}:${params.nonce}:${cnonce}`);
  const response = useAuthQop
    ? await hashHex(rawAlg, `${ha1}:${params.nonce}:${nc}:${cnonce}:auth:${ha2}`)
    : await hashHex(rawAlg, `${ha1}:${params.nonce}:${ha2}`);
  const parts = [
    `username="${username}"`,
    `realm="${params.realm}"`,
    `nonce="${params.nonce}"`,
    `uri="${uri}"`,
    `response="${response}"`,
  ];
  if (params.algorithm) parts.push(`algorithm=${params.algorithm}`);
  if (params.opaque !== undefined) parts.push(`opaque="${params.opaque}"`);
  if (useAuthQop) parts.push(`qop=auth`, `nc=${nc}`, `cnonce="${cnonce}"`);
  return `Digest ${parts.join(", ")}`;
}

async function sendSipWithAuth(buildReq, initialCSeq, sendOpts, auth) {
  const firstReq = buildReq(initialCSeq, null);
  const res = await send(firstReq, sendOpts);
  if ((res.status === 401 || res.status === 407) && auth?.user && auth?.password) {
    const challengeHeader =
      res.status === 401
        ? res.headers.get("WWW-Authenticate")
        : res.headers.get("Proxy-Authenticate");
    const headerValue = await buildDigestAuthHeader({
      challengeHeader,
      username: auth.user,
      password: auth.password,
      method: firstReq.method,
      uri: firstReq.uri,
    });
    if (headerValue) {
      const retryCSeq = initialCSeq + 1;
      const headerName = res.status === 401 ? "Authorization" : "Proxy-Authorization";
      const retryRes = await send(buildReq(retryCSeq, { headerName, headerValue }), sendOpts);
      return { response: retryRes, cseqUsed: retryCSeq };
    }
  }
  return { response: res, cseqUsed: initialCSeq };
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
            "Call this when the caller requests a live agent or needs human escalation.",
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
  ws = null;
  tenant = null;
  dialog = null;

  callPhase = "idle"; // idle | ai_active | transferring | bridged | ended
  geminiState = "idle";
  geminiReady = false;
  transferring = false;
  stopAiPumps = false;
  aReader = null;
  aWriter = null;
  aPumpInDone = null;
  aPumpOutDone = null;

  outputEpoch = 0;
  outboundQueue = [];
  outboundNotify = null;
  lastError = null;
  transcript = [];
  toolCalls = [];
  summary = "";

  stats = {
    callerAudioFramesIn: 0,
    callerAudioBytesIn: 0,
    geminiAudioChunksOut: 0,
    geminiAudioBytesOut: 0,
    interruptions: 0,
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

      if (method === "OPTIONS") {
        return request.createResponse(200, "OK", { Allow: ALLOW });
      }

      if (method === "INVITE") {
        if (isBLeg) {
          return request.createResponse(481, "Call/Transaction Does Not Exist");
        }

        const did = normalizeDid(request.uri || request.headers.get("To"));
        const tenant = await this.#registry().getTenantByDid(did, { fallbackDefault: true });
        if (!tenant) {
          return request.createResponse(404, "Not Found", {}, "Unknown DID tenant\r\n");
        }
        this.tenant = tenant;

        const offerSdp = await request.text();
        const isNew = !this.aMedia;
        if (!this.aMedia) {
          this.aMedia = await createMediaSession({
            codecs: ["pcmu", "pcma"],
            format: "pcm_s16le",
            sampleRate: GEMINI_OUTPUT_SAMPLE_RATE,
            srtp: "optional",
          });

          this.aMedia.addEventListener("dtmf", (ev) => {
            if (this.callPhase !== "ai_active") return;
            if (ev.digit === "#") {
              this.#interruptOutput();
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
          answerSdp = await this.aMedia.acceptOffer(offerSdp);
        } catch (err) {
          console.error("[FrontDeskCall.sip] acceptOffer failed:", err);
          if (isNew) await this.#cleanup("accept_offer_failed");
          return request.createResponse(488, "Not Acceptable Here");
        }

        const contactHost = request.peer?.localAddress || "127.0.0.1:5060";
        const aFrom = request.headers.get("From") || "<sip:caller@127.0.0.1>";
        let aTo = request.headers.get("To") || `<${request.uri}>`;
        if (!aTo.toLowerCase().includes(";tag=")) {
          aTo = `${aTo};tag=fd-${generateHex(4)}`;
        }

        if (isNew) {
          const startedAt = Date.now();
          this.callPhase = "ai_active";
          this.stopAiPumps = false;
          this.dialog = {
            aCallId: rawCallId,
            did: tenant.did,
            aFrom,
            aTo,
            aContact: extractSipUri(request.headers.get("Contact")) || "",
            aRemoteAddress: request.peer?.remoteAddress || request.remoteAddress || "",
            aTransport: request.transport || "udp",
            aCSeq: 1,
            contactHost,
            startedAt,
            endedAt: null,
            bCallId: null,
            bUri: null,
            bDest: null,
            bFrom: null,
            bTo: null,
            bContact: null,
            bCSeq: 1,
          };

          await this.ctx.storage.setAlarm(startedAt + MAX_CALL_DURATION_MS);
          await this.#persistCdr("active");

          if (this.env.GEMINI_API_KEY) {
            this.#connectGemini(tenant);
            this.aPumpInDone = this.#pumpCallerAudio(this.aMedia);
            this.aPumpOutDone = this.#pumpGeminiAudio(this.aMedia);
            this.ctx.waitUntil(this.aPumpInDone);
            this.ctx.waitUntil(this.aPumpOutDone);
          } else {
            this.geminiState = "missing_api_key";
            console.warn(
              "[FrontDeskCall] GEMINI_API_KEY not set; SIP/RTP session active without Gemini Live",
            );
          }
        }

        return request.createResponse(
          200,
          "OK",
          {
            "Content-Type": "application/sdp",
            To: this.dialog?.aTo || aTo,
            Contact: `<sip:${tenant.did}@${contactHost}>`,
            Allow: ALLOW,
          },
          answerSdp,
        );
      }

      if (method === "ACK") {
        return;
      }

      if (method === "BYE" || method === "CANCEL") {
        if (isBLeg && this.dialog?.aCallId) {
          // Human agent hung up -> send BYE to caller A-leg
          await this.#sendByeToALeg();
          await this.#cleanup("human_bye");
          return request.createResponse(200, "OK");
        }

        if (!isBLeg && this.dialog?.bCallId) {
          // Caller hung up while bridged -> send BYE to human B-leg
          await this.#sendByeToBLeg();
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
    if (this.callPhase !== "ended" && this.dialog) {
      await this.#sendByeToBLeg();
      await this.#sendByeToALeg();
      await this.#cleanup("max_duration_timeout");
    }
  }

  async fetch() {
    const sprites = new SpritesClient(this.env);
    return Response.json({
      active: Boolean(this.aMedia),
      callPhase: this.callPhase,
      did: this.tenant?.did || this.dialog?.did || null,
      companyName: this.tenant?.companyName || null,
      spriteName: this.tenant?.spriteName || null,
      spriteMode: sprites.mode,
      geminiState: this.geminiState,
      transferredTo: this.dialog?.bUri || null,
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
      stats: this.stats,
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
    });

    ws.addEventListener("close", (event) => {
      if (this.ws !== ws) return;
      this.geminiReady = false;
      if (this.geminiState !== "error") this.geminiState = "closed";
      if (event.code !== 1000 && event.code !== 1001 && this.callPhase === "ai_active") {
        this.lastError = `WebSocket closed (${event.code}): ${event.reason || "no reason"}`;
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

    if (msg.toolCall?.functionCalls && Array.isArray(msg.toolCall.functionCalls)) {
      this.ctx.waitUntil(this.#handleToolCalls(ws, msg.toolCall.functionCalls));
      return;
    }

    const sc = msg.serverContent;
    if (!sc) return;

    if (sc.interrupted) {
      this.#interruptOutput();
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
        const rawPcm = base64ToBytes(inline.data);
        const sourceRate = parsePcmRate(inline.mimeType, GEMINI_OUTPUT_SAMPLE_RATE);
        const targetRate = this.aMedia?.sampleRate || GEMINI_OUTPUT_SAMPLE_RATE;
        this.#enqueueAudio(resamplePcm16(rawPcm, sourceRate, targetRate));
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
            callId: this.dialog?.aCallId || "",
            callerUri: this.dialog?.aFrom || "",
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
      responses.push({
        id: call.id,
        name: call.name,
        response: responsePayload,
      });
    }

    if (this.ws === ws && ws.readyState === WebSocket.OPEN) {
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

    const targetUri = /^sips?:/i.test(targetUriRaw) ? targetUriRaw : `sip:${targetUriRaw}`;
    const bDest = extractHostPortFromUri(targetUri);
    const contactHost = this.dialog?.contactHost || "127.0.0.1:5060";
    const bCallId = `b2b-${this.dialog.aCallId}`;
    const bFrom = `<sip:${this.tenant.did}@${stripPort(contactHost)}>;tag=b2b-${generateHex(4)}`;

    let bMedia = null;
    try {
      bMedia = await createMediaSession({
        codecs: [this.aMedia?.codec || "pcmu"],
        format: "pcm_s16le",
        sampleRate: 8000,
        srtp: "optional",
      });
      const offerSdp = await bMedia.createOffer();

      const auth = {
        user: this.tenant.transferUser || "",
        password: this.tenant.transferPassword || "",
      };
      const sendOpts = { destination: bDest };

      const { response: bRes, cseqUsed } = await sendSipWithAuth(
        (seqNum, authHdr) => {
          const headers = {
            From: bFrom,
            To: `<${targetUri}>`,
            "Call-ID": bCallId,
            CSeq: `${seqNum} INVITE`,
            "Max-Forwards": "70",
            Contact: `<sip:${this.tenant.did}@${contactHost}>`,
            "Content-Type": "application/sdp",
            "X-AI-Department": department,
            "X-AI-Summary": summary.slice(0, 200),
          };
          if (authHdr) headers[authHdr.headerName] = authHdr.headerValue;
          return new SipRequest("INVITE", targetUri, { headers, body: offerSdp });
        },
        1,
        sendOpts,
        auth,
      );

      if (bRes.status < 200 || bRes.status >= 300) {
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
      await bMedia.applyAnswer(answerSdp);

      const bTo = bRes.headers.get("To") || `<${targetUri}>`;
      const bContact = extractSipUri(bRes.headers.get("Contact")) || targetUri;

      await send(
        new SipRequest("ACK", bContact, {
          headers: {
            From: bFrom,
            To: bTo,
            "Call-ID": bCallId,
            CSeq: `${cseqUsed} ACK`,
            "Max-Forwards": "70",
          },
        }),
        sendOpts,
      );

      // Tear down Gemini Live WS and JS audio pumps before handing aMedia to Rust bridge()
      await this.#stopGeminiAndPumps();
      this.aMedia?.clearOutput();

      this.bMedia = bMedia;
      this.dialog.bCallId = bCallId;
      this.dialog.bUri = targetUri;
      this.dialog.bDest = bDest;
      this.dialog.bFrom = bFrom;
      this.dialog.bTo = bTo;
      this.dialog.bContact = bContact;
      this.dialog.bCSeq = cseqUsed;

      this.mediaBridge = bridge(this.aMedia, this.bMedia, { mode: "auto" });
      this.callPhase = "bridged";
      this.transferring = false;
      await this.#persistCdr("bridged");

      return {
        transferred: true,
        targetUri,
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
    this.stopAiPumps = true;
    this.outputEpoch += 1;
    this.geminiReady = false;
    this.outboundQueue.length = 0;
    this.#wakeOutbound();

    const ws = this.ws;
    this.ws = null;
    if (ws) {
      try {
        ws.close(1000, "transferred to human");
      } catch {}
    }
    this.geminiState = "transferred";

    if (this.aReader) {
      await this.aReader.cancel().catch(() => {});
    }
    await Promise.allSettled([this.aPumpInDone, this.aPumpOutDone].filter(Boolean));
    this.aPumpInDone = null;
    this.aPumpOutDone = null;
  }

  #wakeOutbound() {
    const notify = this.outboundNotify;
    if (notify) {
      this.outboundNotify = null;
      notify();
    }
  }

  #interruptOutput() {
    this.outputEpoch += 1;
    this.stats.interruptions += 1;
    this.outboundQueue.length = 0;
    this.aMedia?.clearOutput();
  }

  #enqueueAudio(pcm) {
    if (!this.aMedia || this.stopAiPumps || pcm.byteLength === 0) return;
    this.outboundQueue.push({ pcm, epoch: this.outputEpoch });
    this.#wakeOutbound();
  }

  async #pumpGeminiAudio(media) {
    const writer = media.writable.getWriter();
    this.aWriter = writer;
    try {
      while (this.aMedia === media && !this.stopAiPumps) {
        while (this.outboundQueue.length === 0 && this.aMedia === media && !this.stopAiPumps) {
          await new Promise((resolve) => {
            this.outboundNotify = resolve;
          });
        }
        if (this.aMedia !== media || this.stopAiPumps) break;
        const item = this.outboundQueue.shift();
        if (!item || item.epoch !== this.outputEpoch) continue;
        await writer.write(item.pcm);
        this.stats.geminiAudioChunksOut += 1;
        this.stats.geminiAudioBytesOut += item.pcm.byteLength;
      }
    } catch (err) {
      if (this.aMedia === media && !this.stopAiPumps) {
        console.error("[FrontDeskCall] outbound audio pump error:", err);
      }
    } finally {
      this.aWriter = null;
      try {
        writer.releaseLock();
      } catch {}
    }
  }

  async #pumpCallerAudio(media) {
    const reader = media.readable.getReader();
    this.aReader = reader;
    try {
      while (this.aMedia === media && !this.stopAiPumps) {
        const { value: frame, done } = await reader.read();
        if (done || this.aMedia !== media || this.stopAiPumps) break;
        if (!this.geminiReady || this.ws?.readyState !== WebSocket.OPEN) continue;

        const pcmIn = new Uint8Array(frame);
        const pcm16k = resamplePcm16(pcmIn, media.sampleRate, GEMINI_INPUT_SAMPLE_RATE);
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
    } catch (err) {
      if (this.aMedia === media && !this.stopAiPumps) {
        console.error("[FrontDeskCall] inbound audio pump error:", err);
      }
    } finally {
      this.aReader = null;
      try {
        reader.releaseLock();
      } catch {}
    }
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

  async #sendByeToBLeg() {
    if (!this.dialog?.bCallId || !this.dialog?.bDest) return;
    this.dialog.bCSeq = (this.dialog.bCSeq || 1) + 1;
    const byeUri = this.dialog.bContact || this.dialog.bUri;
    await send(
      new SipRequest("BYE", byeUri, {
        headers: {
          From: this.dialog.bFrom,
          To: this.dialog.bTo,
          "Call-ID": this.dialog.bCallId,
          CSeq: `${this.dialog.bCSeq} BYE`,
          "Max-Forwards": "70",
        },
      }),
      { destination: this.dialog.bDest },
    ).catch(() => {});
  }

  async #sendByeToALeg() {
    if (!this.dialog?.aCallId || !this.dialog?.aRemoteAddress) return;
    this.dialog.aCSeq = (this.dialog.aCSeq || 1) + 1;
    const aUri = this.dialog.aContact || extractSipUri(this.dialog.aFrom);
    if (!aUri) return;
    await send(
      new SipRequest("BYE", aUri, {
        headers: {
          From: this.dialog.aTo,
          To: this.dialog.aFrom,
          "Call-ID": this.dialog.aCallId,
          CSeq: `${this.dialog.aCSeq} BYE`,
          "Max-Forwards": "70",
        },
      }),
      { destination: this.dialog.aRemoteAddress, transport: this.dialog.aTransport },
    ).catch(() => {});
  }

  async #persistCdr(status) {
    if (!this.dialog) return;
    const sprites = new SpritesClient(this.env);
    const now = Date.now();
    const endedAt = status === "ended" ? now : null;
    const durationSec = Number(((now - this.dialog.startedAt) / 1000).toFixed(2));
    await this.#registry()
      .recordCall({
        callId: this.dialog.aCallId,
        did: this.dialog.did,
        callerUri: this.dialog.aFrom,
        status,
        startedAt: this.dialog.startedAt,
        endedAt,
        durationSec,
        transferredTo: this.dialog.bUri || "",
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
