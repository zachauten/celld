import { DurableObject } from "cloudflare:workers";
import { createMediaSession } from "celld:media";

const ALLOW = "INVITE, ACK, CANCEL, BYE, OPTIONS, REGISTER";
const DEFAULT_GEMINI_WS_ENDPOINT =
  "wss://generativelanguage.googleapis.com/ws/google.ai.generativelanguage.v1beta.GenerativeService.BidiGenerateContent";
const GEMINI_INPUT_SAMPLE_RATE = 16000;
const GEMINI_OUTPUT_SAMPLE_RATE = 24000;
const MAX_TRANSCRIPT_ENTRIES = 50;

/** Encodes a byte array into standard base64 without overflowing call stacks. */
function bytesToBase64(bytes) {
  let binary = "";
  const chunkSize = 0x8000;
  for (let i = 0; i < bytes.length; i += chunkSize) {
    const slice = bytes.subarray(i, i + chunkSize);
    binary += String.fromCharCode(...slice);
  }
  return btoa(binary);
}

/** Decodes a base64 string into a Uint8Array. */
function base64ToBytes(b64) {
  const binary = atob(b64);
  const bytes = new Uint8Array(binary.length);
  for (let i = 0; i < binary.length; i++) {
    bytes[i] = binary.charCodeAt(i);
  }
  return bytes;
}

/** Extracts the PCM sample rate from a MIME type such as "audio/pcm;rate=24000". */
function parsePcmRate(mimeType, fallbackRate = GEMINI_OUTPUT_SAMPLE_RATE) {
  const match = /rate=(\d+)/i.exec(String(mimeType || ""));
  if (!match) return fallbackRate;
  const parsed = Number(match[1]);
  return Number.isFinite(parsed) && parsed > 0 ? parsed : fallbackRate;
}

/** Linearly resamples mono 16-bit signed little-endian PCM between sample rates. */
function resamplePcm16(bytes, fromRate, toRate) {
  if (fromRate === toRate || bytes.byteLength < 2) {
    return bytes;
  }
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

/** Decodes a WebSocket message payload (string, ArrayBuffer, view, or Blob) to text. */
function decodeWsMessage(data) {
  if (typeof data === "string") return data;
  if (data instanceof ArrayBuffer) {
    return new TextDecoder().decode(data);
  }
  if (ArrayBuffer.isView(data)) {
    return new TextDecoder().decode(
      new Uint8Array(data.buffer, data.byteOffset, data.byteLength),
    );
  }
  if (data && typeof data.text === "function") {
    return data.text();
  }
  return String(data ?? "");
}

function normalizeModelName(model) {
  const trimmed = String(model || "gemini-2.5-flash-native-audio-preview-12-2025").trim();
  return trimmed.startsWith("models/") ? trimmed : `models/${trimmed}`;
}

export class GeminiVoiceCall extends DurableObject {
  media = null;
  ws = null;
  geminiState = "idle";
  geminiReady = false;
  outputEpoch = 0;
  outboundQueue = [];
  outboundNotify = null;
  lastError = null;
  transcript = [];
  stats = {
    callerAudioFramesIn: 0,
    callerAudioBytesIn: 0,
    geminiAudioChunksOut: 0,
    geminiAudioBytesOut: 0,
    interruptions: 0,
    turnsCompleted: 0,
  };

  async sip(request) {
    try {
      if (request.method === "OPTIONS") {
        return request.createResponse(200, "OK", {
          Allow: ALLOW,
        });
      }

      if (request.method === "INVITE") {
        if (!this.env.GEMINI_API_KEY) {
          console.error("[GeminiVoiceCall.sip] Missing GEMINI_API_KEY");
          return request.createResponse(503, "Service Unavailable", {}, "Missing GEMINI_API_KEY\r\n");
        }

        const offerSdp = await request.text();
        const isNew = !this.media;
        if (!this.media) {
          this.media = await createMediaSession({
            codecs: ["pcmu", "pcma"],
            format: "pcm_s16le",
            // 24 kHz matches Gemini Live audio output so TTS writes pass straight
            // to celld:media without JS resampling; 20 ms inbound frames (480
            // samples) downsample 3:2 to 320 samples at 16 kHz for Gemini input.
            sampleRate: GEMINI_OUTPUT_SAMPLE_RATE,
            srtp: "optional",
          });

          this.media.addEventListener("dtmf", (ev) => {
            if (ev.digit === "#") {
              this.#interruptOutput();
              return;
            }
            if (this.geminiReady && this.ws?.readyState === WebSocket.OPEN) {
              this.ws.send(
                JSON.stringify({
                  realtimeInput: {
                    text: `[Caller pressed DTMF key ${ev.digit}]`,
                  },
                }),
              );
            }
          });

          this.media.addEventListener("close", () => {
            this.#cleanup("media_closed").catch(() => {});
          });
        }

        let answerSdp;
        try {
          answerSdp = await this.media.acceptOffer(offerSdp);
        } catch (err) {
          console.error("[GeminiVoiceCall.sip] acceptOffer failed:", err, { offerSdp });
          if (isNew) {
            await this.#cleanup("accept_offer_failed");
          }
          return request.createResponse(488, "Not Acceptable Here");
        }

        if (isNew) {
          this.#connectGemini();
          this.ctx.waitUntil(this.#pumpCallerAudio(this.media));
          this.ctx.waitUntil(this.#pumpGeminiAudio(this.media));
        }

        console.log("[GeminiVoiceCall.sip] INVITE negotiated:", {
          localAddress: this.media.localAddress,
          remoteAddress: this.media.remoteAddress,
          codec: this.media.codec,
          sampleRate: this.media.sampleRate,
          srtpActive: this.media.srtpActive,
        });

        const contactHost = request.peer?.localAddress || "127.0.0.1:5060";
        return request.createResponse(200, "OK", {
          "Content-Type": "application/sdp",
          Contact: `<sip:gemini@${contactHost}>`,
          Allow: ALLOW,
        }, answerSdp);
      }

      if (request.method === "ACK") {
        return;
      }

      if (request.method === "BYE" || request.method === "CANCEL") {
        if (this.media) {
          const mediaStats = await this.media.getStats().catch(() => null);
          console.log("[GeminiVoiceCall.sip] call ended:", {
            stats: this.stats,
            mediaStats,
          });
        }
        await this.#cleanup(request.method === "CANCEL" ? "sip_cancel" : "sip_bye");
        return request.createResponse(200, "OK");
      }

      return request.createResponse(405, "Method Not Allowed", {
        Allow: ALLOW,
      });
    } catch (err) {
      console.error("[GeminiVoiceCall.sip] ERROR:", err);
      return request.createResponse(500, "Server Internal Error");
    }
  }

  async fetch() {
    if (!this.media) {
      return Response.json({
        active: false,
        geminiState: this.geminiState,
        stats: this.stats,
        transcript: this.transcript,
        lastError: this.lastError,
      });
    }
    return Response.json({
      active: true,
      geminiState: this.geminiState,
      model: normalizeModelName(this.env.GEMINI_MODEL),
      voice: this.env.GEMINI_VOICE || "Aoede",
      localAddress: this.media.localAddress,
      remoteAddress: this.media.remoteAddress,
      codec: this.media.codec,
      srtpActive: this.media.srtpActive,
      stats: this.stats,
      mediaStats: await this.media.getStats(),
      transcript: this.transcript,
      lastError: this.lastError,
    });
  }

  #connectGemini() {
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
        model: normalizeModelName(this.env.GEMINI_MODEL),
        generationConfig: {
          responseModalities: ["AUDIO"],
          speechConfig: {
            voiceConfig: {
              prebuiltVoiceConfig: {
                voiceName: this.env.GEMINI_VOICE || "Aoede",
              },
            },
          },
        },
        inputAudioTranscription: {},
        outputAudioTranscription: {},
      };

      if (this.env.GEMINI_SYSTEM_INSTRUCTION) {
        setup.systemInstruction = {
          parts: [{ text: this.env.GEMINI_SYSTEM_INSTRUCTION }],
        };
      }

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
              console.error("[GeminiVoiceCall] Gemini message error:", err);
              this.lastError = String(err?.message || err);
            });
        } else {
          this.#handleGeminiText(ws, decoded);
        }
      } catch (err) {
        console.error("[GeminiVoiceCall] Gemini message error:", err);
        this.lastError = String(err?.message || err);
      }
    });

    ws.addEventListener("error", (event) => {
      if (this.ws !== ws) return;
      const msg = event?.message || "Gemini Live WebSocket error";
      console.error("[GeminiVoiceCall] Gemini WebSocket error:", msg);
      this.geminiReady = false;
      this.geminiState = "error";
      this.lastError = msg;
    });

    ws.addEventListener("close", (event) => {
      if (this.ws !== ws) return;
      this.geminiReady = false;
      if (this.geminiState !== "error") {
        this.geminiState = "closed";
      }
      if (event.code !== 1000 && event.code !== 1001) {
        this.lastError = `WebSocket closed (${event.code}): ${event.reason || "no reason"}`;
        console.warn("[GeminiVoiceCall] Gemini WebSocket closed:", {
          code: event.code,
          reason: event.reason,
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
      console.log("[GeminiVoiceCall] Gemini setupComplete");
      const greeting = (this.env.GEMINI_GREETING || "").trim();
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

    const sc = msg.serverContent;
    if (!sc) return;

    if (sc.interrupted) {
      console.log("[GeminiVoiceCall] Gemini interrupted (barge-in)");
      this.#interruptOutput();
    }

    if (sc.inputTranscription?.text) {
      this.#pushTranscript("caller", sc.inputTranscription.text);
    }
    if (sc.outputTranscription?.text) {
      this.#pushTranscript("gemini", sc.outputTranscription.text);
    }

    const parts = sc.modelTurn?.parts;
    if (Array.isArray(parts)) {
      for (const part of parts) {
        const inline = part?.inlineData;
        if (!inline?.data || !String(inline.mimeType || "").startsWith("audio/pcm")) {
          continue;
        }
        const rawPcm = base64ToBytes(inline.data);
        const sourceRate = parsePcmRate(inline.mimeType, GEMINI_OUTPUT_SAMPLE_RATE);
        const targetRate = this.media?.sampleRate || GEMINI_OUTPUT_SAMPLE_RATE;
        const pcm = resamplePcm16(rawPcm, sourceRate, targetRate);
        this.#enqueueAudio(pcm);
      }
    }

    if (sc.turnComplete) {
      this.stats.turnsCompleted += 1;
      console.log("[GeminiVoiceCall] Gemini turnComplete", {
        turnsCompleted: this.stats.turnsCompleted,
        geminiAudioChunksOut: this.stats.geminiAudioChunksOut,
      });
    }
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
    this.media?.clearOutput();
  }

  #enqueueAudio(pcm) {
    if (!this.media || pcm.byteLength === 0) return;
    this.outboundQueue.push({ pcm, epoch: this.outputEpoch });
    this.#wakeOutbound();
  }

  async #pumpGeminiAudio(media) {
    const writer = media.writable.getWriter();
    try {
      while (this.media === media) {
        while (this.outboundQueue.length === 0 && this.media === media) {
          await new Promise((resolve) => {
            this.outboundNotify = resolve;
          });
        }
        if (this.media !== media) break;
        const item = this.outboundQueue.shift();
        if (!item || item.epoch !== this.outputEpoch) continue;
        await writer.write(item.pcm);
        this.stats.geminiAudioChunksOut += 1;
        this.stats.geminiAudioBytesOut += item.pcm.byteLength;
      }
    } catch (err) {
      if (this.media === media) {
        console.error("[GeminiVoiceCall] outbound audio pump error:", err);
      }
    } finally {
      try {
        writer.releaseLock();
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
    this.transcript.push({ speaker, text: trimmed });
    if (this.transcript.length > MAX_TRANSCRIPT_ENTRIES) {
      this.transcript.shift();
    }
  }

  async #pumpCallerAudio(media) {
    try {
      for await (const frame of media.readable) {
        if (this.media !== media) break;
        if (!this.geminiReady || this.ws?.readyState !== WebSocket.OPEN) {
          continue;
        }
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
      if (this.media === media) {
        console.error("[GeminiVoiceCall] inbound audio pump error:", err);
      }
    }
  }

  async #cleanup(_reason) {
    this.outputEpoch += 1;
    this.geminiReady = false;
    if (this.geminiState === "connecting" || this.geminiState === "ready") {
      this.geminiState = "closed";
    }
    this.outboundQueue.length = 0;

    const media = this.media;
    this.media = null;
    this.#wakeOutbound();

    const ws = this.ws;
    this.ws = null;
    if (ws) {
      try {
        ws.close(1000, "call ended");
      } catch {}
    }

    if (media) {
      await media.close().catch(() => {});
    }
  }
}

export default {
  async sip(request, env) {
    const callId = request.headers.get("Call-ID");
    console.log("[Worker.sip]", request.method, request.uri, {
      remote: request.peer?.remoteAddress,
      callId,
    });

    try {
      if (request.method === "OPTIONS") {
        return request.createResponse(200, "OK", {
          Allow: ALLOW,
        });
      }

      if (request.method === "REGISTER") {
        const contactHost = request.peer?.localAddress || "127.0.0.1:5060";
        const contact = request.headers.get("Contact") || `<sip:user@${contactHost}>`;
        const expires = request.headers.get("Expires") || "3600";
        return request.createResponse(200, "OK", {
          Contact: contact,
          Expires: expires,
          Allow: ALLOW,
        });
      }

      if (!callId) {
        return request.createResponse(400, "Bad Request", {}, "Missing Call-ID\r\n");
      }
      const stub = env.CALLS.getByName(callId);
      return await stub.sip(request);
    } catch (err) {
      console.error("[Worker.sip] ERROR:", err);
      throw err;
    }
  },

  async fetch(request, env) {
    const url = new URL(request.url);
    const callId = url.searchParams.get("callId") || "default";
    return env.CALLS.getByName(callId).fetch(request);
  },
};
