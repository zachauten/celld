import { DurableObject } from "cloudflare:workers";
import { createMediaSession } from "celld:media";
import { SipUri } from "celld:sip";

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
  output = null;
  inboundAbort = null;
  ws = null;
  geminiState = "idle";
  geminiReady = false;
  lastError = null;
  transcript = [];
  stats = {
    callerAudioFramesIn: 0,
    callerAudioBytesIn: 0,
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
            // Native asymmetric resampling in Rust: 16 kHz inbound for Gemini
            // Live input, 24 kHz outbound for Gemini Live audio output.
            readSampleRate: GEMINI_INPUT_SAMPLE_RATE,
            writeSampleRate: GEMINI_OUTPUT_SAMPLE_RATE,
            srtp: "optional",
          });

          this.media.addEventListener("dtmf", (ev) => {
            if (ev.digit === "#") {
              this.output?.interrupt();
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
          answerSdp = await this.media.acceptOffer(offerSdp, {
            // A caller behind a NAT sends audio from this IP, not the one in its SDP.
            signalingAddress: request.peer?.remoteAddress,
          });
        } catch (err) {
          console.error("[GeminiVoiceCall.sip] acceptOffer failed:", err, { offerSdp });
          if (isNew) {
            await this.#cleanup("accept_offer_failed");
          }
          // A refused re-INVITE leaves the call and its audio as they were.
          return err.name === "UnsupportedMediaError"
            ? request.createResponse(488, "Not Acceptable Here")
            : request.createResponse(500, "Server Internal Error");
        }

        if (isNew) {
          this.output = this.media.createOutputQueue({
            onError: (err) => console.error("[GeminiVoiceCall] outbound audio pump error:", err),
          });
          this.inboundAbort = new AbortController();
          this.#connectGemini();
          this.ctx.waitUntil(
            this.media
              .readFrames((frame) => this.#onCallerFrame(frame), {
                signal: this.inboundAbort.signal,
              })
              .catch((err) => {
                if (this.media) {
                  console.error("[GeminiVoiceCall] inbound audio pump error:", err);
                }
              }),
          );
        }

        console.log("[GeminiVoiceCall.sip] INVITE negotiated:", {
          localAddress: this.media.localAddress,
          remoteAddress: this.media.remoteAddress,
          codec: this.media.codec,
          readSampleRate: this.media.readSampleRate,
          writeSampleRate: this.media.writeSampleRate,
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

      // A CANCEL with a To tag ends a re-INVITE. The call goes on.
      if (
        request.method === "CANCEL" &&
        SipUri.parse(request.headers.get("To"))?.tag
      ) {
        return;
      }

      if (request.method === "BYE" || request.method === "CANCEL") {
        if (this.media) {
          const mediaStats = await this.media.getStats().catch(() => null);
          console.log("[GeminiVoiceCall.sip] call ended:", {
            stats: this.#combinedStats(),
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
        stats: this.#combinedStats(),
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
      stats: this.#combinedStats(),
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
      this.output?.interrupt();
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
        this.output?.enqueue(base64ToBytes(inline.data));
      }
    }

    if (sc.turnComplete) {
      this.stats.turnsCompleted += 1;
      console.log("[GeminiVoiceCall] Gemini turnComplete", {
        turnsCompleted: this.stats.turnsCompleted,
        geminiAudioChunksOut: this.output?.stats.chunksOut || 0,
      });
    }
  }

  #combinedStats() {
    const out = this.output?.stats || { chunksOut: 0, bytesOut: 0, interruptions: 0 };
    return {
      ...this.stats,
      geminiAudioChunksOut: out.chunksOut,
      geminiAudioBytesOut: out.bytesOut,
      interruptions: out.interruptions,
    };
  }

  #onCallerFrame(frame) {
    if (!this.geminiReady || this.ws?.readyState !== WebSocket.OPEN) {
      return;
    }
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
    this.transcript.push({ speaker, text: trimmed });
    if (this.transcript.length > MAX_TRANSCRIPT_ENTRIES) {
      this.transcript.shift();
    }
  }

  async #cleanup(_reason) {
    this.geminiReady = false;
    if (this.geminiState === "connecting" || this.geminiState === "ready") {
      this.geminiState = "closed";
    }

    this.inboundAbort?.abort();
    this.inboundAbort = null;

    const output = this.output;
    this.output = null;

    const media = this.media;
    this.media = null;

    const ws = this.ws;
    this.ws = null;
    if (ws) {
      try {
        ws.close(1000, "call ended");
      } catch {}
    }

    if (output) {
      await output.detach().catch(() => {});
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
