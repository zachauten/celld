import { DurableObject } from "cloudflare:workers";
import { createMediaSession } from "celld:media";

const ALLOW = "INVITE, ACK, CANCEL, BYE, OPTIONS, REGISTER";

export class MediaCall extends DurableObject {
  media = null;

  async sip(request) {
    try {
      if (request.method === "OPTIONS") {
        return request.createResponse(200, "OK", {
          Allow: ALLOW,
        });
      }

      if (request.method === "INVITE") {
        const offerSdp = await request.text();
        const isNew = !this.media;
        if (!this.media) {
          const rawReadFrameMs = this.env?.READ_FRAME_MS;
          const parsedReadFrameMs = rawReadFrameMs ? Number.parseInt(String(rawReadFrameMs), 10) : 0;
          const readFrameMs = Number.isInteger(parsedReadFrameMs) && parsedReadFrameMs > 0
            ? parsedReadFrameMs
            : undefined;
          this.media = await createMediaSession({
            codecs: ["pcmu", "pcma"],
            format: "pcm_s16le",
            sampleRate: 16000,
            ...(readFrameMs ? { readFrameMs } : {}),
            srtp: "optional",
          });

          this.media.addEventListener("dtmf", (ev) => {
            if (ev.digit === "#") {
              this.media?.clearOutput();
            }
          });
        }

        let answerSdp;
        try {
          answerSdp = await this.media.acceptOffer(offerSdp);
        } catch (err) {
          console.error("[MediaCall.sip] acceptOffer failed:", err, { offerSdp });
          if (isNew && this.media) {
            await this.media.close().catch(() => {});
            this.media = null;
          }
          return request.createResponse(488, "Not Acceptable Here");
        }

        if (isNew) {
          this.ctx.waitUntil(this.#echoLoop(this.media));
        }

        console.log("[MediaCall.sip] INVITE negotiated:", {
          localAddress: this.media.localAddress,
          remoteAddress: this.media.remoteAddress,
          codec: this.media.codec,
          readFrameMs: this.media.readFrameMs,
          srtpActive: this.media.srtpActive,
        });

        const contactHost = request.peer?.localAddress || "127.0.0.1:5060";
        return request.createResponse(200, "OK", {
          "Content-Type": "application/sdp",
          "Contact": `<sip:echo@${contactHost}>`,
          "Allow": ALLOW,
        }, answerSdp);
      }

      if (request.method === "ACK") {
        return;
      }

      if (request.method === "BYE" || request.method === "CANCEL") {
        if (this.media) {
          const stats = await this.media.getStats().catch(() => null);
          if (stats) {
            console.log("[MediaCall.sip] call ended stats:", stats);
          }
          await this.media.close().catch(() => {});
          this.media = null;
        }
        return request.createResponse(200, "OK");
      }

      return request.createResponse(405, "Method Not Allowed", {
        Allow: ALLOW,
      });
    } catch (err) {
      console.error("[MediaCall.sip] ERROR:", err);
      return request.createResponse(500, "Server Internal Error");
    }
  }

  async fetch() {
    if (!this.media) {
      return Response.json({ active: false });
    }
    return Response.json({
      active: true,
      localAddress: this.media.localAddress,
      remoteAddress: this.media.remoteAddress,
      stats: await this.media.getStats(),
    });
  }

  async #echoLoop(media) {
    const writer = media.writable.getWriter();
    try {
      for await (const frame of media.readable) {
        // `frame` is an ArrayBuffer of 16 kHz mono PCM (s16le)
        await writer.write(frame);
      }
    } catch {
      // Session closed on BYE/CANCEL or stream error
    } finally {
      try {
        writer.releaseLock();
      } catch {}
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
