import { DurableObject } from "cloudflare:workers";
import { createMediaSession } from "celld:media";
import { SipDialog, SipUri } from "celld:sip";
import { admitCall } from "../sip-common/auth.js";
import { contactFor } from "../sip-common/contact.js";

const ALLOW = "INVITE, ACK, CANCEL, BYE, OPTIONS, REGISTER";

export class MediaCall extends DurableObject {
  media = null;
  dialog = null;

  async sip(request) {
    try {
      if (request.method === "INVITE") {
        const isNew = !this.media;
        const inCall = Boolean(SipUri.parse(request.headers.get("To"))?.tag);
        if (isNew === inCall) {
          return inCall
            ? request.createResponse(481)
            // Someone else's call with the same Call-ID, or the same one twice.
            : request.createResponse(482, "Loop Detected");
        }
        const offerSdp = await request.text();
        if (isNew) {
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
          // The node stops within seconds, so say goodbye while it still can.
          this.media.addEventListener("draining", () => {
            this.ctx.waitUntil(this.hangUp().catch((err) => {
              console.error("[MediaCall.sip] BYE failed:", err);
            }));
          });
        }

        let answerSdp;
        try {
          answerSdp = await this.media.acceptOffer(offerSdp, {
            // A caller behind a NAT sends audio from this IP, not the one in its SDP.
            signalingAddress: request.peer?.remoteAddress,
          });
        } catch (err) {
          console.error("[MediaCall.sip] acceptOffer failed:", err, { offerSdp });
          if (isNew && this.media) {
            await this.media.close().catch(() => {});
            this.media = null;
          }
          // A refused re-INVITE leaves the call and its audio as they were.
          return err.name === "UnsupportedMediaError"
            ? request.createResponse(488, "Not Acceptable Here")
            : request.createResponse(500, "Server Internal Error");
        }

        if (isNew) {
          this.ctx.waitUntil(this.media.readable.pipeTo(this.media.writable).catch(() => {}));
        }

        console.log("[MediaCall.sip] INVITE negotiated:", {
          localAddress: this.media.localAddress,
          remoteAddress: this.media.remoteAddress,
          codec: this.media.codec,
          readFrameMs: this.media.readFrameMs,
          srtpActive: this.media.srtpActive,
        });

        const answer = request.createResponse(200, "OK", {
          "Content-Type": "application/sdp",
          "Contact": contactFor(request, "echo"),
          "Allow": ALLOW,
        }, answerSdp);
        this.dialog ??= SipDialog.fromServerTransaction(request, answer);
        return answer;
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
          const stats = await this.media.getStats().catch(() => null);
          if (stats) {
            console.log("[MediaCall.sip] call ended stats:", stats);
          }
          await this.media.close().catch(() => {});
          this.media = null;
        }
        this.dialog = null;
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

  async hangUp() {
    const { dialog, media } = this;
    this.dialog = this.media = null;
    // A node that stops waits for open media sessions. So the phone hears of the
    // end first.
    try {
      await dialog?.bye();
    } finally {
      await media?.close();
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
}

export default {
  async sip(request, env) {
    const { callId } = request;
    console.log("[Worker.sip]", request.method, request.uri, {
      remote: request.peer?.remoteAddress,
      callId,
    });

    try {
      const door = await admitCall(request, env, ALLOW);
      if (!door.ok) return door.response;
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
