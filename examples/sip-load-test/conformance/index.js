// The Worker under test for ../conformance.ts. The called user picks the
// behaviour, and each call logs what it saw so the runner can check it over
// HTTP.
import { DurableObject } from "cloudflare:workers";
import { createMediaSession } from "celld:media";
import { send, SipDialog, SipRequest, SipUri } from "celld:sip";

const SDP = [
  "v=0",
  "o=celld 1 1 IN IP4 127.0.0.1",
  "s=-",
  "c=IN IP4 127.0.0.1",
  "t=0 0",
  "m=audio 10000 RTP/AVP 0",
  "a=rtpmap:0 PCMU/8000",
  "",
].join("\r\n");

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const contact = (request) => `<sip:conformance@${request.peer?.localAddress}>`;

export class ConformanceCall extends DurableObject {
  log = [];
  abort = new AbortController();
  dialog = null;
  outbound = null;
  media = null;

  async sip(request) {
    this.log.push({
      event: request.method,
      synthetic: request.synthetic === true,
      reason: request.headers.get("Reason"),
    });
    switch (request.method) {
      case "INVITE":
        return await this.invite(request);
      case "ACK":
        if (this.behaviour === "record-route") {
          this.ctx.waitUntil(this.dialog.bye());
        }
        return;
      case "CANCEL":
        this.abort.abort();
        return request.createResponse(200);
      case "BYE":
        if (this.outbound) await this.outbound.bye();
        await this.media?.close();
        this.media = null;
        return request.createResponse(200);
      default:
        return request.createResponse(405);
    }
  }

  async invite(request) {
    this.behaviour = SipUri.parse(request.uri)?.user;
    switch (this.behaviour) {
      case "answer":
      case "lost-ack":
      case "record-route":
        return this.answer(request);
      case "ring":
        await request.reply(180, "Ringing", { Contact: contact(request) });
        await sleep(Number(request.headers.get("X-Ring-Ms")));
        return this.answer(request);
      case "ring-until-cancel":
        await request.reply(180, "Ringing", { Contact: contact(request) });
        // Bounded, so a lost CANCEL does not hold up the node's shutdown.
        await Promise.race([
          sleep(10_000),
          new Promise((resolve) =>
            this.abort.signal.addEventListener("abort", resolve)
          ),
        ]);
        return request.createResponse(487);
      case "b2bua":
        return await this.bridge(request);
      case "media":
        return await this.answerWithMedia(request);
      default:
        return request.createResponse(404);
    }
  }

  answer(request) {
    const response = request.createResponse(200, "OK", {
      Contact: contact(request),
      "Content-Type": "application/sdp",
    }, SDP);
    this.dialog = SipDialog.fromServerTransaction(request, response);
    return response;
  }

  async bridge(request) {
    const target = request.headers.get("X-Target");
    const invite = new SipRequest("INVITE", `sip:callee@${target}`, {
      headers: {
        From: `<sip:b2bua@celld.invalid>;tag=${SipDialog.generateTag("b")}`,
        To: `<sip:callee@${target}>`,
        "Call-ID": `b-${request.callId}`,
        CSeq: "1 INVITE",
        Contact: contact(request),
        "Content-Type": "application/sdp",
      },
      body: request.body,
    });
    let result;
    try {
      result = await send(invite, {
        signal: this.abort.signal,
        onProvisional: (r) => {
          return request.reply(r.status, r.reason, {
            Contact: contact(request),
            "Content-Type": r.headers.get("Content-Type") ?? "text/plain",
          }, r.body);
        },
      });
    } catch (error) {
      this.log.push({ event: "send-error", name: error?.name });
      return request.createResponse(this.abort.signal.aborted ? 487 : 500);
    }
    this.log.push({ event: "send-result", status: result.status });
    if (!result.ok) return request.createResponse(result.status);
    this.outbound = SipDialog.fromClientTransaction(invite, result);
    await this.outbound.ack();
    return request.createResponse(200, "OK", {
      Contact: contact(request),
      "Content-Type": "application/sdp",
    }, result.body);
  }

  async answerWithMedia(request) {
    const isNew = !this.media;
    this.media ??= await createMediaSession({
      codecs: ["pcmu", "pcma"],
      format: "pcm_s16le",
      sampleRate: 8000,
      idleTimeoutMs: Number(request.headers.get("X-Idle-Ms")),
    });
    let sdp;
    try {
      sdp = await this.media.acceptOffer(await request.text(), {
        signalingAddress: request.peer?.remoteAddress,
      });
    } catch (error) {
      this.log.push({ event: "offer-error", name: error?.name });
      if (isNew) {
        await this.media.close();
        this.media = null;
      }
      return request.createResponse(
        error?.name === "UnsupportedMediaError" ? 488 : 500,
      );
    }
    if (isNew) {
      this.ctx.waitUntil(
        this.media.readable.pipeTo(this.media.writable).catch(() => {}),
      );
    }
    return request.createResponse(200, "OK", {
      Contact: contact(request),
      "Content-Type": "application/sdp",
    }, sdp);
  }

  async fetch() {
    return Response.json(this.log);
  }
}

export default {
  async sip(request, env) {
    return await env.CALLS.getByName(request.callId).sip(request);
  },

  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/log") {
      return await env.CALLS.getByName(url.searchParams.get("callId")).fetch(
        request,
      );
    }
    if (url.pathname === "/options") {
      const uri = url.searchParams.get("uri");
      try {
        const response = await send(
          new SipRequest("OPTIONS", uri, {
            headers: {
              From: "<sip:probe@celld.invalid>;tag=probe",
              To: `<${uri}>`,
              "Call-ID": crypto.randomUUID(),
              CSeq: "1 OPTIONS",
            },
          }),
        );
        return Response.json({ status: response.status });
      } catch (error) {
        return Response.json({ error: String(error) });
      }
    }
    return new Response("ok");
  },
};
