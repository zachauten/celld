// The Worker under test for cases.ts. It has no logins: keep it on loopback.
//
// Each dialled user is one Durable Object, which the test places on a node with
// GET /<user>/where before it calls.
import { DurableObject } from "cloudflare:workers";
import { createMediaSession } from "celld:media";
import { send, SipDialog, SipRequest, SipUri } from "celld:sip";
import { contactFor } from "../../sip-common/contact.js";

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

export class Line extends DurableObject {
  async sip(request) {
    const user = SipUri.parse(request.uri).user;
    if (request.method === "REGISTER") {
      await this.ctx.storage.put("flow", request.flow);
      return request.createResponse(200, "OK", {
        Contact: request.headers.get("Contact"),
        Expires: "60",
      });
    }
    if (request.method === "CANCEL") {
      await this.ctx.storage.put("cancelled", request.headers.get("Reason") ?? "caller");
      return;
    }
    if (request.method !== "INVITE") return request.createResponse(200);
    if (user === "live") return await this.answerWithAudio(request);
    // The handler is over long before the answer.
    this.ctx.waitUntil(this.answerLater(request, user === "ringing" ? 3_000 : 200));
  }

  async answerLater(request, ringMs) {
    const Contact = contactFor(request, "line");
    await request.reply(180, "Ringing", { Contact });
    await sleep(ringMs);
    const answer = await request.reply(200, "OK", { Contact });
    await this.ctx.storage.put("dialog", SipDialog.fromServerTransaction(request, answer).toJSON());
  }

  async answerWithAudio(request) {
    const media = await createMediaSession({ codecs: ["pcmu"] });
    const body = await media.acceptOffer(await request.text(), {
      signalingAddress: request.peer.remoteAddress,
    });
    const answer = request.createResponse(200, "OK", {
      Contact: contactFor(request, "line"),
      "Content-Type": "application/sdp",
    }, body);
    const dialog = SipDialog.fromServerTransaction(request, answer);
    media.addEventListener("draining", () => {
      this.ctx.waitUntil(dialog.bye().then(() => media.close()));
    });
    // Events only come while this one is open.
    this.ctx.waitUntil(media.closed);
    return answer;
  }

  async fetch(request) {
    const { pathname, searchParams } = new URL(request.url);
    const [, user, action] = pathname.split("/");
    if (action === "cancelled") {
      return Response.json(await this.ctx.storage.get("cancelled") ?? null);
    }
    if (action === "hangup") {
      const dialog = SipDialog.fromJSON(await this.ctx.storage.get("dialog"));
      return Response.json((await dialog.bye()).status);
    }
    if (action !== "call") return Response.json("here");
    // Call the phone that registered as this user.
    const giveUpMs = Number(searchParams.get("giveUpMs") ?? 0);
    const invite = new SipRequest("INVITE", `sip:${user}@phone.invalid`, {
      headers: {
        From: "<sip:line@fleet.test>;tag=line",
        To: `<sip:${user}@fleet.test>`,
        "Call-ID": crypto.randomUUID(),
        CSeq: "1 INVITE",
        Contact: "<sip:line@fleet.test>",
      },
    });
    const seen = [];
    const options = { flow: await this.ctx.storage.get("flow") };
    try {
      const response = await send(invite, {
        ...options,
        signal: giveUpMs ? AbortSignal.timeout(giveUpMs) : undefined,
        onProvisional: ({ status }) => seen.push(status),
      });
      seen.push(response.status);
      if (response.ok) {
        const dialog = SipDialog.fromClientTransaction(invite, response, options);
        await dialog.ack();
        seen.push((await dialog.bye()).status);
      }
    } catch (error) {
      seen.push(typeof error.code === "string" ? error.code : error.name);
    }
    return Response.json(seen);
  }
}

export default {
  async sip(request, env) {
    return await env.LINES.getByName(SipUri.parse(request.uri).user).sip(request);
  },
  async fetch(request, env) {
    const [, user] = new URL(request.url).pathname.split("/");
    if (!user || user === "health") return Response.json({ service: "sip-fleet" });
    return await env.LINES.getByName(user).fetch(request);
  },
};
