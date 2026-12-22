import { DurableObject } from "cloudflare:workers";
import { createNonceCounter, send, SipRequest, SipUri } from "celld:sip";
import {
  admit,
  claimCall,
  dialled,
  isOwnAddress,
  mayDial,
} from "../sip-common/auth.js";
import { contactFor } from "../sip-common/contact.js";

const ALLOW = "INVITE, ACK, CANCEL, OPTIONS, BYE, REGISTER";
/**
 * Short, because the runtime keeps the way to a phone open only from the last
 * time that the phone registered with this node, and a restart forgets it.
 */
const MAX_EXPIRES_S = 120;
/** How long a phone may take to say that it is there. */
const PROBE_MS = 3_000;

const SDP = [
  "v=0",
  "o=celld 1 1 IN IP4 127.0.0.1",
  "s=Session",
  "c=IN IP4 127.0.0.1",
  "t=0 0",
  "m=audio 4000 RTP/AVP 0",
  "",
].join("\r\n");

/** Where each user can be reached. Only requests that logged in get here. */
export class Registrar extends DurableObject {
  nonces = createNonceCounter(this.ctx.storage);

  /** The replay check of the login: each nonce count is good once. */
  checkNonce(use) {
    return this.nonces.check(use);
  }

  async sip(request) {
    const user = SipUri.parse(request.headers.get("To")).user;
    const contact = request.headers.get("Contact");
    const asked = Number.parseInt(
      /;\s*expires\s*=\s*(\d+)/i.exec(contact ?? "")?.[1] ??
        request.headers.get("Expires") ?? MAX_EXPIRES_S,
      10,
    );
    const expires = Math.min(Number.isNaN(asked) ? MAX_EXPIRES_S : asked, MAX_EXPIRES_S);
    if (contact && expires === 0) {
      await this.ctx.storage.delete(`user:${user}`);
    } else if (contact) {
      await this.ctx.storage.put(`user:${user}`, {
        user,
        contact,
        // Also leads to a phone behind a NAT, or on a connection it opened.
        flow: request.flow,
        registeredAt: new Date().toISOString(),
        expiresAt: Date.now() + expires * 1000,
      });
    }
    // Without a Contact, it asks what is registered.
    const current = await this.find(user);
    return request.createResponse(200, "OK", {
      ...(current ? { Contact: granted(current) } : {}),
      Expires: String(expires),
    });
  }

  async find(user) {
    const found = await this.ctx.storage.get(`user:${user}`);
    return found?.expiresAt > Date.now() ? found : null;
  }

  // HTTP inspection endpoint
  async fetch() {
    const registrations = {};
    for (const [key, found] of await this.ctx.storage.list({ prefix: "user:" })) {
      // Whoever has the flow could ring the phone.
      const { flow, ...shown } = found;
      registrations[key] = shown;
    }
    return Response.json({ service: "sip-registrar", registrations });
  }
}

/**
 * The contact with the time that is left. Phones go by this parameter before the
 * Expires header, and many send one that asks for an hour.
 */
function granted({ contact, expiresAt }) {
  const end = contact.indexOf(">") + 1;
  const params = contact.slice(end).replace(/;\s*expires\s*=[^;]*/gi, "");
  const left = Math.max(1, Math.round((expiresAt - Date.now()) / 1000));
  return `${contact.slice(0, end)}${params};expires=${left}`;
}

/** Ask a registered phone whether it is there. Null when it does not answer. */
async function probe({ user, contact, flow }) {
  const uri = /<([^>]+)>/.exec(contact)?.[1] ?? `sip:${user}@invalid`;
  try {
    return await send(new SipRequest("OPTIONS", uri), {
      flow,
      signal: AbortSignal.timeout(PROBE_MS),
    });
  } catch (error) {
    // SIP_FLOW_CLOSED: its connection is gone. TimeoutError: no answer.
    console.log(`[sip] ${user} cannot be reached: ${error.code ?? error.name}`);
    return null;
  }
}

export default {
  // Entrypoint for inbound SIP traffic on UDP/TCP port 5060
  async sip(request, env) {
    if (request.method === "OPTIONS") {
      return request.createResponse(200, "OK", { Allow: ALLOW });
    }
    const registrar = env.REGISTRAR.getByName("global");
    const caller = await admit(request, env, {
      // Reached only after the password was right.
      replayStore: { check: (use) => registrar.checkNonce(use) },
    });
    if (!caller.ok) return caller.response;

    switch (request.method) {
      case "REGISTER":
        // A user who could register someone else's address would get their calls.
        return isOwnAddress(request, caller)
          ? await registrar.sip(request)
          : request.createResponse(403, "Forbidden");
      case "INVITE": {
        const callee = dialled(request);
        if (!caller.inCall && !mayDial(caller.rules, callee)) {
          return request.createResponse(403, "Forbidden");
        }
        const phone = await registrar.find(callee);
        if (!phone) return request.createResponse(404);
        // So that the BYE is known to belong to this call.
        if (!caller.inCall && !await claimCall(request, env)) return;
        if (!await probe(phone)) {
          return request.createResponse(480, "Temporarily Unavailable");
        }
        // This example answers for the phone. sip-call-forward connects two.
        return request.createResponse(200, "OK", {
          Contact: contactFor(request, callee),
          "Content-Type": "application/sdp",
        }, SDP);
      }
      case "ACK":
      case "CANCEL":
        return;
      case "BYE":
        return caller.inCall
          ? request.createResponse(200)
          : request.createResponse(481);
      default:
        return request.createResponse(405, "Method Not Allowed", { Allow: ALLOW });
    }
  },

  // Entrypoint for HTTP management / status inspection
  async fetch(request, env) {
    const url = new URL(request.url);

    if (url.pathname === "/send-options") {
      const user = url.searchParams.get("user");
      if (user) {
        const phone = await env.REGISTRAR.getByName("global").find(user);
        if (!phone) return Response.json({ error: "not registered" }, { status: 404 });
        const res = await probe(phone);
        return Response.json({ reachable: Boolean(res), status: res?.status });
      }
      const targetUri = url.searchParams.get("target") || "sip:127.0.0.1:5060";
      const res = await send(new SipRequest("OPTIONS", targetUri));
      return Response.json({ status: res.status, reason: res.reason });
    }

    return await env.REGISTRAR.getByName("global").fetch(request);
  },
};
