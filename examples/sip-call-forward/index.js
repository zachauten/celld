import { DurableObject } from "cloudflare:workers";
import { send, SipDialog, SipRequest, SipUri } from "celld:sip";
import {
  admitCall,
  callTag,
  dialled,
  isOpenForTesting,
} from "../sip-common/auth.js";
import { contact, contactFor } from "../sip-common/contact.js";

const MAX_CALL_DURATION_MS = 3600 * 1000; // 1 hour watchdog
const MAX_CALL_LOG_ENTRIES = 50;
const ALLOW = "INVITE, ACK, CANCEL, BYE, OPTIONS, INFO, REGISTER";

/** Leg B's Call-ID is leg A's with this prefix, so both reach the same object. */
const B_PREFIX = "b2b-";

function contactHost(request, env) {
  return env.SIP_CONTACT_HOST || request.peer?.localAddress || "127.0.0.1:5062";
}

/** Where to send the call, or null when the configured target is not valid. */
function resolveForwardTarget(request, env) {
  // A caller who can choose the server can use us to reach any.
  const chosen = isOpenForTesting(env) &&
    request.headers.get("X-Forward-Target");
  const raw = String(chosen || env.FORWARD_TARGET || "127.0.0.1:5060").trim();
  const target = SipUri.parse(/^sips?:|</i.test(raw) ? raw : `sip:${raw}`);
  if (!target) return null;
  // Without a user of its own, the target gets the number the caller dialled, in
  // the form that was checked against what the caller may dial.
  const user = dialled(request)?.replaceAll("#", "%23");
  const uri = target.user || !user
    ? target.uri
    : `${target.scheme}:${user}@${target.hostPort}`;
  return { uri, destination: target.hostPort };
}

/**
 * The status to pass on. When the other side refuses our credentials, the caller
 * must not think that we refused its own.
 */
function relayed({ status, reason }) {
  return status === 401 || status === 407 ? [502, "Bad Gateway"] : [status, reason];
}

/** Headers that describe a relayed body. */
function bodyHeaders(message) {
  if (message.body.byteLength === 0) return {};
  return {
    "Content-Type": message.headers.get("Content-Type") || "application/sdp",
  };
}

/**
 * One forwarded call: leg A (caller to celld) and leg B (celld to the target).
 *
 * `call.status` goes RINGING, ANSWERED (the target picked up), ACTIVE (the
 * caller confirmed), and then ENDED, CANCELLED or FAILED_<status>.
 */
export class CallForwarder extends DurableObject {
  call = null;
  /** The SipDialog of each leg, once answered. */
  dialogs = {};
  /** What cancels the INVITE that each leg is waiting on. */
  pending = {};
  /** The leg whose INVITE got an answer that it has not confirmed yet. */
  unconfirmed = null;

  async load() {
    if (this.call) return;
    const saved = await this.ctx.storage.get("call");
    // Another event may have loaded or replaced the call in the meantime.
    if (!saved || this.call) return;
    const { dialogs, ...call } = saved;
    this.call = call;
    for (const [leg, dialog] of Object.entries(dialogs)) {
      this.dialogs[leg] = SipDialog.fromJSON(dialog);
    }
  }

  async save() {
    const dialogs = {};
    for (const [leg, dialog] of Object.entries(this.dialogs)) {
      dialogs[leg] = dialog.toJSON();
    }
    await this.ctx.storage.put("call", { ...this.call, dialogs });
  }

  isLive() {
    return this.call?.status === "ANSWERED" || this.call?.status === "ACTIVE";
  }

  auth() {
    const { FORWARD_USER: username, FORWARD_PASSWORD: password } = this.env;
    return username && password ? { username, password } : undefined;
  }

  record() {
    this.ctx.waitUntil(
      this.env.CALL_LOG.getByName("global").record({ ...this.call }),
    );
  }

  async sip(request) {
    const from = request.callId.startsWith(B_PREFIX) ? "b" : "a";
    const inDialog = Boolean(SipUri.parse(request.headers.get("To"))?.tag);
    if (request.method === "INVITE") {
      if (this.pending[from]) {
        return inDialog
          ? request.createResponse(491, "Request Pending")
          // The same call again, over another path through the network.
          : request.createResponse(482, "Loop Detected");
      }
      // Before the first await, so that a CANCEL always finds it.
      const abort = this.pending[from] = new AbortController();
      try {
        await this.load();
        if (inDialog) return await this.relay(request, from, abort.signal);
        if (from === "a" && !this.isLive()) {
          return await this.forward(request, abort.signal);
        }
        return request.createResponse(482, "Loop Detected");
      } finally {
        this.pending[from] = null;
      }
    }
    await this.load();

    switch (request.method) {
      case "INFO":
        return await this.relay(request, from);
      case "ACK":
        return await this.acknowledge(request, from);
      case "CANCEL":
        this.pending[from]?.abort();
        // The other side may have answered just before the caller gave up.
        if (this.unconfirmed === from) {
          // A CANCEL with a To tag ends a re-INVITE, not the call. The other
          // side still expects its ACK.
          if (inDialog) await this.confirm(from);
          else await this.end("CANCELLED", "Caller Cancelled", ["b"]);
        }
        return;
      case "BYE": {
        if (!this.isLive()) return request.createResponse(481);
        // The runtime reports a caller that never confirmed the answer as a
        // synthetic BYE. That leg is already down.
        const who = from === "a" ? "Caller" : "Remote";
        const reason = request.synthetic
          ? request.headers.get("Reason")
          : `${who} Hangup (BYE)`;
        await this.end("ENDED", reason, [from === "a" ? "b" : "a"]);
        return request.createResponse(200);
      }
      default:
        return request.createResponse(405, "Method Not Allowed", {
          Allow: ALLOW,
        });
    }
  }

  /** Call the target, and pass its ringing and its answer to the caller. */
  async forward(request, signal) {
    const target = resolveForwardTarget(request, this.env);
    if (!target) return request.createResponse(500, "Bad Forward Target");
    const host = contactHost(request, this.env);
    const contacts = {
      a: contactFor(request, "b2bua", host),
      b: contact("b2bua", host, this.env.FORWARD_TRANSPORT || undefined),
    };
    const from = SipUri.parse(request.headers.get("From"));
    const user = this.env.FORWARD_USER || from?.user || "caller";
    const callId = `${B_PREFIX}${request.callId}`;
    // The front door knows the target's requests by this tag.
    const tag = await callTag(this.env, callId);

    this.dialogs = {};
    this.call = {
      callId: request.callId,
      from: request.headers.get("From"),
      targetUri: target.uri,
      contacts,
      status: "RINGING",
      createdAt: Date.now(),
      answeredAt: null,
      connectedAt: null,
      endedAt: null,
      durationSeconds: 0,
      terminationReason: null,
    };

    const invite = new SipRequest("INVITE", target.uri, {
      headers: {
        From: `<sip:${user}@${new SipUri(`sip:${host}`).host}>;tag=${tag}`,
        To: `<${target.uri}>`,
        "Call-ID": callId,
        CSeq: "1 INVITE",
        "Max-Forwards": "70",
        Contact: contacts.b,
        "User-Agent": "celld-sip-call-forward/1.0",
        ...bodyHeaders(request),
      },
      body: request.body,
    });
    const options = {
      destination: target.destination,
      transport: this.env.FORWARD_TRANSPORT || undefined,
    };

    let answer;
    try {
      answer = await send(invite, {
        ...options,
        auth: this.auth(),
        signal,
        // 180 Ringing, or 183 with the SDP for the target's own ringback tone.
        onProvisional: (r) =>
          request.reply(r.status, r.reason, {
            Contact: contacts.a,
            ...bodyHeaders(r),
          }, r.body),
      });
    } catch (error) {
      if (signal.aborted) {
        await this.end("CANCELLED", "Caller Cancelled");
        // The runtime has already sent the caller its 487.
        return;
      }
      const [status, reason] = error?.name === "TimeoutError"
        ? [504, "Server Time-out"]
        : [502, "Bad Gateway"];
      await this.end(`FAILED_${status}`, String(error?.message ?? error));
      return request.createResponse(status, reason);
    }
    if (!answer.ok) {
      const { status, reason } = answer;
      await this.end(`FAILED_${status}`, `Downstream ${status} ${reason}`);
      return request.createResponse(...relayed(answer));
    }

    const response = request.createResponse(answer.status, answer.reason, {
      Contact: contacts.a,
      Allow: ALLOW,
      ...bodyHeaders(answer),
    }, answer.body);
    this.dialogs = {
      a: SipDialog.fromServerTransaction(request, response),
      b: SipDialog.fromClientTransaction(invite, answer, options),
    };
    this.unconfirmed = "a";
    this.call.status = "ANSWERED";
    this.call.answeredAt = Date.now();
    await Promise.all([
      this.save(),
      this.ctx.storage.setAlarm(Date.now() + MAX_CALL_DURATION_MS),
    ]);
    this.record();
    return response;
  }

  /** Pass a request within the call to the other leg, and its answer back. */
  async relay(request, from, signal) {
    if (!this.isLive()) return request.createResponse(481);
    // It overtook the ACK for the last answer. The sender tries again shortly.
    if (request.method === "INVITE" && this.unconfirmed) {
      return request.createResponse(491, "Request Pending");
    }
    const to = from === "a" ? "b" : "a";
    const { contacts } = this.call;
    let answer;
    try {
      answer = await this.dialogs[to].send(request.method, {
        headers: { Contact: contacts[to], ...bodyHeaders(request) },
        body: request.body,
      }, { auth: from === "a" ? this.auth() : undefined, signal });
      if (request.method === "INVITE" && answer.ok) this.unconfirmed = from;
    } catch (error) {
      if (signal?.aborted) return;
      return request.createResponse(
        error?.name === "TimeoutError" ? 504 : 502,
        String(error?.message ?? error),
      );
    } finally {
      // The dialog's CSeq moved on, whatever the outcome.
      await this.save();
    }
    return request.createResponse(...relayed(answer), {
      Contact: contacts[from],
      ...bodyHeaders(answer),
    }, answer.body);
  }

  /** Confirm an answer. The ACK carries the SDP when the INVITE had none. */
  async acknowledge(request, from) {
    if (!this.isLive()) return;
    await this.confirm(from, {
      headers: bodyHeaders(request),
      body: request.body,
    });
    // The call may have ended while the ACK was on its way.
    if (this.call.status !== "ANSWERED") return;
    this.call.status = "ACTIVE";
    this.call.connectedAt = Date.now();
    await this.save();
    this.record();
  }

  async confirm(from, init) {
    this.unconfirmed = null;
    await this.dialogs[from === "a" ? "b" : "a"].ack(init);
  }

  /** Close the call and hang up the given legs. */
  async end(status, reason, hangUp = []) {
    const { call, dialogs } = this;
    // The leg that answered an INVITE and still expects its ACK. A cell that
    // was evicted in between knows it only from the status.
    const unconfirmed = this.unconfirmed ??
      (call.status === "ANSWERED" ? "a" : null);
    this.unconfirmed = null;
    const start = call.connectedAt ?? call.answeredAt;
    call.status = status;
    call.terminationReason = reason;
    call.endedAt = Date.now();
    call.durationSeconds = start ? (call.endedAt - start) / 1000 : 0;
    // In the background, so a silent peer does not hold up the one hanging up.
    for (const leg of hangUp) {
      this.ctx.waitUntil(
        (async () => {
          if (unconfirmed && leg !== unconfirmed) await dialogs[leg].ack();
          const auth = leg === "b" ? this.auth() : undefined;
          await dialogs[leg].bye({}, { auth });
        })().catch((error) => {
          console.warn(`[sip-call-forward] BYE to leg ${leg} failed: ${error}`);
        }),
      );
    }
    await Promise.all([this.save(), this.ctx.storage.deleteAlarm()]);
    this.record();
  }

  async alarm() {
    await this.load();
    if (this.isLive()) await this.end("ENDED", "Watchdog Timeout", ["a", "b"]);
  }

  async fetch() {
    await this.load();
    if (!this.call) {
      return Response.json({ error: "Call not found" }, { status: 404 });
    }
    return Response.json({ call: this.call, dialogs: this.dialogs });
  }
}

/**
 * CallLog Durable Object
 *
 * Stores the most recent 50 forwarded calls for HTTP inspection via GET /calls.
 */
export class CallLog extends DurableObject {
  async record(summary) {
    const calls = (await this.ctx.storage.get("calls")) || [];
    const others = calls.filter((c) => c.callId !== summary.callId);
    await this.ctx.storage.put(
      "calls",
      [summary, ...others].slice(0, MAX_CALL_LOG_ENTRIES),
    );
  }

  async fetch() {
    const calls = (await this.ctx.storage.get("calls")) || [];
    return Response.json({
      service: "sip-call-forward",
      count: calls.length,
      calls,
    });
  }
}

export default {
  async sip(request, env) {
    const { callId } = request;
    console.log(
      `[sip-call-forward] ${request.method} ${request.uri} call-id=${
        callId || "-"
      } from=${request.remoteAddress}`,
    );

    const door = await admitCall(request, env, ALLOW);
    if (!door.ok) return door.response;

    const name = callId.startsWith(B_PREFIX)
      ? callId.slice(B_PREFIX.length)
      : callId;
    return await env.CALL_FORWARDER.getByName(name).sip(request);
  },

  async fetch(request, env) {
    const url = new URL(request.url);

    if (url.pathname === "/calls") {
      return await env.CALL_LOG.getByName("global").fetch(request);
    }

    const callMatch = url.pathname.match(/^\/calls\/([^/]+)$/);
    if (callMatch) {
      const name = decodeURIComponent(callMatch[1]);
      return await env.CALL_FORWARDER.getByName(name).fetch(request);
    }

    return Response.json({
      name: "sip-call-forward",
      description:
        "Stateful SIP B2BUA call forwarder backed by Durable Objects",
      config: {
        forwardTarget: env.FORWARD_TARGET || "127.0.0.1:5060",
        forwardTransport: env.FORWARD_TRANSPORT || "auto",
        authConfigured: Boolean(env.FORWARD_USER && env.FORWARD_PASSWORD),
      },
      endpoints: {
        "GET /": "Service status and forwarding configuration",
        "GET /calls": "Recent forwarded calls",
        "GET /calls/:callId": "One call, with the dialog of each leg",
      },
    });
  },
};
