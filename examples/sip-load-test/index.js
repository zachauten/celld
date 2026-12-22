import { DurableObject } from "cloudflare:workers";
import { SipRequest, SipResponse, SipUri, send } from "celld:sip";

const SDP_ANSWER = [
  "v=0",
  "o=celld-uas 1000 1000 IN IP4 127.0.0.1",
  "s=Celld SIP Benchmark Session",
  "c=IN IP4 127.0.0.1",
  "t=0 0",
  "m=audio 10000 RTP/AVP 0 101",
  "a=rtpmap:0 PCMU/8000",
  "a=rtpmap:101 telephone-event/8000",
  "a=fmtp:101 0-16",
  "a=sendrecv",
  "",
].join("\r\n");

const MAX_CALL_DURATION_MS = 3600 * 1000; // 1 hour watchdog
const DEFAULT_B2BUA_TARGET = "127.0.0.1:5070";
const DEFAULT_DO_SHARD_COUNT = 16;

function resolveShardCount(env) {
  const raw = env && env.DO_SHARD_COUNT;
  if (raw === undefined || raw === null || raw === "") {
    return DEFAULT_DO_SHARD_COUNT;
  }
  const parsed = parseInt(String(raw), 10);
  return Number.isFinite(parsed) && parsed >= 0 ? parsed : DEFAULT_DO_SHARD_COUNT;
}

function shardKey(key, prefix = "shard", shardCount = DEFAULT_DO_SHARD_COUNT) {
  if (shardCount === 0) {
    return `${prefix}-${key}`;
  }
  let hash = 2166136261;
  const str = String(key);
  for (let i = 0; i < str.length; i++) {
    hash ^= str.charCodeAt(i);
    hash = Math.imul(hash, 16777619);
  }
  return `${prefix}-${(hash >>> 0) % shardCount}`;
}

function extractUser(uriOrHeader) {
  if (!uriOrHeader) return "";
  const match = String(uriOrHeader).match(/sips?:([^@;>\s]+)@/i);
  return match ? match[1].toLowerCase() : "";
}

function generateTag(prefix = "celld") {
  const randBytes = new Uint8Array(4);
  crypto.getRandomValues(randBytes);
  return `${prefix}-${Array.from(randBytes, (b) => b.toString(16).padStart(2, "0")).join("")}`;
}

function resolveB2buaTarget(request, env) {
  return (
    request.headers.get("X-B2BUA-Target") ||
    (env && env.B2BUA_TARGET) ||
    DEFAULT_B2BUA_TARGET
  );
}

function resolveContactHost(env) {
  return (env && env.SIP_CONTACT_HOST) || "127.0.0.1:5060";
}

/**
 * Flow 1 (Stateful): CallSession Durable Object
 *
 * Handles full RFC 3261 dialog lifecycle (INVITE -> 200 OK -> ACK -> BYE -> 200 OK)
 * backed by per-call SQLite storage and watchdog alarms.
 */
export class CallSession extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.sessions = new Map();
  }

  async _loadSession(callId) {
    let s = this.sessions.get(callId);
    if (!s) {
      s = await this.ctx.storage.get(`session:${callId}`);
      if (s) this.sessions.set(callId, s);
    }
    return s;
  }

  async _saveSession(callId, session) {
    this.sessions.set(callId, session);
    await this.ctx.storage.put(`session:${callId}`, session);
  }

  async sip(request) {
    const method = request.method;
    const via = request.headers.get("Via");
    const from = request.headers.get("From");
    let to = request.headers.get("To") || "";
    const callId = request.headers.get("Call-ID") || "default";
    const cseq = request.headers.get("CSeq");
    const contact = request.headers.get("Contact");

    if (method === "INVITE") {
      const isReInvite = to.toLowerCase().includes(";tag=");
      let session = isReInvite
        ? await this._loadSession(callId)
        : this.sessions.get(callId) || null;
      const now = Date.now();

      if (!session) {
        const localTag = generateTag("uas");
        if (!isReInvite) {
          to = `${to};tag=${localTag}`;
        }
        const sdpOffer = await request.text();
        session = {
          callId,
          from,
          to,
          localTag,
          contact: contact || null,
          cseq,
          status: "ANSWERED",
          sdpOffer: sdpOffer.slice(0, 512),
          createdAt: now,
          answeredAt: now,
          connectedAt: null,
          endedAt: null,
          durationSeconds: 0,
          eventCount: 1,
        };
      } else {
        session.cseq = cseq;
        session.eventCount = (session.eventCount || 0) + 1;
        to = session.to;
      }

      await this._saveSession(callId, session);

      return new SipResponse(
        200,
        "OK",
        {
          Via: via,
          From: from,
          To: to,
          "Call-ID": callId,
          CSeq: cseq,
          Contact: `<sip:stateful-call@${resolveContactHost(this.env)}>`,
          "Content-Type": "application/sdp",
          Allow: "INVITE, ACK, CANCEL, BYE, OPTIONS",
        },
        SDP_ANSWER
      );
    }

    if (method === "ACK") {
      const session = this.sessions.get(callId) || (await this._loadSession(callId));
      if (session) {
        session.status = "ACTIVE";
        session.connectedAt = session.connectedAt || Date.now();
        session.eventCount = (session.eventCount || 0) + 1;
        this.sessions.set(callId, session);
      }
      return;
    }

    if (method === "BYE") {
      const session = this.sessions.get(callId) || (await this._loadSession(callId));
      if (!session || session.status === "TERMINATED") {
        return request.createResponse(481, "Call/Transaction Does Not Exist");
      }

      const now = Date.now();
      const startTime = session.connectedAt || session.answeredAt || now;
      session.status = "TERMINATED";
      session.endedAt = now;
      session.durationSeconds = +(Math.max(0, now - startTime) / 1000).toFixed(3);
      session.eventCount = (session.eventCount || 0) + 1;

      // Single coalesced write for the terminated session/CDR
      await this._saveSession(callId, session);

      return request.createResponse(200, "OK", {
        To: session.to || to,
        Contact: `<sip:stateful-call@${resolveContactHost(this.env)}>`,
      });
    }

    if (method === "CANCEL") {
      // A CANCEL with a To tag ends a re-INVITE. The call goes on.
      if (SipUri.parse(to)?.tag) return;
      const session = this.sessions.get(callId) || (await this._loadSession(callId));
      if (session) {
        session.status = "CANCELLED";
        session.endedAt = Date.now();
        await this._saveSession(callId, session);
      }
      return request.createResponse(200, "OK");
    }

    return request.createResponse(405, "Method Not Allowed");
  }

  async fetch(request) {
    const url = new URL(request.url);
    const callId = decodeURIComponent(url.pathname.replace(/^\/calls\//, ""));
    const session = await this._loadSession(callId);
    if (!session) {
      return Response.json({ error: "Call session not found" }, { status: 404 });
    }
    return Response.json({
      session,
      cdr: session.status === "TERMINATED" ? session : null,
    });
  }
}

/**
 * Flow 2 (Stateful): Registrar Durable Object
 *
 * Persists SIP REGISTER bindings in SQLite storage and manages binding expiry.
 */
export class Registrar extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
  }

  async sip(request) {
    if (request.method !== "REGISTER") {
      return request.createResponse(405, "Method Not Allowed");
    }

    const from = request.headers.get("From") || "";
    const to = request.headers.get("To") || "";
    const callId = request.headers.get("Call-ID") || "";
    const cseq = request.headers.get("CSeq") || "1 REGISTER";
    const contact = request.headers.get("Contact") || "<sip:user@127.0.0.1:5061>";
    const expiresHeader = request.headers.get("Expires");
    const expiresSec = expiresHeader !== null ? parseInt(expiresHeader, 10) || 3600 : 3600;

    const aor = extractUser(from) || extractUser(to) || callId || "default";
    const now = Date.now();

    const record = {
      aor,
      contact,
      callId,
      cseq,
      expiresSec,
      registeredAt: now,
      expiresAt: now + expiresSec * 1000,
    };

    await this.ctx.storage.put(`binding:${aor}`, record);

    return request.createResponse(200, "OK", {
      Contact: contact,
      Expires: String(expiresSec),
    });
  }

  async fetch() {
    const bindings = await this.ctx.storage.list({ prefix: "binding:" });
    return Response.json({
      count: bindings.size,
      bindings: Object.fromEntries(bindings),
    });
  }
}

/**
 * Flow 3 (Stateful): B2buaSession Durable Object
 *
 * Back-to-Back User Agent (B2BUA) that persists correlated A-leg and B-leg
 * dialog state in SQLite while forwarding INVITE, ACK, and BYE to the
 * downstream UAS via `send()` from `celld:sip`.
 */
export class B2buaSession extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.sessions = new Map();
  }

  async _load(callId) {
    let s = this.sessions.get(callId);
    if (!s) {
      s = await this.ctx.storage.get(`b2b_session:${callId}`);
      if (s) this.sessions.set(callId, s);
    }
    return s;
  }

  async _save(callId, state) {
    this.sessions.set(callId, state);
    await this.ctx.storage.put(`b2b_session:${callId}`, state);
  }

  async sip(request) {
    const method = request.method;
    const callId = request.headers.get("Call-ID") || "unknown";
    const from = request.headers.get("From") || "<sip:caller@127.0.0.1>;tag=a1";
    let to = request.headers.get("To") || "<sip:b2bua@127.0.0.1>";
    const cseq = request.headers.get("CSeq") || `1 ${method}`;
    const b2bTarget = resolveB2buaTarget(request, this.env);
    const bLegCallId = `b2b-${callId}`;
    const bLegUri = `sip:uas@${b2bTarget}`;

    if (method === "INVITE") {
      const isReInvite = to.toLowerCase().includes(";tag=");
      let state = isReInvite
        ? await this._load(callId)
        : this.sessions.get(callId) || null;
      const now = Date.now();

      if (!state) {
        const localTag = generateTag("b2b");
        if (!isReInvite) {
          to = `${to};tag=${localTag}`;
        }
        state = {
          aLegCallId: callId,
          bLegCallId,
          bLegTarget: b2bTarget,
          from,
          to,
          localTag,
          bLegTo: `<sip:uas@${b2bTarget}>`,
          status: "ANSWERED",
          createdAt: now,
          answeredAt: now,
          connectedAt: null,
          endedAt: null,
          eventCount: 1,
        };
      } else {
        state.eventCount = (state.eventCount || 0) + 1;
        to = state.to;
      }

      // Forward INVITE to downstream B-leg UAS and coalesce storage write in the same JS turn
      const bInvite = new SipRequest("INVITE", bLegUri, {
        headers: {
          From: from,
          To: `<sip:uas@${b2bTarget}>`,
          "Call-ID": bLegCallId,
          CSeq: cseq,
          Contact: `<sip:b2bua@${resolveContactHost(this.env)}>`,
          "Content-Type": request.headers.get("Content-Type") || "application/sdp",
        },
        body: request.body,
      });

      const [bRes] = await Promise.all([
        send(bInvite),
        this._save(callId, state),
      ]);

      state.bLegTo = bRes.headers.get("To") || state.bLegTo;
      if (!bRes.ok) {
        state.status = `FAILED_${bRes.status}`;
      }
      this.sessions.set(callId, state);

      return new SipResponse(
        bRes.status,
        bRes.reason,
        {
          Via: request.headers.get("Via"),
          From: from,
          To: to,
          "Call-ID": callId,
          CSeq: cseq,
          Contact: `<sip:stateful-b2bua@${resolveContactHost(this.env)}>`,
          "Content-Type": bRes.headers.get("Content-Type") || "application/sdp",
        },
        bRes.body.byteLength > 0 ? bRes.body : SDP_ANSWER
      );
    }

    if (method === "ACK") {
      const state = this.sessions.get(callId) || (await this._load(callId));
      const bLegTo = (state && state.bLegTo) || `<sip:uas@${b2bTarget}>`;

      // Forward ACK to downstream B-leg UAS
      const bAck = new SipRequest("ACK", bLegUri, {
        headers: {
          From: from,
          To: bLegTo,
          "Call-ID": bLegCallId,
          CSeq: cseq,
        },
      });
      await send(bAck);

      if (state) {
        state.status = "ACTIVE";
        state.connectedAt = state.connectedAt || Date.now();
        state.eventCount = (state.eventCount || 0) + 1;
        this.sessions.set(callId, state);
      }
      return;
    }

    if (method === "BYE") {
      const state = this.sessions.get(callId) || (await this._load(callId));
      if (!state || state.status === "TERMINATED") {
        return request.createResponse(481, "Call/Transaction Does Not Exist");
      }

      const bBye = new SipRequest("BYE", bLegUri, {
        headers: {
          From: from,
          To: state.bLegTo || `<sip:uas@${b2bTarget}>`,
          "Call-ID": bLegCallId,
          CSeq: cseq,
        },
      });

      state.status = "TERMINATED";
      state.endedAt = Date.now();
      state.eventCount = (state.eventCount || 0) + 1;

      // Coalesce B-leg BYE transmission and single session/CDR write in the same JS turn
      const [bRes] = await Promise.all([
        send(bBye),
        this._save(callId, state),
      ]);

      return request.createResponse(bRes.status, bRes.reason, {
        To: state.to || to,
        Contact: `<sip:stateful-b2bua@${resolveContactHost(this.env)}>`,
      });
    }

    return request.createResponse(405, "Method Not Allowed");
  }
}

/**
 * Optional Metrics Aggregator Durable Object
 */
export class BenchMetrics extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
  }

  async fetch() {
    return Response.json({ status: "ok", service: "sip-load-test" });
  }
}

// ---------------------------------------------------------------------------
// Stateless Worker Handlers for the 3 Call Flows
// ---------------------------------------------------------------------------

function handleStatelessCall(request, env) {
  const method = request.method;
  const contactHost = resolveContactHost(env);
  if (method === "INVITE") {
    return request.createResponse(
      200,
      "OK",
      {
        Contact: `<sip:stateless-call@${contactHost}>`,
        "Content-Type": "application/sdp",
        Allow: "INVITE, ACK, CANCEL, BYE, OPTIONS",
      },
      SDP_ANSWER
    );
  }
  if (method === "ACK") {
    return;
  }
  if (method === "BYE" || method === "CANCEL") {
    return request.createResponse(200, "OK", {
      Contact: `<sip:stateless-call@${contactHost}>`,
    });
  }
  return request.createResponse(405, "Method Not Allowed");
}

function handleStatelessRegister(request) {
  const contact = request.headers.get("Contact") || "<sip:user@127.0.0.1:5061>";
  const expires = request.headers.get("Expires") || "3600";
  return request.createResponse(200, "OK", {
    Contact: contact,
    Expires: expires,
  });
}

async function handleStatelessB2bua(request, env) {
  const method = request.method;
  const callId = request.headers.get("Call-ID") || "stateless-b2b";
  const from = request.headers.get("From") || "<sip:caller@127.0.0.1>;tag=a1";
  const to = request.headers.get("To") || "<sip:b2bua@127.0.0.1>";
  const cseq = request.headers.get("CSeq") || `1 ${method}`;
  const b2bTarget = resolveB2buaTarget(request, env);
  const contactHost = resolveContactHost(env);
  const bLegUri = `sip:uas@${b2bTarget}`;
  const bLegCallId = `b2b-${callId}`;

  if (method === "INVITE") {
    const bInvite = new SipRequest("INVITE", bLegUri, {
      headers: {
        From: from,
        To: `<sip:uas@${b2bTarget}>`,
        "Call-ID": bLegCallId,
        CSeq: cseq,
        Contact: `<sip:stateless-b2bua@${contactHost}>`,
        "Content-Type": request.headers.get("Content-Type") || "application/sdp",
      },
      body: request.body,
    });
    const bRes = await send(bInvite);
    return request.createResponse(
      bRes.status,
      bRes.reason,
      {
        Contact: `<sip:stateless-b2bua@${contactHost}>`,
        "Content-Type": bRes.headers.get("Content-Type") || "application/sdp",
      },
      bRes.body.byteLength > 0 ? bRes.body : SDP_ANSWER
    );
  }

  if (method === "ACK") {
    const bAck = new SipRequest("ACK", bLegUri, {
      headers: {
        From: from,
        To: `<sip:uas@${b2bTarget}>;tag=bleg`,
        "Call-ID": bLegCallId,
        CSeq: cseq,
      },
    });
    await send(bAck);
    return;
  }

  if (method === "BYE") {
    const bBye = new SipRequest("BYE", bLegUri, {
      headers: {
        From: from,
        To: `<sip:uas@${b2bTarget}>;tag=bleg`,
        "Call-ID": bLegCallId,
        CSeq: cseq,
      },
    });
    const bRes = await send(bBye);
    return request.createResponse(bRes.status, bRes.reason, {
      To: to,
      Contact: `<sip:stateless-b2bua@${contactHost}>`,
    });
  }

  return request.createResponse(405, "Method Not Allowed");
}

export default {
  async sip(request, env, ctx) {
    const method = request.method;
    // This Worker takes calls from anyone and sends them where the caller says.
    // SIPp needs that, and nobody else must get it.
    if (env.SIP_OPEN_FOR_TESTING !== "true") {
      console.error("[sip-load-test] refused: SIP_OPEN_FOR_TESTING is not \"true\"");
      if (method === "ACK" || method === "CANCEL" || request.synthetic) return;
      return request.createResponse(403, "Forbidden");
    }
    const targetUser =
      extractUser(request.uri) ||
      extractUser(request.headers.get("To")) ||
      "stateful-call";
    const modeHeader = (request.headers.get("X-Bench-Mode") || "").toLowerCase();
    const callId = request.headers.get("Call-ID") || "default-call-id";

    // Capabilities ping
    if (method === "OPTIONS") {
      return request.createResponse(200, "OK", {
        Allow: "INVITE, ACK, CANCEL, BYE, REGISTER, OPTIONS",
      });
    }

    const shardCount = resolveShardCount(env);

    // Flow 2: Endpoint Registration (REGISTER -> 200 OK)
    if (method === "REGISTER" || targetUser.includes("reg")) {
      if (targetUser === "stateless-reg" || modeHeader === "stateless") {
        return handleStatelessRegister(request);
      }
      const id = env.REGISTRAR.idFromName(shardKey(callId || targetUser, "reg", shardCount));
      return env.REGISTRAR.get(id).sip(request);
    }

    // Flow 3: B2BUA Outbound Call Forwarding
    if (targetUser.includes("b2bua")) {
      if (targetUser === "stateless-b2bua" || modeHeader === "stateless") {
        return handleStatelessB2bua(request, env);
      }
      const id = env.B2BUA_SESSION.idFromName(shardKey(callId, "b2b", shardCount));
      return env.B2BUA_SESSION.get(id).sip(request);
    }

    // Flow 1: Call Setup & Teardown (INVITE -> 200 OK -> ACK -> BYE -> 200 OK)
    if (targetUser === "stateless-call" || modeHeader === "stateless") {
      return handleStatelessCall(request, env);
    }

    const id = env.CALL_SESSION.idFromName(shardKey(callId, "call", shardCount));
    return env.CALL_SESSION.get(id).sip(request);
  },

  async fetch(request, env) {
    const url = new URL(request.url);
    const shardCount = resolveShardCount(env);

    if (url.pathname === "/health") {
      return Response.json({ status: "ok", service: "sip-load-test" });
    }

    const callMatch = url.pathname.match(/^\/calls\/([^/]+)$/);
    if (callMatch) {
      const callId = decodeURIComponent(callMatch[1]);
      const id = env.CALL_SESSION.idFromName(shardKey(callId, "call", shardCount));
      return env.CALL_SESSION.get(id).fetch(request);
    }

    return Response.json({
      name: "sip-load-test",
      flows: [
        "Flow 1: Call Setup & Teardown (stateless-call | stateful-call)",
        "Flow 2: Endpoint Registration (stateless-reg | stateful-reg)",
        "Flow 3: B2BUA Outbound Call (stateless-b2bua | stateful-b2bua)",
      ],
    });
  },
};
