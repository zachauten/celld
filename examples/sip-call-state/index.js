import { DurableObject } from "cloudflare:workers";
import { SipResponse } from "celld:sip";

const SDP_ANSWER = [
  "v=0",
  "o=celld-uas 1000 1000 IN IP4 127.0.0.1",
  "s=Celld Call Session",
  "c=IN IP4 127.0.0.1",
  "t=0 0",
  "m=audio 10000 RTP/AVP 0 101",
  "a=rtpmap:0 PCMU/8000",
  "a=rtpmap:101 telephone-event/8000",
  "a=fmtp:101 0-16",
  "a=sendrecv",
  "",
].join("\r\n");

// Maximum allowed call duration before the DO alarm automatically terminates it
const MAX_CALL_DURATION_MS = 3600 * 1000; // 1 hour

/**
 * CallSession Durable Object
 *
 * Each active SIP dialog is pinned to an independent Durable Object instance
 * identified by its unique Call-ID. This guarantees linear, transactional
 * state transitions without locking or inter-thread contention.
 */
export class CallSession extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.session = null;
  }

  async _loadSession() {
    if (!this.session) {
      this.session = await this.ctx.storage.get("session");
    }
    return this.session;
  }

  async _saveSession(session) {
    this.session = session;
    await this.ctx.storage.put("session", session);
  }

  // SIP Ingress Handler for this call dialog
  async sip(request) {
    try {
      const headers = request.headers;
      const rawList = headers?._headers || (Array.isArray(headers) ? headers : []);
      const getHeader = (name) => {
        if (!headers) return null;
        if (typeof headers.get === "function") return headers.get(name);
        const lower = name.toLowerCase();
        for (const [k, v] of rawList) {
          if (k.toLowerCase() === lower) return v;
        }
        return headers[name] || headers[lower] || null;
      };
      const method = request.method;
      const via = getHeader("Via");
      const from = getHeader("From");
      let to = getHeader("To") || "";
      const callId = getHeader("Call-ID");
      const cseq = getHeader("CSeq");
      const contact = getHeader("Contact");

      // 1. In-dialog or initial INVITE
      if (method === "INVITE") {
        let session = await this._loadSession();
        const now = Date.now();

        if (!session) {
          // Initial call setup: establish dialog tags and state
          const localTag = "celld-" + Math.random().toString(16).slice(2, 10);
          if (!to.includes(";tag=")) {
            to = `${to};tag=${localTag}`;
          }

          let sdpOffer = "";
          if (typeof request.text === "function") {
            sdpOffer = await request.text();
          } else if (request._bodyBytes) {
            sdpOffer = new TextDecoder().decode(request._bodyBytes);
          } else if (typeof request.body === "string") {
            sdpOffer = request.body;
          }

        session = {
          callId,
          from,
          to,
          localTag,
          contact: contact || null,
          cseq,
          status: "ANSWERED",
          sdpOffer: sdpOffer.slice(0, 1024), // truncate for storage efficiency
          sdpAnswer: SDP_ANSWER,
          createdAt: now,
          answeredAt: now,
          connectedAt: null,
          endedAt: null,
          durationSeconds: 0,
          terminationReason: null,
          eventCount: 1,
        };

        // Arm a watchdog alarm to clean up orphaned calls if the client dies
        await this.ctx.storage.setAlarm(now + MAX_CALL_DURATION_MS);
      } else {
        // re-INVITE (e.g. session refresh / codec update)
        session.cseq = cseq;
        session.eventCount = (session.eventCount || 0) + 1;
        to = session.to;
      }

      await this._saveSession(session);

      // Return 200 OK with SDP negotiation
      return new SipResponse(200, "OK", {
        "Via": via,
        "From": from,
        "To": to,
        "Call-ID": callId,
        "CSeq": cseq,
        "Contact": "<sip:uas@127.0.0.1:5060>",
        "Content-Type": "application/sdp",
        "Allow": "INVITE, ACK, CANCEL, BYE, OPTIONS, INFO",
      }, SDP_ANSWER);
    }

    // 2. ACK (Completes 3-way handshake)
    if (method === "ACK") {
      const session = await this._loadSession();
      if (session) {
        session.status = "ACTIVE";
        session.connectedAt = session.connectedAt || Date.now();
        session.eventCount = (session.eventCount || 0) + 1;
        await this._saveSession(session);
      }
      // In SIP (RFC 3261), 2xx ACK is an end-to-end confirmation with no response
      return;
    }

    // 3. BYE (Call termination)
    if (method === "BYE") {
      const session = await this._loadSession();
      if (!session || session.status === "TERMINATED") {
        return new SipResponse(481, "Call/Transaction Does Not Exist", {
          "Via": via,
          "From": from,
          "To": to,
          "Call-ID": callId,
          "CSeq": cseq,
        });
      }

      const now = Date.now();
      const startTime = session.connectedAt || session.answeredAt || now;
      const durationMs = Math.max(0, now - startTime);

      session.status = "TERMINATED";
      session.endedAt = now;
      session.durationSeconds = +(durationMs / 1000).toFixed(3);
      session.terminationReason = "Normal Clearing (BYE)";
      session.eventCount = (session.eventCount || 0) + 1;

      // Disarm watchdog alarm and write final Call Detail Record (CDR)
      await this.ctx.storage.deleteAlarm();
      await this._saveSession(session);
      await this.ctx.storage.put("cdr", session);

      return new SipResponse(200, "OK", {
        "Via": via,
        "From": from,
        "To": to,
        "Call-ID": callId,
        "CSeq": cseq,
        "Contact": "<sip:uas@127.0.0.1:5060>",
      });
    }

    // 4. CANCEL (Cancel early dialog before answer)
    if (method === "CANCEL") {
      const session = await this._loadSession();
      if (!session || session.status === "TERMINATED") {
        return new SipResponse(481, "Call/Transaction Does Not Exist");
      }

      session.status = "CANCELLED";
      session.endedAt = Date.now();
      session.terminationReason = "Caller Cancelled";
      await this.ctx.storage.deleteAlarm();
      await this._saveSession(session);

      return new SipResponse(200, "OK");
    }

    // 5. OPTIONS (Capabilities discovery / keep-alive)
    if (method === "OPTIONS") {
      return new SipResponse(200, "OK", {
        "Via": via,
        "From": from,
        "To": to,
        "Call-ID": callId,
        "CSeq": cseq,
        "Allow": "INVITE, ACK, CANCEL, BYE, OPTIONS, INFO",
      });
    }

    // 6. INFO (In-dialog signaling, e.g. DTMF)
    if (method === "INFO") {
      const session = await this._loadSession();
      if (!session || session.status !== "ACTIVE") {
        return new SipResponse(481, "Call/Transaction Does Not Exist");
      }
      session.eventCount = (session.eventCount || 0) + 1;
      await this._saveSession(session);
      return new SipResponse(200, "OK", {
        "Via": via,
        "From": from,
        "To": to,
        "Call-ID": callId,
        "CSeq": cseq,
      });
    }

    return new SipResponse(405, "Method Not Allowed");
    } catch (err) {
      console.error("[CallSession.sip] ERROR:", err);
      throw err;
    }
  }

  // Automatic watchdog timeout if no BYE was received within MAX_CALL_DURATION
  async alarm() {
    const session = await this._loadSession();
    if (session && session.status !== "TERMINATED") {
      session.status = "TERMINATED";
      session.endedAt = Date.now();
      session.terminationReason = "Watchdog Timeout";
      await this._saveSession(session);
      await this.ctx.storage.put("cdr", session);
    }
  }

  // HTTP inspection endpoint for this specific call session
  async fetch(request) {
    const session = await this._loadSession();
    if (!session) {
      return Response.json({ error: "Call session not found" }, { status: 404 });
    }
    return Response.json({
      session,
      cdr: (await this.ctx.storage.get("cdr")) || null,
    });
  }
}

/**
 * CallRegistry Durable Object
 *
 * Maintains fleet-wide aggregated metrics (total calls, completed, active,
 * average duration, recent calls) across all sessions.
 */
export class CallRegistry extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
  }

  async recordEvent(type, meta) {
    const stats = (await this.ctx.storage.get("stats")) || {
      totalCalls: 0,
      activeCalls: 0,
      completedCalls: 0,
      totalDurationSec: 0,
      recentCallIds: [],
    };

    if (type === "INVITE") {
      stats.totalCalls += 1;
      stats.activeCalls += 1;
      if (meta && meta.callId) {
        stats.recentCallIds = [meta.callId, ...(stats.recentCallIds || []).filter(id => id !== meta.callId)].slice(0, 10);
      }
    } else if (type === "BYE") {
      stats.activeCalls = Math.max(0, stats.activeCalls - 1);
      stats.completedCalls += 1;
      if (meta && meta.durationSeconds) {
        stats.totalDurationSec += meta.durationSeconds;
      }
    }

    await this.ctx.storage.put("stats", stats);
  }

  async fetch(request) {
    const stats = (await this.ctx.storage.get("stats")) || {
      totalCalls: 0,
      activeCalls: 0,
      completedCalls: 0,
      totalDurationSec: 0,
      recentCallIds: [],
    };

    const avgDuration = stats.completedCalls > 0
      ? +(stats.totalDurationSec / stats.completedCalls).toFixed(2)
      : 0;

    return Response.json({
      service: "sip-call-state-registry",
      metrics: {
        totalCalls: stats.totalCalls,
        activeCalls: stats.activeCalls,
        completedCalls: stats.completedCalls,
        averageDurationSeconds: avgDuration,
        recentCallIds: stats.recentCallIds || [],
      },
    });
  }
}

export default {
  // Inbound SIP requests on UDP & TCP port 5060
  async sip(request, env, ctx) {
    try {
      const callId = request.headers.get("Call-ID");

      // Server-level OPTIONS ping (no Call-ID)
      if (request.method === "OPTIONS" && !callId) {
        return new SipResponse(200, "OK", {
          Allow: "INVITE, ACK, CANCEL, BYE, OPTIONS, INFO",
        });
      }

      if (!callId) {
        return new SipResponse(400, "Bad Request", {}, "Missing Call-ID header\r\n");
      }

      // Asynchronously update global registry metrics without blocking SIP response
      if (env.CALL_REGISTRY) {
        const regId = env.CALL_REGISTRY.idFromName("global");
        const regStub = env.CALL_REGISTRY.get(regId);
        if (request.method === "INVITE") {
          ctx.waitUntil(regStub.recordEvent("INVITE", { callId }));
        } else if (request.method === "BYE") {
          ctx.waitUntil(regStub.recordEvent("BYE", { callId }));
        }
      }

      // Route request directly to the Durable Object cell keyed by Call-ID
      const id = env.CALL_SESSION.idFromName(callId);
      const stub = env.CALL_SESSION.get(id);
      const res = await stub.sip(request);
      if (!res) return;
      if (res instanceof SipResponse) return res;
      const headerList = res.headers?._headers || (Array.isArray(res.headers) ? res.headers : Object.entries(res.headers || {}));
      return new SipResponse(res.status, res.reason, headerList, res._bodyBytes || res.body);
    } catch (err) {
      console.error("[Worker.sip] ERROR:", err);
      throw err;
    }
  },

  // HTTP observability and CDR inspection
  async fetch(request, env, ctx) {
    const url = new URL(request.url);

    // GET /metrics -> Fleet-wide call metrics
    if (url.pathname === "/metrics") {
      const regId = env.CALL_REGISTRY.idFromName("global");
      const regStub = env.CALL_REGISTRY.get(regId);
      return regStub.fetch(request);
    }

    // GET /calls/:callId -> Call session state inspection
    const callMatch = url.pathname.match(/^\/calls\/([^/]+)$/);
    if (callMatch) {
      const callId = decodeURIComponent(callMatch[1]);
      const id = env.CALL_SESSION.idFromName(callId);
      const stub = env.CALL_SESSION.get(id);
      return stub.fetch(request);
    }

    return Response.json({
      name: "sip-call-state",
      description: "Stateful SIP server backed by Durable Objects",
      endpoints: {
        "SIP UDP/TCP": "0.0.0.0:5060",
        "GET /metrics": "Aggregate call metrics",
        "GET /calls/:callId": "Inspect stored state for a specific Call-ID",
      },
    });
  },
};
