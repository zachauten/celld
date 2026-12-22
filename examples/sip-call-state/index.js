import { DurableObject } from "cloudflare:workers";
import { SipResponse, SipUri } from "celld:sip";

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
      const method = request.method;
      const via = request.headers.get("Via");
      const from = request.headers.get("From");
      let to = request.headers.get("To") || "";
      const callId = request.headers.get("Call-ID");
      const cseq = request.headers.get("CSeq");
      const contact = request.headers.get("Contact");

      // 1. In-dialog or initial INVITE
      if (method === "INVITE") {
        let session = await this._loadSession();
        const now = Date.now();

        if (!session) {
          // Initial call setup: establish dialog tags and state
          const randBytes = new Uint8Array(4);
          crypto.getRandomValues(randBytes);
          const localTag = "celld-" + Array.from(randBytes, (b) => b.toString(16).padStart(2, "0")).join("");
          if (!to.includes(";tag=")) {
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

          // Arm watchdog alarm and save session in the same JS turn
          if (this.env.CALL_REGISTRY) {
            const regId = this.env.CALL_REGISTRY.idFromName("global");
            const regStub = this.env.CALL_REGISTRY.get(regId);
            this.ctx.waitUntil(regStub.recordEvent("INVITE", { callId }));
          }
          await Promise.all([
            this._saveSession(session),
            this.ctx.storage.setAlarm(now + MAX_CALL_DURATION_MS),
          ]);
        } else {
          // re-INVITE (e.g. session refresh / codec update)
          session.cseq = cseq;
          session.eventCount = (session.eventCount || 0) + 1;
          to = session.to;
          await this._saveSession(session);
        }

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
          this.session = session;
        }
        // In SIP (RFC 3261), 2xx ACK is an end-to-end confirmation with no response
        return;
      }

      // 3. BYE (Call termination)
      if (method === "BYE") {
        const session = await this._loadSession();
        if (!session || session.status === "TERMINATED") {
          return request.createResponse(481, "Call/Transaction Does Not Exist");
        }

        const now = Date.now();
        const startTime = session.connectedAt || session.answeredAt || now;
        const durationMs = Math.max(0, now - startTime);

        session.status = "TERMINATED";
        session.endedAt = now;
        session.durationSeconds = +(durationMs / 1000).toFixed(3);
        session.terminationReason = "Normal Clearing (BYE)";
        session.eventCount = (session.eventCount || 0) + 1;

        // Coalesce session/CDR write and watchdog alarm deletion in the same JS turn
        await Promise.all([
          this._saveSession(session),
          this.ctx.storage.deleteAlarm(),
        ]);

        if (this.env.CALL_REGISTRY) {
          const regId = this.env.CALL_REGISTRY.idFromName("global");
          const regStub = this.env.CALL_REGISTRY.get(regId);
          this.ctx.waitUntil(
            regStub.recordEvent("BYE", {
              callId,
              durationSeconds: session.durationSeconds,
            }),
          );
        }

        return request.createResponse(200, "OK", {
          "To": session.to || to,
          "Contact": "<sip:uas@127.0.0.1:5060>",
        });
      }

      // 4. CANCEL (Cancel early dialog before answer)
      if (method === "CANCEL") {
        const session = await this._loadSession();
        if (!session || session.status === "TERMINATED") {
          return request.createResponse(481, "Call/Transaction Does Not Exist");
        }
        // A CANCEL with a To tag ends a re-INVITE. The call goes on.
        if (SipUri.parse(request.headers.get("To"))?.tag) return;

        session.status = "CANCELLED";
        session.endedAt = Date.now();
        session.terminationReason = "Caller Cancelled";
        await Promise.all([
          this._saveSession(session),
          this.ctx.storage.deleteAlarm(),
        ]);

        if (this.env.CALL_REGISTRY) {
          const regId = this.env.CALL_REGISTRY.idFromName("global");
          const regStub = this.env.CALL_REGISTRY.get(regId);
          this.ctx.waitUntil(
            regStub.recordEvent("BYE", {
              callId,
              durationSeconds: 0,
            }),
          );
        }

        return request.createResponse(200, "OK");
      }

      // 5. OPTIONS (Capabilities discovery / keep-alive)
      if (method === "OPTIONS") {
        return request.createResponse(200, "OK", {
          "Allow": "INVITE, ACK, CANCEL, BYE, OPTIONS, INFO",
        });
      }

      // 6. INFO (In-dialog signaling, e.g. DTMF)
      if (method === "INFO") {
        const session = await this._loadSession();
        if (!session || session.status !== "ACTIVE") {
          return request.createResponse(481, "Call/Transaction Does Not Exist");
        }
        session.eventCount = (session.eventCount || 0) + 1;
        await this._saveSession(session);
        return request.createResponse(200, "OK");
      }

      return request.createResponse(405, "Method Not Allowed");
    } catch (err) {
      console.error("[CallSession.sip] ERROR:", err);
      throw err;
    }
  }

  // Automatic watchdog timeout if no BYE was received within MAX_CALL_DURATION
  async alarm() {
    const session = await this._loadSession();
    if (session && session.status !== "TERMINATED" && session.status !== "CANCELLED") {
      const now = Date.now();
      const startTime = session.connectedAt || session.answeredAt || now;
      const durationMs = Math.max(0, now - startTime);
      session.status = "TERMINATED";
      session.endedAt = now;
      session.durationSeconds = +(durationMs / 1000).toFixed(3);
      session.terminationReason = "Watchdog Timeout";
      await this._saveSession(session);

      if (this.env.CALL_REGISTRY) {
        const regId = this.env.CALL_REGISTRY.idFromName("global");
        const regStub = this.env.CALL_REGISTRY.get(regId);
        await regStub.recordEvent("BYE", {
          callId: session.callId,
          durationSeconds: session.durationSeconds,
        });
      }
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
      cdr: session.status === "TERMINATED" ? session : null,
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
        return request.createResponse(200, "OK", {
          Allow: "INVITE, ACK, CANCEL, BYE, OPTIONS, INFO",
        });
      }

      if (!callId) {
        return request.createResponse(400, "Bad Request", {}, "Missing Call-ID header\r\n");
      }

      // Route request directly to the Durable Object cell keyed by Call-ID
      const id = env.CALL_SESSION.idFromName(callId);
      const stub = env.CALL_SESSION.get(id);
      return await stub.sip(request);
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
