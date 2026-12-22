// The Worker's sip() and scheduled() handlers. Only the Worker answers:
// transaction ids are local to the node that received the request, so a Durable
// Object never calls respond(). This module imports only core/, so that plain
// Node can test it.
import { callKey, MAX_KEY_BYTES, utf8Length } from "./core/callid.js";
import { aorOf, tagOf } from "./core/headers.js";

const METHODS = ["INVITE", "ACK", "CANCEL", "BYE", "INFO", "OPTIONS", "REGISTER"];
const ALLOW = METHODS.join(", ");

export function createRouter(configFn) {
  return async function router(request, env) {
    const { method, headers } = request;
    // For an answer from the Worker itself. The runtime sends what this handler
    // returns, and nothing answers an ACK.
    const answer = (status, reason, extra) =>
      method === "ACK" ? undefined : request.createResponse(status, reason, extra);

    // The caller chooses the Call-ID, and a long one would name an object that
    // has no ctx.id.name.
    const callId = headers.get("call-id");
    const toTag = tagOf(headers.get("to"));
    const key = callId && callKey(callId, toTag);
    if (!key || utf8Length(key) > MAX_KEY_BYTES) return answer(400, "Bad Request");

    // An object that is addressed once is kept for good, so whatever needs none
    // is answered here.
    if (!METHODS.includes(method)) return answer(405, "Method Not Allowed", { Allow: ALLOW });

    if (method === "REGISTER") {
      const { aor, status, reason } = aorOf(headers.get("to"), configFn(env));
      if (!aor) return answer(status, reason);
      return env.REGISTRAR.getByName(aor).sip(request);
    }
    if (!toTag && method !== "INVITE") {
      if (method === "OPTIONS") return answer(200, "OK", { Allow: ALLOW });
      // Only an INVITE starts a call. An ACK gets nothing.
      return answer(481, "Call/Transaction Does Not Exist");
    }

    const call = env.CALLS.getByName(key);
    const response = await call.sip(request);
    if (!response || method === "ACK") return;
    try {
      await request.respond(response);
    } catch (error) {
      // Rejects when the transaction is already final, such as after CANCEL.
      console.warn(`sip: respond failed: method=${method} call-id=${callId}: ${error.message}`);
      // The caller never got our 2xx to a new call, so take the call down.
      if (method === "INVITE" && !toTag && response.ok) await call.abandon();
    }
  };
}

/**
 * For a Cron Trigger: keeps each trunk's probes and registration running, so
 * that they start before the first call.
 */
export function createScheduled(configFn) {
  return async function scheduled(controller, env) {
    const names = (configFn(env).trunks ?? []).map((trunk) => trunk.name);
    const results = await Promise.allSettled(
      names.map(async (name) => env.TRUNKS.getByName(name).ensureStarted()),
    );
    const failed = names.filter((name, i) => results[i].status === "rejected");
    for (const { status, reason } of results) {
      if (status === "rejected") console.error(`sip: trunk start failed: ${reason?.message}`);
    }
    // A failed handler is run again.
    if (failed.length) throw new Error(`sip: could not start trunk ${failed.join(", ")}`);
  };
}
