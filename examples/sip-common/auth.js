// The front door of the SIP examples: who may call, what they may dial, and
// which requests belong to a call that was let in. It runs in the Worker, before
// any Durable Object: a new object leaves an ownership record in the bucket for
// good, so nobody may create one without logging in.
import { createDigestAuthenticator, SipUri } from "celld:sip";

/**
 * True when `SIP_OPEN_FOR_TESTING` is "true": anyone may call, and callers may
 * choose where a call is forwarded. For SIPp on a private address only.
 */
export function isOpenForTesting(env) {
  return env.SIP_OPEN_FOR_TESTING === "true";
}

/** What the login needs, from the variables. Throws when one is missing. */
function settings(env, options) {
  if (isOpenForTesting(env)) {
    return { secret: env.SIP_NONCE_SECRET || "open-for-testing", users: {} };
  }
  for (const name of ["SIP_NONCE_SECRET", "SIP_REALM", "SIP_USERS"]) {
    if (!env[name]) throw new Error(`${name} is not set`);
  }
  let users;
  try {
    users = JSON.parse(env.SIP_USERS);
  } catch {
    // The original message quotes the value, and this one goes to the log.
    throw new Error("SIP_USERS is not JSON");
  }
  const auth = createDigestAuthenticator({
    realm: env.SIP_REALM,
    secret: env.SIP_NONCE_SECRET,
    getHa1: ({ username, algorithm }) => account(users, username)?.ha1?.[algorithm],
    ...options,
  });
  return { secret: env.SIP_NONCE_SECRET, users, auth };
}

/** `Object.hasOwn`, because "constructor" is not an account. */
function account(users, name) {
  return Object.hasOwn(users, name) ? users[name] : undefined;
}

// ---------------------------------------------------------------------------
// Our tag in a call proves that the call was let in
// ---------------------------------------------------------------------------

async function sign(secret, callId, random) {
  const encode = (text) => new TextEncoder().encode(text);
  const algorithm = { name: "HMAC", hash: "SHA-256" };
  const key = await crypto.subtle.importKey("raw", encode(secret), algorithm, false, ["sign"]);
  const text = JSON.stringify(["sip-call-tag", callId, random]);
  const mac = new Uint8Array(await crypto.subtle.sign("HMAC", key, encode(text)));
  return [...mac.slice(0, 16)].map((b) => b.toString(16).padStart(2, "0")).join("");
}

/**
 * A tag for our side of the call with this Call-ID. Whoever sends it back was
 * let in with that Call-ID, and any node can check it. It does not name the
 * user, so another user who knows the Call-ID can get one too.
 */
export async function callTag(env, callId) {
  const random = crypto.randomUUID().slice(0, 8) + crypto.randomUUID().slice(0, 8);
  return random + await sign(settings(env).secret, callId, random);
}

async function isOurTag(secret, callId, tag) {
  if (!/^[0-9a-f]{48}$/.test(tag ?? "")) return false;
  const expected = tag.slice(0, 16) + await sign(secret, callId, tag.slice(0, 16));
  const bytes = (text) => new TextEncoder().encode(text);
  return crypto.subtle.timingSafeEqual(bytes(expected), bytes(tag));
}

// ---------------------------------------------------------------------------
// Dialling
// ---------------------------------------------------------------------------

/**
 * The dialled name or number: "+1 (555) 123-4567" is "+15551234567". Null when
 * there is none, or when it has characters that another system may read
 * differently. Forward this value, never the original one.
 */
export function dialled(request) {
  let user = SipUri.parse(request.uri)?.user ?? "";
  try {
    user = decodeURIComponent(user);
  } catch {
    return null;
  }
  if (/^\+?[\d ().-]+$/.test(user)) user = user.replace(/[ ().-]/g, "");
  return /^[\w.+*#~-]+$/.test(user) ? user : null;
}

/** Names such as "echo", and extensions of up to four digits. */
const INSIDE = /^([a-z_][\w.-]*|\d{1,4})$/i;

/**
 * With rules, only what they name: "echo" is one destination and "+1555*" all
 * that start with "+1555". Without rules, nothing outside.
 */
export function mayDial(rules, destination) {
  if (!destination) return false;
  if (!rules) return INSIDE.test(destination);
  return rules.some((rule) =>
    rule.endsWith("*") ? destination.startsWith(rule.slice(0, -1)) : destination === rule
  );
}

// ---------------------------------------------------------------------------
// Letting requests in
// ---------------------------------------------------------------------------

/**
 * Decide on one request. Either `{ ok: true, inCall: true }`, for a request in a
 * call that was let in, or `{ ok: true, username, rules }` for a login, or
 * `{ ok: false, response }`. There is no response to an ACK, a CANCEL or a
 * synthetic request.
 */
export async function admit(request, env, options) {
  const exempt = request.synthetic || ["ACK", "CANCEL"].includes(request.method);
  const refuse = (status, reason) => ({
    ok: false,
    response: exempt ? undefined : request.createResponse(status, reason),
  });
  let config;
  try {
    config = settings(env, options);
  } catch (error) {
    console.error(`[sip] refusing every call: ${error.message}`);
    return refuse(503);
  }

  if (await isOurTag(config.secret, request.callId, request.toTag)) {
    return { ok: true, inCall: true };
  }
  // The others need a call that was let in, and this is not one.
  if (exempt || SipUri.parse(request.headers.get("To"))?.tag) return refuse(481);
  if (isOpenForTesting(env)) return { ok: true, open: true, rules: ["*"] };

  const login = await config.auth.verify(request, { allowTrusted: true });
  if (!login.ok) return login;
  const rules = login.via === "trusted"
    ? (env.SIP_TRUNK_DIAL || "").split(",").map((rule) => rule.trim()).filter(Boolean)
    : account(config.users, login.username).dial;
  return { ok: true, username: login.username, rules };
}

/**
 * Give the call its tag, before anything is done for it. False when the caller
 * hung up in the meantime.
 *
 * A CANCEL cannot be challenged. It carries this tag once the runtime has seen
 * it in a response, and a 100 is one that the caller does not notice. If the
 * CANCEL came first, the runtime refuses the 100.
 */
export async function claimCall(request, env) {
  request.toTag = await callTag(env, request.callId);
  const To = `${request.headers.get("To")};tag=${request.toTag}`;
  try {
    await request.reply(100, "Trying", { To });
    return true;
  } catch {
    return false;
  }
}

/** Whether a REGISTER is for the address of whoever logged in. */
export function isOwnAddress(request, { username, open }) {
  const user = SipUri.parse(request.headers.get("To"))?.user;
  return Boolean(user) && (open || user === username);
}

/**
 * The whole front door of an example with one Durable Object per call:
 *
 *   const door = await admitCall(request, env, ALLOW);
 *   if (!door.ok) return door.response;
 *   return await env.CALLS.getByName(request.callId).sip(request);
 */
export async function admitCall(request, env, allow) {
  const answer = (status, reason, headers) => ({
    ok: false,
    response: request.createResponse(status, reason, headers),
  });
  if (request.method === "OPTIONS") return answer(200, "OK", { Allow: allow });
  if (!request.callId || !request.headers.has("To")) return answer(400, "Bad Request");

  const caller = await admit(request, env);
  if (!caller.ok || caller.inCall) return caller;

  if (request.method === "REGISTER") {
    // These examples call nobody back, so there is nothing to remember. It
    // satisfies phones that register before they call.
    if (!isOwnAddress(request, caller)) return answer(403, "Forbidden");
    return answer(200, "OK", {
      Contact: request.headers.get("Contact") ?? [],
      Expires: request.headers.get("Expires") || "3600",
    });
  }
  if (request.method !== "INVITE") return answer(405, "Method Not Allowed", { Allow: allow });
  if (!mayDial(caller.rules, dialled(request))) return answer(403, "Forbidden");
  return { ok: await claimCall(request, env) };
}
