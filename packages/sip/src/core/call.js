// The Call object's decisions, without celld:* so that plain Node can test them.
import { MAX_KEY_BYTES, utf8Length } from "./callid.js";
import { hostPort } from "./gateways.js";
import { aorFor, aorOf, parseNameAddr, parseUri, tagOf } from "./headers.js";
import { matchSource } from "./net.js";
import { classify } from "./outcome.js";

// RFC 3261 §25.1 `user`, without ":" so that it cannot carry a password.
const USER = /^(?:[A-Za-z0-9\-_.!~*'()&=+$,;?/]|%[0-9A-Fa-f]{2})+$/;
// What a trunk may be asked to dial: nothing that ends the user part of a URI.
// No "%": an escape could spell a number other than the one that the app checked.
const NUMBER = /^[A-Za-z0-9+*#._()-]{1,64}$/;

const response = (status, reason) => ({ status, reason });

export const NOT_FOUND = response(404, "Not Found");
export const UNAVAILABLE = response(480, "Temporarily Unavailable");
export const PENDING = response(491, "Request Pending");

/** The number of a CSeq value, or 0. */
export const cseqNumber = (cseq) => Number(/^\s*(\d+)/.exec(cseq ?? "")?.[1] ?? 0);

export const bLegCallId = (attempt, aCallId) => `b2b-${attempt}-${aCallId}`;

/** Text that cannot end the header it is put in. */
export const isHeaderSafe = (text) => !/[\x00-\x08\x0a-\x1f\x7f]/.test(text ?? "");

export const isUser = (user) => typeof user === "string" && USER.test(user);

const clean = (reason) => String(reason ?? "").replace(/[\x00-\x1f\x7f]/g, " ").trim();

/**
 * Why an initial INVITE cannot be taken as it is, or null. `header(name)` gives
 * one value and `headerValues(name)` all of them.
 */
export function inviteProblem({ header, headerValues, bodyLength }) {
  const values = [
    ...["call-id", "from", "to", "contact", "content-type"].map(header),
    ...headerValues("record-route"),
  ];
  // Without a From tag there is no dialog to send a request in.
  if (!header("from") || !header("to") || !values.every(isHeaderSafe) ||
    /\s/.test(header("call-id") ?? "") || !tagOf(header("from"))) {
    return response(400, "Bad Request");
  }
  if (maxForwards(header("max-forwards")) < 0) return response(483, "Too Many Hops");
  // Delayed offer is not supported.
  if (!bodyLength) return response(488, "Not Acceptable Here");
  return null;
}

/** The Max-Forwards of the request we send for one with this value; below 0 if none. */
export const maxForwards = (value) =>
  (/^\s*\d+\s*$/.test(value ?? "") ? Math.min(Number(value), 255) : 70) - 1;

/**
 * Whether the object can take an initial INVITE, given the call it holds: null,
 * or the response that refuses it.
 */
export function admitInvite(call, cseq) {
  if (!call) return null;
  if (call.state === "inviting" || call.state === "unacked") return PENDING;
  if (call.state === "ended" && cseq > call.cseq) return null;
  return response(482, "Loop Detected");
}

/**
 * Who an INVITE says it is from: `{ kind: "trunk", name }` by its source
 * address, `{ kind: "user", name, aor }` for a From in our domain, which the
 * Registrar must still authenticate, `{ kind: "anonymous", name: null }`, or
 * `{ status, reason }` to refuse it with.
 */
export function identifyCaller({ source, transport, from }, config) {
  const anyPort = transport === "tcp";
  const trunk = config.trunks?.find(({ sources }) => matchSource(source, sources, { anyPort }));
  if (trunk) return { kind: "trunk", name: trunk.name };
  const user = parseNameAddr(from)?.user;
  if (user) {
    // The same rules as for REGISTER decide which hosts are ours.
    const { aor, status, reason } = aorOf(from, config);
    if (aor) return { kind: "user", name: user, aor };
    if (status !== 403) return response(status, reason);
  }
  return { kind: "anonymous", name: null };
}

/**
 * The From URI of our B leg. Only an authenticated user is shown in our domain;
 * an anonymous caller keeps the foreign domain that it claimed.
 */
export function callerUri(caller, from, { domain, contactHost }) {
  const address = parseNameAddr(from);
  const user = isUser(address?.user) ? address.user : null;
  if (caller.kind === "user") return `sip:${caller.name}@${domain}`;
  if (caller.kind === "trunk") return `sip:${user ?? "anonymous"}@${contactHost}`;
  return user ? `sip:${user}@${address.host}` : "sip:anonymous@anonymous.invalid";
}

/** Whether a target list is closed to this caller: only known callers use trunks. */
export const trunkRefused = (caller, targets) =>
  caller.kind !== "user" && caller.kind !== "trunk" &&
  targets.some((target) => target?.trunk !== undefined);

/**
 * Check what onInvite returned. `media` lists the media modes of a forward that
 * are implemented. Returns `{ action: "forward", targets, media }`,
 * `{ action: "answer", media: "answer", options, onMedia }`, or
 * `{ status, reason }` to answer with, with `invalid` if the value is not an
 * action at all.
 */
export function planAction(action, caller, media = ["passthrough"]) {
  if (action?.action === "reject") {
    const { status, reason } = action;
    const valid = Number.isInteger(status) && status >= 300 && status <= 699;
    return response(valid ? status : 403, clean(reason) || (valid ? "Rejected" : "Forbidden"));
  }
  const invalid = { ...response(500, "Server Internal Error"), invalid: true };
  if (action?.action === "answer") {
    const { media: options = {}, onMedia } = action;
    if (typeof onMedia !== "function" || typeof options !== "object" || !options) return invalid;
    return { action: "answer", media: "answer", options, onMedia };
  }
  const targets = action?.action === "forward" ? [action.targets ?? []].flat() : [];
  if (!targets.length) return invalid;
  if (trunkRefused(caller, targets)) return response(403, "Forbidden");
  const mode = action.media ?? "passthrough";
  if (!media.includes(mode)) return response(501, "Not Implemented");
  return { action: "forward", targets, media: mode };
}

/** The URI user that a trunk target's `number` stands for, or null. */
export const numberUser = (number) =>
  typeof number === "string" && NUMBER.test(number) ? number.replaceAll("#", "%23") : null;

/** The Registrar key of a `{ user }` target, or null. */
export function userAor(user, domain) {
  if (!isUser(user)) return null;
  const aor = aorFor(user, domain);
  return utf8Length(aor) > MAX_KEY_BYTES ? null : aor;
}

/** Where to send a request for `uri`, as `{ uri, destination, transport }`, or null. */
export function uriCandidate(uri) {
  const parsed = typeof uri === "string" && isHeaderSafe(uri) ? parseUri(uri) : null;
  // celld has no TLS transport, so sips: cannot be honored.
  if (parsed?.scheme !== "sip") return null;
  return {
    uri,
    destination: hostPort({ host: parsed.host, port: parsed.port ?? 5060 }),
    transport: parsed.params.transport?.toLowerCase() === "tcp" ? "tcp" : "udp",
  };
}

/** What a failed attempt, or a relayed request, is answered with. */
export function failureResponse(status, reason) {
  // A challenge or a redirect from the other leg means nothing to this one.
  if (status === 401 || status === 407 || status < 400) return response(502, "Bad Gateway");
  return response(status, clean(reason));
}

/** The result of an attempt from a status, or from what send() threw. */
export function attemptFailure(result, reason) {
  const outcome = classify(result);
  if (typeof result === "number") return { outcome, ...failureResponse(result, reason) };
  return outcome === "timeout"
    ? { outcome, ...response(408, "Request Timeout") }
    : { outcome, ...response(503, "Service Unavailable") };
}

/**
 * What an attempt says about a trunk gateway: "ok", "fail", "suspect" or null.
 * A thrown error other than a timeout can be the caller's doing, so it says
 * nothing: otherwise one bad request could mark every gateway down.
 */
export function gatewayReport(result) {
  if (typeof result === "number") return result === 503 ? "fail" : "ok";
  return classify(result) === "timeout" ? "suspect" : null;
}

/** After a failed attempt: the next "candidate" of the target, the next "target", or "stop". */
export const nextStep = (outcome) =>
  outcome === "failover" ? "candidate" : outcome === "next-target" ? "target" : "stop";

export const otherSide = (side) => side === "a" ? "b" : "a";

/** The leg, "a", "b" or "c", whose dialog a request is in: Call-ID and both tags. */
export function matchLeg(call, { callId, from, to }) {
  return ["a", "b", "c"].find((side) => {
    const leg = call?.legs[side];
    return leg && leg.callId === callId && leg.remoteTag === tagOf(from) &&
      leg.localTag === tagOf(to);
  }) ?? null;
}

/** The record that onCallEnd gets. */
export function cdrOf(call) {
  const { answeredAt, endedAt } = call;
  return {
    callId: call.callId,
    from: call.from,
    uri: call.uri,
    number: call.number,
    target: call.legs.b
      ? { uri: call.legs.b.uri, ...(call.legs.b.trunk && { trunk: call.legs.b.trunk }) }
      : null,
    startedAt: call.startedAt,
    answeredAt,
    endedAt,
    duration: answeredAt ? Math.max(0, endedAt - answeredAt) / 1000 : 0,
    status: call.status,
    reason: call.reason,
  };
}
