// The server side of SIP digest authentication: MD5 with qop=auth. The hash
// functions are parameters, because plain Node's WebCrypto has no MD5.
import { parseAddress } from "./net.js";

/** How long a nonce is good for. */
export const NONCE_LIFETIME_MS = 5 * 60_000;

// After this many failed passwords in this time, for one user from one source,
// more are refused without being checked.
const MAX_FAILURES = 10;
const FAILURE_WINDOW_MS = 60_000;

/** Compare two strings in a time that depends only on their lengths. */
function constantTimeEqual(a, b) {
  let different = a.length ^ b.length;
  for (let i = 0; i < a.length; i++) different |= a.charCodeAt(i) ^ b.charCodeAt(i);
  return different === 0;
}

/**
 * The parameters of one `Digest` credentials value, with lowercase names, or
 * null for another scheme or a value that cannot be read in full.
 */
export function parseCredentials(value) {
  const scheme = /^\s*Digest\s+/i.exec(value ?? "");
  if (!scheme) return null;
  // The bare value is not empty, or the spaces around it could be split between
  // the two \s* in every way, which takes quadratic time.
  const pair = /\s*([A-Za-z0-9_-]+)\s*=\s*(?:"((?:[^"\\]|\\.)*)"|([^,\s"]+))\s*(?:,|$)/y;
  pair.lastIndex = scheme[0].length;
  const params = new Map();
  while (pair.lastIndex < value.length) {
    const match = pair.exec(value);
    if (!match) return null;
    const name = match[1].toLowerCase();
    if (params.has(name)) return null;
    params.set(name, match[2]?.replace(/\\(.)/g, "$1") ?? match[3]);
  }
  return Object.fromEntries(params);
}

const forbidden = () => ({ ok: false, status: 403, reason: "Forbidden" });
const badRequest = () => ({ ok: false, status: 400, reason: "Bad Request" });

/**
 * An authenticator holds what must outlive one request: the highest nc of each
 * nonce it has accepted, and the recent failures. A nonce is good only at the
 * authenticator that made it, so a new one, such as after a restart, cannot be
 * sent an old request.
 *
 * `md5(text)` and `hmac(secret, text)` give hex, or a promise of it. `random()`
 * gives a new unguessable token without a "." in it.
 */
export function createAuthenticator({
  md5,
  hmac,
  random,
  now,
  maxNonces = 1000,
  maxThrottled = 1000,
}) {
  const instance = random();
  // "aor address" to the times of its failures, the one unused longest first.
  const failures = new Map();
  // Nonce to { nc, issuedAt }, in the order of first use.
  const counts = new Map();
  // A nonce issued before this and not in `counts` may have been forgotten.
  let floor = 0;

  async function challenge(realm, secret, aor, stale) {
    const body = `${now()}.${instance}.${random()}`;
    const nonce = `${body}.${await hmac(secret, `${body}.${aor}`)}`;
    const value = `Digest realm="${realm}", nonce="${nonce}", algorithm=MD5, qop="auth"`;
    return { ok: false, challenge: stale ? `${value}, stale=true` : value, stale };
  }

  // When this authenticator issued the nonce for `aor`, or null.
  async function issuedAt(nonce, secret, aor) {
    const match = /^((\d+)\.([^.]+)\.[^.]+)\.([^.]+)$/.exec(nonce);
    if (!match || match[3] !== instance) return null;
    const [, body, time, , mac] = match;
    return constantTimeEqual(mac, await hmac(secret, `${body}.${aor}`)) ? Number(time) : null;
  }

  // Record `nc` if it is higher than any before. This must not await.
  function accept(nonce, nc, time) {
    const last = counts.get(nonce);
    if (last ? nc <= last.nc : time < floor) return false;
    counts.set(nonce, { nc, issuedAt: time });
    if (counts.size > maxNonces) {
      const expired = now() - NONCE_LIFETIME_MS;
      for (const [key, entry] of counts) {
        if (entry.issuedAt <= expired) counts.delete(key);
      }
    }
    while (counts.size > maxNonces) {
      const [key, entry] = counts.entries().next().value;
      counts.delete(key);
      floor = Math.max(floor, entry.issuedAt + 1);
    }
    return true;
  }

  const recentFailures = (key) =>
    (failures.get(key) ?? []).filter((at) => at > now() - FAILURE_WINDOW_MS);
  const throttled = (key) => recentFailures(key).length >= MAX_FAILURES;

  function addFailure(key) {
    const times = [...recentFailures(key), now()];
    failures.delete(key);
    failures.set(key, times);
    if (failures.size > maxThrottled) failures.delete(failures.keys().next().value);
  }

  /**
   * Check the credentials of one request. `aor` is `user@domain` of the only
   * user who may pass, `uri` the request URI as it was received, and
   * `authorization` the Authorization or Proxy-Authorization value or values.
   * `source` is the address that the request came from, as `ip:port`; failures
   * are counted for it, or for the user alone without it.
   *
   * Returns `{ ok: true, username }`, or `{ ok: false, challenge, stale }` to
   * send as a 401 or 407, or `{ ok: false, status, reason }`.
   */
  async function authenticate({
    method,
    uri,
    authorization,
    realm,
    secret,
    aor,
    source,
    getPassword,
  }) {
    if (typeof secret !== "string" || !secret) {
      return { ok: false, status: 500, reason: "Server Internal Error" };
    }
    const params = [authorization ?? []].flat()
      .map(parseCredentials)
      .find((credentials) => credentials?.realm === realm);
    if (!params) return challenge(realm, secret, aor, false);

    const { username, nonce, response, cnonce, nc, qop, algorithm = "MD5" } = params;
    if (!username || !nonce || !response || !cnonce || qop !== "auth" ||
      algorithm.toUpperCase() !== "MD5" || !/^[0-9a-f]{8}$/i.test(nc ?? "") ||
      parseInt(nc, 16) === 0 || params.uri !== uri) {
      return badRequest();
    }
    if (username !== aor.slice(0, aor.lastIndexOf("@"))) return forbidden();
    // Not the port, which a sender can change with every guess.
    const key = `${aor} ${parseAddress(source)?.ip ?? source ?? ""}`;
    if (throttled(key)) return forbidden();

    const password = await getPassword(aor);
    const known = typeof password === "string" && password !== "";
    // Hash for an unknown user too, so that it takes as long to refuse one.
    const ha1 = await md5(`${username}:${realm}:${known ? password : random()}`);
    const ha2 = await md5(`${method}:${uri}`);
    const expected = await md5(`${ha1}:${nonce}:${nc}:${cnonce}:${qop}:${ha2}`);
    // Again, because many guesses can be sent before the first is found to be
    // wrong. No await from here to addFailure.
    if (throttled(key)) return forbidden();
    if (!constantTimeEqual(response.toLowerCase(), expected) || !known) {
      addFailure(key);
      return forbidden();
    }

    // The password is right. Anything wrong with the nonce makes it stale, so
    // the client tries again with a new one without asking its user.
    const time = await issuedAt(nonce, secret, aor);
    if (time === null || now() - time >= NONCE_LIFETIME_MS ||
      !accept(nonce, parseInt(nc, 16), time)) {
      return challenge(realm, secret, aor, true);
    }
    return { ok: true, username };
  }

  return { authenticate };
}
