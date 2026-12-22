// Everything a peer controls is parsed before authentication, so no input may
// take long to refuse.
import assert from "node:assert/strict";
import { describe, test } from "node:test";
import { applyRegister } from "../src/core/bindings.js";
import {
  cseqNumber,
  inviteProblem,
  isUser,
  maxForwards,
  numberUser,
  uriCandidate,
  userAor,
} from "../src/core/call.js";
import { callKey } from "../src/core/callid.js";
import { createAuthenticator, parseCredentials } from "../src/core/digest.js";
import { aorOf, parseNameAddr, parseUri, splitList, tagOf } from "../src/core/headers.js";
import { normalizeIp, parseAddress, splitHostPort } from "../src/core/net.js";
import { grantedExpiry } from "../src/core/registration.js";

const N = 60_000;
const config = { domain: "pbx.test", contactHost: "127.0.0.1" };
const spaces = " ".repeat(N);
const colons = ":".repeat(N);
const digits = "9".repeat(N);

const register = (values) =>
  applyRegister([], { callId: "c", cseq: "1 REGISTER", now: 0, ...values });

const authenticator = createAuthenticator({
  md5: () => "0".repeat(32),
  hmac: () => "0".repeat(64),
  random: () => "r",
  now: () => 0,
});
const authenticate = (nonce) =>
  authenticator.authenticate({
    method: "REGISTER",
    uri: "u",
    authorization: `Digest username="alice", realm="pbx.test", uri="u", cnonce="c", ` +
      `qop=auth, nc=00000001, response="x", nonce="${nonce}"`,
    realm: "pbx.test",
    secret: "s",
    aor: "alice@pbx.test",
    getPassword: () => "p",
  });

const CASES = {
  "an unclosed IPv6 reference": () => splitHostPort(`[${colons}`),
  "an address with an unclosed IPv6 reference": () => parseAddress(`[${colons}`),
  "a zone with a line break": () => normalizeIp(`a:${"%".repeat(N)}\n`),
  "a To with an unclosed IPv6 reference": () => aorOf(`<sip:a@[${colons}>`, config),
  "a URI with an unclosed IPv6 reference": () => parseUri(`sip:a@[${colons}`),
  "a long host": () => parseUri(`sip:a@${"a.".repeat(N)}!`),
  "an unterminated display name": () => parseNameAddr(`"${"\\a".repeat(N)}<sip:a@h>`),
  "unclosed brackets": () => parseNameAddr("<".repeat(N)),
  "many parameters": () => tagOf(`<sip:a@h>${";a".repeat(N)}`),
  "many list separators": () => splitList(",".repeat(N)),
  "spaces after the scheme": () => parseCredentials(`Digest ${spaces}"`),
  "spaces after an equals sign": () => parseCredentials(`Digest a=${spaces}"`),
  "spaces after a name": () => parseCredentials(`Digest a${spaces}"`),
  "spaces after a value": () => parseCredentials(`Digest a=b${spaces}"`),
  "an unterminated quoted value": () => parseCredentials(`Digest a="${"\\a".repeat(N)}`),
  "a long bare value": () => parseCredentials(`Digest a=${"b".repeat(N)}"`),
  "a nonce of dots": () => authenticate(".".repeat(N)),
  "a nonce of digits": () => authenticate(`1.${digits}`),
  "a B-leg Call-ID of digits": () => callKey(`b2b-${digits}`, "bleg-1"),
  "a user of escapes": () => isUser(`${"%aa".repeat(N)} `),
  "a long number": () => numberUser(`${digits} `),
  "a long user": () => userAor(`${digits} `, "pbx.test"),
  "a long URI": () => uriCandidate(`sip:${"@".repeat(N)} `),
  "a CSeq of spaces": () => cseqNumber(`${spaces}x`),
  "a Max-Forwards of spaces": () => maxForwards(`${spaces}1${spaces}x`),
  "a long INVITE header": () =>
    inviteProblem({ header: () => `${spaces}\x00`, headerValues: () => [], bodyLength: 1 }),
  "a REGISTER with a CSeq of spaces": () =>
    register({ contacts: ["<sip:a@h>"], cseq: `${spaces}x` }),
  "a REGISTER with an Expires of spaces": () =>
    register({ contacts: ["<sip:a@h>"], expires: `${spaces}1${spaces}x` }),
  "a REGISTER with a long q": () => register({ contacts: [`<sip:a@h>;q=0.${digits}x`] }),
  "a REGISTER with an unclosed IPv6 reference": () =>
    register({ contacts: [`<sip:a@[${colons}>`] }),
  "a 200 with an expires of spaces": () =>
    grantedExpiry({
      contacts: [`<sip:a@h>;expires=${spaces}x`],
      expires: `${spaces}x`,
      contact: "sip:a@h",
      requested: 300,
    }),
};

describe("hostile input", () => {
  for (const [name, run] of Object.entries(CASES)) {
    test(`${name} is handled quickly`, async () => {
      const start = performance.now();
      await run();
      const took = performance.now() - start;
      assert.ok(took < 250, `took ${Math.round(took)}ms`);
    });
  }
});
