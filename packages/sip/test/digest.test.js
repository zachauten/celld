import assert from "node:assert/strict";
import { createHash, createHmac, randomFillSync } from "node:crypto";
import { readFileSync } from "node:fs";
import { describe, test } from "node:test";
import vm from "node:vm";
import { createAuthenticator, parseCredentials } from "../src/core/digest.js";

const md5 = async (text) => createHash("md5").update(text).digest("hex");
const hmac = async (secret, text) => createHmac("sha256", secret).update(text).digest("hex");

const URI = "sip:pbx.test";
const LIFETIME = 5 * 60_000;

function setup(options = {}) {
  const clock = { now: 1_000_000 };
  let salt = 0;
  const auth = createAuthenticator({
    md5,
    hmac,
    now: () => clock.now,
    random: () => `r${salt++}`,
    ...options,
  });
  const check = (authorization, extra = {}) =>
    auth.authenticate({
      method: "REGISTER",
      uri: URI,
      authorization,
      realm: "pbx.test",
      secret: "s3cret",
      aor: "alice@pbx.test",
      getPassword: () => "wonderland",
      ...extra,
    });
  return { clock, check };
}

const param = (challenge, name) =>
  new RegExp(`${name}="?([^",]*)"?`).exec(challenge)?.[1];

async function credentials(challenge, {
  username = "alice",
  password = "wonderland",
  realm = "pbx.test",
  method = "REGISTER",
  uri = URI,
  nonce = param(challenge, "nonce"),
  nc = "00000001",
  cnonce = "c1",
  qop = "auth",
} = {}) {
  const ha1 = await md5(`${username}:${realm}:${password}`);
  const ha2 = await md5(`${method}:${uri}`);
  const response = await md5(`${ha1}:${nonce}:${nc}:${cnonce}:${qop}:${ha2}`);
  return `Digest username="${username}", realm="${realm}", nonce="${nonce}", ` +
    `uri="${uri}", response="${response}", algorithm=MD5, qop=${qop}, nc=${nc}, cnonce="${cnonce}"`;
}

const isStale = (result) =>
  result.ok === false && result.stale === true && /stale=true/.test(result.challenge);

describe("parseCredentials", () => {
  test("keeps commas and escapes inside quotes", () => {
    const params = parseCredentials('Digest username="a\\"b,c", nc=00000001,uri="sip:x;y=1"');
    assert.equal(params.username, 'a"b,c');
    assert.equal(params.nc, "00000001");
    assert.equal(params.uri, "sip:x;y=1");
  });

  test("refuses other schemes, junk and repeated parameters", () => {
    for (const value of [null, "", "Basic abc", "Digest ???", 'Digest nc=1, nc=2', 'Digest a="x" b="y"']) {
      assert.equal(parseCredentials(value), null, String(value));
    }
  });
});

describe("authenticate", () => {
  test("challenges a request without credentials", async () => {
    const { check } = setup();
    for (const authorization of [null, [], "Basic abc", 'Digest realm="other", nonce="n"']) {
      const result = await check(authorization);
      assert.equal(result.ok, false);
      assert.equal(result.stale, false);
      assert.match(result.challenge, /^Digest realm="pbx\.test", nonce="[^"]+", algorithm=MD5, qop="auth"$/);
      assert.equal(result.status, undefined);
    }
  });

  test("accepts a correct response", async () => {
    const { check } = setup();
    const { challenge } = await check(null);
    assert.deepEqual(await check(await credentials(challenge)), { ok: true, username: "alice" });
  });

  test("picks our realm out of several credential headers", async () => {
    const { check } = setup();
    const { challenge } = await check(null);
    const headers = ['Digest realm="other", nonce="n"', await credentials(challenge)];
    assert.equal((await check(headers)).ok, true);
  });

  test("is 403 for a bad password, another username and an unknown user", async () => {
    const { check } = setup();
    const { challenge } = await check(null);
    const forbidden = { ok: false, status: 403, reason: "Forbidden" };
    assert.deepEqual(await check(await credentials(challenge, { password: "nope" })), forbidden);
    assert.deepEqual(await check(await credentials(challenge, { username: "bob" })), forbidden);
    // Unset environment variables and Object's own properties are not passwords.
    for (const password of [undefined, null, "", 42, Object, async () => undefined]) {
      const header = await credentials(challenge, { password: String(password) });
      const getPassword = typeof password === "function" && password !== Object
        ? password
        : () => password;
      assert.deepEqual(await check(header, { getPassword }), forbidden, String(password));
    }
  });

  test("challenges an unknown user before it says anything", async () => {
    const { check } = setup();
    assert.ok((await check(null, { getPassword: () => undefined })).challenge);
  });

  test("is 400 for a uri that is not the request URI, and for other digest forms", async () => {
    const { check } = setup();
    const { challenge } = await check(null);
    const good = await credentials(challenge);
    for (const header of [
      await credentials(challenge, { uri: "sip:other.test" }),
      await credentials(challenge, { qop: "auth-int" }),
      await credentials(challenge, { nc: "1" }),
      await credentials(challenge, { nc: "00000000" }),
      good.replace("qop=auth, ", ""),
      good.replace("algorithm=MD5", "algorithm=SHA-256"),
      good.replace(', cnonce="c1"', ""),
    ]) {
      assert.deepEqual(await check(header), { ok: false, status: 400, reason: "Bad Request" }, header);
    }
  });

  test("checks the method that the caller gives", async () => {
    const { check } = setup();
    const { challenge } = await check(null);
    const invite = await credentials(challenge, { method: "INVITE" });
    assert.equal((await check(invite)).status, 403);
    assert.equal((await check(invite, { method: "INVITE" })).ok, true);
  });

  test("fails closed without a nonce secret", async () => {
    const { check } = setup();
    const { challenge } = await check(null);
    for (const secret of [undefined, ""]) {
      for (const header of [null, await credentials(challenge)]) {
        assert.deepEqual(await check(header, { secret }), {
          ok: false,
          status: 500,
          reason: "Server Internal Error",
        });
      }
    }
  });
});

describe("nonce", () => {
  test("is stale after five minutes, with a good password only", async () => {
    const { check, clock } = setup();
    const { challenge } = await check(null);
    clock.now += LIFETIME;
    assert.ok(isStale(await check(await credentials(challenge))));
    assert.equal((await check(await credentials(challenge, { password: "nope" }))).status, 403);
  });

  test("is stale when another secret, user or instance made it, or nobody did", async () => {
    const { check } = setup();
    const other = setup({ random: () => "other" });
    const forged = `1000000.${"a".repeat(8)}.b.c`;
    for (const challenge of [
      (await check(null, { secret: "old" })).challenge,
      (await check(null, { aor: "bob@pbx.test" })).challenge,
      (await other.check(null)).challenge,
      `Digest nonce="${forged}"`,
      'Digest nonce="junk"',
    ]) {
      assert.ok(isStale(await check(await credentials(challenge))), challenge);
    }
  });

  test("cannot have its timestamp changed", async () => {
    const { check, clock } = setup();
    const { challenge } = await check(null);
    clock.now += LIFETIME;
    const nonce = param(challenge, "nonce").replace(/^\d+/, String(clock.now));
    assert.ok(isStale(await check(await credentials(challenge, { nonce }))));
  });

  test("differs between two challenges in the same millisecond", async () => {
    const { check } = setup();
    const first = (await check(null)).challenge;
    const second = (await check(null)).challenge;
    assert.notEqual(first, second);
    assert.equal((await check(await credentials(first))).ok, true);
    assert.equal((await check(await credentials(second))).ok, true);
  });

  test("accepts a growing nc and refuses a repeated or lower one", async () => {
    const { check } = setup();
    const { challenge } = await check(null);
    const first = await credentials(challenge);
    assert.equal((await check(first)).ok, true);
    assert.ok(isStale(await check(first)));
    // A new cnonce does not make an nc new.
    assert.ok(isStale(await check(await credentials(challenge, { cnonce: "c2" }))));
    assert.equal((await check(await credentials(challenge, { nc: "0000000a" }))).ok, true);
    assert.ok(isStale(await check(await credentials(challenge, { nc: "00000009" }))));
  });

  test("lets only one of two concurrent identical requests in", async () => {
    const { check } = setup();
    const header = await credentials((await check(null)).challenge);
    const results = await Promise.all([check(header), check(header)]);
    assert.deepEqual(results.map((r) => r.ok).sort(), [false, true]);
  });

  test("is not remembered when the password is wrong", async () => {
    const { check } = setup();
    const { challenge } = await check(null);
    await check(await credentials(challenge, { password: "nope", nc: "000000ff" }));
    assert.equal((await check(await credentials(challenge))).ok, true);
  });

  test("cannot be replayed after the bounded memory forgets it", async () => {
    const { check, clock } = setup({ maxNonces: 2 });
    const use = async () => {
      clock.now += 1;
      const header = await credentials((await check(null)).challenge);
      assert.equal((await check(header)).ok, true);
      return header;
    };
    const first = await use();
    const second = await use();
    await use();
    assert.ok(isStale(await check(first)));
    assert.ok(isStale(await check(second)));
    // One still remembered goes on as before, although it is now old.
    const nonce = param(second, "nonce");
    assert.equal((await check(await credentials("", { nonce, nc: "00000002" }))).ok, true);
  });
});

describe("password guessing", () => {
  const FORBIDDEN = { ok: false, status: 403, reason: "Forbidden" };
  const source = "192.0.2.1:5060";
  const bad = async (check, extra = {}) =>
    check(await credentials((await check(null)).challenge, { password: "nope" }), extra);
  const good = async (check, extra = {}) =>
    check(await credentials((await check(null)).challenge), extra);
  const fail = async (check, times, extra) => {
    for (let i = 0; i < times; i++) assert.deepEqual(await bad(check, extra), FORBIDDEN);
  };
  // Counts the passwords that are looked up, which is the checks made.
  const counted = (extra = {}) => {
    const count = { ...extra, checks: 0 };
    count.getPassword = () => (count.checks++, "wonderland");
    return count;
  };

  test("is refused without a check after 10 failures in a minute", async () => {
    const { check, clock } = setup();
    const from = counted({ source });
    await fail(check, 9, from);
    assert.equal((await good(check, from)).ok, true);
    await fail(check, 1, from);
    assert.deepEqual(await good(check, from), FORBIDDEN);
    assert.equal(from.checks, 11);
    // A new request still gets its challenge.
    assert.ok((await check(null, from)).challenge);
  });

  test("is allowed again when the failures are a minute old", async () => {
    const { check, clock } = setup();
    await fail(check, 10, { source });
    // What is refused does not count, or a phone that retries would never pass.
    clock.now += 59_999;
    assert.deepEqual(await bad(check, { source }), FORBIDDEN);
    clock.now += 1;
    assert.equal((await good(check, { source })).ok, true);
  });

  test("is counted for each user and source address, whatever the port", async () => {
    const { check } = setup();
    await fail(check, 10, { source });
    assert.deepEqual(await good(check, { source: "192.0.2.1:40000" }), FORBIDDEN);
    assert.deepEqual(await good(check, { source: "[::ffff:192.0.2.1]:5060" }), FORBIDDEN);
    assert.equal((await good(check, { source: "192.0.2.2:5060" })).ok, true);
    assert.equal((await good(check)).ok, true);
  });

  test("is counted for the user alone without a source", async () => {
    const { check } = setup();
    await fail(check, 10);
    assert.deepEqual(await good(check), FORBIDDEN);
  });

  test("counts no stale nonce and no other username", async () => {
    const { check, clock } = setup();
    const header = await credentials((await check(null)).challenge);
    assert.equal((await check(header)).ok, true);
    const other = await credentials((await check(null)).challenge, { username: "bob" });
    for (let i = 0; i < 20; i++) {
      assert.ok(isStale(await check(header)));
      assert.deepEqual(await check(other), FORBIDDEN);
    }
    assert.equal((await good(check)).ok, true);
  });

  test("lets every one of many good requests at once through", async () => {
    const { check } = setup();
    const results = await Promise.all(Array.from({ length: 30 }, () => good(check, { source })));
    assert.ok(results.every((result) => result.ok));
  });

  // The guesses are all sent before the first of them is found to be wrong.
  test("tells nothing about the guesses after the tenth that are sent at once", async () => {
    const { check } = setup();
    const { challenge } = await check(null);
    const guesses = await Promise.all(Array.from({ length: 30 }, (_, i) =>
      credentials(challenge, {
        password: i === 20 ? "wonderland" : `guess-${i}`,
        nc: (i + 1).toString(16).padStart(8, "0"),
      })
    ));
    const results = await Promise.all(guesses.map((guess) => check(guess, { source })));
    assert.ok(results.every((result) => result.status === 403));
  });

  test("forgets the user and source unused the longest when there are too many", async () => {
    const { check } = setup({ maxThrottled: 2 });
    for (const ip of ["192.0.2.1", "192.0.2.2", "192.0.2.3"]) {
      await fail(check, 10, { source: `${ip}:5060` });
    }
    assert.equal((await good(check, { source: "192.0.2.1:5060" })).ok, true);
    assert.deepEqual(await good(check, { source: "192.0.2.3:5060" }), FORBIDDEN);
  });
});

// The client half is celld's own, loaded from the runtime's source.
describe("interoperation with celld:sip", () => {
  function loadClient() {
    const celld = {};
    const crypto = {
      subtle: {
        digest: async (algorithm, data) =>
          createHash(algorithm.toLowerCase().replace("-", "")).update(data).digest(),
      },
      getRandomValues: (array) => randomFillSync(array),
    };
    const source = readFileSync(new URL("../../../crates/celld/js/sip.js", import.meta.url), "utf8");
    vm.runInNewContext(source, { __celld: celld, crypto, TextEncoder, TextDecoder });
    return celld.__sipModule;
  }

  test("accepts the header that buildDigestAuthHeader builds", async () => {
    const { buildDigestAuthHeader } = loadClient();
    const { check } = setup();
    for (let i = 0; i < 2; i++) {
      const { challenge } = await check(null);
      const header = await buildDigestAuthHeader({
        challengeHeader: challenge,
        username: "alice",
        password: "wonderland",
        method: "REGISTER",
        uri: URI,
      });
      assert.match(header, /nc=00000001/);
      assert.equal((await check(header)).ok, true, header);
      // The same nonce again, with the client's fixed nc and a new cnonce.
      const again = await buildDigestAuthHeader({
        challengeHeader: challenge,
        username: "alice",
        password: "wonderland",
        method: "REGISTER",
        uri: URI,
      });
      assert.ok(isStale(await check(again)));
    }
  });
});
