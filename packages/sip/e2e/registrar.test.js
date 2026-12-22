import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { after, before, describe, test } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { startCelld } from "./celld.js";
import { Peer, token } from "./peer.js";

// The fixture has fake passwords and SIP_MIN_EXPIRES=2.
const PROJECT = fileURLToPath(new URL("./fixture", import.meta.url));
const md5 = (text) => createHash("md5").update(text).digest("hex");

function authorization(challenge, {
  method = "REGISTER",
  uri,
  username,
  password,
  nc = "00000001",
}) {
  const [, realm] = /realm="([^"]*)"/.exec(challenge);
  const [, nonce] = /nonce="([^"]*)"/.exec(challenge);
  const cnonce = token();
  const ha1 = md5(`${username}:${realm}:${password}`);
  const response = md5(`${ha1}:${nonce}:${nc}:${cnonce}:auth:${md5(`${method}:${uri}`)}`);
  return `Digest username="${username}", realm="${realm}", nonce="${nonce}", uri="${uri}", ` +
    `response="${response}", algorithm=MD5, cnonce="${cnonce}", qop=auth, nc=${nc}`;
}

describe("registrar", () => {
  let celld;
  let peer;

  before(async () => {
    celld = await startCelld(PROJECT);
    peer = await Peer.open({ target: celld.sip });
  });

  after(async () => {
    await peer?.close();
    await celld?.stop();
  });

  /**
   * A phone: one Call-ID and a growing CSeq. `send` makes one REGISTER, and
   * `register` also answers the challenge.
   */
  function phone(user, password = `test-${user}-password`) {
    const callId = `${token()}@127.0.0.1`;
    let cseq = 0;
    // A transport parameter and a port, to see that the URI arrives as sent.
    const uri = `sip:127.0.0.1:${celld.sipPort};transport=udp`;

    const send = async ({ contact = null, headers = [], to = `sip:${user}@pbx.test` } = {}) => {
      const sent = peer.request("REGISTER", uri, {
        callId,
        cseq: ++cseq,
        contact,
        headers,
        toHeader: `<${to}>`,
      });
      return peer.waitResponse(sent);
    };

    const register = async (options = {}, credentials = {}) => {
      const challenged = await send(options);
      assert.equal(challenged.status, 401);
      const value = authorization(challenged.get("www-authenticate"), {
        uri,
        username: user,
        password,
        ...credentials,
      });
      const response = await send({
        ...options,
        headers: [...(options.headers ?? []), ["Authorization", value]],
      });
      response.authorization = value;
      return response;
    };

    return { uri, send, register, challenge: async () => (await send()).get("www-authenticate") };
  }

  const contacts = (response) =>
    response.getAll("contact").flatMap((value) => value.split(",")).map((c) => c.trim());

  async function rpc(body) {
    const response = await fetch(`http://127.0.0.1:${celld.httpPort}/`, {
      method: "POST",
      body: JSON.stringify(body),
    });
    assert.equal(response.status, 200, await response.clone().text());
    return response.json();
  }

  const lookup = (user) => rpc({ method: "lookup", aor: `${user}@pbx.test` });

  test("challenges, then registers and lists the contact", async () => {
    const alice = phone("alice");
    const challenged = await alice.send({ contact: "<sip:alice@10.0.0.9:5999>" });
    assert.equal(challenged.status, 401);
    assert.match(
      challenged.get("www-authenticate"),
      /^Digest realm="pbx\.test", nonce="[^"]+", algorithm=MD5, qop="auth"$/,
    );
    assert.deepEqual(await lookup("alice"), []);

    const response = await alice.register({ contact: "<sip:alice@10.0.0.9:5999>" });
    assert.equal(response.status, 200);
    assert.deepEqual(contacts(response), ["<sip:alice@10.0.0.9:5999>;expires=3600"]);
    // The destination is the packet's source, not what the Contact says.
    assert.deepEqual(await lookup("alice"), [{
      uri: "sip:alice@10.0.0.9:5999",
      destination: `127.0.0.1:${peer.port}`,
      transport: "udp",
    }]);
  });

  test("lists several contacts, best first, and removes them", async () => {
    const bob = phone("bob");
    const first = await bob.register({
      contact: "<sip:bob@h1>;q=0.5, <sip:bob@h2>",
      headers: [["Contact", "<sip:bob@h3>;expires=120"], ["Expires", "600"]],
    });
    assert.equal(first.status, 200);
    assert.deepEqual(contacts(first).sort(), [
      "<sip:bob@h1>;q=0.5;expires=600",
      "<sip:bob@h2>;expires=600",
      "<sip:bob@h3>;expires=120",
    ]);
    assert.equal((await lookup("bob")).at(-1).uri, "sip:bob@h1");

    // Refresh one, and remove another.
    const second = await bob.register({
      contact: "<sip:bob@h3>;expires=900, <sip:bob@h2>;expires=0",
    });
    assert.equal(contacts(second).length, 2);
    assert.equal(contacts(second)[0], "<sip:bob@h3>;expires=900");
    assert.match(contacts(second)[1], /^<sip:bob@h1>;q=0\.5;expires=(600|599|598)$/);

    // A query changes nothing.
    assert.equal(contacts(await bob.register()).length, 2);

    const all = await bob.register({ contact: "*", headers: [["Expires", "0"]] });
    assert.equal(all.status, 200);
    assert.deepEqual(contacts(all), []);
    assert.deepEqual(await lookup("bob"), []);
  });

  test("uses one object for every form of the address", async () => {
    const alice = phone("alice");
    const byDomain = await alice.register();
    const byIp = await alice.register({ to: "sip:alice@127.0.0.1:5060" });
    assert.equal(contacts(byDomain).length, 1);
    assert.equal(contacts(byIp).length, 1);
  });

  test("refuses a bad password, another user and an unknown user with 403", async () => {
    const forbidden = [
      await phone("alice", "wrong").register({ contact: "<sip:evil@h>" }),
      await phone("alice", "test-bob-password")
        .register({ contact: "<sip:evil@h>" }, { username: "bob" }),
      await phone("mallory").register({ contact: "<sip:evil@h>" }),
      // Not a password, although every object has the property.
      await phone("constructor", String(Object))
        .register({ contact: "<sip:evil@h>" }),
    ];
    for (const response of forbidden) {
      assert.equal(response.status, 403);
      assert.equal(response.get("www-authenticate"), null);
    }
    assert.ok((await lookup("alice")).every((b) => b.uri !== "sip:evil@h"));
  });

  test("lets getPassword be overridden", async () => {
    const response = await phone("carol").register({ contact: "<sip:carol@h>" });
    assert.equal(response.status, 200);
  });

  test("answers a replayed request with stale=true and no change", async () => {
    const alice = phone("alice");
    const registered = await alice.register({ contact: "<sip:alice@once>" });
    assert.equal(registered.status, 200);
    const replay = await alice.send({
      contact: "<sip:evil@h>",
      headers: [["Authorization", registered.authorization]],
    });
    assert.equal(replay.status, 401);
    assert.match(replay.get("www-authenticate"), /stale=true/);
    assert.ok((await lookup("alice")).every((b) => b.uri !== "sip:evil@h"));
  });

  test("accepts a nonce again with a higher nc", async () => {
    const alice = phone("alice");
    const challenge = await alice.challenge();
    for (const nc of ["00000001", "00000002"]) {
      const response = await alice.send({
        headers: [["Authorization", authorization(challenge, {
          uri: alice.uri,
          username: "alice",
          password: "test-alice-password",
          nc,
        })]],
      });
      assert.equal(response.status, 200, nc);
    }
  });

  test("is 423 below the minimum and 500 for a stale CSeq", async () => {
    const alice = phone("alice");
    const brief = await alice.register({ contact: "<sip:alice@brief>;expires=1" });
    assert.equal(brief.status, 423);
    assert.equal(brief.get("min-expires"), "2");

    const callId = `${token()}@127.0.0.1`;
    const statuses = [];
    for (const cseq of [10, 9]) {
      const challenge = await alice.challenge();
      const sent = peer.request("REGISTER", alice.uri, {
        callId,
        cseq,
        contact: "<sip:alice@cseq>",
        toHeader: "<sip:alice@pbx.test>",
        headers: [["Authorization", authorization(challenge, {
          uri: alice.uri,
          username: "alice",
          password: "test-alice-password",
        })]],
      });
      statuses.push((await peer.waitResponse(sent)).status);
    }
    assert.deepEqual(statuses, [200, 500]);
  });

  test("authenticates an INVITE for the Call object", async () => {
    const result = await rpc({
      method: "authenticate",
      aor: "alice@pbx.test",
      sipMethod: "INVITE",
      uri: "sip:bob@pbx.test",
      username: "alice",
      password: "test-alice-password",
    });
    assert.match(result.challenge, /^Digest realm="pbx\.test"/);
    assert.deepEqual(result.first, { ok: true, username: "alice" });
    assert.equal(result.replay.stale, true);
    assert.match(result.replay.challenge, /stale=true/);
  });

  test("expires a contact with its alarm", async () => {
    const response = await phone("bob").register({ contact: "<sip:bob@short>;expires=2" });
    assert.deepEqual(contacts(response), ["<sip:bob@short>;expires=2"]);
    assert.equal((await lookup("bob")).length, 1);
    await celld.waitForOutput(/sip: expired aor=bob@pbx\.test contacts=1/, { timeoutMs: 15_000 });
    assert.deepEqual(await lookup("bob"), []);
    assert.deepEqual(contacts(await phone("bob").register()), []);
  });

  test("keeps bindings, and no old nonce, over a restart", async () => {
    const alice = phone("alice");
    const registered = await alice.register({ contact: "<sip:alice@kept>" });
    await celld.stop();
    celld = await startCelld(PROJECT, { clean: false });
    peer.target = celld.sip;

    assert.ok((await lookup("alice")).some((b) => b.uri === "sip:alice@kept"));
    // The same request again. Its uri is still the request URI that is sent.
    const sent = peer.request("REGISTER", alice.uri, {
      contact: "<sip:evil@h>",
      toHeader: "<sip:alice@pbx.test>",
      headers: [["Authorization", registered.authorization]],
    });
    const replay = await peer.waitResponse(sent);
    assert.equal(replay.status, 401);
    assert.match(replay.get("www-authenticate"), /stale=true/);
    assert.ok((await lookup("alice")).every((b) => b.uri !== "sip:evil@h"));
  });

  // Last, as it leaves carol locked out.
  test("logs failed passwords, and stops checking them after 10", async () => {
    const attempt = async (password) =>
      (await phone("carol", password).register({ contact: "<sip:carol@guess>" })).status;
    for (let i = 0; i < 10; i++) assert.equal(await attempt(`guess-${i}`), 403);
    assert.equal(await attempt("test-carol-password"), 403);
    assert.ok((await lookup("carol")).every((b) => b.uri !== "sip:carol@guess"));
    await celld.waitForOutput(
      new RegExp(`sip: authentication failed aor=carol@pbx\\.test source=127\\.0\\.0\\.1:${peer.port}`),
    );
    assert.doesNotMatch(celld.output, /guess-\d|test-carol-password/);
  });
});
