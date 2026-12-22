import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { once } from "node:events";
import { rm, writeFile } from "node:fs/promises";
import net from "node:net";
import { after, before, describe, test } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { startCelld } from "./celld.js";
import { Peer, token } from "./peer.js";

const PROJECT = fileURLToPath(new URL("./fixture", import.meta.url));
const DEV_VARS = fileURLToPath(new URL("./fixture/.dev.vars", import.meta.url));
const PASSWORD = "test-carrier-password";
const md5 = (text) => createHash("md5").update(text).digest("hex");

/**
 * A fake carrier gateway. It answers with `status`, or not at all when that is
 * 0, and keeps each request once, however often it is retransmitted.
 */
async function gateway() {
  const peer = await Peer.open();
  const fake = { peer, port: peer.port, status: 200, requests: [] };
  fake.key = `127.0.0.1:${peer.port}/udp`;
  fake.config = { host: "127.0.0.1", port: peer.port };
  fake.answer = (request) => {
    if (fake.status) peer.reply(request, fake.status, "Fake");
  };
  const seen = new Map();
  peer.onRequest((request) => {
    const via = request.get("via");
    if (!seen.has(via)) {
      seen.set(via, fake.requests.length);
      request.at = Date.now();
      fake.requests.push(request);
    }
    fake.answer(request);
  });
  fake.of = (method) => fake.requests.filter((r) => r.method === method);
  return fake;
}

/** Poll until `check` returns something truthy. */
async function eventually(check, what, timeoutMs = 10_000) {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const value = await check();
    if (value) return value;
    assert.ok(Date.now() < deadline, `timed out waiting for ${what}`);
    await sleep(50);
  }
}

describe("trunk", () => {
  let celld;
  let live;
  let flaky;
  let first;
  let second;
  let registrar;
  let strict;
  let stream; // a TCP gateway that reads and never answers
  let received = "";
  const connections = [];

  before(async () => {
    [live, flaky, first, second, registrar, strict] = await Promise.all(
      Array.from({ length: 6 }, gateway),
    );
    stream = net.createServer((socket) => {
      connections.push(socket);
      socket.on("data", (chunk) => (received += chunk));
      socket.on("error", () => {});
    });
    stream.listen(0, "127.0.0.1");
    await once(stream, "listening");
    const idle = { probeIntervalMs: 600_000 };
    const trunks = [
      { name: "channels", gateways: [live.config], maxChannels: 2, ...idle },
      { name: "expiry", gateways: [live.config], maxChannels: 2, leaseTtlMs: 1500, ...idle },
      { name: "rate", gateways: [live.config], maxCps: 2, ...idle },
      { name: "inbound-only", gateways: [] },
      {
        name: "health",
        gateways: [flaky.config, live.config],
        probeIntervalMs: 400,
        probeTimeoutMs: 1000,
      },
      { name: "report", gateways: [first.config, second.config], ...idle },
      {
        name: "register",
        gateways: [registrar.config],
        auth: { username: "acct", password: PASSWORD },
        register: { user: "acct", expires: 4 },
        registerRetryMs: 400,
        registerRetryMaxMs: 1600,
        ...idle,
      },
      {
        name: "strict",
        gateways: [strict.config],
        register: { user: "acct", expires: 4 },
        registerRetryMs: 400,
        ...idle,
      },
      {
        name: "stream",
        gateways: [{ host: "127.0.0.1", port: stream.address().port, transport: "tcp" }],
        register: { user: "acct", expires: 300 },
        ...idle,
      },
    ];
    await writeFile(DEV_VARS, `E2E_TRUNKS='${JSON.stringify(trunks)}'\n`);
    celld = await startCelld(PROJECT);
  });

  after(async () => {
    await celld?.stop();
    for (const fake of [live, flaky, first, second, registrar, strict]) await fake?.peer.close();
    for (const socket of connections) socket.destroy();
    stream?.close();
    await rm(DEV_VARS, { force: true });
  });

  /** A method of the Trunk object named `name`. */
  async function rpc(name, method, ...args) {
    const response = await fetch(`http://127.0.0.1:${celld.httpPort}/`, {
      method: "POST",
      body: JSON.stringify({ trunk: name, method, args }),
    });
    assert.equal(response.status, 200, await response.clone().text());
    return response.json();
  }

  const acquire = (name, lease, direction = "outbound") =>
    rpc(name, "acquire", lease, { direction });
  const keys = ({ gateways }) => gateways.map((g) => g.key);
  const states = ({ gateways }) => gateways.map((g) => [g.key, g.state]);

  test("an unknown trunk is 404", async () => {
    assert.deepEqual(await acquire("nobody", "a"), {
      ok: false,
      status: 404,
      reason: "Unknown Trunk",
    });
    await rpc("nobody", "ensureStarted");
    await rpc("nobody", "report", live.key, "fail");
    await rpc("nobody", "release", "a");
    assert.equal(await rpc("nobody", "status"), null);
  });

  test("refuses a call above the channel limit until one is released", async () => {
    const admitted = { ok: true, gateways: [{ key: live.key, ...live.config, transport: "udp" }] };
    assert.deepEqual(await acquire("channels", "a"), admitted);
    assert.deepEqual(await acquire("channels", "b", "inbound"), admitted);
    const full = { ok: false, status: 503, reason: "Channel Limit Reached" };
    assert.deepEqual(await acquire("channels", "c"), full);
    assert.deepEqual(await acquire("channels", "a"), admitted);
    await rpc("channels", "release", "b");
    assert.deepEqual(await acquire("channels", "c"), admitted);
    assert.deepEqual(await acquire("channels", "d"), full);
    const status = await rpc("channels", "status");
    assert.equal(status.channels, 2);
    assert.equal(status.maxChannels, 2);
    assert.equal(status.registration, null);
  });

  test("reclaims a lease that expires, and keeps a renewed one", async () => {
    await acquire("expiry", "kept");
    await acquire("expiry", "lost");
    await sleep(900);
    assert.deepEqual(await rpc("expiry", "renew", "kept"), { ok: true });
    await sleep(800);
    assert.equal((await acquire("expiry", "next")).ok, true);
    assert.equal((await acquire("expiry", "more")).status, 503);
    assert.deepEqual(await rpc("expiry", "renew", "lost"), { ok: false });
    assert.equal((await rpc("expiry", "status")).channels, 2);
  });

  test("limits new calls a second, in both directions", async () => {
    assert.equal((await acquire("rate", "a")).ok, true);
    assert.equal((await acquire("rate", "b", "inbound")).ok, true);
    assert.deepEqual(await acquire("rate", "c"), {
      ok: false,
      status: 503,
      reason: "Call Rate Limit Reached",
    });
    assert.equal((await acquire("rate", "a")).ok, true);
    await sleep(1100);
    assert.equal((await acquire("rate", "c")).ok, true);
  });

  test("a trunk without gateways takes inbound calls only", async () => {
    assert.deepEqual(await acquire("inbound-only", "a", "inbound"), { ok: true, gateways: [] });
    assert.deepEqual(await acquire("inbound-only", "b"), {
      ok: false,
      status: 503,
      reason: "No Gateways",
    });
    assert.equal((await rpc("inbound-only", "status")).channels, 1);
  });

  test("probes its gateways, and puts a dead one last until it answers", async () => {
    flaky.status = 0;
    const healthy = [[flaky.key, "healthy"], [live.key, "healthy"]];
    assert.deepEqual(states(await rpc("health", "status")), healthy);
    await rpc("health", "ensureStarted");

    // The object takes calls while its alarm waits for the silent gateway.
    await eventually(() => flaky.requests.length, "a probe");
    const started = Date.now();
    await acquire("health", "a");
    assert.ok(Date.now() - started < 600, `acquire took ${Date.now() - started}ms`);

    const down = [[live.key, "healthy"], [flaky.key, "down"]];
    const reach = (expected) =>
      eventually(
        async () =>
          JSON.stringify(states(await rpc("health", "status"))) === JSON.stringify(expected),
        JSON.stringify(expected),
      );
    await reach(down);
    assert.deepEqual(keys(await acquire("health", "a")), [live.key, flaky.key]);

    // Any response but 503 is a live gateway.
    flaky.status = 404;
    await reach(healthy);
    assert.deepEqual(keys(await acquire("health", "a")), [flaky.key, live.key]);
    flaky.status = 503;
    await reach(down);
    flaky.status = 200;
    await reach(healthy);

    const [options] = flaky.of("OPTIONS");
    assert.equal(options.uri, `sip:127.0.0.1:${flaky.port}`);
    assert.match(options.get("from"), /^<sip:ping@127\.0\.0\.1>;tag=\w+$/);
    assert.equal(options.get("to"), `<sip:127.0.0.1:${flaky.port}>`);
    assert.match(options.get("cseq"), /^\d+ OPTIONS$/);
    assert.equal(options.get("max-forwards"), "70");
    assert.notEqual(options.get("call-id"), flaky.of("OPTIONS")[1].get("call-id"));
    await celld.waitForOutput(new RegExp(`trunk=health gateway=${flaky.key} state=down`));
  });

  test("orders gateways by what callers report", async () => {
    await rpc("report", "ensureStarted");
    await eventually(() => first.requests.length && second.requests.length, "the first probes");
    await sleep(300);
    const report = async (key, outcome) => {
      await rpc("report", "report", key, outcome);
      return states(await rpc("report", "status"));
    };
    assert.deepEqual(await report(first.key, "fail"), [
      [second.key, "healthy"],
      [first.key, "suspect"],
    ]);
    assert.deepEqual(await report(first.key, "fail"), [
      [second.key, "healthy"],
      [first.key, "down"],
    ]);
    assert.deepEqual(await report(second.key, "suspect"), [
      [second.key, "suspect"],
      [first.key, "down"],
    ]);
    assert.deepEqual(await report(first.key, "suspect"), [
      [second.key, "suspect"],
      [first.key, "down"],
    ]);
    assert.deepEqual(await report(first.key, "ok"), [
      [first.key, "healthy"],
      [second.key, "suspect"],
    ]);
    assert.deepEqual(await report("10.0.0.1:5060/udp", "fail"), [
      [first.key, "healthy"],
      [second.key, "suspect"],
    ]);
  });

  test("registers with its carrier, refreshes, and backs off", async () => {
    const nonce = token();
    let refuse = false;
    registrar.answer = (request) => {
      if (request.method !== "REGISTER") return registrar.peer.reply(request, 200, "OK");
      if (refuse) return registrar.peer.reply(request, 403, "Forbidden");
      const authorization = request.get("authorization");
      if (!authorization) {
        return registrar.peer.reply(request, 401, "Unauthorized", {
          headers: [["WWW-Authenticate", `Digest realm="carrier", nonce="${nonce}", qop="auth"`]],
        });
      }
      const param = (name) => new RegExp(`\\b${name}="?([^",]*)`).exec(authorization)?.[1];
      const expected = md5([
        md5(`acct:carrier:${PASSWORD}`),
        nonce,
        param("nc"),
        param("cnonce"),
        "auth",
        md5(`REGISTER:${request.uri}`),
      ].join(":"));
      if (param("response") !== expected) {
        return registrar.peer.reply(request, 403, "Forbidden");
      }
      registrar.peer.reply(request, 200, "OK", {
        headers: [
          ["Contact", "<sip:other@10.0.0.9>;expires=999"],
          ["Contact", `${request.get("contact")};expires=4`],
        ],
      });
    };
    const sent = () => registrar.of("REGISTER");
    const registration = async () => (await rpc("register", "status")).registration;

    await rpc("register", "ensureStarted");
    await eventually(async () => (await registration()).registered, "a registration");
    const [challenged, answered] = sent();
    const aor = `sip:acct@127.0.0.1:${registrar.port}`;
    assert.equal(challenged.uri, `sip:127.0.0.1:${registrar.port}`);
    assert.equal(challenged.get("to"), `<${aor}>`);
    assert.match(challenged.get("from"), new RegExp(`^<${aor}>;tag=\\w+$`));
    assert.equal(challenged.get("contact"), "<sip:acct@127.0.0.1>");
    assert.equal(challenged.get("expires"), "4");
    assert.equal(challenged.get("authorization"), null);
    assert.ok(answered.get("authorization"));
    const { expiresAt, ...rest } = await registration();
    assert.deepEqual(rest, { registered: true, status: 200, failures: 0 });
    assert.ok(expiresAt > Date.now() && expiresAt <= Date.now() + 4000);

    // Half of 4s later. Starting it again, as the Cron Trigger does, must not
    // put the refresh off.
    while (sent().length < 4) {
      assert.ok(Date.now() - answered.at < 6000, "no refresh");
      await rpc("register", "ensureStarted");
      await sleep(200);
    }
    const refreshedAfter = sent()[2].at - answered.at;
    assert.ok(refreshedAfter >= 1500 && refreshedAfter < 3500, `${refreshedAfter}ms`);

    refuse = true;
    const before = sent().length;
    await eventually(() => sent().length >= before + 5, "retries", 20_000);
    const gaps = sent().slice(before, before + 5).map((r, i, all) => i && r.at - all[i - 1].at)
      .slice(1);
    for (const [i, expected] of [400, 800, 1600, 1600].entries()) {
      assert.ok(gaps[i] >= expected - 100 && gaps[i] < expected + 500, `gaps: ${gaps}`);
    }
    const refused = await registration();
    assert.equal(refused.status, 403);
    assert.ok(refused.failures >= 4);
    assert.equal(refused.registered, false);

    refuse = false;
    await eventually(async () => (await registration()).registered, "a new registration");
    assert.equal((await registration()).failures, 0);

    // One Call-ID, and a CSeq that only goes up (RFC 3261 §10.2).
    const all = sent();
    assert.equal(new Set(all.map((r) => r.get("call-id"))).size, 1);
    const numbers = all.map((r) => Number(r.get("cseq").split(" ")[0]));
    assert.ok(numbers.every((n, i) => i === 0 || n > numbers[i - 1]), `CSeq: ${numbers}`);
  });

  test("asks for the Min-Expires of a 423, then and at each refresh", async () => {
    strict.answer = (request) => {
      if (request.method !== "REGISTER") return strict.peer.reply(request, 200, "OK");
      if (Number(request.get("expires")) < 6) {
        return strict.peer.reply(request, 423, "Interval Too Brief", {
          headers: [["Min-Expires", "6"]],
        });
      }
      strict.peer.reply(request, 200, "OK", {
        headers: [["Contact", `${request.get("contact")};expires=6`]],
      });
    };
    await rpc("strict", "ensureStarted");
    await eventually(() => strict.of("REGISTER").length >= 3, "a refresh", 15_000);
    const [first, ...later] = strict.of("REGISTER");
    assert.equal(first.get("expires"), "4");
    assert.deepEqual(later.slice(0, 2).map((r) => r.get("expires")), ["6", "6"]);
    const { registration } = await rpc("strict", "status");
    assert.equal(registration.failures, 0);
    // What was asked for, not what was configured, limits what is granted.
    assert.ok(registration.expiresAt > Date.now() + 1000);
  });

  test("names the transport in the Contact that it registers over TCP", async () => {
    await rpc("stream", "ensureStarted");
    const [, contact] = await eventually(
      () => /REGISTER[^]*?\r\nContact: ([^\r]*)\r\n/i.exec(received),
      "a REGISTER over TCP",
    );
    assert.equal(contact, "<sip:acct@127.0.0.1;transport=tcp>");
  });

  test("keeps the password to itself and leaves nothing unhandled", async () => {
    for (const name of ["register", "channels"]) {
      assert.ok(!JSON.stringify(await rpc(name, "status")).includes(PASSWORD));
    }
    assert.ok(!celld.output.includes(PASSWORD));
    assert.doesNotMatch(celld.output, /unhandled|uncaught/i);
  });
});
