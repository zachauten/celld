import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import dgram from "node:dgram";
import { once } from "node:events";
import { rm, writeFile } from "node:fs/promises";
import net from "node:net";
import { after, before, describe, test } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { startCelld } from "./celld.js";
import { authorization, formatMessage, Peer, token } from "./peer.js";

const PROJECT = fileURLToPath(new URL("./fixture", import.meta.url));
const DEV_VARS = fileURLToPath(new URL("./fixture/.dev.vars", import.meta.url));
const SCENARIO = fileURLToPath(
  new URL("../../../examples/sip-load-test/scenarios/uac_b2bua.xml", import.meta.url),
);
const SIPP = spawnSync("sipp", ["-v"]).error ? null : "sipp";

// Short timings, so that the tests of them do not take minutes.
const TIMINGS = {
  setupTimeoutMs: 4_000,
  ackTimeoutMs: 3_000,
  leaseRenewMs: 500,
  maxDurationMs: 8_000,
  maxExpires: 600,
};

const sdp = (port) =>
  `v=0\r\no=- 1 1 IN IP4 127.0.0.1\r\ns=-\r\nc=IN IP4 127.0.0.1\r\nt=0 0\r\n` +
  `m=audio ${port} RTP/AVP 0\r\n`;
const SDP_TYPE = ["Content-Type", "application/sdp"];
const tagOf = (value) => /;tag=([^;>]+)/.exec(value)?.[1];

/** A fake phone or gateway. It accepts BYE, INFO and OPTIONS by itself. */
async function fakePeer(name) {
  const peer = await Peer.open();
  peer.name = name;
  peer.contact = `<sip:${name}@127.0.0.1:${peer.port}>`;
  peer.onRequest((request) => {
    if (peer.manual || !["BYE", "INFO", "OPTIONS"].includes(request.method)) return;
    if (peer.lost && request.method === "INFO") peer.reply(request, 481, "Gone");
    else peer.reply(request, 200, "OK");
  });
  return peer;
}

async function freeUdpPort() {
  const socket = dgram.createSocket("udp4");
  socket.bind(0, "127.0.0.1");
  await once(socket, "listening");
  const { port } = socket.address();
  await new Promise((resolve) => socket.close(resolve));
  return port;
}

async function closedTcpPort() {
  const server = net.createServer();
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const { port } = server.address();
  await new Promise((resolve) => server.close(resolve));
  return port;
}

describe("call", () => {
  let celld;
  let alice;
  let bob;
  let carrier; // calls us from a trunk source
  let busyGateway;
  let gateway;
  let other; // of no trunk
  let sbc; // of a carrier, behind a gateway
  let sippPort;
  let closedPort;

  before(async () => {
    [alice, bob, carrier, busyGateway, gateway, other, sbc] = await Promise.all(
      ["alice", "bob", "carrier", "busy", "gateway", "other", "sbc"].map(fakePeer),
    );
    sippPort = await freeUdpPort();
    closedPort = await closedTcpPort();
    const idle = { probeIntervalMs: 600_000 };
    const at = (peer) => ({ host: "127.0.0.1", port: peer.port });
    const trunks = [
      { name: "sipp", sources: [`127.0.0.1:${sippPort}`] },
      {
        name: "inbound",
        sources: [`127.0.0.1:${carrier.port}`],
        auth: { username: "acct", password: "test-carrier-password" },
        maxChannels: 1,
      },
      {
        name: "out",
        gateways: [at(busyGateway), at(gateway)],
        auth: { username: "acct", password: "test-carrier-password" },
        sources: [`127.0.0.1:${sbc.port}`],
        maxChannels: 1,
        leaseTtlMs: 1_500,
        ...idle,
      },
      // A carrier on a private network.
      { name: "private", sources: ["10.0.0.0/8"] },
      {
        name: "dead",
        gateways: [{ host: "127.0.0.1", port: closedPort, transport: "tcp" }, at(gateway)],
        ...idle,
      },
    ];
    await writeFile(
      DEV_VARS,
      `E2E_TRUNKS='${JSON.stringify(trunks)}'\nE2E_CALL='${JSON.stringify(TIMINGS)}'\n`,
    );
    celld = await startCelld(PROJECT);
    for (const peer of [alice, bob, carrier, busyGateway, gateway, other, sbc]) {
      peer.target = celld.sip;
    }
    await register(bob, "bob");
  });

  after(async () => {
    await celld?.stop();
    for (const peer of [alice, bob, carrier, busyGateway, gateway, other, sbc]) {
      await peer?.close();
    }
    await rm(DEV_VARS, { force: true });
  });

  async function register(peer, user) {
    const uri = "sip:pbx.test";
    const callId = `${token()}@127.0.0.1`;
    const options = { callId, contact: peer.contact, toHeader: `<sip:${user}@pbx.test>` };
    const first = await peer.waitResponse(peer.request("REGISTER", uri, options));
    const value = authorization(first.get("www-authenticate"), {
      method: "REGISTER",
      uri,
      username: user,
      password: `test-${user}-password`,
    });
    const second = peer.request("REGISTER", uri, {
      ...options,
      cseq: 2,
      headers: [["Authorization", value]],
    });
    assert.equal((await peer.waitResponse(second)).status, 200);
  }

  async function rpc(trunk, method, ...args) {
    const response = await fetch(`http://127.0.0.1:${celld.httpPort}/`, {
      method: "POST",
      body: JSON.stringify({ trunk, method, args }),
    });
    assert.equal(response.status, 200, await response.clone().text());
    return response.json();
  }

  const channels = async (trunk) => (await rpc(trunk, "status")).channels;

  async function eventually(check, what, timeoutMs = 10_000) {
    const deadline = Date.now() + timeoutMs;
    for (;;) {
      const value = await check();
      if (value) return value;
      assert.ok(Date.now() < deadline, `timed out waiting for ${what}`);
      await sleep(50);
    }
  }

  /** The reports of a call that onCallEnd logged. */
  const records = (callId) =>
    [...celld.output.matchAll(/e2e cdr (\{.*?\}) e2e-end/g)]
      .map(([, json]) => JSON.parse(json))
      .filter((cdr) => cdr.callId === callId);
  const record = (callId) => eventually(() => records(callId)[0], `the CDR of ${callId}`);

  /**
   * Send an INVITE as a phone does: with `user` it is from that user, and the
   * challenge is answered. `call.final()` is the final response.
   */
  async function invite(peer, {
    user = null,
    password = `test-${user}-password`,
    from = user ? `sip:${user}@pbx.test` : "sip:mallory@evil.test",
    to = "sip:bob@pbx.test",
    action,
    body = sdp(4000),
    headers = [],
    challenge = user !== null,
  } = {}) {
    const all = [
      ...(action === undefined
        ? []
        : [["X-Test-Action", typeof action === "string" ? action : JSON.stringify(action)]]),
      ...(body ? [SDP_TYPE] : []),
      ...headers,
    ];
    const options = {
      callId: `${token()}@127.0.0.1`,
      from: `<${from}>;tag=${token()}`,
      contact: peer.contact,
      headers: all,
      body,
    };
    let sent = peer.request("INVITE", to, options);
    if (challenge) {
      const challenged = await peer.waitResponse(sent);
      assert.equal(challenged.status, 407, challenged.startLine);
      peer.ack(sent, challenged);
      const value = authorization(challenged.get("proxy-authenticate"), {
        method: "INVITE",
        uri: to,
        username: user,
        password,
      });
      sent = peer.request("INVITE", to, {
        ...options,
        cseq: 2,
        headers: [...all, ["Proxy-Authorization", value]],
      });
    }
    return {
      sent,
      options,
      final: (timeoutMs = 10_000) => peer.waitResponse(sent, undefined, { timeoutMs }),
    };
  }

  /** A request from the caller in an answered call. */
  const fromCaller = (peer, { sent }, response, method, cseq, extra = {}) =>
    peer.request(method, "sip:celld@127.0.0.1", {
      callId: sent.callId,
      cseq,
      from: sent.from,
      toHeader: response.get("to"),
      contact: peer.contact,
      ...extra,
    });

  /** A request from the callee, whose tag is `tag`, in the dialog of `received`. */
  const fromCallee = (peer, received, tag, method, cseq, extra = {}) =>
    peer.request(method, "sip:celld@127.0.0.1", {
      callId: received.get("call-id"),
      cseq,
      from: `${received.get("to")};tag=${tag}`,
      toHeader: received.get("from"),
      contact: peer.contact,
      ...extra,
    });

  const isFor = (method, callId) => (m) =>
    m.method === method && m.get("call-id").endsWith(callId);
  const received = (peer, method, callId, timeoutMs = 5000) =>
    peer.waitFor(isFor(method, callId), { timeoutMs });

  const answer = (peer, request, { tag = token(), headers = [], body = sdp(5000) } = {}) => {
    peer.reply(request, 200, "OK", {
      toTag: tag,
      headers: [["Contact", peer.contact], SDP_TYPE, ...headers],
      body,
    });
    return tag;
  };

  /** A passthrough call from alice to bob, or as `options` say, up to the ACK. */
  async function connect(options = {}, { from = alice, to = bob, answered = {} } = {}) {
    const call = await invite(from, { user: "alice", ...options });
    const leg = await received(to, "INVITE", call.sent.callId);
    const tag = answer(to, leg, answered);
    const ack = await received(to, "ACK", call.sent.callId);
    const response = await call.final();
    assert.equal(response.status, 200, response.startLine);
    from.ack(call.sent, response);
    return { call, leg, tag, ack, response };
  }

  async function hangUp({ call, response }, from = alice, to = bob) {
    const bye = fromCaller(from, call, response, "BYE", 100);
    assert.equal((await from.waitResponse(bye)).status, 200);
    await received(to, "BYE", call.sent.callId);
  }

  const forward = (...targets) => ({ action: "forward", targets });

  test("challenges, then forwards to a registered user; the caller hangs up", async () => {
    const call = await invite(alice, { user: "alice" });
    const leg = await received(bob, "INVITE", call.sent.callId);
    assert.equal(leg.uri, `sip:bob@127.0.0.1:${bob.port}`);
    assert.equal(leg.get("call-id"), `b2b-1-${call.sent.callId}`);
    assert.match(leg.get("from"), /^<sip:alice@pbx\.test>;tag=bleg-/);
    assert.equal(leg.get("contact"), "<sip:celld@127.0.0.1>");
    assert.equal(leg.get("max-forwards"), "69");
    assert.equal(leg.body, sdp(4000));
    assert.equal(leg.get("proxy-authorization"), null);
    assert.equal(leg.get("authorization"), null);

    const tag = answer(bob, leg);
    const ack = await received(bob, "ACK", call.sent.callId);
    assert.equal(tagOf(ack.get("to")), tag);
    assert.equal(ack.get("cseq"), "1 ACK");
    assert.equal(ack.uri, `sip:bob@127.0.0.1:${bob.port}`);
    const response = await call.final();
    assert.equal(response.status, 200);
    assert.equal(response.body, sdp(5000));
    assert.equal(response.get("contact"), "<sip:celld@127.0.0.1>");
    assert.match(tagOf(response.get("to")), /^aleg-/);
    alice.ack(call.sent, response);

    const bye = fromCaller(alice, call, response, "BYE", 3);
    assert.equal((await alice.waitResponse(bye)).status, 200);
    const relayed = await received(bob, "BYE", call.sent.callId);
    assert.equal(relayed.get("from"), leg.get("from"));
    assert.equal(tagOf(relayed.get("to")), tag);
    assert.equal(relayed.get("cseq"), "2 BYE");

    const cdr = await record(call.sent.callId);
    assert.deepEqual(cdr.from, { kind: "user", name: "alice" });
    assert.equal(cdr.status, 200);
    assert.equal(cdr.reason, "caller hung up");
    assert.equal(cdr.number, "bob");
    assert.ok(cdr.answeredAt >= cdr.startedAt && cdr.duration >= 0);
    // The 407 made no record of its own, and the call is reported once.
    assert.equal(records(call.sent.callId).length, 1);
    // A crossing BYE is fine, and anything else is now gone.
    const again = fromCaller(alice, call, response, "BYE", 4);
    assert.equal((await alice.waitResponse(again)).status, 200);
    const info = fromCaller(alice, call, response, "INFO", 5);
    assert.equal((await alice.waitResponse(info)).status, 481);
    const options = fromCaller(alice, call, response, "OPTIONS", 6);
    assert.equal((await alice.waitResponse(options)).status, 481);
  });

  test("a 481 from the other leg ends the call", async () => {
    for (const method of ["INFO", "INVITE"]) {
      const { call, response } = await connect({}, { to: bob });
      const { callId } = call.sent;
      // A re-INVITE that overtakes the ACK would be 491.
      await sleep(200);
      // A callee that has forgotten the call.
      const lost = fromCaller(alice, call, response, method, 3, {
        headers: method === "INVITE" ? [SDP_TYPE] : [["X-Lost", "1"]],
        body: method === "INVITE" ? sdp(1) : "",
      });
      if (method === "INVITE") {
        bob.reply(await received(bob, "INVITE", callId), 481, "Gone");
      } else {
        bob.lost = true;
        await received(bob, "INFO", callId);
      }
      const answered = await alice.waitResponse(lost);
      bob.lost = false;
      assert.equal(answered.status, 481);
      if (method === "INVITE") alice.ack(lost, answered);
      await received(alice, "BYE", callId);
      assert.equal((await record(callId)).reason, "dialog lost");
      assert.ok(!bob.messages.some(isFor("BYE", callId)));
    }
  });

  test("the callee hangs up", async () => {
    const { call, leg, tag, response } = await connect();
    const bye = fromCallee(bob, leg, tag, "BYE", 1);
    assert.equal((await bob.waitResponse(bye)).status, 200);
    const relayed = await received(alice, "BYE", call.sent.callId);
    assert.equal(relayed.uri, `sip:alice@127.0.0.1:${alice.port}`);
    assert.equal(relayed.get("from"), response.get("to"));
    assert.equal(relayed.get("to"), call.sent.from);
    assert.equal(relayed.get("cseq"), "1 BYE");
    assert.equal((await record(call.sent.callId)).reason, "callee hung up");
  });

  test("takes requests while it waits for the callee; a second INVITE is 491", async () => {
    const call = await invite(alice, { user: "alice" });
    const leg = await received(bob, "INVITE", call.sent.callId);
    bob.reply(leg, 180, "Ringing");

    const again = () =>
      alice.request("INVITE", "sip:bob@pbx.test", { ...call.options, cseq: 3 });
    const second = await alice.waitResponse(again(), undefined, { timeoutMs: 1000 });
    assert.equal(second.status, 491);

    answer(bob, leg);
    const response = await call.final();
    assert.equal(response.status, 200);
    // Before the ACK it is still pending, and after it a loop.
    assert.equal((await alice.waitResponse(again())).status, 491);
    alice.ack(call.sent, response);
    await sleep(200);
    const third = alice.request("INVITE", "sip:bob@pbx.test", { ...call.options, cseq: 4 });
    assert.equal((await alice.waitResponse(third)).status, 482);
    await hangUp({ call, response });
  });

  test("after a call ends, an INVITE with a higher CSeq starts another", async () => {
    const first = await connect();
    await hangUp(first);
    const { call } = first;
    const uri = "sip:bob@pbx.test";
    const stale = alice.request("INVITE", uri, { ...call.options, cseq: 2 });
    assert.equal((await alice.waitResponse(stale)).status, 482);

    const options = { ...call.options, headers: [SDP_TYPE] };
    const next = alice.request("INVITE", uri, { ...options, cseq: 7 });
    const challenged = await alice.waitResponse(next);
    assert.equal(challenged.status, 407);
    alice.ack(next, challenged);
    const value = authorization(challenged.get("proxy-authenticate"), {
      method: "INVITE",
      uri,
      username: "alice",
      password: "test-alice-password",
    });
    const sent = alice.request("INVITE", uri, {
      ...options,
      cseq: 8,
      headers: [SDP_TYPE, ["Proxy-Authorization", value]],
    });
    const leg = await received(bob, "INVITE", sent.callId);
    // No B-leg Call-ID is used twice.
    assert.equal(leg.get("call-id"), `b2b-2-${sent.callId}`);
    answer(bob, leg);
    const response = await alice.waitResponse(sent);
    assert.equal(response.status, 200);
    alice.ack(sent, response);
    await received(bob, "ACK", sent.callId);
    await hangUp({ call: { sent }, response });
  });

  test("a request with another tag or Call-ID is 481", async () => {
    const active = await connect();
    const { call, leg, tag, response } = active;
    const wrongTo = fromCaller(alice, call, response, "BYE", 3, {
      toHeader: `<sip:bob@pbx.test>;tag=aleg-0`,
    });
    assert.equal((await alice.waitResponse(wrongTo)).status, 481);
    const wrongFrom = fromCaller(alice, call, response, "BYE", 4, {
      from: `<sip:alice@pbx.test>;tag=other`,
    });
    assert.equal((await alice.waitResponse(wrongFrom)).status, 481);
    const wrongCallee = fromCallee(bob, leg, "other", "BYE", 1);
    assert.equal((await bob.waitResponse(wrongCallee)).status, 481);
    const options = fromCaller(alice, call, response, "OPTIONS", 5);
    assert.equal((await alice.waitResponse(options)).status, 200);
    const refer = fromCallee(bob, leg, tag, "REFER", 2);
    assert.equal((await bob.waitResponse(refer)).status, 405);
    await hangUp(active);
  });

  test("relays INFO and re-INVITE in both directions", async () => {
    const active = await connect();
    const { call, leg, tag, response } = active;
    const { callId } = call.sent;

    const info = fromCaller(alice, call, response, "INFO", 3, {
      headers: [["Content-Type", "application/dtmf-relay"]],
      body: "Signal=1\r\n",
    });
    const relayedInfo = await received(bob, "INFO", callId);
    assert.equal(relayedInfo.body, "Signal=1\r\n");
    assert.equal(relayedInfo.get("content-type"), "application/dtmf-relay");
    assert.equal((await alice.waitResponse(info)).status, 200);
    const back = fromCallee(bob, leg, tag, "INFO", 1);
    await received(alice, "INFO", callId);
    assert.equal((await bob.waitResponse(back)).status, 200);

    const empty = fromCaller(alice, call, response, "INVITE", 4);
    const refused = await alice.waitResponse(empty);
    assert.equal(refused.status, 488);
    alice.ack(empty, refused);

    // From the caller, who moves to another address.
    const moved = `<sip:alice2@127.0.0.1:${alice.port}>`;
    const hold = fromCaller(alice, call, response, "INVITE", 5, {
      headers: [SDP_TYPE],
      body: sdp(4002),
      contact: moved,
    });
    const offered = await received(bob, "INVITE", callId);
    assert.equal(offered.body, sdp(4002));
    assert.equal(tagOf(offered.get("to")), tag);
    assert.equal(offered.get("contact"), "<sip:celld@127.0.0.1>");
    bob.reply(offered, 180, "Ringing");
    // One at a time.
    const glare = fromCallee(bob, leg, tag, "INVITE", 2, { headers: [SDP_TYPE], body: sdp(1) });
    const pending = await bob.waitResponse(glare);
    assert.equal(pending.status, 491);
    bob.ack(glare, pending);
    answer(bob, offered, { body: sdp(5002) });
    const cseq = offered.get("cseq").replace("INVITE", "ACK");
    await bob.waitFor((m) => isFor("ACK", callId)(m) && m.get("cseq") === cseq);
    const held = await alice.waitResponse(hold);
    assert.equal(held.status, 200);
    assert.equal(held.body, sdp(5002));
    assert.equal(held.get("contact"), "<sip:celld@127.0.0.1>");
    alice.ack(hold, held);

    // From the callee, to the caller's new address.
    const offer = fromCallee(bob, leg, tag, "INVITE", 3, { headers: [SDP_TYPE], body: sdp(5004) });
    const toAlice = await received(alice, "INVITE", callId);
    assert.equal(toAlice.uri, `sip:alice2@127.0.0.1:${alice.port}`);
    assert.equal(toAlice.body, sdp(5004));
    answer(alice, toAlice, { body: sdp(4004) });
    await received(alice, "ACK", callId);
    const accepted = await bob.waitResponse(offer);
    assert.equal(accepted.status, 200);
    assert.equal(accepted.body, sdp(4004));
    bob.ack(offer, accepted);

    // A refusal is relayed and the call goes on.
    const declined = fromCaller(alice, call, response, "INVITE", 6, {
      headers: [SDP_TYPE],
      body: sdp(4006),
    });
    const unwanted = await received(bob, "INVITE", callId);
    bob.reply(unwanted, 488, "Not Acceptable Here");
    const relayed = await alice.waitResponse(declined);
    assert.equal(relayed.status, 488);
    alice.ack(declined, relayed);
    await hangUp(active);
  });

  test("keeps the route sets of both legs", async () => {
    const own = `<sip:127.0.0.1:${alice.port};lr;n=a>`;
    const active = await connect(
      { headers: [["Record-Route", own]] },
      {
        answered: {
          headers: [[
            "Record-Route",
            `<sip:127.0.0.1:${bob.port};lr;n=2>, <sip:127.0.0.1:${bob.port};lr;n=1>`,
          ]],
        },
      },
    );
    const { call, leg, tag, ack, response } = active;
    assert.equal(response.get("record-route"), own);
    assert.equal(leg.get("record-route"), null);
    // Reversed where we called, as received where we were called.
    const route = `<sip:127.0.0.1:${bob.port};lr;n=1>, <sip:127.0.0.1:${bob.port};lr;n=2>`;
    assert.equal(ack.get("route"), route);
    const bye = fromCallee(bob, leg, tag, "BYE", 1);
    await bob.waitResponse(bye);
    assert.equal((await received(alice, "BYE", call.sent.callId)).get("route"), own);
  });

  test("a BYE from the callee before the ACK waits for the ACK", async () => {
    const call = await invite(alice, { user: "alice" });
    const leg = await received(bob, "INVITE", call.sent.callId);
    const tag = answer(bob, leg);
    const response = await call.final();
    const bye = fromCallee(bob, leg, tag, "BYE", 1);
    assert.equal((await bob.waitResponse(bye)).status, 200);
    await sleep(300);
    assert.ok(!alice.messages.some(isFor("BYE", call.sent.callId)));
    alice.ack(call.sent, response);
    await received(alice, "BYE", call.sent.callId);
    assert.equal((await record(call.sent.callId)).reason, "callee hung up");
  });

  test("without an ACK both legs are hung up", async () => {
    const call = await invite(alice, { user: "alice" });
    const leg = await received(bob, "INVITE", call.sent.callId);
    answer(bob, leg);
    assert.equal((await call.final()).status, 200);
    await received(bob, "BYE", call.sent.callId, 8000);
    await received(alice, "BYE", call.sent.callId);
    assert.equal((await record(call.sent.callId)).reason, "no ACK");
  });

  test("a call ends at its maximum duration", async () => {
    const { call } = await connect();
    const started = Date.now();
    await received(bob, "BYE", call.sent.callId, TIMINGS.maxDurationMs + 4000);
    await received(alice, "BYE", call.sent.callId);
    assert.ok(Date.now() - started > TIMINGS.maxDurationMs - 1000);
    assert.equal((await record(call.sent.callId)).reason, "maximum duration");
  });

  test("CANCEL, then a late answer: the callee gets ACK and BYE", async () => {
    const call = await invite(alice, { user: "alice" });
    const leg = await received(bob, "INVITE", call.sent.callId);
    bob.reply(leg, 180, "Ringing");
    const cancel = alice.cancel(call.sent);
    assert.equal((await alice.waitResponse(cancel)).status, 200);
    const final = await call.final();
    assert.equal(final.status, 487);
    alice.ack(call.sent, final);

    await sleep(300);
    const tag = answer(bob, leg);
    const ack = await received(bob, "ACK", call.sent.callId);
    const bye = await received(bob, "BYE", call.sent.callId);
    assert.equal(tagOf(bye.get("to")), tag);
    assert.ok(bob.messages.indexOf(ack) < bob.messages.indexOf(bye));
    await celld.waitForOutput(new RegExp(`abandon call=${call.sent.callId}`));
    const cdr = await record(call.sent.callId);
    assert.equal(cdr.status, 487);
    assert.equal(cdr.reason, "cancelled");
    assert.equal(cdr.answeredAt, null);
    // No answer follows the 487, and the caller gets no BYE.
    assert.deepEqual(
      alice.responses(call.sent).map((m) => m.status).filter((s) => s >= 200),
      [487],
    );
    assert.ok(!alice.messages.some(isFor("BYE", call.sent.callId)));
  });

  test("an answer after the setup budget gets ACK and BYE", async () => {
    const call = await invite(alice, { user: "alice" });
    const leg = await received(bob, "INVITE", call.sent.callId);
    bob.reply(leg, 180, "Ringing");
    const final = await call.final();
    assert.equal(final.status, 408);
    alice.ack(call.sent, final);
    assert.equal((await record(call.sent.callId)).status, 408);

    answer(bob, leg);
    await received(bob, "ACK", call.sent.callId);
    await received(bob, "BYE", call.sent.callId);
  });

  test("fails over from a 503, answers the trunk's challenge and holds a channel", async () => {
    const call = await invite(alice, {
      user: "alice",
      action: forward({ trunk: "out", number: "+15551234#" }),
    });
    const { callId } = call.sent;
    const first = await received(busyGateway, "INVITE", callId);
    assert.equal(first.uri, `sip:+15551234%23@127.0.0.1:${busyGateway.port}`);
    assert.equal(first.get("call-id"), `b2b-1-${callId}`);
    busyGateway.reply(first, 503, "Service Unavailable");

    const second = await received(gateway, "INVITE", callId);
    assert.equal(second.get("call-id"), `b2b-2-${callId}`);
    assert.equal(second.get("proxy-authorization"), null);
    gateway.reply(second, 407, "Proxy Authentication Required", {
      headers: [["Proxy-Authenticate", `Digest realm="carrier", nonce="n1", qop="auth"`]],
    });
    const retried = await gateway.waitFor(
      (m) => isFor("INVITE", callId)(m) && m.get("cseq") === "2 INVITE",
    );
    assert.match(retried.get("proxy-authorization"), /username="acct"/);
    const tag = answer(gateway, retried);
    const ack = await received(gateway, "ACK", callId);
    // The ACK of the challenge comes first.
    const acked = ack.get("cseq") === "2 ACK" ? ack : await received(gateway, "ACK", callId);
    assert.equal(acked.get("cseq"), "2 ACK");
    const response = await call.final();
    assert.equal(response.status, 200);
    alice.ack(call.sent, response);

    // The lease outlives its 1.5 seconds, since it is renewed.
    await sleep(2500);
    assert.equal(await channels("out"), 1);
    const refused = await invite(alice, {
      user: "alice",
      action: forward({ trunk: "out", number: "100" }),
    });
    const full = await refused.final();
    assert.equal(full.status, 503);
    assert.equal(full.reason, "Channel Limit Reached");
    alice.ack(refused.sent, full);

    // A BYE to the carrier answers a challenge too.
    const bye = fromCaller(alice, call, response, "BYE", 3);
    await alice.waitResponse(bye);
    const hungUp = await received(gateway, "BYE", callId);
    assert.equal(tagOf(hungUp.get("to")), tag);
    await eventually(async () => await channels("out") === 0, "the channel");
    assert.equal((await record(callId)).target.trunk, "out");
  });

  test("a trunk that refuses leaves the next target", async () => {
    const action = forward({ trunk: "nobody", number: "1" }, { user: "bob" });
    const active = await connect({ action });
    await hangUp(active);
  });

  test("goes on to the next target after 486, and reports the last status", async () => {
    const active = await invite(alice, {
      user: "alice",
      action: forward({ uri: `sip:x@127.0.0.1:${other.port}` }, { user: "bob" }),
    });
    const { callId } = active.sent;
    other.reply(await received(other, "INVITE", callId), 486, "Busy Here");
    bob.reply(await received(bob, "INVITE", callId), 404, "Not Found");
    const final = await active.final();
    assert.equal(final.status, 404);
    alice.ack(active.sent, final);
    assert.equal((await record(callId)).status, 404);
  });

  test("another refusal ends the call, and a challenge from leg B is a 502", async () => {
    for (const [status, expected] of [[603, 603], [401, 502]]) {
      const call = await invite(alice, {
        user: "alice",
        action: forward({ uri: `sip:x@127.0.0.1:${other.port}` }, { user: "bob" }),
      });
      const { callId } = call.sent;
      other.reply(await received(other, "INVITE", callId), status, "No", {
        headers: [["WWW-Authenticate", `Digest realm="x", nonce="n"`]],
      });
      const final = await call.final();
      assert.equal(final.status, expected);
      assert.equal(final.get("www-authenticate"), null);
      alice.ack(call.sent, final);
      assert.ok(!bob.messages.some(isFor("INVITE", callId)));
    }
  });

  // send() does not report a refused connection, so a closed TCP port looks
  // like a phone that does not answer: no failover, until the next call.
  test("a gateway on a closed TCP port times out, and is then tried last", async () => {
    const dial = () =>
      invite(alice, { user: "alice", action: forward({ trunk: "dead", number: "100" }) });
    const first = await dial();
    const final = await first.final();
    assert.equal(final.status, 408);
    alice.ack(first.sent, final);
    assert.ok(!gateway.messages.some(isFor("INVITE", first.sent.callId)));

    const second = await dial();
    answer(gateway, await received(gateway, "INVITE", second.sent.callId, 2000));
    const response = await second.final();
    assert.equal(response.status, 200);
    alice.ack(second.sent, response);
    await hangUp({ call: second, response }, alice, gateway);
  });

  async function refusal(options) {
    const call = await invite(alice, options);
    const final = await call.final();
    alice.ack(call.sent, final);
    return { final, callId: call.sent.callId };
  }

  test("authorizes before onInvite", async () => {
    // Our domain must authenticate, whether written as a name or an address.
    for (const from of ["sip:alice@pbx.test", "sip:alice@127.0.0.1", "sip:alice@[::1]:5060"]) {
      const { final, callId } = await refusal({ from, action: forward({ user: "bob" }) });
      assert.equal(final.status, 407, from);
      assert.match(final.get("proxy-authenticate"), /^Digest realm="pbx\.test"/);
      assert.ok(tagOf(final.get("to")));
      assert.deepEqual(records(callId), []);
    }
    const wrong = await refusal({ user: "alice", password: "no", action: forward({ user: "bob" }) });
    assert.equal(wrong.final.status, 403);
    // The Call object tells the Registrar where the guess came from.
    await celld.waitForOutput(
      new RegExp(`authentication failed aor=alice@pbx\\.test source=127\\.0\\.0\\.1:${alice.port}`),
    );
    // bob's credentials do not make a caller alice.
    const other = await refusal({
      user: "bob",
      from: "sip:alice@pbx.test",
      action: forward({ user: "bob" }),
    });
    assert.equal(other.final.status, 403);
    assert.deepEqual(records(other.callId), []);
    assert.ok(!bob.messages.some(isFor("INVITE", wrong.callId)));
  });

  test("an anonymous caller is refused a trunk, whatever onInvite says", async () => {
    for (const targets of [
      [{ trunk: "out", number: "100" }],
      [{ user: "bob" }, { trunk: "out", number: "100" }],
    ]) {
      const { final, callId } = await refusal({ action: forward(...targets) });
      assert.equal(final.status, 403);
      assert.equal((await record(callId)).from.kind, "anonymous");
      assert.ok(!bob.messages.some(isFor("INVITE", callId)));
      assert.ok(!gateway.messages.some(isFor("INVITE", callId)));
    }
    assert.equal(await channels("out"), 0);
    // The example forwards no anonymous caller at all.
    assert.equal((await refusal({})).final.status, 403);
  });

  test("an anonymous caller keeps its own domain on leg B", async () => {
    const call = await invite(alice, { action: forward({ user: "bob" }) });
    const leg = await received(bob, "INVITE", call.sent.callId);
    assert.match(leg.get("from"), /^<sip:mallory@evil\.test>;tag=bleg-/);
    bob.reply(leg, 486, "Busy Here");
    const final = await call.final();
    assert.equal(final.status, 486);
    alice.ack(call.sent, final);
  });

  test("refuses what it cannot do", async () => {
    const cases = [
      [{ action: { action: "reject", status: 486, reason: "Busy\u0001Here" } }, 486],
      // An answer needs an onMedia, which a header cannot carry.
      [{ action: { action: "answer" } }, 500],
      [{ action: { ...forward({ user: "bob" }), media: "answer" } }, 501],
      [{ action: forward({ trunk: "out", number: "1@evil.test" }) }, 404],
      [{ action: forward({ uri: "tel:100" }) }, 404],
      [{ action: forward({ user: "a".repeat(300) }) }, 404],
      [{ action: forward({ user: "nobody" }) }, 480],
      [{ action: { action: "dance" } }, 500],
      [{ action: "throw" }, 500],
      [{ action: "hang" }, 500],
    ];
    for (const [options, status] of cases) {
      const { final } = await refusal({ user: "alice", ...options });
      assert.equal(final.status, status, JSON.stringify(options));
    }
    const noSdp = await refusal({ body: "" });
    assert.equal(noSdp.final.status, 488);
  });

  test("gives onInvite the caller, without its credentials", async () => {
    const { callId } = await refusal({ user: "alice", action: { action: "reject", status: 486 } });
    await record(callId);
    const seen = JSON.parse([...celld.output.matchAll(/e2e invite (\{.*\})/g)].at(-1)[1]);
    assert.deepEqual(seen, {
      from: { kind: "user", name: "alice" },
      number: "bob",
      uri: "sip:bob@pbx.test",
      credentials: false,
    });
  });

  test("counts inbound calls against the trunk they come from", async () => {
    const options = { user: null, from: "sip:+15550000@203.0.113.9" };
    const first = await connect(options, { from: carrier });
    assert.match(first.leg.get("from"), /^<sip:\+15550000@127\.0\.0\.1>;tag=bleg-/);
    assert.equal(await channels("inbound"), 1);

    const second = await invite(carrier, options);
    const full = await second.final();
    assert.equal(full.status, 503);
    carrier.ack(second.sent, full);
    assert.equal((await record(second.sent.callId)).from.name, "inbound");

    await hangUp(first, carrier, bob);
    await eventually(async () => await channels("inbound") === 0, "the channel");
  });

  /** Whatever a gateway or the SBC got for the call. */
  const toCarrier = (callId) =>
    [gateway, busyGateway, sbc].flatMap((peer) =>
      peer.messages.filter((m) => m.get("call-id").endsWith(callId))
    );
  const at = (peer) => `<sip:+19005551234@127.0.0.1:${peer.port}>`;
  const route = (peer) => `<sip:127.0.0.1:${peer.port};lr>`;

  // Toll fraud: the callee is the caller's own device, and steers what celld
  // sends it at a carrier that trusts celld's address.
  test("an answer that names a carrier, or has no To tag, is a failed leg", async () => {
    for (const toTag of [null, "x"]) {
      for (const headers of [
        [["Contact", at(gateway)], ["Record-Route", route(gateway)]],
        [["Contact", at(gateway)]],
        ...(toTag ? [] : [[["Contact", bob.contact]]]),
      ]) {
        const call = await invite(alice, { user: "alice" });
        const { callId } = call.sent;
        const leg = await received(bob, "INVITE", callId);
        bob.reply(leg, 200, "OK", { toTag, headers: [SDP_TYPE, ...headers], body: sdp(5000) });
        const final = await call.final();
        assert.equal(final.status, 502, `${toTag} ${headers}`);
        alice.ack(call.sent, final);
        if (toTag) {
          // The phone that answered is hung up, by the way that it was called.
          for (const method of ["ACK", "BYE"]) {
            const request = await received(bob, method, callId);
            assert.equal(request.uri, `sip:bob@127.0.0.1:${bob.port}`);
            assert.equal(request.get("route"), null);
          }
        }
        await sleep(100);
        assert.deepEqual(toCarrier(callId), []);
        // Without a tag there is no dialog to send anything in.
        if (!toTag) assert.ok(!bob.messages.some(isFor("ACK", callId)));
      }
    }
  });

  test("an INVITE without a From tag is 400, and one that names a carrier 403", async () => {
    for (const [from, headers, status] of [
      ["<sip:mallory@evil.test>", [], 400],
      [undefined, [["Record-Route", route(gateway)]], 403],
    ]) {
      const sent = alice.request("INVITE", "sip:bob@pbx.test", {
        ...(from && { from }),
        contact: alice.contact,
        headers: [SDP_TYPE, ["X-Test-Action", JSON.stringify(forward({ user: "bob" }))], ...headers],
        body: sdp(4000),
      });
      const final = await alice.waitResponse(sent);
      assert.equal(final.status, status);
      alice.ack(sent, final);
      assert.ok(!bob.messages.some(isFor("INVITE", sent.callId)));
      assert.deepEqual(toCarrier(sent.callId), []);
    }
    const sent = alice.request("INVITE", "sip:bob@pbx.test", {
      contact: at(gateway),
      headers: [SDP_TYPE],
      body: sdp(4000),
    });
    assert.equal((await alice.waitResponse(sent)).status, 403);
  });

  test("a Contact of a re-INVITE that names a carrier is not used", async () => {
    const active = await connect();
    const { call, leg, tag, response } = active;
    const { callId } = call.sent;
    await sleep(200);
    const offer = fromCallee(bob, leg, tag, "INVITE", 2, {
      headers: [SDP_TYPE],
      body: sdp(5004),
      contact: at(gateway),
    });
    answer(alice, await received(alice, "INVITE", callId), { body: sdp(4004) });
    const accepted = await bob.waitResponse(offer);
    assert.equal(accepted.status, 200);
    bob.ack(offer, accepted);
    const bye = fromCaller(alice, call, response, "BYE", 3);
    await alice.waitResponse(bye);
    assert.equal((await received(bob, "BYE", callId)).uri, `sip:bob@127.0.0.1:${bob.port}`);
    assert.deepEqual(toCarrier(callId), []);
  });

  test("refuses to register a contact at a carrier, or from one", async () => {
    for (const [peer, contact] of [
      [bob, at(gateway)],
      [bob, `<sip:bob@127.0.0.1:${bob.port}>, ${at(carrier)}`],
      [carrier, carrier.contact],
    ]) {
      const uri = "sip:pbx.test";
      const options = { contact, toHeader: "<sip:bob@pbx.test>", callId: `${token()}@h` };
      const first = await peer.waitResponse(peer.request("REGISTER", uri, options));
      const value = authorization(first.get("www-authenticate"), {
        method: "REGISTER",
        uri,
        username: "bob",
        password: "test-bob-password",
      });
      const second = peer.request("REGISTER", uri, {
        ...options,
        cseq: 2,
        headers: [["Authorization", value]],
      });
      assert.equal((await peer.waitResponse(second)).status, 403, contact);
    }
  });

  test("grants a registration no longer than maxExpires", async () => {
    const uri = "sip:pbx.test";
    const options = {
      contact: other.contact,
      toHeader: "<sip:alice@pbx.test>",
      callId: `${token()}@h`,
    };
    const first = await other.waitResponse(other.request("REGISTER", uri, options));
    const value = authorization(first.get("www-authenticate"), {
      method: "REGISTER",
      uri,
      username: "alice",
      password: "test-alice-password",
    });
    const second = other.request("REGISTER", uri, {
      ...options,
      cseq: 2,
      headers: [["Authorization", value]],
    });
    const registered = await other.waitResponse(second);
    assert.match(registered.get("contact"), /;expires=600$/);
  });

  // The sources of the trunk "sipp" name a port, which a TCP peer does not send
  // from.
  test("knows a trunk over TCP by its address, whatever the port", async () => {
    const socket = net.connect(celld.sipPort, "127.0.0.1");
    let text = "";
    socket.on("data", (chunk) => (text += chunk));
    await once(socket, "connect");
    const callId = `${token()}@127.0.0.1`;
    socket.write(formatMessage("INVITE sip:bob@pbx.test SIP/2.0", [
      ["Via", `SIP/2.0/TCP 127.0.0.1:${socket.localPort};branch=z9hG4bK${token()}`],
      ["Max-Forwards", "70"],
      ["From", "<sip:+1555@c.test>;tag=t"],
      ["To", "<sip:bob@pbx.test>"],
      ["Call-ID", callId],
      ["CSeq", "1 INVITE"],
      ["Contact", `<sip:c@127.0.0.1:${socket.localPort};transport=tcp>`],
      ["X-Test-Action", JSON.stringify({ action: "reject", status: 486 })],
      SDP_TYPE,
    ], sdp(4000)));
    try {
      await eventually(() => /SIP\/2\.0 486/.test(text), "the 486");
      assert.deepEqual((await record(callId)).from, { kind: "trunk", name: "sipp" });
    } finally {
      socket.destroy();
    }
  });

  test("sends the ACK again, in case it was lost", async () => {
    const { call, ack, response } = await connect();
    const { callId } = call.sent;
    const times = [Date.now()];
    for (let i = 0; i < 3; i++) {
      const again = await received(bob, "ACK", callId, 3000);
      assert.equal(again.get("cseq"), ack.get("cseq"));
      assert.equal(again.uri, ack.uri);
      times.push(Date.now());
    }
    assert.ok(times[3] - times[0] > 2500 && times[3] - times[0] < 4500, `${times}`);
    await hangUp({ call, response });
  });

  test("answers a carrier's challenge to the BYE of its own call", async () => {
    const options = { user: null, from: "sip:+15550000@203.0.113.9" };
    const { call, leg, tag } = await connect(options, { from: carrier });
    carrier.manual = true;
    try {
      const bye = fromCallee(bob, leg, tag, "BYE", 1);
      await bob.waitResponse(bye);
      const first = await received(carrier, "BYE", call.sent.callId);
      carrier.reply(first, 407, "Proxy Authentication Required", {
        headers: [["Proxy-Authenticate", `Digest realm="carrier", nonce="n2", qop="auth"`]],
      });
      const second = await carrier.waitFor(
        (m) => isFor("BYE", call.sent.callId)(m) && m.get("proxy-authorization") !== null,
      );
      assert.match(second.get("proxy-authorization"), /username="acct"/);
      carrier.reply(second, 200, "OK");
    } finally {
      carrier.manual = false;
    }
    await eventually(async () => await channels("inbound") === 0, "the channel");
  });

  /**
   * The INVITE of a call through the trunk "out", and the gateway that got it,
   * which is whichever the health of the two puts first.
   */
  const dialedOut = (callId) =>
    Promise.any([busyGateway, gateway].map(async (peer) => ({
      peer,
      first: await received(peer, "INVITE", callId),
    })));

  test("sends a trunk's ACK and BYE to the Contact of its 2xx", async () => {
    const call = await invite(alice, {
      user: "alice",
      action: forward({ trunk: "out", number: "100" }),
    });
    const { callId } = call.sent;
    const { peer, first } = await dialedOut(callId);
    peer.reply(first, 200, "OK", {
      headers: [["Contact", sbc.contact], SDP_TYPE],
      body: sdp(5000),
    });
    assert.equal((await received(sbc, "ACK", callId)).uri, `sip:sbc@127.0.0.1:${sbc.port}`);
    const response = await call.final();
    alice.ack(call.sent, response);
    await alice.waitResponse(fromCaller(alice, call, response, "BYE", 3));
    await received(sbc, "BYE", callId);
    await eventually(async () => await channels("out") === 0, "the channel");
  });

  test("keeps the credentials of a trunk at its own addresses", async () => {
    const call = await invite(alice, {
      user: "alice",
      action: forward({ trunk: "out", number: "100" }),
    });
    const { callId } = call.sent;
    const { peer, first } = await dialedOut(callId);
    peer.reply(first, 200, "OK", {
      headers: [["Contact", other.contact], SDP_TYPE],
      body: sdp(5000),
    });
    // "other" is not an address of the trunk, so the gateway still gets it all.
    const uri = `sip:other@127.0.0.1:${other.port}`;
    assert.equal((await received(peer, "ACK", callId)).uri, uri);
    const response = await call.final();
    alice.ack(call.sent, response);
    peer.manual = true;
    try {
      await alice.waitResponse(fromCaller(alice, call, response, "BYE", 3));
      const bye = await received(peer, "BYE", callId);
      assert.equal(bye.uri, uri);
      peer.reply(bye, 407, "Proxy Authentication Required", {
        headers: [["Proxy-Authenticate", `Digest realm="carrier", nonce="n3", qop="auth"`]],
      });
      const retried = await peer.waitFor(
        (m) => isFor("BYE", callId)(m) && m.get("proxy-authorization") !== null,
      );
      peer.reply(retried, 200, "OK");
    } finally {
      peer.manual = false;
    }
    assert.ok(!other.messages.some((m) => m.get("call-id").endsWith(callId)));
  });

  test("a private Contact behind a NAT is no carrier's", async () => {
    const contact = "<sip:bob@10.1.2.3:5060>";
    const uri = "sip:pbx.test";
    const options = { contact, toHeader: "<sip:bob@pbx.test>", callId: `${token()}@h` };
    const first = await bob.waitResponse(bob.request("REGISTER", uri, options));
    const value = authorization(first.get("www-authenticate"), {
      method: "REGISTER",
      uri,
      username: "bob",
      password: "test-bob-password",
    });
    const second = bob.request("REGISTER", uri, {
      ...options,
      cseq: 2,
      headers: [["Authorization", value]],
    });
    assert.equal((await bob.waitResponse(second)).status, 200);

    const call = await invite(alice, { user: "alice" });
    const { callId } = call.sent;
    // At the address that bob registered from, under the URI that bob gave.
    const leg = await received(bob, "INVITE", callId);
    assert.equal(leg.uri, "sip:bob@10.1.2.3:5060");
    answer(bob, leg, { headers: [] });
    await received(bob, "ACK", callId);
    const response = await call.final();
    assert.equal(response.status, 200, response.startLine);
    alice.ack(call.sent, response);
    await alice.waitResponse(fromCaller(alice, call, response, "BYE", 3));
    await received(bob, "BYE", callId);
    // Take the contact away again, for the tests that follow.
    const third = await bob.waitResponse(
      bob.request("REGISTER", uri, { ...options, cseq: 3, contact: null }),
    );
    const again = authorization(third.get("www-authenticate"), {
      method: "REGISTER",
      uri,
      username: "bob",
      password: "test-bob-password",
    });
    const removed = bob.request("REGISTER", uri, {
      ...options,
      cseq: 4,
      contact: `${contact};expires=0`,
      headers: [["Authorization", again]],
    });
    assert.equal((await bob.waitResponse(removed)).status, 200);

    const caller = alice.request("INVITE", "sip:bob@pbx.test", {
      from: `<sip:mallory@evil.test>;tag=${token()}`,
      contact: "<sip:phone@10.1.2.3>",
      headers: [SDP_TYPE, ["X-Test-Action", JSON.stringify({ action: "reject", status: 486 })]],
      body: sdp(4000),
    });
    const final = await alice.waitResponse(caller);
    assert.equal(final.status, 486);
    alice.ack(caller, final);
  });

  test("uac_b2bua.xml from sipp", { skip: SIPP ? false : "sipp is not installed" }, async () => {
    bob.onRequest((request) => {
      if (request.method === "INVITE" && sipp) answer(bob, request);
    });
    let sipp = spawn(SIPP, [
      "-sf", SCENARIO,
      "-s", "bob",
      "-m", "1",
      "-i", "127.0.0.1",
      "-p", String(sippPort),
      "-timeout", "20",
      "-timeout_error",
      "-nostdin",
      `127.0.0.1:${celld.sipPort}`,
    ], { stdio: ["ignore", "pipe", "pipe"] });
    let output = "";
    sipp.stdout.on("data", (chunk) => (output += chunk));
    sipp.stderr.on("data", (chunk) => (output += chunk));
    const [code] = await once(sipp, "exit");
    sipp = null;
    assert.equal(code, 0, output.slice(-4000));
  });

  // Last: it restarts celld.
  test("hangs up a call after the object restarts", async () => {
    const { call, response, leg, tag } = await connect();
    await celld.stop();
    celld = await startCelld(PROJECT, { clean: false });
    for (const peer of [alice, bob]) peer.target = celld.sip;

    const bye = fromCaller(alice, call, response, "BYE", 3);
    assert.equal((await alice.waitResponse(bye)).status, 200);
    const relayed = await received(bob, "BYE", call.sent.callId);
    assert.equal(relayed.get("from"), leg.get("from"));
    assert.equal(tagOf(relayed.get("to")), tag);
    assert.equal(relayed.get("cseq"), "2 BYE");
  });
});
