// Anchored, answered and transferred calls, with real RTP between fake phones.
import assert from "node:assert/strict";
import { rm, writeFile } from "node:fs/promises";
import { after, before, describe, test } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { startCelld } from "./celld.js";
import { authorization, Peer, token } from "./peer.js";
import { mediaOf, PCMA, PCMU, RtpPeer, sdp } from "./rtp.js";

const PROJECT = fileURLToPath(new URL("./fixture", import.meta.url));
const DEV_VARS = fileURLToPath(new URL("./fixture/.dev.vars", import.meta.url));
const SDP_TYPE = ["Content-Type", "application/sdp"];
// A media check each second, so that the restart test need not wait 30.
const TIMINGS = { setupTimeoutMs: 6_000, mediaCheckMs: 1_000 };
const tagOf = (value) => /;tag=([^;>]+)/.exec(value)?.[1];

/** A fake phone, with its SIP and its RTP ports. It accepts BYE and INFO by itself. */
async function phone(name) {
  const [peer, rtp] = await Promise.all([Peer.open(), RtpPeer.open()]);
  peer.name = name;
  peer.rtp = rtp;
  peer.contact = `<sip:${name}@127.0.0.1:${peer.port}>`;
  peer.uri = `sip:${name}@127.0.0.1:${peer.port}`;
  peer.onRequest((request) => {
    if (["BYE", "INFO"].includes(request.method)) peer.reply(request, 200, "OK");
  });
  return peer;
}

describe("media", () => {
  let celld;
  let alice; // calls
  let bob; // is registered, and answers
  let carol; // is transferred to
  let gateway; // of the trunk "out"
  let phones;

  before(async () => {
    phones = [alice, bob, carol, gateway] = await Promise.all(
      ["alice", "bob", "carol", "gateway"].map(phone),
    );
    const trunks = [{
      name: "out",
      gateways: [{ host: "127.0.0.1", port: gateway.port }],
      maxChannels: 2,
      probeIntervalMs: 600_000,
    }];
    await writeFile(
      DEV_VARS,
      `E2E_TRUNKS='${JSON.stringify(trunks)}'\nE2E_CALL='${JSON.stringify(TIMINGS)}'\n`,
    );
    celld = await startCelld(PROJECT);
    for (const peer of phones) peer.target = celld.sip;
    await register(bob, "bob");
  });

  after(async () => {
    await celld?.stop();
    for (const peer of phones ?? []) {
      await peer.close();
      await peer.rtp.close();
    }
    await rm(DEV_VARS, { force: true });
  });

  async function register(peer, user) {
    const uri = "sip:pbx.test";
    const options = {
      callId: `${token()}@127.0.0.1`,
      contact: peer.contact,
      toHeader: `<sip:${user}@pbx.test>`,
    };
    const first = await peer.waitResponse(peer.request("REGISTER", uri, options));
    const value = authorization(first.get("www-authenticate"), {
      method: "REGISTER",
      uri,
      username: user,
      password: `test-${user}-password`,
    });
    const headers = [["Authorization", value]];
    const second = peer.request("REGISTER", uri, { ...options, cseq: 2, headers });
    assert.equal((await peer.waitResponse(second)).status, 200);
  }

  async function rpc(target, method, ...args) {
    const response = await fetch(`http://127.0.0.1:${celld.httpPort}/`, {
      method: "POST",
      body: JSON.stringify({ ...target, method, args }),
    });
    assert.equal(response.status, 200, await response.clone().text());
    return response.json();
  }

  const channels = async () => (await rpc({ trunk: "out" }, "status")).channels;
  const transfer = ({ call }, target) => rpc({ call: call.sent.callId }, "transfer", target);

  async function eventually(check, what, timeoutMs = 10_000) {
    const deadline = Date.now() + timeoutMs;
    for (;;) {
      const value = await check();
      if (value) return value;
      assert.ok(Date.now() < deadline, `timed out waiting for ${what}`);
      await sleep(50);
    }
  }

  const records = (callId) =>
    [...celld.output.matchAll(/e2e cdr (\{.*?\}) e2e-end/g)]
      .map(([, json]) => JSON.parse(json))
      .filter((cdr) => cdr.callId === callId);
  const record = (callId) => eventually(() => records(callId)[0], `the CDR of ${callId}`);

  const isFor = (method, callId) => (m) =>
    m.method === method && m.get("call-id").endsWith(callId);
  const received = (peer, method, callId, timeoutMs = 5000) =>
    peer.waitFor(isFor(method, callId), { timeoutMs });

  /**
   * Send alice's INVITE, or with `user: null` an anonymous one, and answer the
   * challenge. `final()` is the final response.
   */
  async function invite({ user = "alice", to = "sip:bob@pbx.test", action, body } = {}) {
    const headers = [
      ...(action ? [["X-Test-Action", JSON.stringify(action)]] : []),
      SDP_TYPE,
    ];
    const options = {
      callId: `${token()}@127.0.0.1`,
      from: `<${user ? `sip:${user}@pbx.test` : "sip:mallory@evil.test"}>;tag=${token()}`,
      contact: alice.contact,
      headers,
      body: body ?? sdp(alice.rtp.port),
    };
    let sent = alice.request("INVITE", to, options);
    if (user) {
      const challenged = await alice.waitResponse(sent);
      assert.equal(challenged.status, 407, challenged.startLine);
      alice.ack(sent, challenged);
      const value = authorization(challenged.get("proxy-authenticate"), {
        method: "INVITE",
        uri: to,
        username: user,
        password: `test-${user}-password`,
      });
      sent = alice.request("INVITE", to, {
        ...options,
        cseq: 2,
        headers: [...headers, ["Proxy-Authorization", value]],
      });
    }
    return {
      sent,
      final: (timeoutMs = 10_000) => alice.waitResponse(sent, undefined, { timeoutMs }),
    };
  }

  const answer = (peer, request, { tag = token(), body = sdp(peer.rtp.port) } = {}) => {
    peer.reply(request, 200, "OK", {
      toTag: tag,
      headers: [["Contact", peer.contact], SDP_TYPE],
      body,
    });
    return tag;
  };

  const anchored = (...targets) => ({
    action: "forward",
    media: "anchor",
    targets: targets.length ? targets : [{ user: "bob" }],
  });

  /** An anchored call from alice to bob, up to and past the ACK. */
  async function connect({ action = anchored(), user = "alice" } = {}) {
    const call = await invite({ action, user });
    const leg = await received(bob, "INVITE", call.sent.callId);
    const tag = answer(bob, leg);
    await received(bob, "ACK", call.sent.callId);
    const response = await call.final();
    assert.equal(response.status, 200, response.startLine);
    alice.ack(call.sent, response);
    await sleep(200);
    return {
      call,
      leg,
      tag,
      response,
      // Where each phone is told to send its audio.
      toA: mediaOf(response.body),
      toB: mediaOf(leg.body),
    };
  }

  /** An answered call, with what `onMedia` names. */
  async function answered(onMedia, { user = "alice" } = {}) {
    const call = await invite({
      to: "sip:100@pbx.test",
      user,
      body: sdp(alice.rtp.port, { dtmf: true }),
      action: { action: "answer", media: {}, onMedia },
    });
    const response = await call.final();
    assert.equal(response.status, 200, response.startLine);
    alice.ack(call.sent, response);
    return { call, response, toA: mediaOf(response.body) };
  }

  /** Audio passes unchanged both ways between alice and `peer`. */
  async function talk({ toA, toB }, peer = bob) {
    const there = await alice.rtp.speakUntilHeard(toA, peer.rtp);
    const back = await peer.rtp.speakUntilHeard(toB, alice.rtp);
    assert.deepEqual([there.payloadType, back.payloadType], [PCMU, PCMU]);
  }

  const fromAlice = ({ call, response }, method, cseq, extra = {}) =>
    alice.request(method, "sip:celld@127.0.0.1", {
      callId: call.sent.callId,
      cseq,
      from: call.sent.from,
      toHeader: response.get("to"),
      contact: alice.contact,
      ...extra,
    });

  /** A request from the phone that answered `leg` with `tag`. */
  const fromCallee = (peer, { leg, tag }, method, cseq, extra = {}) =>
    peer.request(method, "sip:celld@127.0.0.1", {
      callId: leg.get("call-id"),
      cseq,
      from: `${leg.get("to")};tag=${tag}`,
      toHeader: leg.get("from"),
      contact: peer.contact,
      ...extra,
    });

  async function reinvite(active, cseq, options) {
    const sent = fromAlice(active, "INVITE", cseq, {
      headers: [SDP_TYPE],
      body: sdp(alice.rtp.port, options),
    });
    const response = await alice.waitResponse(sent);
    assert.equal(response.status, 200, response.startLine);
    alice.ack(sent, response);
    return response;
  }

  /** The caller hangs up, and `other` is sent a BYE. */
  async function hangUp(active, other = bob) {
    const bye = fromAlice(active, "BYE", 100);
    assert.equal((await alice.waitResponse(bye)).status, 200);
    await received(other, "BYE", active.call.sent.callId);
  }

  /** What `peer` got never went back in time, as far as each sender goes. */
  function forwardOnly(peer) {
    const last = new Map();
    for (const { ssrc, timestamp } of peer.rtp.packets) {
      const step = last.has(ssrc) ? (timestamp - last.get(ssrc)) | 0 : 0;
      assert.ok(step >= 0, `${peer.name} got a timestamp ${-step} samples in the past`);
      last.set(ssrc, timestamp);
    }
  }

  const noBye = (peer, { call }) => assert.ok(!peer.messages.some(isFor("BYE", call.sent.callId)));

  test("anchors the audio of a call, with an SDP of its own for each leg", async () => {
    const active = await connect();
    const { toA, toB, response, leg } = active;
    for (const [body, other] of [[response.body, bob], [leg.body, alice]]) {
      assert.notEqual(mediaOf(body).port, other.rtp.port);
      assert.equal(mediaOf(body).protocol, "RTP/AVP");
    }
    assert.notEqual(toA.port, toB.port);
    await talk(active);

    await hangUp(active);
    // The bridge is gone with the call.
    await sleep(200);
    assert.equal(await alice.rtp.speakFor(toA, bob.rtp, 200), 0);
    assert.equal((await record(active.call.sent.callId)).reason, "caller hung up");
  });

  test("a re-INVITE changes that leg only, and the audio goes on", async () => {
    const active = await connect();
    const { call, toA, toB } = active;
    const invites = () => bob.messages.filter(isFor("INVITE", call.sent.callId)).length;

    // Hold: nothing reaches alice.
    const held = await reinvite(active, 3, { direction: "sendonly" });
    assert.match(held.body, /a=recvonly/);
    assert.equal(mediaOf(held.body).port, toA.port);
    assert.equal(await bob.rtp.speakFor(toB, alice.rtp, 200), 0);
    await reinvite(active, 4);
    await talk(active);

    // To another codec, which the bridge then transcodes, and back.
    const changed = await reinvite(active, 5, { codecs: [PCMA] });
    assert.equal(mediaOf(changed.body).payloadTypes[0], PCMA);
    for (const [from, to, listener, sends, gets] of [
      [alice, toA, bob, PCMA, PCMU],
      [bob, toB, alice, PCMU, PCMA],
    ]) {
      const before = listener.rtp.packets.length;
      await eventually(async () => {
        from.rtp.send(to, Buffer.alloc(160, 0x2a), sends);
        await sleep(20);
        return listener.rtp.packets.slice(before).some(({ payloadType, payload }) =>
          payloadType === gets && payload.length === 160 &&
          // Neither encoding of silence.
          !payload.every((byte) => [0xff, 0x7f, 0xd5].includes(byte))
        );
      }, `transcoded audio at ${listener.name}`);
    }
    await alice.rtp.speakFor(toA, bob.rtp, 500);
    await bob.rtp.speakFor(toB, alice.rtp, 500);
    await reinvite(active, 6);
    await talk(active);
    forwardOnly(alice);
    forwardOnly(bob);
    assert.equal(invites(), 1);

    // The callee moves to another port.
    const moved = await RtpPeer.open();
    const offer = fromCallee(bob, active, "INVITE", 1, {
      headers: [SDP_TYPE],
      body: sdp(moved.port),
    });
    const accepted = await bob.waitResponse(offer);
    assert.equal(accepted.status, 200);
    assert.equal(mediaOf(accepted.body).port, toB.port);
    bob.ack(offer, accepted);
    await alice.rtp.speakUntilHeard(toA, moved);
    await moved.close();

    // One that cannot be met leaves the call as it was.
    const refused = fromAlice(active, "INVITE", 7, {
      headers: [SDP_TYPE],
      body: sdp(alice.rtp.port).replace("RTP/AVP 0", "RTP/AVP 18").replace(/a=rtpmap.*\r\n/, ""),
    });
    const no = await alice.waitResponse(refused);
    assert.equal(no.status, 488);
    alice.ack(refused, no);
    noBye(alice, active);
    await hangUp(active);
  });

  test("an RTCP BYE ends the call, with a BYE to both", async () => {
    const active = await connect();
    const { callId } = active.call.sent;
    await talk(active);
    alice.rtp.bye(active.toA);
    await received(alice, "BYE", callId);
    await received(bob, "BYE", callId);
    assert.equal((await record(callId)).reason, "media closed: remote_bye");
  });

  test("refuses an offer or an answer that it cannot use", async () => {
    const none = await invite({
      action: anchored(),
      body: "v=0\r\no=- 1 1 IN IP4 127.0.0.1\r\ns=-\r\nc=IN IP4 127.0.0.1\r\nt=0 0\r\n" +
        "m=audio 4000 RTP/AVP 18\r\n",
    });
    const refused = await none.final();
    assert.equal(refused.status, 488);
    alice.ack(none.sent, refused);
    assert.ok(!bob.messages.some(isFor("INVITE", none.sent.callId)));

    const call = await invite({ action: anchored() });
    const { callId } = call.sent;
    answer(bob, await received(bob, "INVITE", callId), { body: "v=0\r\n" });
    await received(bob, "ACK", callId);
    await received(bob, "BYE", callId);
    const final = await call.final();
    assert.equal(final.status, 502);
    alice.ack(call.sent, final);
  });

  test("CANCEL during an anchored setup: the late callee gets ACK and BYE", async () => {
    const call = await invite({ action: anchored() });
    const { callId } = call.sent;
    const leg = await received(bob, "INVITE", callId);
    bob.reply(leg, 180, "Ringing");
    assert.equal((await alice.waitResponse(alice.cancel(call.sent))).status, 200);
    const final = await call.final();
    assert.equal(final.status, 487);
    alice.ack(call.sent, final);
    answer(bob, leg);
    await received(bob, "ACK", callId);
    await received(bob, "BYE", callId);
    assert.equal((await record(callId)).reason, "cancelled");
  });

  test("answers a call and hands the audio to onMedia", async () => {
    const active = await answered("echo");
    const { call, toA } = active;
    const { callId } = call.sent;
    const hear = async () => {
      const before = alice.rtp.packets.length;
      await eventually(async () => {
        alice.rtp.send(toA, Buffer.alloc(160, 0x2a));
        await sleep(20);
        return alice.rtp.packets.slice(before).some(({ payload }) => payload[0] === 0x2a);
      }, "the echo");
    };
    await hear();
    const info = fromAlice(active, "INFO", 3);
    assert.equal((await alice.waitResponse(info)).status, 200);
    // A re-INVITE, with no other leg to tell.
    await reinvite(active, 4);
    await hear();
    const bye = fromAlice(active, "BYE", 5);
    assert.equal((await alice.waitResponse(bye)).status, 200);
    assert.equal((await record(callId)).target, null);
    await sleep(200);
    const before = alice.rtp.packets.length;
    alice.rtp.send(toA, Buffer.alloc(160, 0x2a));
    await sleep(200);
    assert.equal(alice.rtp.packets.length, before);
  });

  test("the example's echo number plays back what it hears", async () => {
    const call = await invite({ to: "sip:echo@pbx.test" });
    const response = await call.final();
    assert.equal(response.status, 200, response.startLine);
    alice.ack(call.sent, response);
    const toA = mediaOf(response.body);
    await alice.rtp.speakUntilHeard(toA, alice.rtp);
    const bye = fromAlice({ call, response }, "BYE", 3);
    assert.equal((await alice.waitResponse(bye)).status, 200);
  });

  test("transfers an anchored call over RPC, and ends it from the new phone", async () => {
    const active = await connect();
    const { callId } = active.call.sent;
    await talk(active);

    const result = transfer(active, { uri: carol.uri });
    const leg = await received(carol, "INVITE", callId);
    assert.match(leg.get("from"), /^<sip:alice@pbx\.test>;tag=bleg-/);
    assert.notEqual(mediaOf(leg.body).port, active.toB.port);
    // The call is as it was while carol rings, and takes no other change.
    carol.reply(leg, 180, "Ringing");
    await talk(active);
    assert.deepEqual(await transfer(active, { uri: gateway.uri }), {
      ok: false,
      status: 491,
      reason: "Request Pending",
    });
    const pending = fromAlice(active, "INVITE", 3, {
      headers: [SDP_TYPE],
      body: sdp(alice.rtp.port),
    });
    const busy = await alice.waitResponse(pending);
    assert.equal(busy.status, 491);
    alice.ack(pending, busy);

    // Enough audio that going back over it would show.
    await bob.rtp.speakFor(active.toB, alice.rtp, 1_000);
    const tag = answer(carol, leg);
    await received(carol, "ACK", callId);
    assert.deepEqual(await result, { ok: true });
    await received(bob, "BYE", callId);
    noBye(alice, active);
    const toC = { toA: active.toA, toB: mediaOf(leg.body) };
    await talk(toC, carol);
    // Alice hears carol from the same source, later than she heard bob.
    forwardOnly(alice);
    assert.equal(await alice.rtp.speakFor(active.toA, bob.rtp, 200), 0);

    const bye = fromCallee(carol, { leg, tag }, "BYE", 1);
    assert.equal((await carol.waitResponse(bye)).status, 200);
    await received(alice, "BYE", callId);
    const cdr = await record(callId);
    assert.equal(cdr.reason, "callee hung up");
    assert.equal(cdr.target.uri, carol.uri);
    assert.ok(!gateway.messages.some(isFor("INVITE", callId)));
  });

  test("a transfer that fails leaves the call up, however often", async () => {
    const active = await connect();
    const { callId } = active.call.sent;
    const inviteFrom = (cseq) =>
      carol.waitFor((m) => isFor("INVITE", callId)(m) && m.get("call-id") === cseq);
    let attempt = 1;
    // More times than a cell may have media sessions.
    for (let i = 0; i < 10; i++) {
      const result = transfer(active, { uri: carol.uri });
      carol.reply(await inviteFrom(`b2b-${++attempt}-${callId}`), 486, "Busy Here");
      assert.deepEqual(await result, { ok: false, status: 486, reason: "Busy Here" });
    }
    // An answer that cannot be used is hung up.
    const unusable = transfer(active, { uri: carol.uri });
    answer(carol, await inviteFrom(`b2b-${++attempt}-${callId}`), { body: "v=0\r\n" });
    assert.equal((await unusable).status, 502);
    await received(carol, "BYE", callId);
    // So is a target that dialing would not take.
    assert.equal((await transfer(active, { uri: "tel:100" })).status, 404);
    assert.equal((await transfer(active, { user: "nobody" })).status, 480);

    await talk(active);
    noBye(alice, active);
    noBye(bob, active);

    const result = transfer(active, { uri: carol.uri });
    const leg = await inviteFrom(`b2b-${++attempt}-${callId}`);
    answer(carol, leg);
    assert.deepEqual(await result, { ok: true });
    await talk({ toA: active.toA, toB: mediaOf(leg.body) }, carol);
    await hangUp(active, carol);
  });

  test("a target whose media closes before it is bridged does not end the call", async () => {
    const active = await connect();
    const { callId } = active.call.sent;
    const result = transfer(active, { uri: carol.uri });
    const leg = await received(carol, "INVITE", callId);
    carol.rtp.bye(mediaOf(leg.body));
    await sleep(300);
    answer(carol, leg);
    assert.equal((await result).status, 502);
    await received(carol, "BYE", callId);
    await talk(active);
    noBye(alice, active);
    await hangUp(active);
  });

  test("the caller hangs up while a transfer rings", async () => {
    const active = await connect();
    const { callId } = active.call.sent;
    const result = transfer(active, { uri: carol.uri });
    const leg = await received(carol, "INVITE", callId);
    await hangUp(active);
    answer(carol, leg);
    await received(carol, "ACK", callId);
    await received(carol, "BYE", callId);
    assert.equal((await result).ok, false);
    assert.equal(records(callId).length, 1);
  });

  test("goes on when the old party hangs up while a transfer rings", async () => {
    const active = await connect();
    const { callId } = active.call.sent;
    const result = transfer(active, { uri: carol.uri });
    const leg = await received(carol, "INVITE", callId);
    const bye = fromCallee(bob, active, "BYE", 1);
    assert.equal((await bob.waitResponse(bye)).status, 200);
    bob.rtp.bye(active.toB);
    await sleep(1500); // past a media check
    noBye(alice, active);
    answer(carol, leg);
    assert.deepEqual(await result, { ok: true });
    await talk({ toA: active.toA, toB: mediaOf(leg.body) }, carol);
    noBye(alice, active);
    await hangUp(active, carol);
  });

  test("ends the call when a transfer fails after the old party has hung up", async () => {
    const active = await connect();
    const { callId } = active.call.sent;
    const result = transfer(active, { uri: carol.uri });
    const leg = await received(carol, "INVITE", callId);
    const bye = fromCallee(bob, active, "BYE", 1);
    assert.equal((await bob.waitResponse(bye)).status, 200);
    carol.reply(leg, 486, "Busy Here");
    assert.equal((await result).status, 486);
    await received(alice, "BYE", callId);
    assert.equal((await record(callId)).reason, "callee hung up");
  });

  test("counts a transfer to a trunk, and releases it on the next one", async () => {
    const active = await connect();
    const { callId } = active.call.sent;
    const out = transfer(active, { trunk: "out", number: "100" });
    answer(gateway, await received(gateway, "INVITE", callId));
    assert.deepEqual(await out, { ok: true });
    assert.equal(await channels(), 1);

    const back = transfer(active, { user: "bob" });
    const leg = await bob.waitFor(
      (m) => isFor("INVITE", callId)(m) && m.get("call-id").startsWith("b2b-3-"),
    );
    answer(bob, leg);
    assert.deepEqual(await back, { ok: true });
    await received(gateway, "BYE", callId);
    await eventually(async () => await channels() === 0, "the channel");
    await talk({ toA: active.toA, toB: mediaOf(leg.body) });
    await hangUp(active);
  });

  test("an anonymous caller is not transferred to a trunk", async () => {
    const active = await connect({ user: null });
    const { callId } = active.call.sent;
    assert.equal((await transfer(active, { trunk: "out", number: "100" })).status, 403);
    assert.ok(!gateway.messages.some(isFor("INVITE", callId)));
    await talk(active);
    await hangUp(active);
  });

  test("a passthrough call cannot be transferred", async () => {
    const action = { action: "forward", targets: [{ user: "bob" }] };
    const call = await invite({ action });
    const { callId } = call.sent;
    answer(bob, await received(bob, "INVITE", callId));
    const response = await call.final();
    alice.ack(call.sent, response);
    await sleep(200);
    assert.equal((await transfer({ call }, { uri: carol.uri })).status, 501);
    await hangUp({ call, response });
  });

  for (const [name, start] of [["onMedia", "transfer"], ["a DTMF listener", "dtmf"]]) {
    test(`transfers an answered call from ${name}`, async () => {
      const active = await answered(`${start} ${JSON.stringify({ uri: carol.uri })}`);
      const { callId } = active.call.sent;
      const transfers = celld.output.split('e2e transfer {"ok":true}').length;
      if (start === "dtmf") {
        // onMedia listens from the ACK on.
        await sleep(300);
        await alice.rtp.dtmf(active.toA, "0");
      }
      const leg = await received(carol, "INVITE", callId);
      const tag = answer(carol, leg);
      await received(carol, "ACK", callId);
      await eventually(
        () => celld.output.split('e2e transfer {"ok":true}').length > transfers,
        "the result of the transfer",
      );
      await talk({ toA: active.toA, toB: mediaOf(leg.body) }, carol);
      // What read the audio stopped, and did not end the call.
      await sleep(1_500);
      noBye(alice, active);
      // From now it is an anchored call, checked as one.
      const bye = fromCallee(carol, { leg, tag }, "BYE", 1);
      assert.equal((await carol.waitResponse(bye)).status, 200);
      await received(alice, "BYE", callId);
      assert.doesNotMatch(celld.output, /e2e queue error/);
    });
  }

  test("transfers an answered call over RPC, while onMedia plays", async () => {
    const active = await answered("echo");
    const { callId } = active.call.sent;
    await alice.rtp.speakUntilHeard(active.toA, alice.rtp);
    const result = transfer(active, { uri: carol.uri });
    const leg = await received(carol, "INVITE", callId);
    answer(carol, leg);
    const answeredAt = Date.now();
    assert.deepEqual(await result, { ok: true });
    // Well within the time that a queue is given to stop.
    assert.ok(Date.now() - answeredAt < 800, `took ${Date.now() - answeredAt}ms`);
    await talk({ toA: active.toA, toB: mediaOf(leg.body) }, carol);
    assert.doesNotMatch(celld.output, /e2e queue error/);
    await hangUp(active, carol);
  });

  test("a call held for over a minute, with no audio, is still up", async () => {
    const active = await connect();
    await talk(active);
    await reinvite(active, 3, { direction: "inactive" });
    // Past the 60 seconds after which an idle media session closes by default.
    await sleep(65_000);
    noBye(alice, active);
    noBye(bob, active);
    await reinvite(active, 4);
    await talk(active);
    await hangUp(active);
  });

  // Last: it restarts celld.
  test("after a restart, a call whose media is gone ends with a BYE to both", async () => {
    const active = await connect();
    const { callId } = active.call.sent;
    await talk(active);
    await celld.stop();
    // Nothing is sent to the call: its alarm has to wake it.
    celld = await startCelld(PROJECT, { clean: false });
    for (const peer of phones) peer.target = celld.sip;
    await received(alice, "BYE", callId, 15_000);
    await received(bob, "BYE", callId, 15_000);
    assert.equal((await record(callId)).reason, "media_lost");
  });
});
