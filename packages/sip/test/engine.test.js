import assert from "node:assert/strict";
import { beforeEach, describe, test } from "node:test";
import { engineOf, inbound, network, sessions, tick, wire } from "./stubs.js";

const config = {
  domain: "pbx.test",
  contactHost: "198.51.100.1",
  nonceSecret: "s",
  trunks: [{
    name: "carrier",
    sources: ["203.0.113.0/24"],
    gateways: [{ host: "gw.carrier.test" }],
    auth: { username: "acct", password: "p" },
  }],
};
const forward = (targets) => async () => ({ action: "forward", targets });
const DEVICE = "198.18.0.66:5060";
const bindings = [{ uri: `sip:alice@${DEVICE}`, destination: DEVICE, transport: "udp" }];
const ALICE = "<sip:alice@pbx.test>;tag=a1";

const ok = (request, to, headers = []) => ({
  headers: [["CSeq", request.get("cseq")], ["To", to], ...headers],
});

// One for each call, since a call of an earlier test can still send its ACK again.
let calls = 0;

/** Set up a call, by default from alice, and acknowledge it. */
async function connect(engine, { from = ALICE, headers = [], source } = {}) {
  const callId = `c${++calls}`;
  const request = { callId, from, headers, source };
  const response = await engine.sip(inbound("INVITE", request));
  const to = response.headers.get("to");
  if (response.ok) await engine.sip(inbound("ACK", { ...request, to }));
  return { callId, response, to };
}

/** What was sent after the INVITE in this call, to either leg. */
const inCall = (callId) =>
  wire.filter((r) => r.method !== "INVITE" && r.get("call-id").endsWith(callId));

beforeEach(() => {
  wire.length = 0;
  sessions.length = 0;
  network.answer = undefined;
});

describe("a request of a leg that is not a trunk's", () => {
  // Each names the carrier in another way.
  const carriers = [
    "sip:gw.carrier.test",
    "sip:GW.Carrier.Test.:5080",
    "sip:203.0.113.5",
    "sip:3405803781:5060",
    "sip:[::ffff:203.0.113.5]",
    "sip:x@198.18.0.1;maddr=203.0.113.5",
  ];

  test("never goes to a carrier that the callee's 2xx names", async () => {
    for (const carrier of carriers) {
      for (const header of ["Record-Route", "Contact"]) {
        wire.length = 0;
        network.answer = (request) =>
          ok(request, "<sip:alice@x>;tag=b", [[header, `<${carrier}>`]]);
        const { engine } = engineOf(config, forward({ user: "alice" }), { bindings });
        const { callId, response } = await connect(engine);
        assert.equal(response.status, 502, `${header} ${carrier}`);
        await tick();
        // Hung up, by way of where the INVITE went and nothing that it named.
        const sent = inCall(callId);
        assert.deepEqual(sent.map((r) => r.method), ["ACK", "BYE"], `${header} ${carrier}`);
        for (const request of sent) {
          assert.equal(request.destination, DEVICE);
          assert.equal(request.uri, bindings[0].uri);
          assert.equal(request.get("route"), null);
        }
      }
    }
  });

  test("is refused when the caller's INVITE names a carrier", async () => {
    for (const carrier of carriers) {
      for (const header of ["Record-Route", "Contact"]) {
        const { engine } = engineOf(config, forward({ uri: "sip:ivr@192.0.2.77" }));
        const { response } = await connect(engine, {
          from: "<sip:x@evil.test>;tag=1",
          headers: [[header, `<${carrier}>`]],
        });
        assert.equal(response.status, 403, `${header} ${carrier}`);
      }
    }
    assert.deepEqual(wire.filter((r) => r.method === "INVITE"), []);
  });

  test("goes where the packets came from and went to, whatever its routes say", async () => {
    network.answer = (request) =>
      ok(request, "<sip:alice@x>;tag=b", [["Record-Route", "<sip:b.evil.test;lr>"]]);
    const { engine } = engineOf(config, forward({ user: "alice" }), { bindings });
    const { callId } = await connect(engine, {
      from: "<sip:x@evil.test>;tag=1",
      headers: [["Record-Route", "<sip:a.evil.test;lr>"]],
    });
    engine.end(engine.call, { reason: "test" });
    await tick();
    assert.deepEqual(
      inCall(callId).map((r) => [r.method, r.destination]),
      [["ACK", DEVICE], ["BYE", DEVICE], ["BYE", DEVICE]],
    );
  });

  test("is not made for a uri target or a binding at a carrier", async () => {
    const stored = [{ uri: "sip:a@x.test", destination: "203.0.113.5:5060", transport: "udp" }];
    for (const [target, status] of [
      [{ uri: "sip:100@gw.carrier.test" }, 404],
      [{ user: "alice" }, 480],
    ]) {
      const { engine } = engineOf(config, forward(target), { bindings: stored });
      const { response } = await connect(engine);
      assert.equal(response.status, status);
    }
    assert.deepEqual(wire.filter((r) => r.method === "INVITE"), []);
  });

  test("is never sent without both tags", async () => {
    network.answer = (request) => ok(request, "<sip:alice@x>");
    const { engine } = engineOf(config, forward({ user: "alice" }), { bindings });
    const { callId, response } = await connect(engine);
    assert.equal(response.status, 502);
    assert.deepEqual(inCall(callId), []);

    const other = engineOf(config, forward({ user: "alice" }), { bindings });
    for (const from of ["<sip:x@evil.test>", "<sip:x@evil.test>;tag=", "<sip:x@e.test;tag=1>"]) {
      const refused = await other.engine.sip(inbound("INVITE", { callId: "c2", from }));
      assert.equal(refused.status, 400, from);
    }
  });
});

// A range of private addresses is a carrier's, and phones behind a NAT have
// such addresses of their own.
describe("a private Contact behind a NAT", () => {
  const ranged = {
    ...config,
    trunks: [{ name: "vpn", sources: ["10.0.0.0/8"], gateways: [{ host: "10.9.9.9" }] }],
  };
  const PRIVATE = "<sip:alice@10.1.2.3:5060>";

  test("does not refuse the caller, who is still sent to its packet source", async () => {
    const { engine } = engineOf(ranged, forward({ uri: "sip:ivr@192.0.2.77" }));
    const { callId, response } = await connect(engine, { headers: [["Contact", PRIVATE]] });
    assert.equal(response.status, 200);
    engine.end(engine.call, { reason: "test" });
    await tick();
    const [bye] = wire.filter((r) => r.method === "BYE" && r.get("call-id") === callId);
    assert.deepEqual([bye.destination, bye.uri], [DEVICE, "sip:alice@10.1.2.3:5060"]);
  });

  test("does not fail the answer of a callee, registered or not", async () => {
    const stored = [{ uri: "sip:alice@10.1.2.3", destination: DEVICE, transport: "udp" }];
    for (const target of [{ user: "alice" }, { uri: `sip:alice@${DEVICE}` }]) {
      wire.length = 0;
      network.answer = (request) => ok(request, "<sip:alice@x>;tag=b", [["Contact", PRIVATE]]);
      const { engine } = engineOf(ranged, forward(target), { bindings: stored });
      const { callId, response } = await connect(engine);
      assert.equal(response.status, 200);
      engine.end(engine.call, { reason: "test" });
      await tick();
      const sent = inCall(callId).filter((r) => r.get("call-id") !== callId);
      assert.deepEqual(sent.map((r) => r.method), ["ACK", "BYE"]);
      for (const request of sent) {
        assert.deepEqual(
          [request.destination, request.uri],
          [DEVICE, "sip:alice@10.1.2.3:5060"],
        );
      }
    }
  });

  test("still refuses a gateway, and a packet source of a trunk", async () => {
    const { engine } = engineOf(ranged, forward({ uri: "sip:ivr@192.0.2.77" }));
    const gateway = await connect(engine, { headers: [["Contact", "<sip:x@10.9.9.9>"]] });
    assert.equal(gateway.response.status, 403);
    for (const target of [{ uri: "sip:x@10.1.2.3" }, { user: "alice" }]) {
      const stored = [{ uri: "sip:a@10.1.2.3", destination: "10.1.2.3:5060", transport: "udp" }];
      const made = engineOf(ranged, forward(target), { bindings: stored });
      assert.ok(!(await connect(made.engine)).response.ok, JSON.stringify(target));
    }
    assert.deepEqual(wire.filter((r) => r.method === "INVITE"), []);
  });
});

describe("a trunk leg", () => {
  const trunkTarget = { trunk: "carrier", number: "100" };
  const answeredWith = (headers) => (request) => ok(request, "<sip:100@x>;tag=b", headers);

  /** End the call, and give what was sent to leg B. */
  async function hungUp(engine, { callId }) {
    engine.end(engine.call, { reason: "test" });
    await tick();
    return inCall(callId).filter((r) => r.get("call-id") !== callId);
  }

  // A trunk without credentials, which can follow any Contact.
  const open = { ...config, trunks: [{ ...config.trunks[0], auth: undefined }] };

  test("without Record-Route follows the Contact of the 2xx", async () => {
    for (const [trunks, contact, destination] of [
      [open, "<sip:100@sbc2.carrier.test:5080>", "sbc2.carrier.test:5080"],
      [open, "<sip:100@192.0.2.20>", "192.0.2.20:5060"],
      [open, "*", "gw.carrier.test:5060"],
      // With credentials, only to an address of the trunk's.
      [config, "<sip:100@203.0.113.20>", "203.0.113.20:5060"],
      [config, "<sip:100@192.0.2.20>", "gw.carrier.test:5060"],
    ]) {
      wire.length = 0;
      network.answer = answeredWith([["Contact", contact]]);
      const { engine } = engineOf(trunks, forward(trunkTarget));
      const sent = await hungUp(engine, await connect(engine));
      assert.deepEqual(
        sent.map((r) => [r.method, r.destination, r.transport]),
        [["ACK", destination, "udp"], ["BYE", destination, "udp"]],
        contact,
      );
    }
  });

  test("answers a challenge to a BYE whose Contact it did not follow", async () => {
    network.answer = (request) => {
      if (request.method === "INVITE") {
        return answeredWith([["Contact", "<sip:100@192.0.2.20>"]])(request);
      }
      if (request.method === "BYE" && !request.get("authorization")) {
        return { status: 401, headers: [["WWW-Authenticate", 'Digest realm="c", nonce="n"']] };
      }
    };
    const { engine } = engineOf(config, forward(trunkTarget));
    const sent = await hungUp(engine, await connect(engine));
    const byes = sent.filter((r) => r.method === "BYE");
    assert.equal(byes.length, 2);
    assert.ok(byes[1].get("authorization"));
    for (const request of sent) {
      assert.equal(request.destination, "gw.carrier.test:5060");
      assert.equal(request.uri, "sip:100@192.0.2.20");
    }
  });

  test("with Record-Route does not", async () => {
    network.answer = answeredWith([
      ["Contact", "<sip:100@192.0.2.20>"],
      ["Record-Route", "<sip:192.0.2.30;lr>"],
    ]);
    const { engine } = engineOf(config, forward(trunkTarget));
    for (const request of await hungUp(engine, await connect(engine))) {
      assert.equal(request.destination, "192.0.2.30:5060");
    }
  });

  test("answers a challenge only from an address of its own", async () => {
    for (const [route, answered] of [["203.0.113.9", true], ["192.0.2.66", false]]) {
      wire.length = 0;
      network.answer = (request) =>
        request.method === "BYE" && !request.get("authorization")
          ? {
            status: 401,
            headers: [["WWW-Authenticate", 'Digest realm="c", nonce="n"']],
          }
          : undefined;
      const { engine } = engineOf(config, forward({ uri: "sip:ivr@192.0.2.77" }));
      const { callId } = await connect(engine, {
        from: "<sip:+1555@c.test>;tag=1",
        headers: [["Record-Route", `<sip:${route};lr>`]],
        source: "203.0.113.5:5060",
      });
      engine.end(engine.call, { reason: "test" });
      await tick();
      const toCaller = wire.filter((r) => r.method === "BYE" && r.get("call-id") === callId);
      assert.equal(toCaller.some((r) => r.get("authorization")), answered, route);
    }
  });
});

describe("the ACK of a 2xx", () => {
  test("is sent again, the same, until the leg is gone", async () => {
    const { engine } = engineOf(config, forward({ user: "alice" }), { bindings });
    const started = Date.now();
    const { callId } = await connect(engine);
    const acks = () => inCall(callId).filter((r) => r.method === "ACK");
    assert.equal(acks().length, 1);
    await tick(1700);
    assert.equal(acks().length, 3);
    const invite = wire.find((r) => r.get("call-id").endsWith(callId));
    await engine.sip(inbound("BYE", {
      callId: invite.get("call-id"),
      from: "<sip:alice@x>;tag=peer",
      to: invite.get("from"),
    }));
    await tick(3900 - (Date.now() - started));
    assert.equal(acks().length, 3);
    assert.equal(new Set(acks().map((r) => r.get("cseq"))).size, 1);
    engine.end(engine.call, { reason: "test" });
  });

  test("is not sent again once we have sent the BYE", async () => {
    const { engine } = engineOf(config, forward({ user: "alice" }), { bindings });
    const { callId } = await connect(engine);
    engine.end(engine.call, { reason: "test" });
    await tick(700);
    assert.equal(inCall(callId).filter((r) => r.method === "ACK").length, 1);
  });
});

describe("a transfer", () => {
  const anchored = async () => ({
    action: "forward",
    media: "anchor",
    targets: { user: "alice" },
  });

  /** An active anchored call, whose B leg `bye()` hangs up. */
  async function active(options) {
    const made = engineOf(config, anchored, { bindings, ...options });
    const { callId } = await connect(made.engine);
    const invite = wire.find((r) => r.get("call-id").endsWith(callId));
    const request = (method, cseq) =>
      made.engine.sip(inbound(method, {
        callId: invite.get("call-id"),
        from: "<sip:alice@x>;tag=peer",
        to: invite.get("from"),
        cseq,
      }));
    const byesToCaller = () =>
      wire.filter((r) => r.method === "BYE" && r.get("call-id") === callId);
    return { ...made, callId, byesToCaller, bye: () => request("BYE", 2) };
  }

  /** Hold the answer to the next INVITE until `answer(response)`. */
  function ringing() {
    const held = {};
    network.answer = (request) =>
      request.method === "INVITE"
        ? new Promise((resolve) => (held.answer = resolve))
        : undefined;
    return held;
  }

  test("outlives the BYE of the party that it replaces", async () => {
    const { engine, bye, byesToCaller } = await active();
    const held = ringing();
    const result = engine.transfer({ uri: "sip:carol@192.0.2.88" });
    await tick();
    await bye();
    // As a phone's RTCP BYE does.
    sessions[1].end("remote_bye");
    await tick();
    assert.equal(engine.call.state, "active");
    held.answer();
    assert.deepEqual(await result, { ok: true });
    assert.equal(engine.call.state, "active");
    assert.deepEqual(byesToCaller(), []);
    engine.end(engine.call, { reason: "test" });
  });

  test("that fails after that BYE ends the call", async () => {
    const { engine, bye, byesToCaller } = await active();
    const held = ringing();
    const result = engine.transfer({ uri: "sip:carol@192.0.2.88" });
    await tick();
    await bye();
    held.answer({ status: 486 });
    assert.equal((await result).status, 486);
    assert.equal(engine.call.state, "ended");
    assert.equal(engine.call.reason, "callee hung up");
    await tick();
    assert.equal(byesToCaller().length, 1);
  });

  test("does not end a call for a 481 or an INFO of the party that it replaces", async () => {
    const { engine, callId } = await active();
    const held = ringing();
    const result = engine.transfer({ uri: "sip:carol@192.0.2.88" });
    await tick();
    const ringingAnswer = network.answer;
    network.answer = (request) =>
      request.method === "INFO" ? { status: 481 } : ringingAnswer(request);
    const info = () =>
      engine.sip(inbound("INFO", {
        callId,
        from: ALICE,
        to: engine.call.legs.a.dialog.localParty,
        cseq: 3,
      }));
    assert.equal((await info()).status, 481);
    assert.equal(engine.call.state, "active");
    // It has no dialog left to take the next one.
    assert.equal((await info()).status, 200);
    held.answer();
    assert.deepEqual(await result, { ok: true });
    engine.end(engine.call, { reason: "test" });
  });

  test("releases its lease when the Trunk object throws", async () => {
    const { engine, leases } = await active({
      acquire: async () => {
        throw new Error("unreachable");
      },
    });
    const result = await engine.transfer({ trunk: "carrier", number: "1" });
    assert.equal(result.status, 500);
    assert.deepEqual(leases.released, leases.acquired);
    assert.deepEqual(engine.call.leases, []);
    engine.end(engine.call, { reason: "test" });
  });

  test("releases its lease when the ACK cannot be sent", async () => {
    const { engine, leases } = await active();
    network.answer = (request) => {
      if (request.method === "ACK") throw new Error("no route");
    };
    const result = await engine.transfer({ trunk: "carrier", number: "1" });
    assert.equal(result.status, 500);
    assert.equal(leases.acquired.length, 1);
    assert.deepEqual(leases.released, leases.acquired);
    assert.deepEqual(engine.call.leases, []);
    engine.end(engine.call, { reason: "test" });
  });
});
