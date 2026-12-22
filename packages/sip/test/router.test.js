import assert from "node:assert/strict";
import { beforeEach, describe, mock, test } from "node:test";
import { createRouter, createScheduled } from "../src/router.js";

const route = createRouter((env) => env.config);

const response = (status, reason, headers) => ({
  status,
  reason,
  headers,
  ok: status >= 200 && status < 300,
});

// Every Durable Object method call is logged as [namespace, name, method].
function fakeEnv({ reply = () => response(200, "OK") } = {}) {
  const log = [];
  const namespace = (binding) => ({
    getByName: (name) => ({
      async sip(request) {
        log.push([binding, name, "sip"]);
        return reply(request);
      },
      async abandon() {
        log.push([binding, name, "abandon"]);
      },
    }),
  });
  return {
    log,
    config: { domain: "pbx.test", contactHost: "127.0.0.1" },
    CALLS: namespace("CALLS"),
    REGISTRAR: namespace("REGISTRAR"),
  };
}

function fakeRequest(method, {
  callId = "call-1",
  to = "<sip:bob@pbx.test>",
  respondError,
} = {}) {
  const headers = { "call-id": callId, to };
  const responded = [];
  return {
    method,
    headers: { get: (name) => headers[name.toLowerCase()] ?? null },
    responded,
    createResponse: response,
    async respond(res) {
      responded.push(res);
      if (respondError) throw new Error(respondError);
    },
  };
}

// The runtime sends what the handler returns, so a request gets at most one of
// a returned response and respond(), and an ACK gets neither.
async function run(request, env) {
  const returned = await route(request, env);
  const sent = [...request.responded, ...(returned ? [returned] : [])];
  assert.ok(sent.length <= (request.method === "ACK" ? 0 : 1), "too many responses");
  return { sent: sent[0], returned };
}

beforeEach(() => mock.method(console, "warn", () => {}));

describe("REGISTER", () => {
  test("goes to the Registrar of the address of record", async () => {
    const env = fakeEnv();
    const request = fakeRequest("REGISTER", { to: "<sip:alice@192.0.2.1:5060>" });
    const { returned } = await run(request, env);
    assert.equal(returned.status, 200);
    assert.deepEqual(env.log, [["REGISTRAR", "alice@pbx.test", "sip"]]);
  });

  test("is refused in the Worker for a bad or foreign To", async () => {
    for (const [to, status] of [["<sip:alice@other.test>", 403], ["<sip:pbx.test>", 400]]) {
      const env = fakeEnv();
      const { sent } = await run(fakeRequest("REGISTER", { to }), env);
      assert.equal(sent.status, status);
      assert.deepEqual(env.log, []);
    }
  });
});

describe("Call-ID", () => {
  test("answers 400 before any object when it is missing or too long", async () => {
    for (const method of ["INVITE", "BYE", "REGISTER", "OPTIONS"]) {
      for (const callId of [null, "", "a".repeat(256), "é".repeat(128)]) {
        const env = fakeEnv();
        const { sent } = await run(fakeRequest(method, { callId }), env);
        assert.equal(sent?.status, 400, `${method} ${callId}`);
        assert.deepEqual(env.log, []);
      }
    }
  });

  test("never answers an ACK", async () => {
    const env = fakeEnv();
    const { sent } = await run(fakeRequest("ACK", { callId: "a".repeat(256) }), env);
    assert.equal(sent, undefined);
    assert.deepEqual(env.log, []);
  });

  test("accepts 255 bytes", async () => {
    const env = fakeEnv();
    const callId = "a".repeat(255);
    await run(fakeRequest("INVITE", { callId }), env);
    assert.deepEqual(env.log, [["CALLS", callId, "sip"]]);
  });

  // Our B-leg Call-ID is longer than the A leg's, which can be 255 bytes.
  test("limits the key, so our B leg of a long call is accepted", async () => {
    const env = fakeEnv();
    const callId = "a".repeat(255);
    const to = "<sip:bob@pbx.test>;tag=bleg-1";
    await run(fakeRequest("BYE", { callId: `b2b-1-${callId}`, to }), env);
    assert.deepEqual(env.log, [["CALLS", callId, "sip"]]);
  });
});

describe("OPTIONS", () => {
  test("is answered in the Worker outside a dialog", async () => {
    const env = fakeEnv();
    const { sent } = await run(fakeRequest("OPTIONS"), env);
    assert.equal(sent.status, 200);
    assert.deepEqual(env.log, []);
  });

  test("goes to the Call inside a dialog", async () => {
    const env = fakeEnv();
    await run(fakeRequest("OPTIONS", { to: "<sip:bob@pbx.test>;tag=x" }), env);
    assert.deepEqual(env.log, [["CALLS", "call-1", "sip"]]);
  });
});

// Anyone can send these, and an object that is addressed once is kept for good.
describe("requests that no object is needed for", () => {
  const inDialog = "<sip:bob@pbx.test>;tag=x";

  test("an unsupported method is 405, in a dialog or not", async () => {
    for (const method of ["MESSAGE", "SUBSCRIBE", "REFER", "UPDATE", "FOO", "invite"]) {
      for (const to of [undefined, inDialog]) {
        const env = fakeEnv();
        const { sent } = await run(fakeRequest(method, { to }), env);
        assert.equal(sent.status, 405, method);
        assert.equal(sent.headers.Allow, "INVITE, ACK, CANCEL, BYE, INFO, OPTIONS, REGISTER");
        assert.deepEqual(env.log, [], method);
      }
    }
  });

  test("BYE, INFO and CANCEL outside a dialog are 481", async () => {
    for (const method of ["BYE", "INFO", "CANCEL"]) {
      const env = fakeEnv();
      const { sent } = await run(fakeRequest(method), env);
      assert.equal(sent.status, 481, method);
      assert.deepEqual(env.log, []);
    }
  });

  test("an ACK outside a dialog is dropped", async () => {
    const env = fakeEnv();
    const { sent } = await run(fakeRequest("ACK"), env);
    assert.equal(sent, undefined);
    assert.deepEqual(env.log, []);
  });
});

describe("Call", () => {
  test("uses the A leg's Call-ID for our B leg only", async () => {
    for (const [method, to, key] of [
      ["BYE", "<sip:a@h>;tag=bleg-7", "abc"],
      ["BYE", "<sip:a@h>;tag=celld-7", "b2b-1-abc"],
      ["INVITE", "<sip:a@h>", "b2b-1-abc"],
    ]) {
      const env = fakeEnv();
      await run(fakeRequest(method, { callId: "b2b-1-abc", to }), env);
      assert.deepEqual(env.log, [["CALLS", key, "sip"]], to);
    }
  });

  test("sends the object's response from the Worker", async () => {
    const answer = response(486, "Busy Here");
    const env = fakeEnv({ reply: () => answer });
    const request = fakeRequest("INVITE");
    const { returned } = await run(request, env);
    assert.equal(returned, undefined);
    assert.deepEqual(request.responded, [answer]);
  });

  test("gives the object an ACK and sends nothing", async () => {
    const env = fakeEnv();
    const { sent } = await run(fakeRequest("ACK", { to: "<sip:bob@pbx.test>;tag=x" }), env);
    assert.equal(sent, undefined);
    assert.deepEqual(env.log, [["CALLS", "call-1", "sip"]]);
  });

  test("sends nothing when the object has no response", async () => {
    const request = fakeRequest("BYE", { to: "<sip:bob@pbx.test>;tag=x" });
    const { sent } = await run(request, fakeEnv({ reply: () => undefined }));
    assert.equal(sent, undefined);
  });
});

describe("abandon", () => {
  const rejected = { respondError: "transaction is already final" };
  const inDialog = "<sip:bob@pbx.test>;tag=x";

  async function methods(method, options, status = 200) {
    const env = fakeEnv({ reply: () => response(status, "") });
    await run(fakeRequest(method, options), env);
    return env.log.map(([, , called]) => called);
  }

  test("follows a rejected 2xx to an initial INVITE", async () => {
    assert.deepEqual(await methods("INVITE", rejected), ["sip", "abandon"]);
    assert.equal(console.warn.mock.callCount(), 1);
    assert.match(console.warn.mock.calls[0].arguments[0], /respond failed: method=INVITE call-id=call-1:/);
  });

  test("does not follow anything else", async () => {
    assert.deepEqual(await methods("INVITE", {}), ["sip"]);
    assert.deepEqual(await methods("INVITE", { ...rejected, to: inDialog }), ["sip"]);
    assert.deepEqual(await methods("INVITE", rejected, 486), ["sip"]);
    assert.deepEqual(await methods("BYE", { ...rejected, to: inDialog }), ["sip"]);
  });
});

describe("scheduled", () => {
  const scheduled = createScheduled((env) => env.config);

  function trunkEnv(trunks, failing) {
    const started = [];
    return {
      started,
      config: { trunks },
      TRUNKS: {
        getByName: (name) => ({
          async ensureStarted() {
            if (name === failing) throw new Error("unreachable");
            started.push(name);
          },
        }),
      },
    };
  }

  test("starts every configured trunk", async () => {
    const env = trunkEnv([{ name: "a" }, { name: "b" }]);
    await scheduled({}, env);
    assert.deepEqual(env.started, ["a", "b"]);
  });

  test("does nothing without trunks", async () => {
    await scheduled({}, { config: {} });
  });

  test("starts the others when one fails, then fails for a retry", async () => {
    const env = trunkEnv([{ name: "a" }, { name: "b" }, { name: "c" }], "b");
    mock.method(console, "error", () => {});
    await assert.rejects(scheduled({}, env), /trunk/);
    assert.deepEqual(env.started, ["a", "c"]);
    assert.equal(console.error.mock.callCount(), 1);
  });
});
