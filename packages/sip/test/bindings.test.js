import assert from "node:assert/strict";
import { describe, test } from "node:test";
import { activeBindings, applyRegister, contactValues } from "../src/core/bindings.js";

const NOW = 1_000_000;

function register(bindings, contacts, options = {}) {
  return applyRegister(bindings, {
    contacts,
    expires: null,
    callId: "call-1",
    cseq: "1 REGISTER",
    destination: "192.0.2.1:5060",
    transport: "udp",
    now: NOW,
    minExpires: 60,
    ...options,
  });
}

const lifetimes = ({ bindings }) =>
  bindings.map((b) => [b.uri, (b.expiresAt - b.updatedAt) / 1000]);

describe("applyRegister", () => {
  test("reads several and comma-joined contacts", () => {
    const result = register([], ['<sip:a@h1>, "A, B" <sip:a@h2;x=1>', "sip:a@h3;expires=100"]);
    assert.deepEqual(lifetimes(result), [
      ["sip:a@h1", 3600],
      ["sip:a@h2;x=1", 3600],
      ["sip:a@h3", 100],
    ]);
    assert.equal(result.changed, true);
  });

  test("prefers the contact's expires to the header, and caps both", () => {
    const result = register([], ["<sip:a@h1>;expires=120", "<sip:a@h2>"], { expires: "600" });
    assert.deepEqual(lifetimes(result).map(([, s]) => s), [120, 600]);
    assert.equal(lifetimes(register([], ["<sip:a@h>"], { expires: "99999999" }))[0][1], 3600);
    assert.equal(lifetimes(register([], ["<sip:a@h>;expires=junk"]))[0][1], 3600);
    assert.equal(lifetimes(register([], ["<sip:a@h>"], { minExpires: 7200, maxExpires: 9000 }))[0][1], 7200);
  });

  test("records the packet source, not the contact address", () => {
    const [binding] = register([], ["<sip:a@10.0.0.1>"], { transport: "tcp" }).bindings;
    assert.equal(binding.destination, "192.0.2.1:5060");
    assert.equal(binding.transport, "tcp");
  });

  test("is 423 below the minimum, and changes nothing", () => {
    const result = register([], ["<sip:a@h1>", "<sip:a@h2>;expires=59"]);
    assert.deepEqual(result, {
      status: 423,
      reason: "Interval Too Brief",
      headers: { "Min-Expires": "60" },
    });
    // A broken minimum does not turn the check off.
    assert.equal(register([], ["<sip:a@h>;expires=59"], { minExpires: NaN }).status, 423);
  });

  test("removes with expires=0", () => {
    const { bindings } = register([], ["<sip:a@h1>", "<sip:a@h2>"]);
    const result = register(bindings, ["<sip:a@h1>;expires=0"], { cseq: "2 REGISTER" });
    assert.deepEqual(result.bindings.map((b) => b.uri), ["sip:a@h2"]);
  });

  test("changes nothing without a contact", () => {
    const { bindings } = register([], ["<sip:a@h>"]);
    const result = register(bindings, []);
    assert.equal(result.changed, false);
    assert.deepEqual(result.bindings, bindings);
  });

  test("removes all with * and Expires 0 only", () => {
    const { bindings } = register([], ["<sip:a@h1>", "<sip:a@h2>"]);
    const star = { expires: "0", cseq: "2 REGISTER" };
    assert.deepEqual(register(bindings, ["*"], star).bindings, []);
    for (const [contacts, options] of [
      [["*"], { expires: null }],
      [["*"], { expires: "60" }],
      [["*", "<sip:a@h1>"], star],
      [["*, <sip:a@h1>"], star],
    ]) {
      assert.equal(register(bindings, contacts, options).status, 400, `${contacts}`);
    }
  });

  test("refuses a CSeq that is not higher for the same Call-ID", () => {
    const { bindings } = register([], ["<sip:a@h>"], { cseq: "5 REGISTER" });
    for (const cseq of ["4 REGISTER", "5 REGISTER"]) {
      assert.equal(register(bindings, ["<sip:a@h>"], { cseq }).status, 500);
      assert.equal(register(bindings, ["*"], { cseq, expires: "0" }).status, 500);
      // The whole request fails.
      assert.equal(register(bindings, ["<sip:a@new>", "<sip:a@h>"], { cseq }).status, 500);
    }
    assert.ok(register(bindings, ["<sip:a@h>"], { cseq: "6 REGISTER" }).bindings);
    assert.ok(register(bindings, ["<sip:a@h>"], { cseq: "1 REGISTER", callId: "call-2" }).bindings);
    // The same contact twice in one request is not stale.
    assert.equal(register([], ["<sip:a@h>", "<sip:a@h>;expires=100"]).bindings.length, 1);
  });

  test("is 400 for a bad contact, q or CSeq", () => {
    for (const [contacts, options] of [
      [["<tel:123>"], {}],
      [["garbage"], {}],
      [[`<sip:${"a".repeat(600)}@h>`], {}],
      [["<sip:a@h>"], { cseq: null }],
    ]) {
      assert.equal(register([], contacts, options).status, 400, `${contacts}`);
    }
    // A q outside 0 to 1 counts as none.
    assert.equal(register([], ["<sip:a@h>;q=7"]).bindings[0].q, 1);
  });

  test("keeps the ten most recently registered", () => {
    let bindings = [];
    for (let i = 0; i < 12; i++) {
      ({ bindings } = register(bindings, [`<sip:a@h${i}>`], { cseq: `${i + 1} REGISTER` }));
    }
    assert.equal(bindings.length, 10);
    assert.equal(bindings[0].uri, "sip:a@h2");
  });

  test("drops expired contacts", () => {
    const { bindings } = register([], ["<sip:a@h>;expires=60"]);
    const later = register(bindings, [], { now: NOW + 60_000 });
    assert.deepEqual(later.bindings, []);
    assert.equal(later.changed, true);
  });
});

describe("activeBindings", () => {
  test("orders by q, then by the latest registration", () => {
    let { bindings } = register([], ["<sip:a@low>;q=0.1", "<sip:a@old>"]);
    ({ bindings } = register(bindings, ["<sip:a@new>"], { now: NOW + 1, callId: "c2" }));
    ({ bindings } = register(bindings, ["<sip:a@high>;q=0.5"], { now: NOW + 2, callId: "c3" }));
    const order = () => activeBindings(bindings, NOW + 2).map((b) => b.uri);
    assert.deepEqual(order(), ["sip:a@new", "sip:a@old", "sip:a@high", "sip:a@low"]);
    // A refresh makes a contact the latest.
    ({ bindings } = register(bindings, ["<sip:a@old>"], { now: NOW + 2, cseq: "2 REGISTER" }));
    assert.deepEqual(order().slice(0, 2), ["sip:a@old", "sip:a@new"]);
  });

  test("leaves out what has expired", () => {
    const { bindings } = register([], ["<sip:a@h>;expires=60"]);
    assert.equal(activeBindings(bindings, NOW + 59_999).length, 1);
    assert.equal(activeBindings(bindings, NOW + 60_000).length, 0);
  });
});

describe("contactValues", () => {
  test("gives each contact with the time it has left", () => {
    const { bindings } = register([], ["<sip:a@h1>;expires=100", "<sip:a@h2>;q=0.5"]);
    assert.deepEqual(contactValues(bindings, NOW + 1500), [
      "<sip:a@h1>;expires=99",
      "<sip:a@h2>;q=0.5;expires=3599",
    ]);
  });
});
