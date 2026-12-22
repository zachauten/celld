import assert from "node:assert/strict";
import { describe, test } from "node:test";
import { grantedExpiry, refreshDelay, retryDelay } from "../src/core/registration.js";

const granted = (contacts, expires, requested = 3600) =>
  grantedExpiry({ contacts, expires, contact: "sip:acct@pbx.test", requested });

describe("grantedExpiry", () => {
  test("takes the expires of our own contact first", () => {
    assert.equal(
      granted(["<sip:other@h>;expires=10, <sip:acct@pbx.test>;expires=120"], "600"),
      120,
    );
    assert.equal(granted(["<sip:other@h>;expires=10", "<sip:acct@pbx.test>;expires=60"], null), 60);
  });

  test("takes a missing port as the default one", () => {
    const others = "<sip:other@h>;expires=10";
    assert.equal(granted([others, "<sip:acct@pbx.test:5060>;expires=60"], "600"), 60);
    assert.equal(grantedExpiry({
      contacts: [others, "<sip:acct@PBX.test>;expires=60"],
      expires: "600",
      contact: "sip:acct@pbx.test:5060",
      requested: 300,
    }), 60);
    assert.equal(granted([others, "<sip:acct@pbx.test:5070>;expires=60"], "600"), 600);
  });

  test("takes the only contact, which a registrar may have rewritten", () => {
    assert.equal(granted(["<sip:acct@198.51.100.7:40000>;expires=60"], "600"), 60);
    assert.equal(granted(["<sip:acct@198.51.100.7:40000>"], "600"), 600);
  });

  test("then the Expires header, then what was asked for", () => {
    assert.equal(granted(["<sip:other@h>;expires=10, <sip:other@i>;expires=20"], "600"), 600);
    assert.equal(granted(["<sip:acct@pbx.test>"], "600"), 600);
    assert.equal(granted([], null), 3600);
    assert.equal(granted(["<sip:acct@pbx.test>;expires=soon"], "later"), 3600);
  });

  test("takes the shortest listed one when none is ours and there is no header", () => {
    const others = ["<sip:other@h>;expires=90, <sip:other@i>", "<sip:other@j>;expires=60"];
    assert.equal(granted(others, null, 300), 60);
    // A contact that is gone says nothing about ours.
    assert.equal(granted([...others, "<sip:other@k>;expires=0"], null, 300), 60);
    assert.equal(granted(["<sip:other@h>;expires=0, <sip:other@i>;expires=0"], null, 300), 300);
    // Ours without one is not given another's.
    assert.equal(granted(["<sip:acct@pbx.test>, <sip:other@h>;expires=60"], null, 300), 300);
  });

  test("is never longer than what was asked for", () => {
    const huge = "9".repeat(400);
    assert.equal(granted([`<sip:acct@pbx.test>;expires=${huge}`], null, 300), 300);
    assert.equal(granted([], huge, 300), 300);
    assert.equal(granted([`<sip:other@h>;expires=${huge}, <sip:other@i>`], null, 300), 300);
    assert.equal(granted([], "600", 300), 300);
  });

  test("can be zero, which is no registration", () => {
    assert.equal(granted(["<sip:acct@pbx.test>;expires=0"], "600"), 0);
  });
});

describe("registration timing", () => {
  test("refreshes at half the expiry, and at most once a second", () => {
    assert.equal(refreshDelay(300), 150_000);
    assert.equal(refreshDelay(4), 2000);
    assert.equal(refreshDelay(1), 1000);
  });

  test("backs off exponentially up to the cap", () => {
    const delays = [1, 2, 3, 4, 5, 100].map((failures) => retryDelay(failures, 5000, 30_000));
    assert.deepEqual(delays, [5000, 10_000, 20_000, 30_000, 30_000, 30_000]);
  });
});
