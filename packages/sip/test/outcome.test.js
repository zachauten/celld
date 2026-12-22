import assert from "node:assert/strict";
import { test } from "node:test";
import { classify } from "../src/core/outcome.js";

test("classify sorts statuses", () => {
  const expected = {
    200: "answered",
    202: "answered",
    503: "failover",
    404: "next-target",
    480: "next-target",
    486: "next-target",
    302: "rejected",
    401: "rejected",
    408: "rejected",
    487: "rejected",
    500: "rejected",
    603: "rejected",
  };
  for (const [status, outcome] of Object.entries(expected)) {
    assert.equal(classify(Number(status)), outcome, status);
  }
});

test("classify reads the runtime's transaction timeout as a timeout", () => {
  assert.equal(classify(new Error("SIP client transaction 7 timed out")), "timeout");
  assert.equal(classify(new DOMException("ring", "TimeoutError")), "timeout");
});

test("classify reads any other send error as failover", () => {
  assert.equal(classify(new Error("Connection refused")), "failover");
  assert.equal(classify(new Error("TCP connect timed out")), "failover");
  assert.equal(classify(undefined), "failover");
});
