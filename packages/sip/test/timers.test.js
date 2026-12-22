import assert from "node:assert/strict";
import { test } from "node:test";
import { dueNames, nextDue } from "../src/core/timers.js";

test("nextDue is the earliest deadline, or null", () => {
  assert.equal(nextDue({}), null);
  assert.equal(nextDue({ ack: 30, lease: 10, max: 20 }), 10);
});

test("dueNames lists the deadlines that have passed", () => {
  assert.deepEqual(dueNames({ ack: 30, lease: 10, max: 20 }, 20), ["lease", "max"]);
  assert.deepEqual(dueNames({ ack: 30 }, 29), []);
});
