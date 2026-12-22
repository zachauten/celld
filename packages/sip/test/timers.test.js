import assert from "node:assert/strict";
import { test } from "node:test";
import { dueNames, nextDue, reconcile, within } from "../src/core/timers.js";

test("nextDue is the earliest deadline, or null", () => {
  assert.equal(nextDue({}), null);
  assert.equal(nextDue({ ack: 30, lease: 10, max: 20 }), 10);
});

test("dueNames lists the deadlines that have passed", () => {
  assert.deepEqual(dueNames({ ack: 30, lease: 10, max: 20 }, 20), ["lease", "max"]);
  assert.deepEqual(dueNames({ ack: 30 }, 29), []);
});

test("reconcile keeps the wanted deadlines, and makes a missing one due now", () => {
  assert.deepEqual(reconcile({}, ["probe", "register"], 5), { probe: 5, register: 5 });
  assert.deepEqual(reconcile({ probe: 90, register: 7 }, ["probe"], 5), { probe: 90 });
  assert.deepEqual(reconcile({ probe: 0 }, ["probe"], 5), { probe: 0 });
});

test("within gives the result, or a TimeoutError and drops the late one", async () => {
  assert.equal(await within(Promise.resolve(1), 1000), 1);
  await assert.rejects(within(Promise.reject(new Error("refused")), 1000), /refused/);
  let reject;
  const late = new Promise((_, r) => (reject = r));
  await assert.rejects(within(late, 5), { name: "TimeoutError" });
  // The test runner fails on an unhandled rejection.
  reject(new Error("too late"));
  await new Promise((resolve) => setImmediate(resolve));
});
