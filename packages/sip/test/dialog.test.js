import assert from "node:assert/strict";
import { test } from "node:test";
import { contactTarget, contactValue, nextHop, routeSet } from "../src/core/dialog.js";

const headers = ["<sip:p2.test;lr>, <sip:p1.test:5070;lr;transport=tcp>", "<sip:p0.test;lr>"];

test("keeps the route set where we are called, and reverses it where we call", () => {
  const received = ["<sip:p2.test;lr>", "<sip:p1.test:5070;lr;transport=tcp>", "<sip:p0.test;lr>"];
  assert.deepEqual(routeSet(headers), received);
  assert.deepEqual(routeSet(headers, { reversed: true }), received.toReversed());
  assert.deepEqual(routeSet([]), []);
});

test("sends to the first route", () => {
  const hop = nextHop(routeSet(headers, { reversed: true }));
  assert.deepEqual([hop.destination, hop.transport], ["p0.test:5060", "udp"]);
  assert.equal(nextHop(["<sip:p1.test:5070;lr;transport=tcp>"]).transport, "tcp");
  assert.equal(nextHop([]), null);
});

test("takes the target from the first Contact", () => {
  assert.equal(contactTarget('"A, B" <sip:a@h:1;ob>;expires=1, <sip:b@h>'), "sip:a@h:1;ob");
  assert.equal(contactTarget("sip:a@h"), "sip:a@h");
  assert.equal(contactTarget(null), null);
  assert.equal(contactTarget("*"), null);
});

test("names our own address and transport", () => {
  assert.equal(contactValue("198.51.100.1:5062", "udp"), "<sip:celld@198.51.100.1:5062>");
  assert.equal(contactValue("h", "tcp"), "<sip:celld@h;transport=tcp>");
});
