import assert from "node:assert/strict";
import { test } from "node:test";
import { callKey, MAX_KEY_BYTES, utf8Length } from "../src/core/callid.js";

test("callKey keeps an ordinary Call-ID", () => {
  assert.equal(callKey("abc@host", undefined), "abc@host");
  assert.equal(callKey("abc@host", null), "abc@host");
  assert.equal(callKey("abc@host", "1234"), "abc@host");
});

test("callKey maps our B leg to the A leg's Call-ID", () => {
  assert.equal(callKey("b2b-1-abc@host", "bleg-9f"), "abc@host");
  assert.equal(callKey("b2b-12-abc@host", "bleg-9f"), "abc@host");
  // Only one layer: the A leg can itself be another celld's B leg.
  assert.equal(callKey("b2b-2-b2b-1-abc", "bleg-9f"), "b2b-1-abc");
});

test("callKey does not strip without our B-leg To tag", () => {
  // A call that loops back into celld stays separate.
  assert.equal(callKey("b2b-1-abc", undefined), "b2b-1-abc");
  assert.equal(callKey("b2b-1-abc", "celld-12"), "b2b-1-abc");
  assert.equal(callKey("b2b-x-abc", "bleg-9f"), "b2b-x-abc");
});

test("utf8Length counts bytes", () => {
  assert.equal(utf8Length("abc"), 3);
  assert.equal(utf8Length("é€"), 5);
  assert.equal(MAX_KEY_BYTES, 255);
});
