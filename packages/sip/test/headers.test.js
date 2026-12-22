import assert from "node:assert/strict";
import { describe, test } from "node:test";
import {
  aorFor,
  aorOf,
  headerParams,
  parseNameAddr,
  parseUri,
  splitList,
  tagOf,
} from "../src/core/headers.js";

describe("splitList", () => {
  test("splits comma-joined values", () => {
    assert.deepEqual(splitList("<sip:a@h>, <sip:b@h>"), ["<sip:a@h>", "<sip:b@h>"]);
  });

  test("keeps commas inside quotes and angle brackets", () => {
    const first = '"Bob <x>, Jr" <sip:bob@h>;+sip.instance="<urn:uuid:1,2>";expires=60';
    const second = "<sip:a,b@h;x=1,2>";
    assert.deepEqual(splitList(`${first},${second}`), [first, second]);
  });

  test("handles an escaped quote in a display name", () => {
    const value = '"a \\", b" <sip:a@h>';
    assert.deepEqual(splitList(`${value}, *`), [value, "*"]);
  });

  test("gives no values for an absent or empty header", () => {
    assert.deepEqual(splitList(null), []);
    assert.deepEqual(splitList(" , "), []);
  });
});

describe("headerParams and tagOf", () => {
  test("reads the parameters after the address, not inside it", () => {
    const value = '"Bob;tag=no" <sip:bob@h;tag=uri>;Tag=real;lr';
    assert.deepEqual(headerParams(value), { tag: "real", lr: "" });
    assert.equal(tagOf(value), "real");
  });

  test("treats every parameter of the bare form as a header parameter", () => {
    assert.equal(tagOf("sip:a@h;tag=x"), "x");
    assert.equal(tagOf("tel:+15550100;tag=y"), "y");
  });

  test("unquotes a quoted parameter", () => {
    assert.deepEqual(headerParams('<sip:a@h>;+sip.instance="<urn:uuid:1;2>";q=0.5'), {
      "+sip.instance": "<urn:uuid:1;2>",
      q: "0.5",
    });
  });

  test("gives no tag for an absent header or parameter", () => {
    assert.equal(tagOf(null), null);
    assert.equal(tagOf(undefined), null);
    assert.equal(tagOf("<sip:a@h>"), null);
    assert.deepEqual(headerParams("*"), {});
  });
});

describe("parseUri", () => {
  test("splits a URI", () => {
    assert.deepEqual(parseUri("SIPS:alice:pw@Example.net:5070;transport=tcp?x=1"), {
      scheme: "sips",
      user: "alice",
      host: "Example.net",
      port: 5070,
      params: { transport: "tcp" },
    });
  });

  test("keeps user parameters in the user and drops IPv6 brackets", () => {
    assert.equal(parseUri("sip:+1555;ext=1@h").user, "+1555;ext=1");
    assert.deepEqual(parseUri("sip:[2001:db8::1]:5060"), {
      scheme: "sip",
      user: null,
      host: "2001:db8::1",
      port: 5060,
      params: {},
    });
  });

  test("returns null for what it cannot parse", () => {
    for (const bad of [null, "", "tel:+1", "sip:", "sip:@h", "sip:a@", "sip:a@h:0",
      "sip:a@h:99999", "sip:a@h:x", "sip:a@b@h", "sip:a@[::1", "sip:a b@h"]) {
      assert.equal(parseUri(bad), null, String(bad));
    }
  });
});

describe("parseNameAddr", () => {
  test("parses a display name, a URI and parameters", () => {
    assert.deepEqual(parseNameAddr('"A \\"B\\"" <sip:a@h:5070>;tag=t'), {
      displayName: 'A "B"',
      uri: "sip:a@h:5070",
      scheme: "sip",
      user: "a",
      host: "h",
      port: 5070,
      uriParams: {},
      params: { tag: "t" },
    });
    assert.equal(parseNameAddr("Alice Smith <sip:a@h>").displayName, "Alice Smith");
    assert.equal(parseNameAddr("sip:a@h").displayName, null);
  });

  test("returns null for what it cannot parse", () => {
    for (const bad of [null, "", "*", "<sip:a@h", "<sip:a@h> junk", '"x" sip:a@h']) {
      assert.equal(parseNameAddr(bad), null, String(bad));
    }
  });
});

describe("aorOf", () => {
  const config = { domain: "pbx.test", contactHost: "Edge.example.net:5060" };

  test("uses the To user and the configured domain", () => {
    for (const to of [
      "<sip:alice@pbx.test>",
      "<sip:alice@PBX.Test.>",
      "Alice <sip:alice@192.0.2.1:5080;transport=udp>;tag=1",
      "<sip:alice@[2001:db8::1]:5060>",
      "<sips:alice@edge.EXAMPLE.net>",
    ]) {
      assert.deepEqual(aorOf(to, config), { aor: "alice@pbx.test" }, to);
    }
    assert.equal(aorFor("alice", "pbx.test"), "alice@pbx.test");
  });

  test("accepts a contactHost in brackets", () => {
    const v6 = { domain: "pbx.test", contactHost: "[2001:db8::2]:5060" };
    assert.deepEqual(aorOf("<sip:a@[2001:db8::2]>", v6), { aor: "a@pbx.test" });
  });

  test("answers 403 for another DNS name", () => {
    assert.deepEqual(aorOf("<sip:alice@other.test>", config), {
      status: 403,
      reason: "Forbidden",
    });
  });

  test("answers 400 for an unparseable To or a To with no user", () => {
    for (const to of [null, "nonsense", "<tel:+1555>", "<sip:pbx.test>"]) {
      assert.deepEqual(aorOf(to, config), { status: 400, reason: "Bad Request" }, String(to));
    }
  });

  // ctx.id.name is undefined past 1024 bytes, and the caller chooses the user.
  test("answers 400 for a key longer than 255 bytes", () => {
    const fits = "a".repeat(255 - "@pbx.test".length);
    assert.equal(aorOf(`<sip:${fits}@pbx.test>`, config).aor, `${fits}@pbx.test`);
    assert.equal(aorOf(`<sip:a${fits}@pbx.test>`, config).status, 400);
  });
});
