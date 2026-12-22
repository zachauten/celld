import assert from "node:assert/strict";
import { describe, test } from "node:test";
import {
  canonicalHost,
  checkTrunks,
  matchSource,
  normalizeIp,
  parseAddress,
  splitHostPort,
  trunksAt,
} from "../src/core/net.js";

describe("parseAddress", () => {
  test("reads the forms that the runtime formats", () => {
    assert.deepEqual(parseAddress("203.0.113.9:5060"), { ip: "203.0.113.9", port: 5060 });
    assert.deepEqual(parseAddress("[2001:db8::1]:5061"), { ip: "2001:db8::1", port: 5061 });
    assert.deepEqual(parseAddress("[::ffff:1.2.3.4]:5060"), { ip: "1.2.3.4", port: 5060 });
    assert.deepEqual(parseAddress("::ffff:1.2.3.4:5060"), { ip: "1.2.3.4", port: 5060 });
    assert.deepEqual(parseAddress("[fe80::1%3]:5060"), { ip: "fe80::1", port: 5060 });
  });

  test("reads an address with no port", () => {
    assert.deepEqual(parseAddress("1.2.3.4"), { ip: "1.2.3.4", port: null });
    assert.deepEqual(parseAddress("::ffff:1.2.3.4"), { ip: "1.2.3.4", port: null });
    // Without brackets the last group is part of the address, not a port.
    assert.deepEqual(parseAddress("2001:db8::5060"), { ip: "2001:db8::5060", port: null });
    assert.deepEqual(parseAddress("[::1]"), { ip: "::1", port: null });
    assert.deepEqual(parseAddress("::ffff:0102:0304"), { ip: "1.2.3.4", port: null });
  });

  test("returns null for what is not an IP address", () => {
    for (const bad of [null, "", "example.net:5060", "1.2.3", "1.2.3.256", "01.2.3.4",
      "1.2.3.4:", "1.2.3.4:0", "1.2.3.4:70000", "[1.2.3.4]:5060", "a:b:c"]) {
      assert.equal(parseAddress(bad), null, String(bad));
    }
  });
});

describe("normalizeIp", () => {
  test("gives one form for each address", () => {
    assert.equal(normalizeIp("2001:0DB8:0:0::1"), "2001:db8::1");
    assert.equal(normalizeIp("::FFFF:0102:0304"), "1.2.3.4");
    assert.equal(normalizeIp("pbx.test"), null);
  });
});

describe("splitHostPort", () => {
  test("splits a host name or an address from its port", () => {
    assert.deepEqual(splitHostPort("gw1.example.net:5080"), { host: "gw1.example.net", port: 5080 });
    assert.deepEqual(splitHostPort("[2001:db8::1]"), { host: "2001:db8::1", port: null });
    assert.equal(splitHostPort("bad host"), null);
    assert.equal(splitHostPort(undefined), null);
  });
});

describe("matchSource", () => {
  test("matches an ip on any port", () => {
    assert.ok(matchSource("203.0.113.9:5060", ["203.0.113.9"]));
    assert.ok(matchSource("[::ffff:203.0.113.9]:40000", ["203.0.113.9"]));
    assert.ok(matchSource("[2001:db8::1]:5060", ["2001:DB8:0::1"]));
    assert.ok(!matchSource("203.0.113.10:5060", ["203.0.113.9"]));
  });

  test("matches ip:port on that port only", () => {
    assert.ok(matchSource("203.0.113.9:5060", ["203.0.113.9:5060"]));
    assert.ok(matchSource("[2001:db8::1]:5060", ["[2001:db8::1]:5060"]));
    assert.ok(!matchSource("203.0.113.9:5061", ["203.0.113.9:5060"]));
  });

  test("matches an IPv4 CIDR", () => {
    assert.ok(matchSource("203.0.113.200:5060", ["203.0.113.0/24"]));
    assert.ok(matchSource("[::ffff:203.0.113.200]:5060", ["203.0.113.0/24"]));
    assert.ok(!matchSource("203.0.114.1:5060", ["203.0.113.0/24"]));
    assert.ok(matchSource("198.51.100.1:5060", ["198.51.100.1/32"]));
    assert.ok(!matchSource("198.51.100.2:5060", ["198.51.100.1/32"]));
    // The base is masked, and the top bit is not a sign.
    assert.ok(matchSource("255.1.2.3:5060", ["255.9.9.9/8"]));
    assert.ok(matchSource("9.9.9.9:5060", ["0.0.0.0/0"]));
    assert.ok(!matchSource("[2001:db8::1]:5060", ["0.0.0.0/0"]));
  });

  test("tries every entry", () => {
    assert.ok(matchSource("10.0.0.2:5060", ["10.0.0.1", "10.0.0.2"]));
    assert.ok(!matchSource("10.0.0.2:5060", []));
    assert.ok(!matchSource("10.0.0.2:5060", undefined));
  });

  // A source match grants trunk trust, so a bad entry must never match.
  test("never matches a malformed entry or source", () => {
    for (const entry of ["1.2.3.4/", "1.2.3.4/33", "1.2.3.4/-1", "1.2.3.4/ 8", "1.2.3.4/8/8",
      "/0", "1.2.3/8", "gw.example.net", "1.2.3.4:", ""]) {
      assert.ok(!matchSource("1.2.3.4:5060", [entry]), entry);
    }
    assert.ok(!matchSource("", ["0.0.0.0/0"]));
    assert.ok(!matchSource(undefined, ["0.0.0.0/0"]));
  });
});

test("matches ip:port over TCP on any port, as a peer's is ephemeral", () => {
  const entries = ["203.0.113.9:5060"];
  assert.ok(matchSource("203.0.113.9:49152", entries, { anyPort: true }));
  assert.ok(!matchSource("203.0.113.10:49152", entries, { anyPort: true }));
});

test("writes a host one way", () => {
  for (const host of ["203.0.113.5", "3405803781", "203.0.28933", "[::ffff:203.0.113.5]"]) {
    assert.equal(canonicalHost(host), "203.0.113.5", host);
  }
  assert.equal(canonicalHost("GW.Example.NET."), "gw.example.net");
  assert.equal(canonicalHost("[2001:DB8:0::1]"), "2001:db8::1");
});

describe("trunksAt", () => {
  const trunks = [
    { name: "named", gateways: [{ host: "GW.example.net", port: 5080 }] },
    { name: "ranged", sources: ["203.0.113.0/24", "198.51.100.7:5070"] },
    { name: "local", gateways: [{ host: "127.0.0.1", port: 6000 }], sources: ["127.0.0.1:6001"] },
  ];
  const at = (host, port) => trunksAt({ host, port }, trunks);

  test("knows a gateway and a source on any port", () => {
    assert.deepEqual(at("gw.example.net.", 9999), ["named"]);
    assert.deepEqual(at("203.0.113.200", 1), ["ranged"]);
    assert.deepEqual(at("198.51.100.7", 5060), ["ranged"]);
    assert.deepEqual(at("gw2.example.net", 5080), []);
  });

  test("tells ports apart on loopback, where services share an address", () => {
    assert.deepEqual(at("127.0.0.1", 6000), ["local"]);
    assert.deepEqual(at("127.0.0.1", 6001), ["local"]);
    assert.deepEqual(at("127.0.0.1", 6002), []);
  });
});

test("refuses a source that it could never match", () => {
  const config = (source) => ({ trunks: [{ name: "t", sources: ["10.0.0.1", source] }] });
  for (const good of ["1.2.3.4:5060", "10.0.0.0/8", "2001:db8::1", "[2001:db8::1]:5060"]) {
    assert.doesNotThrow(() => checkTrunks(config(good)), good);
  }
  for (const bad of ["2001:db8::/32", "gw.example.net", "10.0.0.0/33", "", 5]) {
    assert.throws(() => checkTrunks(config(bad)), /sip: trunk "t": unsupported source/, `${bad}`);
  }
  assert.throws(() => checkTrunks({ trunks: [{ name: "t", sources: "10.0.0.1" }] }), /sources/);
});
