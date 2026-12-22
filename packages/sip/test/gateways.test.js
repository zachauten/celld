import assert from "node:assert/strict";
import { describe, test } from "node:test";
import {
  applyOutcome,
  gatewaysOf,
  hostPort,
  orderGateways,
  probeOutcome,
  stateOf,
} from "../src/core/gateways.js";

const after = (...outcomes) => outcomes.reduce(applyOutcome, undefined);

describe("gatewaysOf", () => {
  test("names each gateway and fills the defaults", () => {
    const trunk = {
      auth: { password: "secret" },
      gateways: [{ host: "gw1" }, { host: "gw2", port: 5070, transport: "TCP", extra: 1 }],
    };
    assert.deepEqual(gatewaysOf(trunk), [
      { key: "gw1:5060/udp", host: "gw1", port: 5060, transport: "udp" },
      { key: "gw2:5070/tcp", host: "gw2", port: 5070, transport: "tcp" },
    ]);
    assert.deepEqual(gatewaysOf({}), []);
  });

  test("brackets an IPv6 host", () => {
    assert.equal(hostPort({ host: "::1", port: 5060 }), "[::1]:5060");
    assert.equal(hostPort({ host: "[::1]", port: 5060 }), "[::1]:5060");
    assert.equal(hostPort({ host: "10.0.0.1", port: 5070 }), "10.0.0.1:5070");
  });
});

describe("gateway health", () => {
  test("is down after two consecutive failures, and one success restores it", () => {
    assert.equal(stateOf(undefined), "healthy");
    assert.equal(stateOf(after("fail")), "suspect");
    assert.equal(stateOf(after("fail", "fail")), "down");
    assert.equal(stateOf(after("fail", "fail", "fail")), "down");
    assert.equal(stateOf(after("fail", "fail", "ok")), "healthy");
    assert.equal(stateOf(after("fail", "ok", "fail")), "suspect");
  });

  test("a suspect report neither counts as a failure nor promotes a down gateway", () => {
    assert.equal(stateOf(after("suspect")), "suspect");
    assert.equal(stateOf(after("suspect", "suspect")), "suspect");
    assert.equal(stateOf(after("suspect", "fail")), "suspect");
    assert.equal(stateOf(after("fail", "fail", "suspect")), "down");
    assert.equal(stateOf(after("suspect", "ok")), "healthy");
  });

  test("returns an equal entry when nothing changes", () => {
    assert.deepEqual(applyOutcome(undefined, "ok"), { failures: 0, suspect: false });
    assert.deepEqual(after("fail", "fail", "fail"), after("fail", "fail"));
    assert.deepEqual(applyOutcome(undefined, "bogus"), { failures: 0, suspect: false });
  });

  test("orders healthy, then suspect, then down, in config order within each", () => {
    const gateways = ["a", "b", "c", "d", "e"].map((key) => ({ key }));
    const health = {
      a: after("fail", "fail"),
      b: after("suspect"),
      d: after("fail"),
    };
    assert.deepEqual(orderGateways(gateways, health).map((g) => g.key), ["c", "e", "b", "d", "a"]);
    assert.deepEqual(gateways.map((g) => g.key), ["a", "b", "c", "d", "e"]);
  });

  test("any response but 503 proves a gateway alive", () => {
    for (const status of [200, 404, 405, 486, 500, 604]) {
      assert.equal(probeOutcome(status), "ok", status);
    }
    assert.equal(probeOutcome(503), "fail");
  });
});
