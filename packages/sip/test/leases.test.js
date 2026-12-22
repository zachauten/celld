import assert from "node:assert/strict";
import { DatabaseSync } from "node:sqlite";
import { beforeEach, describe, test } from "node:test";
import { Leases } from "../src/core/leases.js";

// The part of a Durable Object's `ctx.storage.sql` that leases.js uses.
function fakeSql() {
  const db = new DatabaseSync(":memory:");
  return {
    exec(query, ...params) {
      const rows = db.prepare(query).all(...params);
      return {
        one() {
          assert.equal(rows.length, 1);
          return rows[0];
        },
      };
    },
  };
}

describe("leases", () => {
  let sql;
  let leases;

  beforeEach(() => {
    sql = fakeSql();
    leases = new Leases(sql);
  });

  const take = (id, now, limits = {}) =>
    leases.acquire(id, now, { maxChannels: 2, maxCps: Infinity, ttlMs: 1000, ...limits });

  test("admits up to the channel limit, and again after a release", () => {
    assert.equal(take("a", 0), null);
    assert.equal(take("b", 0), null);
    assert.equal(take("c", 0), "channels");
    assert.equal(leases.count(0), 2);
    leases.release("a");
    assert.equal(take("c", 0), null);
  });

  test("admits a held lease again, without a channel or CPS", () => {
    const limits = { maxChannels: 2, maxCps: 2 };
    assert.equal(take("a", 0, limits), null);
    assert.equal(take("a", 1, limits), null);
    assert.equal(take("a", 2, limits), null);
    assert.equal(leases.count(2), 1);
    assert.equal(take("b", 3, limits), null);
    // Also when the trunk is full.
    assert.equal(take("a", 4, limits), null);
  });

  test("reclaims an expired lease, and keeps one that was renewed", () => {
    assert.equal(take("a", 0), null);
    assert.equal(take("b", 0), null);
    assert.equal(leases.renew("a", 800, 1000), true);
    assert.equal(leases.count(999), 2);
    assert.equal(leases.count(1000), 1);
    assert.equal(take("c", 1000), null);
    assert.equal(take("d", 1000), "channels");
  });

  test("does not revive a lease that expired or was released", () => {
    take("a", 0);
    assert.equal(leases.renew("a", 1000, 1000), false);
    assert.equal(leases.count(1000), 0);
    take("b", 1000);
    leases.release("b");
    assert.equal(leases.renew("b", 1001, 1000), false);
    assert.equal(leases.renew("unknown", 1001, 1000), false);
    assert.equal(leases.count(1001), 0);
  });

  test("a second acquire extends the lease", () => {
    take("a", 0);
    take("a", 900);
    assert.equal(leases.count(1800), 1);
    assert.equal(leases.count(1900), 0);
  });

  test("admits maxCps new leases in any one second", () => {
    const limits = { maxChannels: 10, maxCps: 2, ttlMs: 60_000 };
    assert.equal(take("a", 0, limits), null);
    assert.equal(take("b", 600, limits), null);
    assert.equal(take("c", 999, limits), "cps");
    assert.equal(leases.count(999), 2);
    // The first has left the window, and the rejected one never entered it.
    assert.equal(take("c", 1000, limits), null);
    assert.equal(take("d", 1500, limits), "cps");
    assert.equal(take("d", 1600, limits), null);
  });

  test("a lease refused for channels does not count against CPS", () => {
    const limits = { maxChannels: 1, maxCps: 2 };
    take("a", 0, limits);
    assert.equal(take("b", 0, limits), "channels");
    leases.release("a");
    assert.equal(take("b", 0, limits), null);
  });

  test("admits nothing at a limit of zero", () => {
    assert.equal(take("a", 0, { maxChannels: 0 }), "channels");
    assert.equal(take("a", 0, { maxCps: 0 }), "cps");
  });

  test("keeps the leases over a restart", () => {
    take("a", 0);
    assert.equal(new Leases(sql).count(0), 1);
  });
});
