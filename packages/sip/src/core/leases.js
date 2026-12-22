// A trunk's channel leases and call rate. The leases are rows in the object's
// SQLite, and the one-second rate window is in memory.

export const DEFAULT_LEASE_TTL_MS = 90_000;

export class Leases {
  #sql;
  #admitted = []; // when each new lease of the last second was given

  /** `sql` is `ctx.storage.sql`. */
  constructor(sql) {
    this.#sql = sql;
    sql.exec("CREATE TABLE IF NOT EXISTS leases (id TEXT PRIMARY KEY, expires_at INTEGER NOT NULL)");
  }

  /**
   * Take or extend the lease `id`. Returns null, or the limit that refused a
   * new one: "channels" or "cps". A held lease costs neither.
   */
  acquire(id, now, { maxChannels = Infinity, maxCps = Infinity, ttlMs = DEFAULT_LEASE_TTL_MS }) {
    // No await between the count and the insert, so two calls cannot both take
    // the last channel.
    this.#sql.exec("DELETE FROM leases WHERE expires_at <= ?", now);
    if (!this.#holds(id, now)) {
      if (this.count(now) >= maxChannels) return "channels";
      this.#admitted = this.#admitted.filter((at) => at > now - 1000);
      if (this.#admitted.length >= maxCps) return "cps";
      this.#admitted.push(now);
    }
    this.#sql.exec("INSERT OR REPLACE INTO leases (id, expires_at) VALUES (?, ?)", id, now + ttlMs);
    return null;
  }

  /** Extend a lease. False if it has expired or was released. */
  renew(id, now, ttlMs = DEFAULT_LEASE_TTL_MS) {
    if (!this.#holds(id, now)) return false;
    this.#sql.exec("UPDATE leases SET expires_at = ? WHERE id = ?", now + ttlMs, id);
    return true;
  }

  release(id) {
    this.#sql.exec("DELETE FROM leases WHERE id = ?", id);
  }

  /** The number of leases held at `now`. */
  count(now) {
    return this.#sql.exec("SELECT COUNT(*) AS n FROM leases WHERE expires_at > ?", now).one().n;
  }

  #holds(id, now) {
    const query = "SELECT COUNT(*) AS n FROM leases WHERE id = ? AND expires_at > ?";
    return this.#sql.exec(query, id, now).one().n > 0;
  }
}
