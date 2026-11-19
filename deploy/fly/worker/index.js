const enc = new TextEncoder();

async function sha256Hex(input) {
  const digest = await crypto.subtle.digest("SHA-256", enc.encode(input));
  return Array.from(new Uint8Array(digest), (b) => b.toString(16).padStart(2, "0")).join("");
}

export class LedgerCell {
  constructor(state, env) {
    this.state = state;
    this.env = env;
    this.sql = state.storage.sql;
    this.sql.exec(
      "CREATE TABLE IF NOT EXISTS entries (" +
        "seq INTEGER PRIMARY KEY, " +
        "op_id TEXT UNIQUE, " +
        "payload TEXT NOT NULL, " +
        "prev_hash TEXT NOT NULL, " +
        "hash TEXT NOT NULL, " +
        "ts INTEGER NOT NULL)"
    );
    this.sql.exec(
      "CREATE TABLE IF NOT EXISTS alarm_log (" +
        "id INTEGER PRIMARY KEY AUTOINCREMENT, " +
        "event TEXT NOT NULL, " +
        "detail TEXT NOT NULL, " +
        "ts INTEGER NOT NULL)"
    );
    this._lock = Promise.resolve();
  }

  _serialized(fn) {
    const next = this._lock.then(fn, fn);
    this._lock = next.catch(() => {});
    return next;
  }

  async fetch(request) {
    const url = new URL(request.url);
    const version = this.env.DEPLOY_VERSION || "v1";

    if (request.method === "POST" && url.pathname.endsWith("/append")) {
      const body = await request.json().catch(() => ({}));
      const payload = typeof body.payload === "string" ? body.payload : JSON.stringify(body);
      const opId = typeof body.opId === "string" ? body.opId : null;

      return this._serialized(async () => {
        if (opId) {
          const existing = this.sql
            .exec("SELECT seq, hash FROM entries WHERE op_id = ?", opId)
            .toArray();
          if (existing.length > 0) {
            const countRow = this.sql.exec("SELECT COUNT(*) AS cnt FROM entries").toArray()[0];
            return Response.json({
              seq: existing[0].seq,
              hash: existing[0].hash,
              count: countRow.cnt,
              deduped: true,
              version,
            });
          }
        }
        const tipRows = this.sql
          .exec("SELECT seq, hash FROM entries ORDER BY seq DESC LIMIT 1")
          .toArray();
        const prevSeq = tipRows.length > 0 ? tipRows[0].seq : 0;
        const prevHash = tipRows.length > 0 ? tipRows[0].hash : "GENESIS";
        const seq = prevSeq + 1;
        const hash = await sha256Hex(`${prevHash}:${seq}:${payload}`);
        const ts = Date.now();

        this.sql
          .exec(
            "INSERT INTO entries (seq, op_id, payload, prev_hash, hash, ts) VALUES (?, ?, ?, ?, ?, ?)",
            seq,
            opId,
            payload,
            prevHash,
            hash,
            ts
          )
          .toArray();

        return Response.json({
          seq,
          hash,
          count: seq,
          deduped: false,
          version,
        });
      });
    }

    if (url.pathname.endsWith("/verify")) {
      return this._serialized(async () => {
        const rows = this.sql
          .exec("SELECT seq, op_id, payload, prev_hash, hash, ts FROM entries ORDER BY seq ASC")
          .toArray();
        let expectedPrev = "GENESIS";
        for (let i = 0; i < rows.length; i++) {
          const row = rows[i];
          const expectedSeq = i + 1;
          if (row.seq !== expectedSeq) {
            return Response.json(
              {
                valid: false,
                error: `sequence gap at index ${i}: expected ${expectedSeq}, got ${row.seq}`,
                count: rows.length,
                version,
              },
              { status: 500 }
            );
          }
          if (row.prev_hash !== expectedPrev) {
            return Response.json(
              {
                valid: false,
                error: `prev_hash mismatch at seq ${row.seq}`,
                count: rows.length,
                version,
              },
              { status: 500 }
            );
          }
          const expectedHash = await sha256Hex(`${expectedPrev}:${row.seq}:${row.payload}`);
          if (row.hash !== expectedHash) {
            return Response.json(
              {
                valid: false,
                error: `hash mismatch at seq ${row.seq}`,
                count: rows.length,
                version,
              },
              { status: 500 }
            );
          }
          expectedPrev = row.hash;
        }
        return Response.json({
          valid: true,
          count: rows.length,
          lastSeq: rows.length,
          hash: expectedPrev,
          version,
        });
      });
    }

    if (request.method === "POST" && url.pathname.endsWith("/alarm")) {
      const body = await request.json().catch(() => ({}));
      const delayMs = Number.isFinite(body.delayMs) ? Math.max(100, body.delayMs) : 5000;
      const fireAt = Date.now() + delayMs;
      await this.state.storage.setAlarm(fireAt);
      this.sql
        .exec(
          "INSERT INTO alarm_log (event, detail, ts) VALUES (?, ?, ?)",
          "armed",
          String(fireAt),
          Date.now()
        )
        .toArray();
      return Response.json({ armed: true, fireAt, version });
    }

    if (url.pathname.endsWith("/alarm-status")) {
      const events = this.sql
        .exec("SELECT id, event, detail, ts FROM alarm_log ORDER BY id ASC")
        .toArray();
      const armedCount = events.filter((e) => e.event === "armed").length;
      const firedCount = events.filter((e) => e.event === "fired").length;
      return Response.json({
        armedCount,
        firedCount,
        pendingAlarm: await this.state.storage.getAlarm(),
        events,
        version,
      });
    }

    return new Response("not found", { status: 404 });
  }

  async alarm(info) {
    this.sql
      .exec(
        "INSERT INTO alarm_log (event, detail, ts) VALUES (?, ?, ?)",
        "fired",
        `retryCount=${info ? info.retryCount : 0}`,
        Date.now()
      )
      .toArray();
  }
}

export class ChatRoom {
  constructor(state, env) {
    this.state = state;
    this.env = env;
    this.sql = state.storage.sql;
    this.sql.exec(
      "CREATE TABLE IF NOT EXISTS messages (" +
        "seq INTEGER PRIMARY KEY AUTOINCREMENT, " +
        "body TEXT NOT NULL, " +
        "ts INTEGER NOT NULL)"
    );
  }

  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname.endsWith("/messages")) {
      const rows = this.sql
        .exec("SELECT seq, body, ts FROM messages ORDER BY seq ASC")
        .toArray();
      return Response.json({ count: rows.length, messages: rows });
    }
    if (request.headers.get("Upgrade")?.toLowerCase() !== "websocket") {
      return new Response("websocket upgrade required", { status: 426 });
    }
    const pair = new WebSocketPair();
    const server = pair[0];
    this.state.acceptWebSocket(server);
    return new Response(null, { status: 101, webSocket: pair[1] });
  }

  async webSocketMessage(ws, message) {
    const body = typeof message === "string" ? message : new TextDecoder().decode(message);
    const ts = Date.now();
    const inserted = this.sql
      .exec("INSERT INTO messages (body, ts) VALUES (?, ?) RETURNING seq", body, ts)
      .toArray();
    const seq = inserted[0].seq;
    ws.send(JSON.stringify({ seq, echo: body, ts }));
  }

  async webSocketClose(ws, code, reason) {
    try {
      ws.close(code, reason);
    } catch {
      // already closed
    }
  }
}

export class QueueAudit {
  constructor(state, env) {
    this.state = state;
    this.env = env;
    this.sql = state.storage.sql;
    this.sql.exec(
      "CREATE TABLE IF NOT EXISTS deliveries (" +
        "id INTEGER PRIMARY KEY AUTOINCREMENT, " +
        "token TEXT UNIQUE NOT NULL, " +
        "ts INTEGER NOT NULL)"
    );
  }

  async fetch(request) {
    const url = new URL(request.url);
    if (request.method === "POST" && url.pathname.endsWith("/record")) {
      const body = await request.json();
      this.sql
        .exec(
          "INSERT OR IGNORE INTO deliveries (token, ts) VALUES (?, ?)",
          String(body.token),
          Date.now()
        )
        .toArray();
      return Response.json({ ok: true });
    }
    const token = url.searchParams.get("token");
    if (token) {
      const rows = this.sql
        .exec("SELECT id, token, ts FROM deliveries WHERE token = ?", token)
        .toArray();
      return Response.json({ found: rows.length > 0, row: rows[0] || null });
    }
    const countRow = this.sql.exec("SELECT COUNT(*) AS cnt FROM deliveries").toArray()[0];
    return Response.json({ total: countRow.cnt });
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const version = env.DEPLOY_VERSION || "v1";

    if (url.pathname === "/health") {
      return Response.json({ ok: true, service: "celld-fly-fleet-test", version });
    }

    const ledgerMatch = url.pathname.match(/^\/ledger\/([^/]+)\/(append|verify|alarm|alarm-status)$/);
    if (ledgerMatch) {
      const cellId = decodeURIComponent(ledgerMatch[1]);
      const id = env.LEDGER.idFromName(cellId);
      return env.LEDGER.get(id).fetch(request);
    }

    const roomMatch = url.pathname.match(/^\/room\/([^/]+)\/(ws|messages)$/);
    if (roomMatch) {
      const roomId = decodeURIComponent(roomMatch[1]);
      const id = env.CHAT_ROOM.idFromName(roomId);
      return env.CHAT_ROOM.get(id).fetch(request);
    }

    if (url.pathname === "/bindings/smoke") {
      const token = url.searchParams.get("token") || crypto.randomUUID();
      // 1. KV roundtrip
      const kvKey = `smoke:${token}`;
      await env.FLEET_KV.put(kvKey, `val:${token}`);
      const kvRead = await env.FLEET_KV.get(kvKey);
      await env.FLEET_KV.delete(kvKey);
      if (kvRead !== `val:${token}`) {
        return Response.json({ ok: false, error: `kv mismatch: ${kvRead}` }, { status: 500 });
      }

      // 2. R2 roundtrip (directly in Tigris fleet bucket under r2/)
      const r2Key = `smoke/${token}.txt`;
      await env.FLEET_R2.put(r2Key, `r2:${token}`, {
        httpMetadata: { contentType: "text/plain" },
        customMetadata: { smoke: token },
      });
      const r2Obj = await env.FLEET_R2.get(r2Key);
      const r2Text = r2Obj ? await r2Obj.text() : null;
      await env.FLEET_R2.delete(r2Key);
      if (r2Text !== `r2:${token}`) {
        return Response.json({ ok: false, error: `r2 mismatch: ${r2Text}` }, { status: 500 });
      }

      // 3. Queue send + check audit endpoint
      await env.FLEET_QUEUE.send({ token, ts: Date.now() });
      return Response.json({ ok: true, token, kv: true, r2: true, queued: true, version });
    }

    if (url.pathname === "/bindings/queue-check") {
      const id = env.QUEUE_AUDIT.idFromName("global");
      return env.QUEUE_AUDIT.get(id).fetch(request);
    }

    return Response.json({
      ok: true,
      service: "celld-fly-fleet-test",
      version,
      routes: [
        "GET /health",
        "POST /ledger/:id/append",
        "GET /ledger/:id/verify",
        "POST /ledger/:id/alarm",
        "GET /ledger/:id/alarm-status",
        "GET /room/:id/ws",
        "GET /room/:id/messages",
        "GET /bindings/smoke",
        "GET /bindings/queue-check?token=...",
      ],
    });
  },

  async queue(batch, env) {
    const id = env.QUEUE_AUDIT.idFromName("global");
    const stub = env.QUEUE_AUDIT.get(id);
    for (const message of batch.messages) {
      await stub.fetch("https://queue-audit/record", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ token: message.body.token }),
      });
      message.ack();
    }
  },
};
