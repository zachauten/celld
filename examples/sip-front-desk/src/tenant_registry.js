import { DurableObject } from "cloudflare:workers";

const SEED_ORDERS = {
  "1042": {
    order_id: "1042",
    customer: "Rivera Logistics",
    status: "in_transit",
    carrier: "FedEx Freight",
    eta: "Tomorrow by 2:00 PM",
    total_usd: 1480.0,
    items: ["12x SIP Desk Phones", "2x PoE Switches"],
  },
  "1043": {
    order_id: "1043",
    customer: "Northwind Dental",
    status: "backordered",
    carrier: "UPS Ground",
    eta: "Next Tuesday",
    total_usd: 620.5,
    items: ["4x DECT Wireless Handsets"],
  },
  "1044": {
    order_id: "1044",
    customer: "Harbor Clinic",
    status: "delivered",
    carrier: "UPS Next Day",
    eta: "Delivered yesterday at 10:14 AM",
    total_usd: 2350.0,
    items: ["1x SBC Appliance", "20x Headsets"],
  },
};

export function normalizeDid(raw) {
  let s = String(raw || "").trim().toLowerCase();
  const angle = s.match(/<([^>]+)>/);
  if (angle) s = angle[1];
  s = s.replace(/^sips?:/i, "");
  const atIdx = s.indexOf("@");
  if (atIdx >= 0) s = s.slice(0, atIdx);
  s = s.split(";")[0].split("?")[0].trim();
  return s.replace(/^\+/, "") || "acme";
}

function rowToTenant(row) {
  if (!row) return null;
  return {
    did: row.did,
    companyName: row.company_name,
    voice: row.voice,
    model: row.model,
    systemInstruction: row.system_instruction,
    greeting: row.greeting,
    spriteName: row.sprite_name,
    transferUri: row.transfer_uri,
    transferUser: row.transfer_user || "",
    transferPassword: row.transfer_password || "",
    activeCheckpointId: row.active_checkpoint_id || "",
    updatedAt: row.updated_at,
  };
}

function rowToCall(row) {
  let toolCalls = [];
  let transcript = [];
  try {
    toolCalls = JSON.parse(row.tool_calls_json || "[]");
  } catch {}
  try {
    transcript = JSON.parse(row.transcript_json || "[]");
  } catch {}
  return {
    callId: row.call_id,
    did: row.did,
    callerUri: row.caller_uri,
    status: row.status,
    startedAt: row.started_at,
    endedAt: row.ended_at,
    durationSec: row.duration_sec,
    transferredTo: row.transferred_to || null,
    spriteMode: row.sprite_mode || "simulated",
    toolCalls,
    transcript,
    summary: row.summary || "",
  };
}

export class TenantRegistry extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.sql = ctx.storage.sql;
    this.#initSchema();
  }

  #initSchema() {
    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS tenants (
        did TEXT PRIMARY KEY,
        company_name TEXT NOT NULL,
        voice TEXT NOT NULL,
        model TEXT NOT NULL,
        system_instruction TEXT NOT NULL,
        greeting TEXT NOT NULL,
        sprite_name TEXT NOT NULL,
        transfer_uri TEXT NOT NULL,
        transfer_user TEXT NOT NULL DEFAULT '',
        transfer_password TEXT NOT NULL DEFAULT '',
        active_checkpoint_id TEXT NOT NULL DEFAULT '',
        updated_at INTEGER NOT NULL
      );

      CREATE TABLE IF NOT EXISTS call_records (
        call_id TEXT PRIMARY KEY,
        did TEXT NOT NULL,
        caller_uri TEXT NOT NULL,
        status TEXT NOT NULL,
        started_at INTEGER NOT NULL,
        ended_at INTEGER,
        duration_sec REAL NOT NULL DEFAULT 0,
        transferred_to TEXT NOT NULL DEFAULT '',
        sprite_mode TEXT NOT NULL DEFAULT 'simulated',
        tool_calls_json TEXT NOT NULL DEFAULT '[]',
        transcript_json TEXT NOT NULL DEFAULT '[]',
        summary TEXT NOT NULL DEFAULT ''
      );

      CREATE TABLE IF NOT EXISTS sim_tickets (
        ticket_id TEXT PRIMARY KEY,
        did TEXT NOT NULL,
        customer TEXT NOT NULL,
        subject TEXT NOT NULL,
        priority TEXT NOT NULL,
        details TEXT NOT NULL,
        created_at INTEGER NOT NULL,
        status TEXT NOT NULL
      );

      CREATE TABLE IF NOT EXISTS sim_checkpoints (
        checkpoint_id TEXT PRIMARY KEY,
        did TEXT NOT NULL,
        comment TEXT NOT NULL,
        created_at INTEGER NOT NULL
      );

      CREATE TABLE IF NOT EXISTS callbacks (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        did TEXT NOT NULL,
        call_id TEXT NOT NULL,
        caller_uri TEXT NOT NULL,
        caller_note TEXT NOT NULL,
        scheduled_for INTEGER NOT NULL,
        status TEXT NOT NULL
      );
    `);

    const countRow = this.sql.exec("SELECT COUNT(*) AS cnt FROM tenants").one();
    if (!countRow || countRow.cnt === 0) {
      this.#seedDefaultTenant();
    }
  }

  #seedDefaultTenant() {
    const now = Date.now();
    const defaultModel = this.env.GEMINI_MODEL || "gemini-2.5-flash-native-audio-preview-12-2025";
    const defaultVoice = this.env.GEMINI_VOICE || "Aoede";
    const defaultTransfer = this.env.DEFAULT_TRANSFER_URI || "sip:echo@127.0.0.1:5070";

    this.sql.exec(
      `INSERT OR IGNORE INTO tenants (
        did, company_name, voice, model, system_instruction, greeting,
        sprite_name, transfer_uri, transfer_user, transfer_password,
        active_checkpoint_id, updated_at
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, '', '', '', ?)`,
      "acme",
      "Acme Telecom Supply",
      defaultVoice,
      defaultModel,
      "You are the AI Front Desk and Back-Office Worker for Acme Telecom Supply. " +
        "Keep spoken responses crisp, friendly, and natural for a phone call. " +
        "Use run_backoffice_tool to look up orders (try order 1042, 1043, or 1044), create support tickets, or generate SIP seat quotes in the customer's sandbox. " +
        "If the caller asks for a human specialist or complex billing escalation, call transfer_to_human immediately with a concise summary argument—do not ask for confirmation first.",
      "Greet the caller warmly on behalf of Acme Telecom Supply and ask how you can help today.",
      "frontdesk-acme",
      defaultTransfer,
      now,
    );
  }

  async listTenants() {
    const rows = this.sql.exec("SELECT * FROM tenants ORDER BY did ASC").toArray();
    return rows.map(rowToTenant);
  }

  async getTenantByDid(rawDid, { fallbackDefault = true } = {}) {
    const did = normalizeDid(rawDid);
    const exact = this.sql.exec("SELECT * FROM tenants WHERE did = ?", did).toArray()[0];
    if (exact) return rowToTenant(exact);
    if (!fallbackDefault) return null;

    const acme = this.sql.exec("SELECT * FROM tenants WHERE did = 'acme'").toArray()[0];
    if (acme) return rowToTenant(acme);
    const first = this.sql.exec("SELECT * FROM tenants ORDER BY did ASC LIMIT 1").toArray()[0];
    return rowToTenant(first);
  }

  async upsertTenant(rawDid, payload = {}) {
    const did = normalizeDid(rawDid);
    const existing = await this.getTenantByDid(did, { fallbackDefault: false });
    const now = Date.now();

    const merged = {
      did,
      companyName: String(payload.companyName ?? existing?.companyName ?? `Tenant ${did}`).trim(),
      voice: String(payload.voice ?? existing?.voice ?? this.env.GEMINI_VOICE ?? "Aoede").trim(),
      model: String(
        payload.model ??
          existing?.model ??
          this.env.GEMINI_MODEL ??
          "gemini-2.5-flash-native-audio-preview-12-2025",
      ).trim(),
      systemInstruction: String(
        payload.systemInstruction ??
          existing?.systemInstruction ??
          `You are the AI Front Desk for ${payload.companyName || did}. Be concise and use your back-office tools to help callers.`,
      ).trim(),
      greeting: String(
        payload.greeting ??
          existing?.greeting ??
          `Greet the caller on behalf of ${payload.companyName || did} and ask how you can help.`,
      ).trim(),
      spriteName: String(payload.spriteName ?? existing?.spriteName ?? `frontdesk-${did}`).trim(),
      transferUri: String(
        payload.transferUri ??
          existing?.transferUri ??
          this.env.DEFAULT_TRANSFER_URI ??
          "sip:echo@127.0.0.1:5070",
      ).trim(),
      transferUser: String(payload.transferUser ?? existing?.transferUser ?? "").trim(),
      transferPassword: String(payload.transferPassword ?? existing?.transferPassword ?? "").trim(),
      activeCheckpointId: String(
        payload.activeCheckpointId ?? existing?.activeCheckpointId ?? "",
      ).trim(),
      updatedAt: now,
    };

    this.sql.exec(
      `INSERT INTO tenants (
        did, company_name, voice, model, system_instruction, greeting,
        sprite_name, transfer_uri, transfer_user, transfer_password,
        active_checkpoint_id, updated_at
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      ON CONFLICT(did) DO UPDATE SET
        company_name = excluded.company_name,
        voice = excluded.voice,
        model = excluded.model,
        system_instruction = excluded.system_instruction,
        greeting = excluded.greeting,
        sprite_name = excluded.sprite_name,
        transfer_uri = excluded.transfer_uri,
        transfer_user = excluded.transfer_user,
        transfer_password = excluded.transfer_password,
        active_checkpoint_id = excluded.active_checkpoint_id,
        updated_at = excluded.updated_at`,
      merged.did,
      merged.companyName,
      merged.voice,
      merged.model,
      merged.systemInstruction,
      merged.greeting,
      merged.spriteName,
      merged.transferUri,
      merged.transferUser,
      merged.transferPassword,
      merged.activeCheckpointId,
      merged.updatedAt,
    );

    return merged;
  }

  async deleteTenant(rawDid) {
    const did = normalizeDid(rawDid);
    this.sql.exec("DELETE FROM tenants WHERE did = ?", did);
    return { deleted: true, did };
  }

  async setActiveCheckpoint(rawDid, checkpointId, comment = "") {
    const did = normalizeDid(rawDid);
    const now = Date.now();
    this.sql.exec(
      "UPDATE tenants SET active_checkpoint_id = ?, updated_at = ? WHERE did = ?",
      checkpointId,
      now,
      did,
    );
    this.sql.exec(
      `INSERT OR REPLACE INTO sim_checkpoints (checkpoint_id, did, comment, created_at)
       VALUES (?, ?, ?, ?)`,
      checkpointId,
      did,
      comment || "Checkpoint",
      now,
    );
    return { did, checkpointId, updatedAt: now };
  }

  async listCheckpoints(rawDid) {
    const did = normalizeDid(rawDid);
    return this.sql
      .exec(
        "SELECT checkpoint_id AS checkpointId, did, comment, created_at AS createdAt FROM sim_checkpoints WHERE did = ? ORDER BY created_at DESC LIMIT 20",
        did,
      )
      .toArray();
  }

  async recordCall(cdr) {
    this.sql.exec(
      `INSERT INTO call_records (
        call_id, did, caller_uri, status, started_at, ended_at,
        duration_sec, transferred_to, sprite_mode, tool_calls_json,
        transcript_json, summary
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      ON CONFLICT(call_id) DO UPDATE SET
        status = excluded.status,
        ended_at = excluded.ended_at,
        duration_sec = excluded.duration_sec,
        transferred_to = excluded.transferred_to,
        sprite_mode = excluded.sprite_mode,
        tool_calls_json = excluded.tool_calls_json,
        transcript_json = excluded.transcript_json,
        summary = excluded.summary`,
      cdr.callId,
      normalizeDid(cdr.did),
      cdr.callerUri || "",
      cdr.status || "ended",
      cdr.startedAt || Date.now(),
      cdr.endedAt || null,
      Number(cdr.durationSec || 0),
      cdr.transferredTo || "",
      cdr.spriteMode || "simulated",
      JSON.stringify(cdr.toolCalls || []),
      JSON.stringify(cdr.transcript || []),
      cdr.summary || "",
    );
    return { recorded: true, callId: cdr.callId };
  }

  async listCalls(rawDid = null, limit = 30) {
    const safeLimit = Math.max(1, Math.min(100, Number(limit) || 30));
    if (rawDid) {
      const did = normalizeDid(rawDid);
      const rows = this.sql
        .exec(
          "SELECT * FROM call_records WHERE did = ? ORDER BY started_at DESC LIMIT ?",
          did,
          safeLimit,
        )
        .toArray();
      return rows.map(rowToCall);
    }
    const rows = this.sql
      .exec("SELECT * FROM call_records ORDER BY started_at DESC LIMIT ?", safeLimit)
      .toArray();
    return rows.map(rowToCall);
  }

  async recordCallback({ did, callId, callerUri, callerNote, delaySeconds }) {
    const scheduledFor = Date.now() + Math.max(10, Number(delaySeconds) || 300) * 1000;
    this.sql.exec(
      `INSERT INTO callbacks (did, call_id, caller_uri, caller_note, scheduled_for, status)
       VALUES (?, ?, ?, ?, ?, 'scheduled')`,
      normalizeDid(did),
      callId || "",
      callerUri || "",
      String(callerNote || ""),
      scheduledFor,
    );
    return { scheduled: true, scheduledFor };
  }

  async listCallbacks(rawDid = null) {
    if (rawDid) {
      return this.sql
        .exec(
          "SELECT * FROM callbacks WHERE did = ? ORDER BY id DESC LIMIT 20",
          normalizeDid(rawDid),
        )
        .toArray();
    }
    return this.sql.exec("SELECT * FROM callbacks ORDER BY id DESC LIMIT 20").toArray();
  }

  /**
   * Local SQLite-backed simulator used when SPRITES_TOKEN is unset.
   * Mirrors the exact JSON contract of the Python scripts in src/sprites.js.
   */
  async simulateBackofficeTool(rawDid, tool, params = {}) {
    const did = normalizeDid(rawDid);

    if (tool === "lookup_order") {
      const orderId = String(params.order_id || params.orderId || "")
        .replace(/^#/, "")
        .trim();
      const order = SEED_ORDERS[orderId];
      if (!order) {
        return {
          found: false,
          order_id: orderId,
          known_order_ids: Object.keys(SEED_ORDERS),
          message: `Order ${orderId || "(missing)"} was not found.`,
        };
      }
      return { found: true, order };
    }

    if (tool === "create_ticket") {
      const bytes = new Uint8Array(3);
      crypto.getRandomValues(bytes);
      const suffix = Array.from(bytes, (b) => b.toString(16).padStart(2, "0"))
        .join("")
        .toUpperCase();
      const ticket = {
        ticket_id: `TKT-${suffix}`,
        customer: String(params.customer || "Unknown Caller"),
        subject: String(params.subject || "General support request"),
        priority: String(params.priority || "normal"),
        details: String(params.details || ""),
        created_at: Date.now(),
        status: "open",
      };
      this.sql.exec(
        `INSERT INTO sim_tickets (ticket_id, did, customer, subject, priority, details, created_at, status)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
        ticket.ticket_id,
        did,
        ticket.customer,
        ticket.subject,
        ticket.priority,
        ticket.details,
        ticket.created_at,
        ticket.status,
      );
      return { created: true, ticket };
    }

    if (tool === "generate_quote") {
      const seats = Math.max(1, Number(params.seats) || 10);
      const plan = String(params.plan || "business").toLowerCase();
      const unitPrice = { starter: 19, business: 29, enterprise: 45 }[plan] || 29;
      const discountPct = seats >= 50 ? 15 : seats >= 20 ? 10 : 0;
      const monthlyTotal = Number((seats * unitPrice * (1 - discountPct / 100)).toFixed(2));
      const bytes = new Uint8Array(3);
      crypto.getRandomValues(bytes);
      const suffix = Array.from(bytes, (b) => b.toString(16).padStart(2, "0"))
        .join("")
        .toUpperCase();
      return {
        generated: true,
        quote: {
          quote_id: `Q-${suffix}`,
          plan,
          seats,
          unit_price_usd: unitPrice,
          volume_discount_pct: discountPct,
          monthly_total_usd: monthlyTotal,
          includes: ["Unlimited US/Canada SIP Trunking", "AI Front Desk DID", "SRTP + HD Voice"],
        },
      };
    }

    if (tool === "custom_command") {
      return {
        simulated: true,
        command: String(params.command || ""),
        stdout: `[simulated sprite for ${did}] executed: ${params.command || "(empty)"}`,
      };
    }

    throw new Error(`Unsupported backoffice tool: ${tool}`);
  }
}
