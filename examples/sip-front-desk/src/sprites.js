/**
 * Fly.io Sprites REST API client (https://api.sprites.dev/v1/sprites)
 * with a built-in local simulator fallback when SPRITES_TOKEN is unset.
 */

const DEFAULT_API_BASE = "https://api.sprites.dev";
const DEFAULT_API_VERSION = "2026-12-01";

function shellQuote(value) {
  return `'${String(value).replace(/'/g, `'\\''`)}'`;
}

function buildSeedScript() {
  return `set -euo pipefail
mkdir -p /workspace/tools /workspace/data

cat <<'EOF' > /workspace/data/orders.json
{
  "1042": {
    "order_id": "1042",
    "customer": "Rivera Logistics",
    "status": "in_transit",
    "carrier": "FedEx Freight",
    "eta": "Tomorrow by 2:00 PM",
    "total_usd": 1480.00,
    "items": ["12x SIP Desk Phones", "2x PoE Switches"]
  },
  "1043": {
    "order_id": "1043",
    "customer": "Northwind Dental",
    "status": "backordered",
    "carrier": "UPS Ground",
    "eta": "Next Tuesday",
    "total_usd": 620.50,
    "items": ["4x DECT Wireless Handsets"]
  },
  "1044": {
    "order_id": "1044",
    "customer": "Harbor Clinic",
    "status": "delivered",
    "carrier": "UPS Next Day",
    "eta": "Delivered yesterday at 10:14 AM",
    "total_usd": 2350.00,
    "items": ["1x SBC Appliance", "20x Headsets"]
  }
}
EOF

if [ ! -f /workspace/data/tickets.json ]; then
  echo '[]' > /workspace/data/tickets.json
fi

cat <<'EOF' > /workspace/tools/lookup_order.py
#!/usr/bin/env python3
import json, sys

params = json.loads(sys.argv[1]) if len(sys.argv) > 1 else {}
order_id = str(params.get("order_id", "")).lstrip("#").strip()

with open("/workspace/data/orders.json", "r", encoding="utf-8") as f:
    orders = json.load(f)

order = orders.get(order_id)
if not order:
    print(json.dumps({
        "found": False,
        "order_id": order_id,
        "known_order_ids": sorted(orders.keys()),
        "message": f"Order {order_id} was not found."
    }))
else:
    print(json.dumps({"found": True, "order": order}))
EOF

cat <<'EOF' > /workspace/tools/create_ticket.py
#!/usr/bin/env python3
import json, sys, time, uuid

params = json.loads(sys.argv[1]) if len(sys.argv) > 1 else {}
ticket = {
    "ticket_id": "TKT-" + uuid.uuid4().hex[:6].upper(),
    "customer": params.get("customer", "Unknown Caller"),
    "subject": params.get("subject", "General support request"),
    "priority": params.get("priority", "normal"),
    "details": params.get("details", ""),
    "created_at": int(time.time() * 1000),
    "status": "open"
}

try:
    with open("/workspace/data/tickets.json", "r", encoding="utf-8") as f:
        tickets = json.load(f)
except Exception:
    tickets = []

tickets.append(ticket)
with open("/workspace/data/tickets.json", "w", encoding="utf-8") as f:
    json.dump(tickets, f, indent=2)

print(json.dumps({"created": True, "ticket": ticket}))
EOF

cat <<'EOF' > /workspace/tools/generate_quote.py
#!/usr/bin/env python3
import json, sys, uuid

params = json.loads(sys.argv[1]) if len(sys.argv) > 1 else {}
seats = max(1, int(params.get("seats", 10)))
plan = str(params.get("plan", "business")).lower()
unit_price = {"starter": 19, "business": 29, "enterprise": 45}.get(plan, 29)
discount_pct = 15 if seats >= 50 else (10 if seats >= 20 else 0)
subtotal = seats * unit_price
monthly_total = round(subtotal * (1 - discount_pct / 100.0), 2)

quote = {
    "quote_id": "Q-" + uuid.uuid4().hex[:6].upper(),
    "plan": plan,
    "seats": seats,
    "unit_price_usd": unit_price,
    "volume_discount_pct": discount_pct,
    "monthly_total_usd": monthly_total,
    "includes": ["Unlimited US/Canada SIP Trunking", "AI Front Desk DID", "SRTP + HD Voice"]
}
print(json.dumps({"generated": True, "quote": quote}))
EOF

chmod +x /workspace/tools/*.py
echo '{"seeded": true, "tools": ["lookup_order", "create_ticket", "generate_quote"]}'`;
}

export class SpritesClient {
  constructor(env) {
    this.token = (env?.SPRITES_TOKEN || "").trim();
    this.baseUrl = (env?.SPRITES_API_BASE || DEFAULT_API_BASE).replace(/\/+$/, "");
    this.apiVersion = (env?.SPRITES_API_VERSION || DEFAULT_API_VERSION).trim();
  }

  get mode() {
    return this.token ? "live" : "simulated";
  }

  isLive() {
    return Boolean(this.token);
  }

  #headers() {
    return {
      Authorization: `Bearer ${this.token}`,
      "Content-Type": "application/json",
      "Sprites-Api-Version": this.apiVersion,
    };
  }

  async #request(method, path, body, timeoutMs = 20000) {
    const url = `${this.baseUrl}${path}`;
    const init = {
      method,
      headers: this.#headers(),
    };
    if (body !== undefined) {
      init.body = JSON.stringify(body);
    }
    if (typeof AbortSignal !== "undefined" && typeof AbortSignal.timeout === "function") {
      init.signal = AbortSignal.timeout(timeoutMs);
    }

    const res = await fetch(url, init);
    const text = await res.text();
    let data = null;
    try {
      data = text ? JSON.parse(text) : {};
    } catch {
      data = { raw: text };
    }
    if (!res.ok) {
      const detail =
        (data && (data.error || data.message || data.raw)) ||
        `${res.status} ${res.statusText}`;
      throw new Error(`Sprites API ${method} ${path} failed (${res.status}): ${detail}`);
    }
    return data;
  }

  async ensureSprite(spriteName, config = {}) {
    const startedAt = Date.now();
    if (!this.isLive()) {
      return {
        mode: "simulated",
        spriteName,
        status: "ready",
        latencyMs: Date.now() - startedAt,
      };
    }

    const url = `${this.baseUrl}/v1/sprites`;
    const init = {
      method: "POST",
      headers: this.#headers(),
      body: JSON.stringify({
        name: spriteName,
        wait_for_capacity: true,
        ...config,
      }),
    };
    if (typeof AbortSignal !== "undefined" && typeof AbortSignal.timeout === "function") {
      init.signal = AbortSignal.timeout(30000);
    }

    const res = await fetch(url, init);
    const text = await res.text();
    let data = null;
    try {
      data = text ? JSON.parse(text) : {};
    } catch {
      data = { raw: text };
    }

    // 409 Conflict / already exists means the sprite is already provisioned
    if (!res.ok && res.status !== 409 && !/already exists/i.test(text)) {
      const detail =
        (data && (data.error || data.message || data.raw)) ||
        `${res.status} ${res.statusText}`;
      throw new Error(`Sprites API POST /v1/sprites failed (${res.status}): ${detail}`);
    }

    return {
      mode: "live",
      spriteName,
      created: res.status !== 409,
      latencyMs: Date.now() - startedAt,
      data,
    };
  }

  async exec(spriteName, command, opts = {}) {
    const startedAt = Date.now();
    if (!this.isLive()) {
      return {
        mode: "simulated",
        spriteName,
        command,
        exitCode: 0,
        stdout: `[simulated sprite:${spriteName}] $ ${command}\n`,
        stderr: "",
        latencyMs: Date.now() - startedAt,
      };
    }

    const qs = new URLSearchParams();
    qs.append("cmd", "bash");
    qs.append("stdin", "true");
    if (opts.dir) {
      qs.append("dir", opts.dir);
    }
    if (opts.env && typeof opts.env === "object") {
      for (const [k, v] of Object.entries(opts.env)) {
        qs.append("env", `${k}=${v}`);
      }
    }

    const path = `/v1/sprites/${encodeURIComponent(spriteName)}/exec?${qs.toString()}`;
    const url = `${this.baseUrl}${path}`;
    const init = {
      method: "POST",
      headers: {
        Authorization: `Bearer ${this.token}`,
        "Content-Type": "application/octet-stream",
        "Sprites-Api-Version": this.apiVersion,
      },
      body: `${command}\n`,
    };
    if (typeof AbortSignal !== "undefined" && typeof AbortSignal.timeout === "function") {
      init.signal = AbortSignal.timeout(opts.timeoutMs || 25000);
    }

    const res = await fetch(url, init);
    const text = await res.text();
    if (!res.ok) {
      let detail = text;
      try {
        const parsed = JSON.parse(text);
        detail = parsed.error || parsed.message || text;
      } catch {}
      const err = new Error(
        `Sprites API POST /v1/sprites/${spriteName}/exec failed (${res.status}): ${detail || res.statusText}`,
      );
      err.status = res.status;
      throw err;
    }

    // Strip Fly Sprites multiplexed stream framing bytes (e.g. leading 0x01 stdout
    // marker and trailing 0x03 <exitCode> frame) if present.
    let stdout = text;
    let stderr = "";
    let exitCode = 0;
    const exitFrameMatch = /\x03([\s\S])$/.exec(stdout);
    if (exitFrameMatch) {
      exitCode = exitFrameMatch[1].charCodeAt(0);
      stdout = stdout.slice(0, -2);
    }
    stdout = stdout.replace(/^[\x00-\x08\x0b\x0c\x0e-\x1f]+/, "").replace(/[\x00-\x08\x0b\x0c\x0e-\x1f]+$/, "");
    try {
      const data = JSON.parse(stdout);
      if (data && typeof data === "object" && ("stdout" in data || "output" in data)) {
        stdout = typeof data.stdout === "string" ? data.stdout : String(data.output ?? "");
        stderr = typeof data.stderr === "string" ? data.stderr : "";
        exitCode = Number.isInteger(data.exit_code)
          ? data.exit_code
          : Number.isInteger(data.exitCode)
            ? data.exitCode
            : exitCode;
      }
    } catch {}

    return {
      mode: "live",
      spriteName,
      command,
      exitCode,
      stdout,
      stderr,
      latencyMs: Date.now() - startedAt,
    };
  }

  async checkpoint(spriteName, comment = "Carrier portal checkpoint") {
    const startedAt = Date.now();
    if (!this.isLive()) {
      const checkpointId = `chk_sim_${Date.now().toString(36)}`;
      return {
        mode: "simulated",
        spriteName,
        checkpointId,
        comment,
        latencyMs: Date.now() - startedAt,
      };
    }

    const data = await this.#request(
      "POST",
      `/v1/sprites/${encodeURIComponent(spriteName)}/checkpoint`,
      { comment },
    );
    const checkpointId =
      data?.checkpoint_id || data?.id || data?.checkpoint?.id || `chk_${Date.now().toString(36)}`;
    return {
      mode: "live",
      spriteName,
      checkpointId,
      comment,
      latencyMs: Date.now() - startedAt,
      data,
    };
  }

  async restore(spriteName, checkpointId) {
    const startedAt = Date.now();
    if (!this.isLive()) {
      return {
        mode: "simulated",
        spriteName,
        checkpointId,
        restored: true,
        latencyMs: Date.now() - startedAt,
      };
    }

    const data = await this.#request(
      "POST",
      `/v1/sprites/${encodeURIComponent(spriteName)}/restore`,
      { checkpoint_id: checkpointId },
    );
    return {
      mode: "live",
      spriteName,
      checkpointId,
      restored: true,
      latencyMs: Date.now() - startedAt,
      data,
    };
  }

  async seedDemoWorkspace(spriteName) {
    await this.ensureSprite(spriteName);
    if (!this.isLive()) {
      return {
        mode: "simulated",
        spriteName,
        seeded: true,
        tools: ["lookup_order", "create_ticket", "generate_quote"],
      };
    }
    const res = await this.exec(spriteName, buildSeedScript());
    return {
      mode: "live",
      spriteName,
      seeded: res.exitCode === 0,
      stdout: res.stdout,
      stderr: res.stderr,
      latencyMs: res.latencyMs,
    };
  }

  /**
   * Executes a named back-office tool in the tenant's Sprite microVM,
   * or delegates to the local simulator callback when SPRITES_TOKEN is unset.
   */
  async runBackofficeTool(spriteName, tool, params = {}, localSimulator = null) {
    const startedAt = Date.now();
    if (!this.isLive() && typeof localSimulator === "function") {
      const simResult = await localSimulator(tool, params);
      return {
        mode: "simulated",
        spriteName,
        tool,
        latencyMs: Date.now() - startedAt,
        result: simResult,
      };
    }

    const serialized = JSON.stringify(params || {});
    let command;
    switch (tool) {
      case "lookup_order":
        command = `python3 /workspace/tools/lookup_order.py ${shellQuote(serialized)}`;
        break;
      case "create_ticket":
        command = `python3 /workspace/tools/create_ticket.py ${shellQuote(serialized)}`;
        break;
      case "generate_quote":
        command = `python3 /workspace/tools/generate_quote.py ${shellQuote(serialized)}`;
        break;
      case "custom_command":
        if (!params?.command || typeof params.command !== "string") {
          throw new Error("custom_command requires params.command");
        }
        command = params.command;
        break;
      default:
        throw new Error(`Unknown backoffice tool: ${tool}`);
    }

    let execRes;
    try {
      execRes = await this.exec(spriteName, command);
    } catch (err) {
      // Auto-provision & seed the Sprite on first use if it doesn't exist yet
      if (err?.status === 404 || /sprite not found/i.test(String(err?.message || ""))) {
        await this.seedDemoWorkspace(spriteName);
        execRes = await this.exec(spriteName, command);
      } else {
        throw err;
      }
    }

    if (
      tool !== "custom_command" &&
      /No such file or directory/i.test(`${execRes.stdout}\n${execRes.stderr}`)
    ) {
      await this.seedDemoWorkspace(spriteName);
      execRes = await this.exec(spriteName, command);
    }

    let parsed = null;
    try {
      const cleaned = execRes.stdout
        .replace(/^[\x00-\x1f]+/, "")
        .replace(/[\x00-\x1f]+$/, "")
        .trim();
      parsed = JSON.parse(cleaned);
    } catch {
      parsed = { stdout: execRes.stdout, stderr: execRes.stderr, exitCode: execRes.exitCode };
    }

    return {
      mode: execRes.mode,
      spriteName,
      tool,
      latencyMs: execRes.latencyMs,
      exitCode: execRes.exitCode,
      result: parsed,
    };
  }
}
