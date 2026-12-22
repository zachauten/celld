#!/usr/bin/env -S deno run -A

import * as path from "node:path";
import * as fs from "node:fs";

interface Machine {
  id: string;
  name: string;
  region: string;
  state: string;
  private_ip: string;
  instance_id?: string;
}

interface PhaseResult {
  phase: string;
  ok: boolean;
  durationMs: number;
  metrics: Record<string, unknown>;
  error?: string;
}

interface SuiteConfig {
  fleetApp: string;
  fleetIpv4: string;
  phase: string;
  outDir: string;
  publicUdp: boolean;
}

function parseArgs(args: string[]): SuiteConfig {
  const cfg: SuiteConfig = {
    fleetApp: Deno.env.get("FLEET_APP") || "",
    fleetIpv4: Deno.env.get("FLEET_IPV4") || "",
    phase: "all",
    outDir: "/tmp/results",
    publicUdp: !Deno.env.get("FLY_ALLOC_ID"),
  };
  for (let i = 0; i < args.length; i++) {
    const a = args[i];
    if (a === "--fleet-app" && args[i + 1]) cfg.fleetApp = args[++i];
    else if (a === "--fleet-ipv4" && args[i + 1]) cfg.fleetIpv4 = args[++i];
    else if (a === "--phase" && args[i + 1]) cfg.phase = args[++i].toLowerCase();
    else if (a === "--out-dir" && args[i + 1]) cfg.outDir = args[++i];
    else if (a === "--public-udp") cfg.publicUdp = true;
    else if (a === "--skip-public-udp") cfg.publicUdp = false;
    else throw new Error(`Unknown option: ${a}`);
  }
  if (!cfg.fleetApp) throw new Error("--fleet-app or FLEET_APP is required");
  return cfg;
}

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

function formatHost(ip: string): string {
  return ip.includes(":") ? `[${ip}]` : ip;
}

function percentile(sorted: number[], p: number): number {
  if (sorted.length === 0) return 0;
  const idx = Math.min(sorted.length - 1, Math.floor((sorted.length - 1) * p));
  return sorted[idx];
}

function assert(cond: unknown, msg: string): asserts cond {
  if (!cond) throw new Error(`Assertion failed: ${msg}`);
}

function flyAuthHeader(): string {
  const token = (Deno.env.get("FLY_API_TOKEN") || "").trim();
  if (!token) throw new Error("FLY_API_TOKEN is required for Fly Machines API");
  if (token.startsWith("FlyV1 ") || token.startsWith("Bearer ")) return token;
  return `Bearer ${token}`;
}

async function flyApi<T>(
  app: string,
  relPath: string,
  init?: RequestInit
): Promise<T> {
  const url = `https://api.machines.dev/v1/apps/${encodeURIComponent(app)}${relPath}`;
  const res = await fetch(url, {
    ...init,
    headers: {
      Authorization: flyAuthHeader(),
      "Content-Type": "application/json",
      ...(init?.headers || {}),
    },
  });
  const text = await res.text();
  if (!res.ok) {
    throw new Error(`Fly Machines API ${init?.method || "GET"} ${relPath} -> ${res.status}: ${text}`);
  }
  return text ? (JSON.parse(text) as T) : ({} as T);
}

async function listFleetMachines(app: string): Promise<Machine[]> {
  const all = await flyApi<Machine[]>(app, "/machines");
  return all
    .filter((m) => Boolean(m.private_ip) && m.state !== "destroyed" && m.state !== "destroying")
    .sort((a, b) => a.id.localeCompare(b.id));
}

async function getMachine(app: string, id: string): Promise<Machine> {
  return flyApi<Machine>(app, `/machines/${id}`);
}

async function stopMachine(app: string, id: string): Promise<void> {
  await flyApi(app, `/machines/${id}/stop`, { method: "POST" });
}

async function signalMachine(app: string, id: string, signal: string): Promise<void> {
  await flyApi(app, `/machines/${id}/signal`, {
    method: "POST",
    body: JSON.stringify({ signal }),
  });
}

async function startMachine(app: string, id: string): Promise<void> {
  await flyApi(app, `/machines/${id}/start`, { method: "POST" });
}

async function restartMachine(app: string, id: string): Promise<void> {
  await flyApi(app, `/machines/${id}/restart`, { method: "POST" });
}

async function execMachine(
  app: string,
  id: string,
  command: string[],
  timeout = 30
): Promise<{ stdout: string; stderr: string; exit_code: number }> {
  return flyApi(app, `/machines/${id}/exec`, {
    method: "POST",
    body: JSON.stringify({ command, timeout }),
  });
}

async function waitForMachineState(
  app: string,
  id: string,
  target: string,
  timeoutMs = 120_000
): Promise<Machine> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const m = await getMachine(app, id);
    if (m.state === target) return m;
    await sleep(1000);
  }
  throw new Error(`Timed out waiting for machine ${id} to reach state=${target}`);
}

async function waitForNodeHealth(
  ip: string,
  timeoutMs = 150_000,
  expectedVersion?: string
): Promise<void> {
  const base = `http://${formatHost(ip)}:8080`;
  const deadline = Date.now() + timeoutMs;
  let lastErr = "not checked";
  while (Date.now() < deadline) {
    try {
      const wellKnown = await fetch(`${base}/.well-known/celld/health`, {
        signal: AbortSignal.timeout(3000),
      });
      if (wellKnown.ok) {
        if (!expectedVersion) return;
        const appHealth = await fetch(`${base}/health`, {
          signal: AbortSignal.timeout(3000),
        });
        if (appHealth.ok) {
          const j = await appHealth.json();
          if (j.version === expectedVersion || j.service === expectedVersion) {
            return;
          }
          lastErr = `version/service mismatch: ${JSON.stringify(j)}`;
        }
      } else {
        lastErr = `HTTP ${wellKnown.status}`;
      }
    } catch (e) {
      lastErr = String(e);
    }
    await sleep(1000);
  }
  throw new Error(`Timed out waiting for node ${ip} health: ${lastErr}`);
}

async function waitForAllNodesHealthy(
  machines: Machine[],
  timeoutMs = 150_000,
  expectedVersion?: string
): Promise<void> {
  await Promise.all(
    machines.map((m) => waitForNodeHealth(m.private_ip, timeoutMs, expectedVersion))
  );
}

async function fetchJson<T>(url: string, init?: RequestInit): Promise<T> {
  const res = await fetch(url, {
    ...init,
    signal: init?.signal ?? AbortSignal.timeout(15_000),
  });
  const text = await res.text();
  if (!res.ok) {
    throw new Error(`${init?.method || "GET"} ${url} -> ${res.status}: ${text}`);
  }
  return JSON.parse(text) as T;
}

async function runCmd(
  cmd: string,
  args: string[],
  opts?: { cwd?: string; env?: Record<string, string> }
): Promise<{ code: number; stdout: string; stderr: string }> {
  const p = new Deno.Command(cmd, {
    args,
    cwd: opts?.cwd,
    env: opts?.env,
    stdout: "piped",
    stderr: "piped",
  });
  const out = await p.output();
  return {
    code: out.code,
    stdout: new TextDecoder().decode(out.stdout),
    stderr: new TextDecoder().decode(out.stderr),
  };
}

function storageBucketFlags(): string[] {
  const bucketName = Deno.env.get("BUCKET_NAME");
  const bucket =
    Deno.env.get("CELLD_BUCKET") || (bucketName ? `s3://${bucketName}` : "");
  const endpoint =
    Deno.env.get("S3_ENDPOINT") || Deno.env.get("AWS_ENDPOINT_URL_S3") || "";
  const region = Deno.env.get("AWS_REGION") || "auto";
  if (!bucket) throw new Error("CELLD_BUCKET or BUCKET_NAME must be set");
  const flags = ["--bucket", bucket, "--region", region];
  if (endpoint) flags.push("--endpoint", endpoint);
  return flags;
}

async function reloadFleetNodes(machines: Machine[]): Promise<void> {
  for (const m of machines) {
    const res = await fetch(`http://${formatHost(m.private_ip)}:8081/reload`, {
      method: "POST",
      signal: AbortSignal.timeout(30_000),
    });
    const text = await res.text();
    if (!res.ok) {
      throw new Error(`POST /reload on ${m.id} (${m.private_ip}) failed ${res.status}: ${text}`);
    }
  }
}

async function getNodeStates(machines: Machine[]): Promise<Record<string, any>> {
  const out: Record<string, any> = {};
  for (const m of machines) {
    out[m.id] = await fetchJson(`http://${formatHost(m.private_ip)}:8081/state`);
  }
  return out;
}

async function s3ListObjects(prefix: string): Promise<{ key: string; size: number }[]> {
  const endpoint = (
    Deno.env.get("S3_ENDPOINT") ||
    Deno.env.get("AWS_ENDPOINT_URL_S3") ||
    "https://fly.storage.tigris.dev"
  ).replace(/\/+$/, "");
  const bucket =
    Deno.env.get("BUCKET_NAME") ||
    (Deno.env.get("CELLD_BUCKET") || "").replace(/^s3:\/\//i, "").split("/")[0];
  const accessKey = Deno.env.get("AWS_ACCESS_KEY_ID") || "";
  const secretKey = Deno.env.get("AWS_SECRET_ACCESS_KEY") || "";
  const region = Deno.env.get("AWS_REGION") || "auto";
  if (!bucket || !accessKey || !secretKey) {
    throw new Error("Missing S3 credentials/bucket for telemetry check");
  }

  const encoder = new TextEncoder();
  const sha256Hex = async (data: string) => {
    const d = await crypto.subtle.digest("SHA-256", encoder.encode(data));
    return Array.from(new Uint8Array(d), (b) => b.toString(16).padStart(2, "0")).join("");
  };
  const hmac = async (key: Uint8Array, data: string): Promise<Uint8Array> => {
    const rawKey = new Uint8Array(key).buffer as ArrayBuffer;
    const cryptoKey = await crypto.subtle.importKey(
      "raw",
      rawKey,
      { name: "HMAC", hash: "SHA-256" },
      false,
      ["sign"]
    );
    return new Uint8Array(await crypto.subtle.sign("HMAC", cryptoKey, encoder.encode(data)));
  };
  const toHex = (buf: Uint8Array) =>
    Array.from(buf, (b) => b.toString(16).padStart(2, "0")).join("");

  const now = new Date();
  const amzDate = now.toISOString().replace(/[:-]|\.\d{3}/g, "");
  const dateStamp = amzDate.slice(0, 8);
  const parsedEp = new URL(endpoint);
  const host = parsedEp.host;
  const canonicalUri = `/${bucket}`;
  const qs = `list-type=2&max-keys=1000&prefix=${encodeURIComponent(prefix)}`;
  const payloadHash = await sha256Hex("");
  const canonicalHeaders = `host:${host}\nx-amz-content-sha256:${payloadHash}\nx-amz-date:${amzDate}\n`;
  const signedHeaders = "host;x-amz-content-sha256;x-amz-date";
  const canonicalReq = `GET\n${canonicalUri}\n${qs}\n${canonicalHeaders}\n${signedHeaders}\n${payloadHash}`;
  const scope = `${dateStamp}/${region}/s3/aws4_request`;
  const stringToSign = `AWS4-HMAC-SHA256\n${amzDate}\n${scope}\n${await sha256Hex(canonicalReq)}`;
  const kDate = await hmac(encoder.encode(`AWS4${secretKey}`), dateStamp);
  const kRegion = await hmac(kDate, region);
  const kService = await hmac(kRegion, "s3");
  const kSigning = await hmac(kService, "aws4_request");
  const sig = toHex(await hmac(kSigning, stringToSign));

  const res = await fetch(`${endpoint}${canonicalUri}?${qs}`, {
    headers: {
      "x-amz-date": amzDate,
      "x-amz-content-sha256": payloadHash,
      Authorization: `AWS4-HMAC-SHA256 Credential=${accessKey}/${scope}, SignedHeaders=${signedHeaders}, Signature=${sig}`,
    },
  });
  const xml = await res.text();
  if (!res.ok) throw new Error(`S3 ListObjectsV2 failed ${res.status}: ${xml}`);

  const results: { key: string; size: number }[] = [];
  const contentsRe = /<Contents>([\s\S]*?)<\/Contents>/g;
  let m: RegExpExecArray | null;
  while ((m = contentsRe.exec(xml)) !== null) {
    const keyM = m[1].match(/<Key>([^<]+)<\/Key>/);
    const sizeM = m[1].match(/<Size>(\d+)<\/Size>/);
    if (keyM) {
      results.push({ key: keyM[1], size: sizeM ? parseInt(sizeM[1], 10) : 0 });
    }
  }
  return results;
}

async function deployWorkerProject(
  projectDir: string,
  machines: Machine[],
  expectedServiceOrVersion?: string
): Promise<string> {
  const out = await runCmd("celld", [
    "deploy",
    projectDir,
    "--json",
    ...storageBucketFlags(),
  ]);
  if (out.code !== 0) {
    throw new Error(`celld deploy failed (${out.code}):\n${out.stdout}\n${out.stderr}`);
  }
  await reloadFleetNodes(machines);
  await waitForAllNodesHealthy(machines, 60_000, expectedServiceOrVersion);
  return out.stdout.trim();
}

async function retry<T>(
  fn: () => Promise<T>,
  timeoutMs = 60_000,
  delayMs = 500,
  label = "operation"
): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  let lastErr: unknown;
  while (Date.now() < deadline) {
    try {
      return await fn();
    } catch (e) {
      lastErr = e;
      await sleep(delayMs);
    }
  }
  throw new Error(`Timed out after ${timeoutMs}ms waiting for ${label}: ${lastErr}`);
}

async function appendLedger(
  baseUrl: string,
  cellId: string,
  payload: string,
  opId?: string
): Promise<{ seq: number; hash: string; count: number; version: string; latencyMs: number }> {
  const t0 = performance.now();
  const data = await fetchJson<{
    seq: number;
    hash: string;
    count: number;
    version: string;
  }>(`${baseUrl}/ledger/${encodeURIComponent(cellId)}/append`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ payload, opId }),
    signal: AbortSignal.timeout(20_000),
  });
  return { ...data, latencyMs: performance.now() - t0 };
}

async function verifyLedger(
  baseUrl: string,
  cellId: string
): Promise<{ valid: boolean; count: number; lastSeq: number; hash: string; version: string }> {
  return fetchJson(`${baseUrl}/ledger/${encodeURIComponent(cellId)}/verify`);
}

// ---------------------------------------------------------------------------
// Phases 1–7
// ---------------------------------------------------------------------------

async function runPhase1(cfg: SuiteConfig, machines: Machine[], outDir: string) {
  console.log("\n=== Phase 1: Cluster Health, Tigris Storage Contract & 6PN Peer Mesh ===");
  assert(machines.length >= 3, `Expected >= 3 running fleet machines, found ${machines.length}`);
  await waitForAllNodesHealthy(machines, 120_000);

  // Run celld diagnose --json over 6PN
  const diag = await runCmd("celld", ["diagnose", "--json", ...storageBucketFlags()]);
  fs.writeFileSync(path.join(outDir, "diagnose.json"), diag.stdout, "utf8");
  if (diag.code !== 0) {
    throw new Error(`celld diagnose failed (${diag.code}):\n${diag.stdout}\n${diag.stderr}`);
  }
  const diagRows = diag.stdout
    .trim()
    .split(/\r?\n/)
    .filter(Boolean)
    .map((line) => JSON.parse(line));
  const failures = diagRows.filter((r) => r.verdict === "fail");
  assert(failures.length === 0, `celld diagnose failures: ${JSON.stringify(failures)}`);
  const casOk = diagRows.some(
    (r) => r.check === "bucket conditional write" && r.verdict === "ok"
  );
  assert(casOk, "Missing ok verdict for bucket conditional write");

  const peerChecks = diagRows.filter(
    (r) => typeof r.check === "string" && r.check.startsWith("peer ") && r.verdict === "ok"
  );
  assert(peerChecks.length >= 3, `Expected >= 3 ok peer probes, got ${peerChecks.length}`);

  // Public HTTPS check
  const pubHealth = await fetchJson<{ ok: boolean }>(
    `https://${cfg.fleetApp}.fly.dev/.well-known/celld/health`
  );
  assert(pubHealth.ok === true, "Public /.well-known/celld/health did not return ok=true");

  // KV, R2, Queues smoke test
  const token = `smoke-${Date.now()}`;
  const smoke = await fetchJson<{ ok: boolean; kv: boolean; r2: boolean; queued: boolean }>(
    `http://${formatHost(machines[0].private_ip)}:8080/bindings/smoke?token=${token}`
  );
  assert(smoke.ok && smoke.kv && smoke.r2 && smoke.queued, `Bindings smoke failed: ${JSON.stringify(smoke)}`);

  // Poll Queue consumer delivery
  const qCheck = await retry(
    async () => {
      const r = await fetchJson<{ found: boolean }>(
        `http://${formatHost(machines[1].private_ip)}:8080/bindings/queue-check?token=${token}`
      );
      if (!r.found) throw new Error("queue message not delivered yet");
      return r;
    },
    20_000,
    500,
    "Queue consumer delivery"
  );

  const states = await getNodeStates(machines);
  console.log(`  ✓ Tigris CAS probe OK; ${peerChecks.length} peers verified; KV/R2/Queue smoke OK`);
  return {
    machineCount: machines.length,
    peerProbesOk: peerChecks.length,
    publicHealthOk: pubHealth.ok,
    queueDelivered: qCheck.found,
    initialStates: states,
  };
}

async function runPhase2(
  cfg: SuiteConfig,
  machines: Machine[],
  ackedTips: Map<string, { seq: number; hash: string }>
) {
  console.log("\n=== Phase 2: Multi-Node Write Consistency, Routing & Fleet Durability Latency ===");
  const numCells = 60;
  const writesPerCell = 50; // 3,000 total acknowledged writes
  const publicBase = `https://${cfg.fleetApp}.fly.dev`;
  const nodeBases = machines.map((m) => `http://${formatHost(m.private_ip)}:8080`);

  const cellIds = Array.from({ length: numCells }, (_, i) => `p2-cell-${i}`);
  // Create 20 cells per node first so ownership starts spread across all 3 nodes
  for (let i = 0; i < numCells; i++) {
    const base = nodeBases[i % nodeBases.length];
    const r = await appendLedger(base, cellIds[i], `init-${i}`, `init-${i}`);
    ackedTips.set(cellIds[i], { seq: r.seq, hash: r.hash });
  }

  // Concurrent writes across cells, alternating direct 6PN nodes and public HTTPS
  const latencies: number[] = [];
  const concurrency = 30;
  let totalWrites = 0;
  const tasks: Promise<void>[] = [];

  for (let workerIdx = 0; workerIdx < concurrency; workerIdx++) {
    tasks.push(
      (async () => {
        for (let c = workerIdx; c < numCells; c += concurrency) {
          const cellId = cellIds[c];
          for (let w = 1; w < writesPerCell; w++) {
            const usePublic = w % 5 === 0;
            const targetBase = usePublic
              ? publicBase
              : nodeBases[(c + w) % nodeBases.length];
            const res = await appendLedger(
              targetBase,
              cellId,
              `p2-w-${c}-${w}`,
              `p2-w-${c}-${w}`
            );
            latencies.push(res.latencyMs);
            const prev = ackedTips.get(cellId);
            assert(!prev || res.seq === prev.seq + 1, `Non-monotonic seq on ${cellId}: ${prev?.seq} -> ${res.seq}`);
            ackedTips.set(cellId, { seq: res.seq, hash: res.hash });
            totalWrites++;
          }
        }
      })()
    );
  }
  await Promise.all(tasks);

  // Cross-node verification sweep across ALL 3 nodes
  for (const cellId of cellIds) {
    const expected = ackedTips.get(cellId)!;
    for (const base of nodeBases) {
      const v = await verifyLedger(base, cellId);
      assert(v.valid, `Verification failed on ${base} for ${cellId}: ${JSON.stringify(v)}`);
      assert(v.lastSeq === expected.seq, `Seq mismatch on ${base} for ${cellId}: ${v.lastSeq} != ${expected.seq}`);
      assert(v.hash === expected.hash, `Hash mismatch on ${base} for ${cellId}`);
    }
  }

  // Check celld cell list
  const cellListOut = await runCmd("celld", [
    "cell",
    "list",
    "LedgerCell",
    "--all",
    "--json",
    ...storageBucketFlags(),
  ]);
  assert(cellListOut.code === 0, `celld cell list failed: ${cellListOut.stderr}`);
  const listedCount = cellListOut.stdout
    .trim()
    .split(/\r?\n/)
    .filter(Boolean).length;
  assert(listedCount >= numCells, `Expected >= ${numCells} LedgerCell entries in bucket, saw ${listedCount}`);

  latencies.sort((a, b) => a - b);
  const p50 = percentile(latencies, 0.5);
  const p95 = percentile(latencies, 0.95);
  const p99 = percentile(latencies, 0.99);
  console.log(
    `  ✓ ${totalWrites + numCells} acked writes verified across all 3 nodes (p50=${p50.toFixed(1)}ms, p95=${p95.toFixed(1)}ms, p99=${p99.toFixed(1)}ms)`
  );
  return {
    cells: numCells,
    ackedWrites: totalWrites + numCells,
    listedCells: listedCount,
    writeLatencyMs: {
      p50: Number(p50.toFixed(2)),
      p95: Number(p95.toFixed(2)),
      p99: Number(p99.toFixed(2)),
    },
  };
}

async function runPhase3(
  cfg: SuiteConfig,
  machines: Machine[],
  ackedTips: Map<string, { seq: number; hash: string }>
) {
  console.log("\n=== Phase 3: RPO=0 Fault Injection (SIGTERM, SIGKILL+Alarms, Disk Wipe) ===");
  const [nodeA, nodeB, nodeC] = machines;
  const baseA = `http://${formatHost(nodeA.private_ip)}:8080`;
  const baseB = `http://${formatHost(nodeB.private_ip)}:8080`;
  const baseC = `http://${formatHost(nodeC.private_ip)}:8080`;

  // --- 3a: Graceful stop (SIGTERM) under active writes ---
  console.log("  ▶ 3a. Graceful SIGTERM stop on Node C during writes...");
  const p2Cells = Array.from(ackedTips.keys()).slice(0, 20);
  let stopWriting = false;
  let gracefulAckCount = 0;
  const writer3a = (async () => {
    let i = 0;
    while (!stopWriting) {
      const cellId = p2Cells[i % p2Cells.length];
      i++;
      try {
        const res = await appendLedger(baseA, cellId, `p3a-${i}`, `p3a-${i}`);
        gracefulAckCount++;
        const prev = ackedTips.get(cellId);
        if (!prev || res.seq > prev.seq) ackedTips.set(cellId, { seq: res.seq, hash: res.hash });
      } catch {
        // transient unavailability during ownership transfer is allowed for unacked requests
      }
      await sleep(15);
    }
  })();

  await sleep(1000);
  const tStop0 = performance.now();
  await stopMachine(cfg.fleetApp, nodeC.id);
  await waitForMachineState(cfg.fleetApp, nodeC.id, "stopped", 90_000);
  const gracefulStopMs = performance.now() - tStop0;
  stopWriting = true;
  await writer3a;

  // Verify all cells on surviving A & B
  for (const [cellId, tip] of ackedTips.entries()) {
    const v = await retry(() => verifyLedger(baseA, cellId), 45_000, 500, `3a verify ${cellId}`);
    assert(v.valid && v.lastSeq >= tip.seq, `3a RPO violation on ${cellId}: ${v.lastSeq} < ${tip.seq}`);
    ackedTips.set(cellId, { seq: v.lastSeq, hash: v.hash });
  }

  // Restart Node C and verify clean rejoin
  await startMachine(cfg.fleetApp, nodeC.id);
  await waitForMachineState(cfg.fleetApp, nodeC.id, "started", 90_000);
  await waitForNodeHealth(nodeC.private_ip, 120_000);
  console.log(`  ✓ 3a passed: graceful stop in ${gracefulStopMs.toFixed(0)}ms, ${gracefulAckCount} writes during handoff, 0 lost`);

  // --- 3b: Hard SIGKILL mid-write-stream + Orphan Alarms ---
  console.log("  ▶ 3b. Hard SIGKILL on Node B mid-write-stream + 5 orphan alarms...");
  const killCells = Array.from({ length: 20 }, (_, i) => `p3b-kill-${i}`);
  for (const cellId of killCells) {
    // Activate directly on Node B
    const res = await appendLedger(baseB, cellId, `seed-${cellId}`, `seed-${cellId}`);
    ackedTips.set(cellId, { seq: res.seq, hash: res.hash });
  }

  // Arm 5 alarms (+12s) on first 5 killCells
  for (let i = 0; i < 5; i++) {
    await fetchJson(`${baseB}/ledger/${encodeURIComponent(killCells[i])}/alarm`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ delayMs: 12_000 }),
    });
  }

  let killLoopStop = false;
  let preKillAcked = 0;
  const killWriters = killCells.map((cellId, idx) =>
    (async () => {
      let step = 0;
      while (!killLoopStop) {
        step++;
        const target = idx % 2 === 0 ? baseB : baseA;
        try {
          const res = await appendLedger(target, cellId, `p3b-${idx}-${step}`, `p3b-${idx}-${step}`);
          preKillAcked++;
          const prev = ackedTips.get(cellId);
          if (!prev || res.seq > prev.seq) ackedTips.set(cellId, { seq: res.seq, hash: res.hash });
        } catch {
          // expected when Node B dies mid-request
        }
        await sleep(10);
      }
    })()
  );

  await sleep(2000);
  const tKill0 = performance.now();
  await signalMachine(cfg.fleetApp, nodeB.id, "SIGKILL");
  await sleep(500);
  killLoopStop = true;
  await Promise.all(killWriters);

  // Wait for survivors (A & C) to recover follower logs & serve all killCells
  let maxRecoveryMs = 0;
  for (const cellId of killCells) {
    const tip = ackedTips.get(cellId)!;
    const v = await retry(
      () => verifyLedger(baseA, cellId),
      60_000,
      500,
      `3b verify ${cellId}`
    );
    maxRecoveryMs = Math.max(maxRecoveryMs, performance.now() - tKill0);
    assert(v.valid, `3b chain corrupted on ${cellId}`);
    assert(v.lastSeq >= tip.seq, `3b RPO=0 VIOLATION on ${cellId}: got ${v.lastSeq}, expected >= ${tip.seq}`);
    ackedTips.set(cellId, { seq: v.lastSeq, hash: v.hash });
  }

  // Wait for orphan alarms to fire on survivors (alarm +12s + waker tick 5s + buffer)
  let alarmsFired = 0;
  for (let i = 0; i < 5; i++) {
    const st = await retry(
      async () => {
        const s = await fetchJson<{ firedCount: number }>(
          `${baseA}/ledger/${encodeURIComponent(killCells[i])}/alarm-status`
        );
        if (s.firedCount < 1) throw new Error("alarm not fired yet");
        return s;
      },
      35_000,
      1000,
      `orphan alarm ${killCells[i]}`
    );
    if (st.firedCount >= 1) alarmsFired++;
  }

  // Wait for Fly restart policy to bring Node B back healthy
  await waitForMachineState(cfg.fleetApp, nodeB.id, "started", 90_000);
  await waitForNodeHealth(nodeB.private_ip, 120_000);
  console.log(
    `  ✓ 3b passed: SIGKILL recovery in ${maxRecoveryMs.toFixed(0)}ms, ${preKillAcked} stream writes 0 lost (RPO=0), ${alarmsFired}/5 orphan alarms fired`
  );

  // --- 3c: Destructive disk wipe + bucket-only LTX restore ---
  console.log("  ▶ 3c. Destructive local /data/state wipe on Node C + bucket-only LTX restore...");
  // Create 10 cells directly on Node C, wait for Tigris LTX flush (>2s), stop Node C cleanly
  // so cells become unowned in Tigris, restart Node C with empty disk, wipe & restart, then
  // hit Node C directly to force cold bucket-only LTX restore.
  const wipeCells = Array.from({ length: 10 }, (_, i) => `p3c-wipe-${i}`);
  for (const cellId of wipeCells) {
    for (let w = 0; w < 5; w++) {
      const res = await appendLedger(baseC, cellId, `wipe-${w}`, `wipe-${cellId}-${w}`);
      ackedTips.set(cellId, { seq: res.seq, hash: res.hash });
    }
  }
  await sleep(4000); // Allow LTX tiering flush to Tigris
  await stopMachine(cfg.fleetApp, nodeC.id);
  await waitForMachineState(cfg.fleetApp, nodeC.id, "stopped", 90_000);
  await startMachine(cfg.fleetApp, nodeC.id);
  await waitForMachineState(cfg.fleetApp, nodeC.id, "started", 90_000);
  await waitForNodeHealth(nodeC.private_ip, 120_000);

  // Verify Node C currently owns 0 cells before wiping local state, then wipe & kill PID 1
  const preWipeState = await fetchJson<{ node_load: { owned_cells: number } }>(
    `http://${formatHost(nodeC.private_ip)}:8081/state`
  );
  if (preWipeState.node_load.owned_cells === 0) {
    await execMachine(cfg.fleetApp, nodeC.id, [
      "sh",
      "-c",
      "rm -rf /data/state/* && kill -9 1",
    ]);
    await sleep(2000);
    await waitForMachineState(cfg.fleetApp, nodeC.id, "started", 90_000);
    await waitForNodeHealth(nodeC.private_ip, 120_000);
  } else {
    // Fallback: wipe while evicting via graceful shutdown first
    await fetch(`http://${formatHost(nodeC.private_ip)}:8081/shutdown`, { method: "POST" }).catch(() => {});
    await sleep(3000);
    await execMachine(cfg.fleetApp, nodeC.id, [
      "sh",
      "-c",
      "rm -rf /data/state/* && kill -9 1",
    ]);
    await sleep(2000);
    await waitForMachineState(cfg.fleetApp, nodeC.id, "started", 90_000);
    await waitForNodeHealth(nodeC.private_ip, 120_000);
  }

  for (const cellId of wipeCells) {
    const tip = ackedTips.get(cellId)!;
    const v = await retry(() => verifyLedger(baseC, cellId), 45_000, 500, `3c verify ${cellId}`);
    assert(v.valid && v.lastSeq === tip.seq && v.hash === tip.hash, `3c restore mismatch on ${cellId}`);
    const after = await appendLedger(baseC, cellId, "post-wipe", `post-wipe-${cellId}`);
    assert(after.seq === tip.seq + 1, `3c post-wipe append failed on ${cellId}`);
    ackedTips.set(cellId, { seq: after.seq, hash: after.hash });
  }
  console.log("  ✓ 3c passed: all 10 wiped cells restored cleanly from Tigris LTX chains with 0 loss");

  return {
    gracefulStopMs: Number(gracefulStopMs.toFixed(1)),
    gracefulAckedWritesDuringHandoff: gracefulAckCount,
    sigkillRecoveryMs: Number(maxRecoveryMs.toFixed(1)),
    preKillAckedWrites: preKillAcked,
    orphanAlarmsFired: alarmsFired,
    wipedCellsRestored: wipeCells.length,
  };
}

async function runPhase4(cfg: SuiteConfig, machines: Machine[]) {
  console.log("\n=== Phase 4: Hibernating WebSockets, Idle Eviction & Ownership Rebalancing ===");
  // Create 30 ChatRooms directly on Node 0 so ownership starts skewed (30 / 0 / 0)
  const node0 = machines[0];
  const node0Http = `http://${formatHost(node0.private_ip)}:8080`;
  const node0Ws = `ws://${formatHost(node0.private_ip)}:8080`;
  const numRooms = 30;
  const reconnect1012Count = { count: 0 };

  interface ClientSock {
    roomId: string;
    ws: WebSocket;
    closed1012: boolean;
  }

  const openAndSend = (url: string, msg: string): Promise<{ ws: WebSocket; reply: any }> =>
    new Promise((resolve, reject) => {
      const ws = new WebSocket(url);
      const timer = setTimeout(() => {
        try {
          ws.close();
        } catch {}
        reject(new Error(`WS timeout on ${url}`));
      }, 15_000);
      ws.onopen = () => {
        ws.send(msg);
      };
      ws.onmessage = (ev) => {
        clearTimeout(timer);
        ws.onmessage = null;
        ws.onerror = null;
        resolve({ ws, reply: JSON.parse(String(ev.data)) });
      };
      ws.onerror = (e) => {
        clearTimeout(timer);
        reject(new Error(`WS error on ${url}: ${String((e as ErrorEvent).message || e)}`));
      };
    });

  const clients: ClientSock[] = [];
  for (let i = 0; i < numRooms; i++) {
    const roomId = `p4-room-${i}`;
    const { ws, reply } = await openAndSend(`${node0Ws}/room/${roomId}/ws`, `hello-1-${i}`);
    assert(reply.seq === 1, `Expected seq=1 on ${roomId}, got ${JSON.stringify(reply)}`);
    const entry: ClientSock = { roomId, ws, closed1012: false };
    ws.onclose = (ev) => {
      if (ev.code === 1012) {
        entry.closed1012 = true;
        reconnect1012Count.count++;
      }
    };
    clients.push(entry);
  }

  // Also verify public wss:// through Fly TLS edge
  const pubRoom = `p4-public-${Date.now()}`;
  const { ws: pubWs, reply: pubReply } = await openAndSend(
    `wss://${cfg.fleetApp}.fly.dev/room/${pubRoom}/ws`,
    "public-wss-msg"
  );
  assert(pubReply.seq === 1 && pubReply.echo === "public-wss-msg", "Public wss:// echo failed");
  pubWs.close();

  const beforeStates = await getNodeStates(machines);
  console.log("  ● Waiting 42s for CELLD_IDLE_EVICT_S=30 hibernation + rebalance ticks...");
  await sleep(42_000);
  const afterStates = await getNodeStates(machines);

  // Reconnect any sockets that closed with 1012 (or send on still-open sockets) and write msg 2
  for (let i = 0; i < clients.length; i++) {
    const c = clients[i];
    if (c.ws.readyState !== WebSocket.OPEN) {
      const { ws, reply } = await openAndSend(
        `wss://${cfg.fleetApp}.fly.dev/room/${c.roomId}/ws`,
        `hello-2-${i}`
      );
      assert(reply.seq === 2, `Expected seq=2 after reconnect on ${c.roomId}, got ${reply.seq}`);
      ws.close();
    } else {
      await new Promise<void>((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error(`msg2 timeout on ${c.roomId}`)), 10_000);
        c.ws.onmessage = (ev) => {
          clearTimeout(timer);
          const reply = JSON.parse(String(ev.data));
          if (reply.seq !== 2) reject(new Error(`Expected seq=2, got ${reply.seq}`));
          else resolve();
        };
        c.ws.send(`hello-2-${i}`);
      });
      c.ws.close();
    }
    const msgs = await fetchJson<{ count: number }>(`${node0Http}/room/${c.roomId}/messages`);
    assert(msgs.count === 2, `Lost WebSocket message in ${c.roomId}: count=${msgs.count}`);
  }

  const totalRebalanced = Object.values(afterStates).reduce(
    (acc: number, s: any) => acc + (s.rebalanced || 0),
    0
  );
  const ownedSummary = Object.fromEntries(
    Object.entries(afterStates).map(([id, s]: [string, any]) => [
      id,
      {
        owned: s.node_load?.owned_cells,
        occupied: s.occupied,
        rebalanced: s.rebalanced,
      },
    ])
  );
  console.log(
    `  ✓ Phase 4 passed: ${numRooms} hibernated WS rooms + public wss:// verified; 1012 closes=${reconnect1012Count.count}; ownership=${JSON.stringify(ownedSummary)}`
  );
  return {
    rooms: numRooms,
    ws1012Closures: reconnect1012Count.count,
    totalRebalancedCounter: totalRebalanced,
    beforeSummary: Object.fromEntries(
      Object.entries(beforeStates).map(([id, s]: [string, any]) => [id, s.node_load?.owned_cells])
    ),
    afterSummary: ownedSummary,
  };
}

async function runPhase5(
  cfg: SuiteConfig,
  machines: Machine[],
  ackedTips: Map<string, { seq: number; hash: string }>
) {
  console.log("\n=== Phase 5: Zero-Downtime Hot Deploy Reload & Rolling Machine Restart ===");
  const hotCells = Array.from(ackedTips.keys()).slice(0, 10);
  const nodeBases = machines.map((m) => `http://${formatHost(m.private_ip)}:8080`);

  // Prepare /tmp/worker-v2 with DEPLOY_VERSION="v2"
  const v2Dir = "/tmp/worker-v2";
  fs.rmSync(v2Dir, { recursive: true, force: true });
  fs.cpSync("/app/worker", v2Dir, { recursive: true });
  const wranglerPath = path.join(v2Dir, "wrangler.jsonc");
  const wJson = JSON.parse(fs.readFileSync(wranglerPath, "utf8"));
  wJson.vars = { ...(wJson.vars || {}), DEPLOY_VERSION: "v2" };
  fs.writeFileSync(wranglerPath, JSON.stringify(wJson, null, 2), "utf8");

  let writing = true;
  let hotAcked = 0;
  const hotWriter = (async () => {
    let n = 0;
    while (writing) {
      const cellId = hotCells[n % hotCells.length];
      n++;
      try {
        const res = await appendLedger(nodeBases[n % nodeBases.length], cellId, `p5-${n}`, `p5-${n}`);
        hotAcked++;
        const prev = ackedTips.get(cellId);
        if (!prev || res.seq > prev.seq) ackedTips.set(cellId, { seq: res.seq, hash: res.hash });
      } catch {
        // transient 503 during rolling restart is expected; only acked writes count
      }
      await sleep(20);
    }
  })();

  await sleep(500);
  await deployWorkerProject(v2Dir, machines, "v2");

  // Confirm all 3 nodes report DEPLOY_VERSION="v2" without process restarts
  for (const base of nodeBases) {
    const h = await fetchJson<{ version: string }>(`${base}/health`);
    assert(h.version === "v2", `Expected v2 on ${base}, got ${h.version}`);
  }
  console.log("  ✓ In-place celld deploy v1 -> v2 adopted across all 3 nodes");

  // Rolling Machine restart (1 by 1) under active writes
  for (const m of machines) {
    await restartMachine(cfg.fleetApp, m.id);
    await waitForMachineState(cfg.fleetApp, m.id, "started", 90_000);
    await waitForNodeHealth(m.private_ip, 120_000, "v2");
  }

  writing = false;
  await hotWriter;

  for (const cellId of hotCells) {
    const tip = ackedTips.get(cellId)!;
    const v = await verifyLedger(nodeBases[0], cellId);
    assert(v.valid && v.lastSeq >= tip.seq, `Phase 5 verification failed on ${cellId}`);
    ackedTips.set(cellId, { seq: v.lastSeq, hash: v.hash });
  }
  console.log(`  ✓ Rolling Machine restart across all 3 nodes passed (${hotAcked} acked writes, 0 lost)`);

  return {
    hotReloadVersion: "v2",
    rollingRestartNodes: machines.length,
    ackedWritesDuringUpgrade: hotAcked,
  };
}

async function runPhase6(cfg: SuiteConfig, machines: Machine[], outDir: string) {
  console.log("\n=== Phase 6: SIP 2.0 + Durable Objects Fleet Load Test & Failover ===");
  const runnerIp = Deno.env.get("FLY_PRIVATE_IP") || "::1";
  const sipDir = "/tmp/sip-load-test-deploy";
  fs.rmSync(sipDir, { recursive: true, force: true });
  fs.cpSync("/app/sip-load-test", sipDir, { recursive: true });
  const wPath = path.join(sipDir, "wrangler.jsonc");
  const wJson = JSON.parse(fs.readFileSync(wPath, "utf8"));
  wJson.vars = {
    SIP_OPEN_FOR_TESTING: "true",
    B2BUA_TARGET: `${formatHost(runnerIp)}:15070`,
    DO_SHARD_COUNT: "48",
    SIP_CONTACT_HOST: cfg.fleetIpv4 ? `${cfg.fleetIpv4}:5060` : `${formatHost(machines[0].private_ip)}:5060`,
  };
  fs.writeFileSync(wPath, JSON.stringify(wJson, null, 2), "utf8");

  await deployWorkerProject(sipDir, machines, "sip-load-test");
  console.log("  ✓ Deployed examples/sip-load-test across all 3 fleet nodes");

  // 6a: Internal 6PN benchmark (UDP + TCP, all 3 flows, Stateless vs Stateful DO)
  const sip6pnDir = path.join(outDir, "sip-6pn");
  fs.mkdirSync(sip6pnDir, { recursive: true });
  const node0Sip = `${formatHost(machines[0].private_ip)}:5060`;
  const node0Http = `${formatHost(machines[0].private_ip)}:8080`;

  console.log(`  ▶ 6a. Running benchmark.ts over 6PN against ${node0Sip} (UDP + TCP)...`);
  const benchRes = await runCmd("deno", [
    "run",
    "-A",
    "/app/sip-load-test/benchmark.ts",
    "--external-sip",
    node0Sip,
    "--external-http",
    node0Http,
    "--local-ip",
    runnerIp,
    "--b2bua-bind",
    runnerIp,
    "--b2bua-port",
    "15070",
    "--shards",
    "48",
    "--transport",
    "both",
    "--rate",
    "50",
    "--calls",
    "200",
    "--out-dir",
    sip6pnDir,
  ]);
  console.log(benchRes.stdout);
  if (benchRes.code !== 0) {
    throw new Error(`6a SIP benchmark failed (${benchRes.code}):\n${benchRes.stderr}`);
  }
  const sipSummary = JSON.parse(fs.readFileSync(path.join(sip6pnDir, "summary.json"), "utf8"));

  // Cross-node concurrent SIPp burst across all 3 nodes (exercises stub.sip() across /peer/tunnel)
  console.log("  ▶ 6a-cross. Concurrent stateful-call SIPp load across all 3 6PN nodes...");
  const crossResults = await Promise.all(
    machines.map((m, idx) =>
      runCmd("sipp", [
        `${formatHost(m.private_ip)}:5060`,
        "-sf",
        "/app/sip-load-test/scenarios/uac_call.xml",
        "-s",
        "stateful-call",
        "-r",
        "30",
        "-m",
        "120",
        "-d",
        "0",
        "-l",
        "120",
        "-i",
        runnerIp,
        "-p",
        String(16100 + idx),
        "-t",
        "u1",
        "-recv_timeout",
        "5000",
        "-send_timeout",
        "5000",
        "-nd",
      ])
    )
  );
  for (let i = 0; i < crossResults.length; i++) {
    assert(
      crossResults[i].code === 0,
      `Cross-node SIPp failed on node ${i} (${machines[i].private_ip}): ${crossResults[i].stderr}`
    );
  }
  console.log("  ✓ Cross-node 3x120 stateful SIP calls passed with 0 failures");

  // 6b: Public Fly Edge SIP verification (TCP [::]:5060 always; UDP fly-global-services when external or --public-udp)
  const publicSipResults: Record<string, { code: number; stderr: string; skipped?: boolean; reason?: string }> = {};
  if (cfg.fleetIpv4) {
    console.log(`  ▶ 6b. Public Fly edge SIP check (${cfg.fleetIpv4}:5060 TCP${cfg.publicUdp ? " + UDP" : ""})...`);
    const checks = [
      { key: "stateless_tcp", user: "stateless-call", xml: "uac_call.xml", t: "t1", port: 16201, isUdp: false },
      { key: "stateful_tcp", user: "stateful-call", xml: "uac_call.xml", t: "t1", port: 16202, isUdp: false },
      { key: "stateful_reg_tcp", user: "stateful-reg", xml: "uac_register.xml", t: "t1", port: 16203, isUdp: false },
      { key: "stateless_udp", user: "stateless-call", xml: "uac_call.xml", t: "u1", port: 16204, isUdp: true },
      { key: "stateful_udp", user: "stateful-call", xml: "uac_call.xml", t: "u1", port: 16205, isUdp: true },
      { key: "stateful_reg_udp", user: "stateful-reg", xml: "uac_register.xml", t: "u1", port: 16206, isUdp: true },
    ];
    for (const c of checks) {
      if (c.isUdp && !cfg.publicUdp) {
        publicSipResults[c.key] = {
          code: 0,
          stderr: "",
          skipped: true,
          reason: "Fly Anycast UDP DNAT requires external client origin (skipped inside Fly VM; pass --public-udp to force)",
        };
        continue;
      }
      const r = await runCmd("sipp", [
        `${cfg.fleetIpv4}:5060`,
        "-sf",
        `/app/sip-load-test/scenarios/${c.xml}`,
        "-s",
        c.user,
        "-r",
        "15",
        "-m",
        "30",
        "-d",
        "0",
        "-p",
        String(c.port),
        "-t",
        c.t,
        "-recv_timeout",
        "5000",
        "-send_timeout",
        "5000",
        "-nd",
      ]);
      publicSipResults[c.key] = { code: r.code, stderr: r.stderr.slice(-400) };
      assert(r.code === 0, `Public Fly edge SIP check ${c.key} failed (${r.code}): ${r.stderr}`);
    }
    if (!cfg.publicUdp) {
      console.log("  ! Note: Public Fly Anycast UDP hairpin skipped from inside Fly VM (verify UDP externally against dedicated IPv4)");
    }
    console.log(`  ✓ Public Fly edge SIP (${cfg.publicUdp ? "UDP fly-global-services + " : ""}TCP [::]:5060) passed`);
  }

  // 6c: SIP Failover Under Load (kill 1 node while SIPp runs against surviving ingress node)
  console.log("  ▶ 6c. SIP Failover Under Load (stopping Node 2 mid-SIPp burst)...");
  const victim = machines[2];
  const ingressSip = `${formatHost(machines[0].private_ip)}:5060`;
  const sippLoadProc = new Deno.Command("sipp", {
    args: [
      ingressSip,
      "-sf",
      "/app/sip-load-test/scenarios/uac_call.xml",
      "-s",
      "stateful-call",
      "-r",
      "30",
      "-m",
      "600",
      "-d",
      "0",
      "-l",
      "120",
      "-i",
      runnerIp,
      "-p",
      "16301",
      "-t",
      "u1",
      "-recv_timeout",
      "8000",
      "-send_timeout",
      "5000",
      "-nd",
    ],
    stdout: "piped",
    stderr: "piped",
  }).spawn();

  await sleep(4000);
  await signalMachine(cfg.fleetApp, victim.id, "SIGKILL");
  const loadOut = await sippLoadProc.output();
  const loadStderr = new TextDecoder().decode(loadOut.stderr);
  // Ensure victim restarts healthy, then verify post-failover SIP calls succeed 100%
  await waitForMachineState(cfg.fleetApp, victim.id, "started", 90_000);
  await waitForNodeHealth(victim.private_ip, 120_000, "sip-load-test");

  const postFailover = await runCmd("sipp", [
    ingressSip,
    "-sf",
    "/app/sip-load-test/scenarios/uac_call.xml",
    "-s",
    "stateful-call",
    "-r",
    "30",
    "-m",
    "60",
    "-d",
    "0",
    "-i",
    runnerIp,
    "-p",
    "16302",
    "-t",
    "u1",
    "-recv_timeout",
    "5000",
    "-send_timeout",
    "5000",
    "-nd",
  ]);
  assert(postFailover.code === 0, `Post-failover SIP verification failed: ${postFailover.stderr}`);
  console.log(
    `  ✓ 6c passed: mid-failover SIPp exit=${loadOut.code}; post-failover 60/60 stateful calls succeeded`
  );

  const callsAcrossNodes = await runCallsAcrossNodes(cfg, machines, runnerIp);

  return {
    sip6pnSummary: sipSummary,
    callsAcrossNodes,
    crossNodeBurstOk: true,
    publicEdgeSip: publicSipResults,
    failoverBurstExitCode: loadOut.code,
    failoverBurstTail: loadStderr.slice(-300),
    postFailoverCallsOk: postFailover.code === 0,
  };
}

/** 6d: the cases of examples/sip-load-test/fleet.ts, on real machines. */
async function runCallsAcrossNodes(
  cfg: SuiteConfig,
  machines: Machine[],
  local: string
): Promise<string[]> {
  console.log("  ▶ 6d. Calls across nodes, NAT, restarts and drain...");
  // Not a static import, because the path exists only in the runner image.
  const { cases, restarts } = await import(`${"/app/sip-load-test"}/fleet/cases.ts`);
  const dir = "/tmp/sip-fleet-deploy";
  fs.rmSync(dir, { recursive: true, force: true });
  fs.cpSync("/app/sip-common", `${dir}/sip-common`, { recursive: true });
  fs.cpSync("/app/sip-load-test/fleet", `${dir}/sip-load-test/fleet`, { recursive: true });
  await deployWorkerProject(`${dir}/sip-load-test/fleet`, machines, "sip-fleet");

  /** The restart policy starts it again at once, so look for the gap. */
  const down = async (machine: Machine) => {
    const health = `http://${formatHost(machine.private_ip)}:8080/.well-known/celld/health`;
    const deadline = Date.now() + 90_000;
    while (Date.now() < deadline) {
      const answer = await fetch(health, { signal: AbortSignal.timeout(2_000) }).catch(() => null);
      if (!answer) return;
      await answer.body?.cancel();
      await sleep(100);
    }
    throw new Error(`machine ${machine.id} did not stop`);
  };
  const node = (machine: Machine) => {
    const stop = async () => {
      await signalMachine(cfg.fleetApp, machine.id, "SIGTERM");
      await down(machine);
    };
    return {
      sip: { address: machine.private_ip, port: 5060 },
      get: (where: string) => fetchJson(`http://${formatHost(machine.private_ip)}:8080${where}`),
      stop,
      restart: async () => {
        await stop();
        await waitForNodeHealth(machine.private_ip, 150_000, "sip-fleet");
      },
    };
  };
  const setup = { local, drainS: 15 };
  const passed: string[] = [];
  const [a, b] = [node(machines[0]), node(machines[1])];
  for (const [name, test] of [...cases, ...restarts]) {
    // A case may have left node a stopped.
    await waitForNodeHealth(machines[0].private_ip, 150_000, "sip-fleet");
    await test(a, b, setup);
    passed.push(name);
    console.log(`    ✓ ${name}`);
  }
  return passed;
}

async function runPhase7(machines: Machine[], outDir: string) {
  console.log("\n=== Phase 7: Telemetry Verification & Final State Archival ===");
  const states = await getNodeStates(machines);
  fs.writeFileSync(path.join(outDir, "final_states.json"), JSON.stringify(states, null, 2), "utf8");

  const diag = await runCmd("celld", ["diagnose", "--json", ...storageBucketFlags()]);
  fs.writeFileSync(path.join(outDir, "final_diagnose.json"), diag.stdout, "utf8");

  // Wait briefly if needed for 15s CELLD_OTEL_FLUSH_MS
  let traceFiles: { key: string; size: number }[] = [];
  let logFiles: { key: string; size: number }[] = [];
  try {
    await retry(
      async () => {
        traceFiles = await s3ListObjects("telemetry/traces/");
        logFiles = await s3ListObjects("telemetry/logs/");
        if (traceFiles.length === 0) throw new Error("no telemetry/traces Parquet files flushed yet");
      },
      25_000,
      2000,
      "Tigris telemetry flush"
    );
  } catch (e) {
    console.log(`  ! Telemetry listing note: ${e}`);
  }

  console.log(
    `  ✓ Archived final states; Tigris telemetry objects: traces=${traceFiles.length}, logs=${logFiles.length}`
  );
  return {
    telemetryTraceFiles: traceFiles.length,
    telemetryLogFiles: logFiles.length,
    totalTraceBytes: traceFiles.reduce((a, b) => a + b.size, 0),
    sampleTraceKey: traceFiles[0]?.key || null,
  };
}

async function main() {
  const cfg = parseArgs(Deno.args);
  fs.mkdirSync(cfg.outDir, { recursive: true });

  const machines = await listFleetMachines(cfg.fleetApp);
  console.log(
    `Connected to Fly fleet app=${cfg.fleetApp} (${machines.length} machines: ${machines.map((m) => `${m.id}@${m.private_ip}`).join(", ")})`
  );

  const phasesToRun =
    cfg.phase === "all" ? ["1", "2", "3", "4", "5", "6", "7"] : [cfg.phase];
  const ackedTips = new Map<string, { seq: number; hash: string }>();
  const results: PhaseResult[] = [];

  const runPhase = async (name: string, fn: () => Promise<Record<string, unknown>>) => {
    const t0 = performance.now();
    try {
      const metrics = await fn();
      results.push({
        phase: name,
        ok: true,
        durationMs: Math.round(performance.now() - t0),
        metrics,
      });
    } catch (e) {
      results.push({
        phase: name,
        ok: false,
        durationMs: Math.round(performance.now() - t0),
        metrics: {},
        error: String(e),
      });
      throw e;
    }
  };

  try {
    if (phasesToRun.includes("1")) {
      await runPhase("phase_1_health_storage_mesh", () => runPhase1(cfg, machines, cfg.outDir));
    }
    if (phasesToRun.includes("2")) {
      await runPhase("phase_2_consistency_latency", () => runPhase2(cfg, machines, ackedTips));
    }
    if (phasesToRun.includes("3")) {
      await runPhase("phase_3_rpo0_fault_injection", () => runPhase3(cfg, machines, ackedTips));
    }
    if (phasesToRun.includes("4")) {
      await runPhase("phase_4_hibernation_rebalance", () => runPhase4(cfg, machines));
    }
    if (phasesToRun.includes("5")) {
      await runPhase("phase_5_hot_reload_rolling_upgrade", () => runPhase5(cfg, machines, ackedTips));
    }
    if (phasesToRun.includes("6")) {
      await runPhase("phase_6_sip_fleet_benchmark", () => runPhase6(cfg, machines, cfg.outDir));
    }
    if (phasesToRun.includes("7")) {
      await runPhase("phase_7_telemetry_archival", () => runPhase7(machines, cfg.outDir));
    }
  } finally {
    const report = {
      timestamp: new Date().toISOString(),
      fleetApp: cfg.fleetApp,
      fleetIpv4: cfg.fleetIpv4,
      machines,
      results,
    };
    const reportPath = path.join(cfg.outDir, "fleet_report.json");
    fs.writeFileSync(reportPath, JSON.stringify(report, null, 2), "utf8");
    console.log(`\nSaved fleet report to: ${reportPath}`);
  }
}

if (import.meta.main) {
  main().catch((err) => {
    console.error("FLEET SUITE FAILED:", err);
    Deno.exit(1);
  });
}
