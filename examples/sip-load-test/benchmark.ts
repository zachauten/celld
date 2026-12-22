#!/usr/bin/env -S deno run -A

/**
 * benchmark.ts — Serverless SIP Layer Performance Benchmark Suite
 *
 * Benchmarks `celld`'s serverless SIP 2.0 implementation across the 3 most
 * common SIP call flows in both Stateless Worker and Stateful Durable Object
 * (SQLite-backed) execution modes:
 *
 *   1. Call Setup & Teardown (INVITE -> 200 OK -> ACK -> BYE -> 200 OK)
 *   2. Endpoint Registration (REGISTER -> 200 OK)
 *   3. B2BUA Outbound Call   (Inbound INVITE -> celld:sip send() -> B-leg UAS -> 200 OK -> ACK -> BYE)
 *
 * Usage:
 *   deno run -A benchmark.ts [options]
 *
 * Options:
 *   --rate <cps>              Target call rate in CPS (default: 50)
 *   --calls <count>           Total calls per scenario (default: 150)
 *   --duration <ms>           Call hold duration between ACK and BYE in ms (default: 0)
 *   --flow <all|call|register|b2bua>  Filter call flow (default: all)
 *   --mode <all|stateless|stateful>   Filter execution mode (default: all)
 *   --transport <udp|tcp|both>        SIP transport protocol (default: udp)
 *   --sip-port <port>         SIP port for celld (default: 15060)
 *   --http-port <port>        HTTP port for celld (default: 19876)
 *   --b2bua-port <port>       Downstream B-leg UAS port (default: 15070)
 *   --celld-bin <path>        Path to celld binary (auto-detected if omitted)
 *   --out-dir <dir>           Directory for CSV and HTML reports (default: ./results)
 *   -h, --help                Show help
 */

import dgram from "node:dgram";
import net from "node:net";
import { Buffer } from "node:buffer";
import * as path from "node:path";
import * as fs from "node:fs";

interface CliConfig {
  rate: number;
  calls: number;
  durationMs: number;
  shards: number;
  flowFilter: "all" | "call" | "register" | "b2bua";
  modeFilter: "all" | "stateless" | "stateful";
  transportFilter: "udp" | "tcp" | "both";
  sipPort: number;
  httpPort: number;
  b2buaPort: number;
  externalSip: string | null;
  externalHttp: string | null;
  localIp: string | null;
  b2buaBind: string;
  skipB2buaUas: boolean;
  celldBin: string | null;
  outDir: string;
}

interface ScenarioSpec {
  id: string;
  flowKey: "call" | "register" | "b2bua";
  flowTitle: string;
  mode: "stateless" | "stateful";
  serviceUser: string;
  xmlFile: string;
  transport: "udp" | "tcp";
}

interface ScenarioResult {
  spec: ScenarioSpec;
  targetCps: number;
  achievedCps: number;
  wallElapsedSec: number;
  successfulCalls: number;
  failedCalls: number;
  retransmissions: number;
  avgResponseTimeMs: number;
  peakResponseTimeMs: number;
  p50BucketLabel: string;
  p99BucketLabel: string;
  csvPath: string;
  htmlPath: string | null;
}

const SCRIPT_DIR = path.dirname(new URL(import.meta.url).pathname);
const REPO_ROOT = path.resolve(SCRIPT_DIR, "../..");

function printHelp() {
  console.log(`
Serverless SIP Layer Performance Benchmark Suite (celld + SIPp)

Usage:
  deno run -A benchmark.ts [options]

Options:
  --rate <cps>                      Target call rate in CPS (default: 50)
  --calls <count>                   Total calls per scenario (default: 150)
  --duration <ms>                   Call hold time between ACK and BYE in ms (default: 0)
  --shards <count>                  DO shard count (default: 16; 0 = 1 DO per Call-ID)
  --flow <all|call|register|b2bua>  Run specific flow or all 3 (default: all)
  --mode <all|stateless|stateful>   Run stateless Worker, stateful DO, or both (default: all)
  --transport <udp|tcp|both>        SIP transport to test (default: udp)
  --sip-port <port>                 SIP listener port for celld (default: 15060)
  --http-port <port>                HTTP listener port for celld (default: 19876)
  --b2bua-port <port>               Downstream B-leg UAS port (default: 15070)
  --external-sip <host:port>        Target an already-running celld fleet SIP address (skips celld dev)
  --external-http <host:port>       Optional HTTP base host:port for /health check on external fleet
  --local-ip <ip>                   Local IP passed to SIPp -i (default: 127.0.0.1 in local mode)
  --b2bua-bind <ip>                 Bind IP for embedded B-leg UAS (default: 127.0.0.1; supports IPv6)
  --skip-b2bua-uas                  Skip starting the embedded downstream B-leg UAS
  --celld-bin <path>                Explicit path to celld binary
  --out-dir <dir>                   Output directory for CSV/HTML stats (default: ./results)
  -h, --help                        Display this help message
`);
}

function parseCli(args: string[]): CliConfig {
  const cfg: CliConfig = {
    rate: 50,
    calls: 150,
    durationMs: 0,
    shards: 16,
    flowFilter: "all",
    modeFilter: "all",
    transportFilter: "udp",
    sipPort: 15060,
    httpPort: 19876,
    b2buaPort: 15070,
    externalSip: null,
    externalHttp: null,
    localIp: null,
    b2buaBind: "127.0.0.1",
    skipB2buaUas: false,
    celldBin: null,
    outDir: path.join(SCRIPT_DIR, "results"),
  };

  for (let i = 0; i < args.length; i++) {
    const arg = args[i];
    if (arg === "-h" || arg === "--help") {
      printHelp();
      Deno.exit(0);
    } else if (arg === "--rate" && args[i + 1]) {
      cfg.rate = Math.max(1, parseFloat(args[++i]));
    } else if (arg === "--calls" && args[i + 1]) {
      cfg.calls = Math.max(1, parseInt(args[++i], 10));
    } else if (arg === "--duration" && args[i + 1]) {
      cfg.durationMs = Math.max(0, parseInt(args[++i], 10));
    } else if (arg === "--shards" && args[i + 1]) {
      cfg.shards = Math.max(0, parseInt(args[++i], 10));
    } else if (arg === "--flow" && args[i + 1]) {
      const v = args[++i].toLowerCase();
      if (v === "all" || v === "call" || v === "register" || v === "b2bua") {
        cfg.flowFilter = v;
      } else {
        throw new Error(`Invalid --flow value: ${v}`);
      }
    } else if (arg === "--mode" && args[i + 1]) {
      const v = args[++i].toLowerCase();
      if (v === "all" || v === "stateless" || v === "stateful") {
        cfg.modeFilter = v;
      } else {
        throw new Error(`Invalid --mode value: ${v}`);
      }
    } else if (arg === "--transport" && args[i + 1]) {
      const v = args[++i].toLowerCase();
      if (v === "udp" || v === "tcp" || v === "both") {
        cfg.transportFilter = v;
      } else {
        throw new Error(`Invalid --transport value: ${v}`);
      }
    } else if (arg === "--sip-port" && args[i + 1]) {
      cfg.sipPort = parseInt(args[++i], 10);
    } else if (arg === "--http-port" && args[i + 1]) {
      cfg.httpPort = parseInt(args[++i], 10);
    } else if (arg === "--b2bua-port" && args[i + 1]) {
      cfg.b2buaPort = parseInt(args[++i], 10);
    } else if (arg === "--external-sip" && args[i + 1]) {
      cfg.externalSip = args[++i];
    } else if (arg === "--external-http" && args[i + 1]) {
      cfg.externalHttp = args[++i];
    } else if (arg === "--local-ip" && args[i + 1]) {
      cfg.localIp = args[++i];
    } else if (arg === "--b2bua-bind" && args[i + 1]) {
      cfg.b2buaBind = args[++i];
    } else if (arg === "--skip-b2bua-uas") {
      cfg.skipB2buaUas = true;
    } else if (arg === "--celld-bin" && args[i + 1]) {
      cfg.celldBin = path.resolve(args[++i]);
    } else if (arg === "--out-dir" && args[i + 1]) {
      cfg.outDir = path.resolve(args[++i]);
    } else {
      throw new Error(`Unknown option: ${arg}`);
    }
  }

  return cfg;
}

// ---------------------------------------------------------------------------
// Embedded Downstream B-Leg UAS Server (for Flow 3: B2BUA Proxy Call)
// ---------------------------------------------------------------------------

function formatHostPort(ip: string, port: number): string {
  const clean = ip.replace(/^\[|\]$/g, "");
  return clean.includes(":") ? `[${clean}]:${port}` : `${clean}:${port}`;
}

function buildBlegSdp(bindIp: string): string {
  const clean = bindIp.replace(/^\[|\]$/g, "");
  const isV6 = clean.includes(":");
  const addrType = isV6 ? "IP6" : "IP4";
  const addr = clean === "::" ? "::1" : clean === "0.0.0.0" ? "127.0.0.1" : clean;
  return [
    "v=0",
    `o=bleg-uas 2000 2000 IN ${addrType} ${addr}`,
    "s=Downstream B-Leg Media",
    `c=IN ${addrType} ${addr}`,
    "t=0 0",
    "m=audio 20000 RTP/AVP 0",
    "a=rtpmap:0 PCMU/8000",
    "",
  ].join("\r\n");
}

interface DownstreamUas {
  stats: { invites: number; acks: number; byes: number };
  close: () => Promise<void>;
}

function buildDownstreamResponse(rawReq: string, port: number, contactHostPort: string, sdpBody: string): string | null {
  const headerEnd = rawReq.indexOf("\r\n\r\n");
  const headerBlock = headerEnd >= 0 ? rawReq.slice(0, headerEnd) : rawReq;
  const lines = headerBlock.split("\r\n");
  if (lines.length === 0) return null;

  const firstLine = lines[0].trim();
  const method = firstLine.split(" ")[0]?.toUpperCase();
  if (!method || method === "ACK" || method.startsWith("SIP/2.0")) {
    return null;
  }

  const vias: string[] = [];
  let from = "";
  let to = "";
  let callId = "";
  let cseq = "";

  for (let i = 1; i < lines.length; i++) {
    const colon = lines[i].indexOf(":");
    if (colon < 0) continue;
    const name = lines[i].slice(0, colon).trim().toLowerCase();
    const val = lines[i].slice(colon + 1).trim();
    if (name === "via" || name === "v") vias.push(val);
    else if (name === "from" || name === "f") from = val;
    else if (name === "to" || name === "t") to = val;
    else if (name === "call-id" || name === "i") callId = val;
    else if (name === "cseq") cseq = val;
  }

  if (to && !to.toLowerCase().includes(";tag=")) {
    to = `${to};tag=bleg-uas-1`;
  }

  const body = method === "INVITE" ? sdpBody : "";
  const respHeaders = [
    "SIP/2.0 200 OK",
    ...vias.map((v) => `Via: ${v}`),
    `From: ${from}`,
    `To: ${to}`,
    `Call-ID: ${callId}`,
    `CSeq: ${cseq}`,
    `Contact: <sip:uas@${contactHostPort}>`,
  ];
  if (body) {
    respHeaders.push("Content-Type: application/sdp");
  }
  respHeaders.push(`Content-Length: ${Buffer.byteLength(body)}`);
  return `${respHeaders.join("\r\n")}\r\n\r\n${body}`;
}

async function startDownstreamUas(port: number, bindIp: string): Promise<DownstreamUas> {
  const stats = { invites: 0, acks: 0, byes: 0 };
  const cleanBind = bindIp.replace(/^\[|\]$/g, "");
  const isV6 = cleanBind.includes(":");
  const contactHostPort = formatHostPort(cleanBind, port);
  const sdpBody = buildBlegSdp(cleanBind);

  const udpSocket = dgram.createSocket(isV6 ? "udp6" : "udp4");
  udpSocket.on("message", (msg, rinfo) => {
    const str = msg.toString("utf8");
    const firstWord = str.slice(0, 10).split(" ")[0]?.toUpperCase();
    if (firstWord === "INVITE") stats.invites++;
    else if (firstWord === "ACK") {
      stats.acks++;
      return;
    } else if (firstWord === "BYE") stats.byes++;

    const resp = buildDownstreamResponse(str, port, contactHostPort, sdpBody);
    if (resp) {
      udpSocket.send(Buffer.from(resp, "utf8"), rinfo.port, rinfo.address);
    }
  });

  await new Promise<void>((resolve, reject) => {
    udpSocket.once("error", reject);
    udpSocket.bind(port, cleanBind, () => resolve());
  });

  const tcpSockets = new Set<net.Socket>();
  const tcpServer = net.createServer((socket) => {
    tcpSockets.add(socket);
    let buf = "";
    socket.on("data", (chunk) => {
      buf += chunk.toString("utf8");
      while (true) {
        const hdrEnd = buf.indexOf("\r\n\r\n");
        if (hdrEnd < 0) break;
        const hdrPart = buf.slice(0, hdrEnd);
        const clMatch = hdrPart.match(/content-length\s*:\s*(\d+)/i);
        const cl = clMatch ? parseInt(clMatch[1], 10) : 0;
        const totalLen = hdrEnd + 4 + cl;
        if (buf.length < totalLen) break;

        const msgStr = buf.slice(0, totalLen);
        buf = buf.slice(totalLen);

        const firstWord = msgStr.slice(0, 10).split(" ")[0]?.toUpperCase();
        if (firstWord === "INVITE") stats.invites++;
        else if (firstWord === "ACK") {
          stats.acks++;
          continue;
        } else if (firstWord === "BYE") stats.byes++;

        const resp = buildDownstreamResponse(msgStr, port, contactHostPort, sdpBody);
        if (resp) {
          socket.write(resp);
        }
      }
    });
    socket.on("close", () => tcpSockets.delete(socket));
    socket.on("error", () => tcpSockets.delete(socket));
  });

  await new Promise<void>((resolve, reject) => {
    tcpServer.once("error", reject);
    tcpServer.listen(port, cleanBind, () => resolve());
  });

  return {
    stats,
    close: async () => {
      for (const s of tcpSockets) s.destroy();
      await new Promise<void>((r) => udpSocket.close(() => r()));
      await new Promise<void>((r) => tcpServer.close(() => r()));
    },
  };
}

// ---------------------------------------------------------------------------
// Locate or Build `celld` Binary
// ---------------------------------------------------------------------------

async function resolveCelldBinary(explicitPath: string | null): Promise<string> {
  if (explicitPath) {
    if (!fs.existsSync(explicitPath)) {
      throw new Error(`Specified --celld-bin does not exist: ${explicitPath}`);
    }
    return explicitPath;
  }

  const candidates = [
    path.join(REPO_ROOT, "target/release/celld"),
    path.join(REPO_ROOT, "target/lab/celld"),
    path.join(REPO_ROOT, "target/debug/celld"),
  ];
  for (const c of candidates) {
    if (fs.existsSync(c)) {
      return c;
    }
  }

  // Check PATH
  try {
    const whichCmd = new Deno.Command("which", { args: ["celld"], stdout: "piped", stderr: "null" });
    const out = await whichCmd.output();
    if (out.success) {
      const p = new TextDecoder().decode(out.stdout).trim();
      if (p) return p;
    }
  } catch {
    // ignore
  }

  console.log("  ● Building celld binary (cargo build --bin celld)...");
  const buildCmd = new Deno.Command("cargo", {
    args: ["build", "--bin", "celld"],
    cwd: REPO_ROOT,
    stdout: "inherit",
    stderr: "inherit",
  });
  const status = await buildCmd.spawn().status;
  if (!status.success) {
    throw new Error("Failed to build celld binary with cargo");
  }
  return path.join(REPO_ROOT, "target/debug/celld");
}

// ---------------------------------------------------------------------------
// Parse SIPp -trace_stat CSV
// ---------------------------------------------------------------------------

function parseSippTimeToMs(s: string): number {
  if (!s) return 0;
  const parts = s.trim().split(":");
  if (parts.length === 4) {
    const hours = parseFloat(parts[0]) || 0;
    const mins = parseFloat(parts[1]) || 0;
    const secs = parseFloat(parts[2]) || 0;
    const usecs = parseFloat(parts[3]) || 0;
    return (hours * 3600 + mins * 60 + secs) * 1000 + usecs / 1000;
  }
  if (parts.length === 3) {
    const hours = parseFloat(parts[0]) || 0;
    const mins = parseFloat(parts[1]) || 0;
    const secs = parseFloat(parts[2]) || 0;
    return (hours * 3600 + mins * 60 + secs) * 1000;
  }
  const n = parseFloat(s);
  return isNaN(n) ? 0 : n;
}

function parseSippStatCsv(
  csvPath: string,
  spec: ScenarioSpec,
  targetCps: number,
  wallElapsedSec: number,
  htmlPath: string | null
): ScenarioResult {
  const content = fs.readFileSync(csvPath, "utf8");
  const lines = content.trim().split(/\r?\n/).filter((l) => l.trim().length > 0);
  if (lines.length < 2) {
    throw new Error(`SIPp stat CSV ${csvPath} is empty`);
  }

  const delimiter = lines[0].includes(";") ? ";" : ",";
  const headers = lines[0].split(delimiter).map((h) => h.trim());
  const idx = (name: string) => headers.indexOf(name);

  const callRateCIdx = idx("CallRate(C)");
  const callRatePIdx = idx("CallRate(P)");
  const successCIdx = idx("SuccessfulCall(C)");
  const failedCIdx = idx("FailedCall(C)");
  const retransCIdx = idx("Retransmissions(C)");
  const respTimeCIdx = idx("ResponseTime1(C)");
  const respTimePIdx = idx("ResponseTime1(P)");

  // Repartition bucket columns for ResponseTime1 cumulative counts (e.g. ResponseTimeRepartition1_<1(C))
  const rtdBucketCols: { label: string; colIdx: number }[] = [];
  for (let c = 0; c < headers.length; c++) {
    const h = headers[c];
    if (h.startsWith("ResponseTimeRepartition1_") && (h.endsWith("(C)") || !h.includes("("))) {
      const cleanRange = h
        .replace("ResponseTimeRepartition1_", "")
        .replace("(C)", "")
        .trim();
      const label = `${cleanRange} ms`;
      rtdBucketCols.push({ label, colIdx: c });
    }
  }

  let peakRespMs = 0;
  let sumRespMs = 0;
  let respSamples = 0;

  for (let i = 1; i < lines.length; i++) {
    const cols = lines[i].split(delimiter);
    if (cols.length < 10) continue;
    const pMs = parseSippTimeToMs(cols[respTimePIdx] || "");
    const cMs = parseSippTimeToMs(cols[respTimeCIdx] || "");
    const sample = pMs > 0 ? pMs : cMs;
    if (sample > 0) {
      peakRespMs = Math.max(peakRespMs, sample);
      sumRespMs += sample;
      respSamples++;
    }
  }

  const lastCols = lines[lines.length - 1].split(delimiter);
  const successfulCalls = parseInt(lastCols[successCIdx] || "0", 10) || 0;
  const failedCalls = parseInt(lastCols[failedCIdx] || "0", 10) || 0;
  const retransmissions = parseInt(lastCols[retransCIdx] || "0", 10) || 0;
  const finalRespTimeCMs = parseSippTimeToMs(lastCols[respTimeCIdx] || "");
  const avgResponseTimeMs = finalRespTimeCMs > 0
    ? finalRespTimeCMs
    : respSamples > 0
    ? sumRespMs / respSamples
    : 0;
  peakRespMs = Math.max(peakRespMs, avgResponseTimeMs);

  const csvRateC = parseFloat(lastCols[callRateCIdx] || "0") || 0;
  const csvRateP = parseFloat(lastCols[callRatePIdx] || "0") || 0;
  const achievedCps = csvRateC > 0
    ? csvRateC
    : csvRateP > 0
    ? csvRateP
    : wallElapsedSec > 0
    ? successfulCalls / wallElapsedSec
    : 0;

  // Estimate p50 and p99 bucket from repartition histogram
  let totalRtdCount = 0;
  const bucketCounts: { label: string; count: number }[] = [];
  for (const b of rtdBucketCols) {
    const count = parseInt(lastCols[b.colIdx] || "0", 10) || 0;
    totalRtdCount += count;
    bucketCounts.push({ label: b.label, count });
  }

  let p50BucketLabel = `${avgResponseTimeMs.toFixed(2)}ms`;
  let p99BucketLabel = `${peakRespMs.toFixed(2)}ms`;
  if (totalRtdCount > 0) {
    let cum = 0;
    let found50 = false;
    for (const b of bucketCounts) {
      cum += b.count;
      if (!found50 && cum >= totalRtdCount * 0.5) {
        p50BucketLabel = b.label;
        found50 = true;
      }
      if (cum >= totalRtdCount * 0.99) {
        p99BucketLabel = b.label;
        break;
      }
    }
  }

  return {
    spec,
    targetCps,
    achievedCps,
    wallElapsedSec,
    successfulCalls,
    failedCalls,
    retransmissions,
    avgResponseTimeMs,
    peakResponseTimeMs: peakRespMs,
    p50BucketLabel,
    p99BucketLabel,
    csvPath,
    htmlPath,
  };
}

// ---------------------------------------------------------------------------
// Run Single SIPp Scenario
// ---------------------------------------------------------------------------

async function runScenario(
  spec: ScenarioSpec,
  cfg: CliConfig
): Promise<ScenarioResult> {
  const xmlPath = path.join(SCRIPT_DIR, "scenarios", spec.xmlFile);
  const csvPath = path.join(cfg.outDir, `${spec.id}_stat.csv`);
  const htmlPath = path.join(cfg.outDir, `${spec.id}_stat.html`);
  try {
    fs.unlinkSync(csvPath);
  } catch {
    // ignore
  }

  const sipTarget = cfg.externalSip ?? `127.0.0.1:${cfg.sipPort}`;
  const effectiveLocalIp = cfg.localIp ?? (cfg.externalSip
    ? (sipTarget.startsWith("[") ? (Deno.env.get("FLY_PRIVATE_IP") ?? null) : null)
    : "127.0.0.1");
  const sippArgs = [
    sipTarget,
    "-sf",
    xmlPath,
    "-s",
    spec.serviceUser,
    "-r",
    String(cfg.rate),
    "-m",
    String(cfg.calls),
    "-d",
    String(cfg.durationMs),
    "-l",
    String(Math.max(cfg.rate * 4, 200)),
    ...(effectiveLocalIp ? ["-i", effectiveLocalIp] : []),
    "-trace_stat",
    "-fd",
    "1",
    "-stf",
    csvPath,
    "-recv_timeout",
    "5000",
    "-send_timeout",
    "5000",
    "-nd",
  ];

  if (spec.transport === "tcp") {
    sippArgs.push("-t", "t1");
  } else {
    sippArgs.push("-t", "u1");
  }

  const t0 = performance.now();
  const cmd = new Deno.Command("sipp", {
    args: sippArgs,
    cwd: SCRIPT_DIR,
    stdout: "piped",
    stderr: "piped",
  });
  const output = await cmd.output();
  const wallElapsedSec = (performance.now() - t0) / 1000;

  if (!output.success && !fs.existsSync(csvPath)) {
    const errTxt = new TextDecoder().decode(output.stderr);
    throw new Error(`SIPp failed for ${spec.id} (code ${output.code}):\n${errTxt}`);
  }

  // Generate HTML chart via ../sip-call-state/plot_stat.ts if present
  const plotScript = path.resolve(SCRIPT_DIR, "../sip-call-state/plot_stat.ts");
  let generatedHtml: string | null = null;
  if (fs.existsSync(plotScript) && fs.existsSync(csvPath)) {
    const plotCmd = new Deno.Command("deno", {
      args: ["run", "-A", plotScript, csvPath, "-o", htmlPath],
      cwd: SCRIPT_DIR,
      stdout: "null",
      stderr: "null",
    });
    const plotOut = await plotCmd.output();
    if (plotOut.success) {
      generatedHtml = htmlPath;
    }
  }

  return parseSippStatCsv(csvPath, spec, cfg.rate, wallElapsedSec, generatedHtml);
}

// ---------------------------------------------------------------------------
// Terminal Summary & Comparative Visualization
// ---------------------------------------------------------------------------

function printComparativeReport(results: ScenarioResult[], b2bStats: { invites: number; acks: number; byes: number }) {
  const BOLD = "\x1b[1m";
  const CYAN = "\x1b[36m";
  const GREEN = "\x1b[32m";
  const YELLOW = "\x1b[33m";
  const MAGENTA = "\x1b[35m";
  const RED = "\x1b[31m";
  const DIM = "\x1b[2m";
  const RESET = "\x1b[0m";

  console.log(`\n${BOLD}${CYAN}╔════════════════════════════════════════════════════════════════════════════════════════════════════════╗${RESET}`);
  console.log(`${BOLD}${CYAN}║                       SERVERLESS SIP LAYER PERFORMANCE BENCHMARK RESULTS                               ║${RESET}`);
  console.log(`${BOLD}${CYAN}╚════════════════════════════════════════════════════════════════════════════════════════════════════════╝${RESET}\n`);

  const header = [
    "Call Flow".padEnd(28),
    "Mode".padEnd(11),
    "Proto".padEnd(5),
    "CPS (Target/Actual)".padStart(20),
    "OK / Fail".padStart(11),
    "Retrans".padStart(8),
    "Avg RTT".padStart(10),
    "p50 Bucket".padStart(11),
    "p99 Bucket".padStart(11),
  ].join(" │ ");

  console.log(`  ${BOLD}${header}${RESET}`);
  console.log(`  ${DIM}${"─".repeat(header.length)}${RESET}`);

  const flowOrder = { call: 1, register: 2, b2bua: 3 };
  const sortedResults = [...results].sort((a, b) => {
    if (a.spec.transport !== b.spec.transport) {
      return a.spec.transport.localeCompare(b.spec.transport);
    }
    if (a.spec.flowKey !== b.spec.flowKey) {
      return flowOrder[a.spec.flowKey] - flowOrder[b.spec.flowKey];
    }
    return a.spec.mode === "stateless" ? -1 : 1;
  });

  for (const r of sortedResults) {
    const modeColored = r.spec.mode === "stateless"
      ? `${CYAN}${"Stateless".padEnd(11)}${RESET}`
      : `${MAGENTA}${"Stateful DO".padEnd(11)}${RESET}`;
    const cpsStr = `${r.targetCps} / ${r.achievedCps.toFixed(1)}`.padStart(20);
    const okFailStr = r.failedCalls === 0
      ? `${GREEN}${`${r.successfulCalls} / 0`.padStart(11)}${RESET}`
      : `${RED}${`${r.successfulCalls} / ${r.failedCalls}`.padStart(11)}${RESET}`;
    const retransStr = String(r.retransmissions).padStart(8);
    const avgRttStr = `${r.avgResponseTimeMs.toFixed(2)} ms`.padStart(10);
    const p50Str = r.p50BucketLabel.padStart(11);
    const p99Str = r.p99BucketLabel.padStart(11);

    console.log(
      `  ${r.spec.flowTitle.padEnd(28)} │ ${modeColored} │ ${r.spec.transport.toUpperCase().padEnd(5)} │ ${cpsStr} │ ${okFailStr} │ ${retransStr} │ ${YELLOW}${avgRttStr}${RESET} │ ${p50Str} │ ${p99Str}`
    );
  }
  console.log(`  ${DIM}${"─".repeat(header.length)}${RESET}\n`);

  // Stateless vs Stateful Durable Object overhead comparison
  const flows: ("call" | "register" | "b2bua")[] = ["call", "register", "b2bua"];
  const comparisons: string[] = [];
  for (const fk of flows) {
    for (const proto of ["udp", "tcp"] as const) {
      const sl = results.find((r) => r.spec.flowKey === fk && r.spec.mode === "stateless" && r.spec.transport === proto);
      const sf = results.find((r) => r.spec.flowKey === fk && r.spec.mode === "stateful" && r.spec.transport === proto);
      if (sl && sf) {
        const deltaMs = sf.avgResponseTimeMs - sl.avgResponseTimeMs;
        const sign = deltaMs >= 0 ? "+" : "";
        comparisons.push(
          `  • ${BOLD}${sl.spec.flowTitle} (${proto.toUpperCase()})${RESET}: Stateless ${CYAN}${sl.avgResponseTimeMs.toFixed(2)} ms${RESET} vs Stateful DO ${MAGENTA}${sf.avgResponseTimeMs.toFixed(2)} ms${RESET} (${YELLOW}${sign}${deltaMs.toFixed(2)} ms${RESET} SQLite/DO durability delta)`
        );
      }
    }
  }

  if (comparisons.length > 0) {
    console.log(`  ${BOLD}Stateless Worker vs. Stateful Durable Object (SQLite) Comparison:${RESET}`);
    for (const line of comparisons) {
      console.log(line);
    }
    console.log();
  }

  if (b2bStats.invites > 0) {
    console.log(
      `  ${BOLD}Downstream B-Leg UAS Telemetry:${RESET} ${GREEN}${b2bStats.invites} INVITEs${RESET}, ${GREEN}${b2bStats.acks} ACKs${RESET}, ${GREEN}${b2bStats.byes} BYEs${RESET} processed on B-leg.\n`
    );
  }
}

// ---------------------------------------------------------------------------
// Main Orchestrator
// ---------------------------------------------------------------------------

async function waitForHealth(url: string, timeoutMs = 25_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const res = await fetch(url);
      if (res.ok) return;
    } catch {
      // retry
    }
    await new Promise((r) => setTimeout(r, 200));
  }
  throw new Error(`Timed out waiting for celld health check at ${url}`);
}

async function main() {
  const cfg = parseCli(Deno.args);
  fs.mkdirSync(cfg.outDir, { recursive: true });

  // 1. Start Downstream B-leg UAS responder for Flow 3 (B2BUA) unless skipped
  const needB2buaUas = !cfg.skipB2buaUas && (cfg.flowFilter === "all" || cfg.flowFilter === "b2bua");
  let downstreamUas: DownstreamUas = {
    stats: { invites: 0, acks: 0, byes: 0 },
    close: async () => {},
  };
  if (needB2buaUas) {
    console.log(`  ● Starting downstream B-leg UAS on ${formatHostPort(cfg.b2buaBind, cfg.b2buaPort)} (UDP+TCP)...`);
    downstreamUas = await startDownstreamUas(cfg.b2buaPort, cfg.b2buaBind);
  }

  const devVarsPath = path.join(SCRIPT_DIR, ".dev.vars");
  let celldChild: Deno.ChildProcess | null = null;
  let wroteDevVars = false;

  if (cfg.externalSip) {
    console.log(`  ● Targeting external fleet SIP endpoint: ${cfg.externalSip}`);
    if (cfg.externalHttp) {
      const baseUrl = cfg.externalHttp.startsWith("http://") || cfg.externalHttp.startsWith("https://")
        ? cfg.externalHttp.replace(/\/+$/, "")
        : `http://${cfg.externalHttp}`;
      await waitForHealth(`${baseUrl}/health`);
    }
  } else {
    const celldBin = await resolveCelldBinary(cfg.celldBin);
    console.log(`  ● Using celld binary: ${celldBin}`);

    // 2. Write .dev.vars so the Worker/DO knows the downstream B-leg UAS address and shard count
    fs.writeFileSync(
      devVarsPath,
      `SIP_OPEN_FOR_TESTING=true\nB2BUA_TARGET=127.0.0.1:${cfg.b2buaPort}\nDO_SHARD_COUNT=${cfg.shards}\n`,
      "utf8",
    );
    wroteDevVars = true;

    // 3. Start `celld dev`
    console.log(
      `  ● Starting celld dev (HTTP 127.0.0.1:${cfg.httpPort}, SIP 127.0.0.1:${cfg.sipPort}, Shards ${cfg.shards})...`
    );
    const celldCmd = new Deno.Command(celldBin, {
      args: [
        "dev",
        SCRIPT_DIR,
        "--host",
        "127.0.0.1",
        "--port",
        String(cfg.httpPort),
        "--clean",
        "--no-watch",
      ],
      cwd: SCRIPT_DIR,
      env: {
        ...Deno.env.toObject(),
        CELLD_SIP_ADDR: `127.0.0.1:${cfg.sipPort}`,
        // Every call comes from one address here.
        CELLD_SIP_SOURCE_RATE: "1000000",
      },
      stdout: "null",
      stderr: "piped",
    });

    celldChild = celldCmd.spawn();
    await waitForHealth(`http://127.0.0.1:${cfg.httpPort}/health`);
  }

  try {
    console.log(`  ● celld ready! Running SIPp performance scenarios...\n`);

    const transports: ("udp" | "tcp")[] = cfg.transportFilter === "both"
      ? ["udp", "tcp"]
      : [cfg.transportFilter];

    const baseFlows: Omit<ScenarioSpec, "id" | "transport">[] = [
      {
        flowKey: "call",
        flowTitle: "1. Call Setup & Teardown",
        mode: "stateless",
        serviceUser: "stateless-call",
        xmlFile: "uac_call.xml",
      },
      {
        flowKey: "register",
        flowTitle: "2. Endpoint Registration",
        mode: "stateless",
        serviceUser: "stateless-reg",
        xmlFile: "uac_register.xml",
      },
      {
        flowKey: "b2bua",
        flowTitle: "3. B2BUA Outbound Call",
        mode: "stateless",
        serviceUser: "stateless-b2bua",
        xmlFile: "uac_b2bua.xml",
      },
      {
        flowKey: "call",
        flowTitle: "1. Call Setup & Teardown",
        mode: "stateful",
        serviceUser: "stateful-call",
        xmlFile: "uac_call.xml",
      },
      {
        flowKey: "register",
        flowTitle: "2. Endpoint Registration",
        mode: "stateful",
        serviceUser: "stateful-reg",
        xmlFile: "uac_register.xml",
      },
      {
        flowKey: "b2bua",
        flowTitle: "3. B2BUA Outbound Call",
        mode: "stateful",
        serviceUser: "stateful-b2bua",
        xmlFile: "uac_b2bua.xml",
      },
    ];

    const scenarios: ScenarioSpec[] = [];
    for (const transport of transports) {
      for (const bf of baseFlows) {
        if (cfg.flowFilter !== "all" && bf.flowKey !== cfg.flowFilter) continue;
        if (cfg.modeFilter !== "all" && bf.mode !== cfg.modeFilter) continue;
        scenarios.push({
          ...bf,
          transport,
          id: `${bf.flowKey}_${bf.mode}_${transport}`,
        });
      }
    }

    const results: ScenarioResult[] = [];
    for (const spec of scenarios) {
      console.log(
        `  ▶ Running [${spec.flowTitle}] (${spec.mode.toUpperCase()}, ${spec.transport.toUpperCase()}) — ${cfg.calls} calls @ ${cfg.rate} CPS...`
      );
      const res = await runScenario(spec, cfg);
      results.push(res);
      console.log(
        `    ✓ Completed: ${res.successfulCalls}/${cfg.calls} OK, ${res.failedCalls} failed, ${res.achievedCps.toFixed(1)} CPS, Avg RTT ${res.avgResponseTimeMs.toFixed(2)} ms`
      );
    }

    printComparativeReport(results, downstreamUas.stats);

    const summaryPath = path.join(cfg.outDir, "summary.json");
    fs.writeFileSync(
      summaryPath,
      JSON.stringify(
        {
          timestamp: new Date().toISOString(),
          config: cfg,
          downstreamB2buaStats: downstreamUas.stats,
          results,
        },
        null,
        2
      ),
      "utf8"
    );
    console.log(`  ● Saved JSON benchmark summary to: ${summaryPath}`);
    console.log(`  ● Saved SIPp CSVs & HTML charts to: ${cfg.outDir}\n`);

    const totalFailed = results.reduce((acc, r) => acc + r.failedCalls, 0);
    if (totalFailed > 0) {
      Deno.exitCode = 1;
    }
  } finally {
    if (celldChild) {
      try {
        celldChild.kill("SIGTERM");
      } catch {
        // ignore
      }
      try {
        await celldChild.status;
      } catch {
        // ignore
      }
    }
    await downstreamUas.close();
    if (wroteDevVars) {
      try {
        fs.unlinkSync(devVarsPath);
      } catch {
        // ignore
      }
    }
  }
}

if (import.meta.main) {
  main().catch((err) => {
    console.error("Benchmark failed:", err);
    Deno.exit(1);
  });
}
