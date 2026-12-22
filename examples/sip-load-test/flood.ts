#!/usr/bin/env -S deno run -A

// Floods a local node with INVITEs that all look like they come from a new
// source, while calls from a trusted network, or from a phone that logs in, go on.
// Fails when one of those calls fails, or when the node's memory does not level off.
//
//   deno run -A flood.ts [--callers trusted|login] [--celld-bin PATH] [--seconds 60]
//
// Faking source addresses needs raw sockets. This script raises the rate per
// source instead, so that only the limits for the whole node can stop the flood.

import dgram from "node:dgram";
import path from "node:path";
import { fileURLToPath } from "node:url";

const HERE = path.dirname(fileURLToPath(import.meta.url));
const CALLS_PER_SECOND = 50;

function option(name: string, fallback: string): string {
  const at = Deno.args.indexOf(name);
  return at < 0 ? fallback : Deno.args[at + 1];
}

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

async function freePort(): Promise<number> {
  const socket = dgram.createSocket("udp4");
  await new Promise<void>((resolve) => socket.bind(0, "127.0.0.1", resolve));
  const { port } = socket.address();
  await new Promise<void>((resolve) => socket.close(() => resolve()));
  return port;
}

async function output(command: string, ...args: string[]): Promise<string> {
  const { stdout } = await new Deno.Command(command, { args }).output();
  return new TextDecoder().decode(stdout);
}

/** The resident memory of a process and its children, in MiB. */
async function memory(pid: number): Promise<number> {
  const children = (await output("pgrep", "-P", String(pid))).trim().split(/\s+/);
  const pids = [pid, ...children].filter(Boolean).join(",");
  const sizes = (await output("ps", "-o", "rss=", "-p", pids)).trim().split(/\s+/);
  return Math.round(sizes.reduce((sum, kib) => sum + Number(kib), 0) / 1024);
}

/** The `sip` part of the node's `/state`. `celld dev` picks the port of that itself. */
async function state(pid: number): Promise<string> {
  const child = (await output("pgrep", "-P", String(pid))).trim().split(/\s+/)[0];
  const listening = await output("lsof", "-nP", "-iTCP", "-sTCP:LISTEN", "-a", "-p", child);
  for (const [, port] of listening.matchAll(/127\.0\.0\.1:(\d+)/g)) {
    const response = await fetch(`http://127.0.0.1:${port}/state`, {
      signal: AbortSignal.timeout(2_000),
    }).catch(() => undefined);
    const text = await response?.text().catch(() => undefined);
    if (response?.ok && text?.startsWith("{")) return JSON.stringify(JSON.parse(text).sip);
  }
  return "not found";
}

const seconds = Number(option("--seconds", "60"));
const callers = option("--callers", "trusted");
if (!["trusted", "login"].includes(callers)) throw new Error(`--callers ${callers}?`);
const bin = option("--celld-bin", path.join(HERE, "../../target/lab/celld"));
const [sipPort, httpPort] = [await freePort(), await freePort()];
const node = new Deno.Command(bin, {
  args: ["dev", path.join(HERE, "flood"), "--port", String(httpPort), "--clean", "--no-watch"],
  env: {
    CELLD_SIP_UDP_ADDR: `127.0.0.1:${sipPort},[::1]:${sipPort}`,
    CELLD_SIP_TCP_ADDR: `127.0.0.1:${sipPort}`,
    ...(callers === "trusted" ? { CELLD_SIP_TRUSTED: "::1" } : {}),
    CELLD_SIP_SOURCE_RATE: "100000000",
  },
  stdout: "null",
  stderr: "null",
}).spawn();

let failed = false;
try {
  const deadline = Date.now() + 60_000;
  while (true) {
    const response = await fetch(`http://127.0.0.1:${httpPort}/`).catch(() => undefined);
    await response?.body?.cancel();
    if (response?.ok) break;
    if (Date.now() > deadline) throw new Error("celld did not start");
    await sleep(100);
  }

  const calls = new Deno.Command("sipp", {
    args: [
      `[::1]:${sipPort}`, "-sf",
      path.join(HERE, "scenarios", callers === "login" ? "uac_call_login.xml" : "uac_call.xml"),
      "-auth_uri", `service@[::1]:${sipPort}`, "-i", "::1",
      "-p", String(await freePort()), "-m", String(CALLS_PER_SECOND * seconds),
      "-r", String(CALLS_PER_SECOND), "-nostdin", "-timeout", `${seconds + 30}s`,
    ],
    stdout: "null",
    stderr: "null",
  }).output();
  // A phone has to log in before the flood. During it, a source that never did is
  // one of the strangers.
  await sleep(1_000);

  const attacker = dgram.createSocket("udp4");
  await new Promise<void>((resolve) => attacker.bind(0, "127.0.0.1", resolve));
  const { port } = attacker.address();
  let [sent, sentBytes, receivedBytes] = [0, 0, 0];
  attacker.on("message", (message) => receivedBytes += message.length);
  const send = () =>
    new Promise<void>((resolve) => {
      const id = `${++sent}-${port}`;
      const message = [
        `INVITE sip:+15551230000@127.0.0.1:${sipPort} SIP/2.0`,
        `Via: SIP/2.0/UDP 127.0.0.1:${port};branch=z9hG4bK${id};rport`,
        `From: <sip:x@flood.test>;tag=${id}`,
        "To: <sip:+15551230000@flood.test>",
        `Call-ID: ${id}`,
        "CSeq: 1 INVITE",
        `Contact: <sip:x@127.0.0.1:${port}>`,
        "Content-Type: application/sdp",
        "Content-Length: 600",
        "",
        "v".repeat(600),
      ].join("\r\n");
      sentBytes += message.length;
      attacker.send(message, sipPort, "127.0.0.1", () => resolve());
    });

  const samples: number[] = [];
  const started = Date.now();
  let nextSample = started;
  while (Date.now() - started < seconds * 1000) {
    await Promise.all(Array.from({ length: 64 }, send));
    if (Date.now() >= nextSample) {
      nextSample += 5_000;
      samples.push(await memory(node.pid));
    }
  }
  attacker.close();
  const { code } = await calls;

  // Half of the time is enough to fill every table once.
  const settled = samples.slice(Math.floor(samples.length / 2));
  const growth = settled[settled.length - 1] - settled[0];
  console.log(`flood: ${Math.round(sent / seconds)} INVITE/s for ${seconds}s`);
  console.log(`reflected: ${(receivedBytes / sentBytes).toFixed(2)} bytes per byte sent`);
  console.log(`memory every 5s, MiB: ${samples.join(" ")}`);
  console.log(`${callers} calls: ${code === 0 ? "all completed" : `SIPp exited ${code}`}`);
  console.log(`state: ${await state(node.pid)}`);
  failed = code !== 0 || growth > Math.max(20, settled[0] * 0.1);
  console.log(failed ? "FAIL" : "pass");
} finally {
  try {
    node.kill("SIGTERM");
  } catch {
    // Already gone.
  }
  await node.status;
}
Deno.exit(failed ? 1 : 0);
