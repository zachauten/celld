#!/usr/bin/env -S deno run -A

// Runs the cases in fleet/cases.ts on real nodes on this machine. Each pair of
// nodes shares one local store.
//
//   deno run -A fleet.ts [--celld-bin PATH] [--keep]

import fs from "node:fs";
import net from "node:net";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { type Case, cases, type FleetNode, restarts, type Setup } from "./fleet/cases.ts";

const HERE = path.dirname(fileURLToPath(import.meta.url));
const at = Deno.args.indexOf("--celld-bin");
const BIN = path.resolve(at < 0 ? path.join(HERE, "../../target/lab/celld") : Deno.args[at + 1]);
const setup: Setup = { local: "127.0.0.1", drainS: 6 };

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

async function freePort(): Promise<number> {
  const server = net.createServer();
  await new Promise<void>((resolve) => server.listen(0, setup.local, resolve));
  const { port } = server.address() as net.AddressInfo;
  await new Promise<void>((resolve) => server.close(() => resolve()));
  return port;
}

async function until(what: string, limitMs: number, done: () => Promise<boolean> | boolean) {
  const deadline = Date.now() + limitMs;
  while (!await done()) {
    if (Date.now() > deadline) throw new Error(`${what}: not within ${limitMs / 1000}s`);
    await sleep(50);
  }
}

class LocalNode implements FleetNode {
  readonly sip: { address: string; port: number };
  #child: Deno.ChildProcess;

  constructor(readonly name: string, readonly pair: string, sipPort: number, readonly http: number) {
    this.sip = { address: setup.local, port: sipPort };
    this.#child = this.#spawn();
  }

  #spawn(): Deno.ChildProcess {
    // The shell only sends the output to a file, which Deno.Command cannot.
    const redirect = `exec "$0" "$@" >> "$LOG" 2>&1`;
    return new Deno.Command("/bin/sh", {
      args: ["-c", redirect, BIN, "--no-control-plane", "--bucket", "celld-dev", "--listen",
        `${setup.local}:${this.http}`, "--internal-listen", `${setup.local}:0`],
      env: {
        LOG: path.join(this.pair, `${this.name}.log`),
        CELLD_INTERNAL_DEV_STORE: path.join(this.pair, "objects.sqlite3"),
        CELLD_WATCH: path.join(this.pair, this.name),
        CELLD_NODE: this.name,
        CELLD_SIP_ADDR: `${setup.local}:${this.sip.port}`,
        CELLD_SIP_DRAIN_MAX_S: String(setup.drainS),
      },
    }).spawn();
  }

  async get(where: string): Promise<unknown> {
    const response = await fetch(`http://${setup.local}:${this.http}${where}`);
    const text = await response.text();
    if (!response.ok) throw new Error(`${this.name}${where}: ${response.status} ${text}`);
    return JSON.parse(text);
  }

  ready(): Promise<void> {
    return until(`start ${this.name}`, 30_000, () => this.get("/").then(() => true, () => false));
  }

  async stop(): Promise<void> {
    this.#child.kill("SIGTERM");
    const { success } = await this.#child.status;
    if (!success) throw new Error(`${this.name} did not stop cleanly`);
  }

  async restart(): Promise<void> {
    await this.stop();
    this.#child = this.#spawn();
    await this.ready();
  }

  async kill(): Promise<void> {
    try {
      this.#child.kill("SIGKILL");
    } catch {
      // Already gone.
    }
    await this.#child.status;
  }
}

/** Build and deploy the Worker into a local store. */
async function deploy(dir: string): Promise<string> {
  for (const from of ["sip-common", "sip-load-test/fleet"]) {
    fs.cpSync(path.join(HERE, "..", from), path.join(dir, from), {
      recursive: true,
      filter: (file) => !path.basename(file).startsWith("."),
    });
  }
  const project = path.join(dir, "sip-load-test/fleet");
  const port = await freePort();
  const dev = new Deno.Command(BIN, {
    args: ["dev", project, "--host", setup.local, "--port", String(port), "--no-watch"],
    env: { CELLD_NO_SIP: "1" },
    stdout: "null",
    stderr: "null",
  }).spawn();
  await until("deploy", 60_000, async () => {
    const response = await fetch(`http://${setup.local}:${port}/`).catch(() => undefined);
    await response?.body?.cancel();
    return response?.ok ?? false;
  });
  dev.kill("SIGTERM");
  await dev.status;
  return path.join(project, ".celld/dev");
}

/** Two nodes on a copy of that store. */
async function startPair(dir: string, name: string, store: string): Promise<[LocalNode, LocalNode]> {
  const pair = path.join(dir, name);
  fs.cpSync(store, pair, { recursive: true });
  const nodes = [];
  for (const id of ["node-a", "node-b"]) {
    nodes.push(new LocalNode(id, pair, await freePort(), await freePort()));
  }
  await Promise.all(nodes.map((node) => node.ready()));
  return [nodes[0], nodes[1]];
}

const dir = Deno.makeTempDirSync({ prefix: "celld-sip-fleet-" });
let failures = 0;
async function run([name, test]: Case, [a, b]: [FleetNode, FleetNode]) {
  const started = Date.now();
  try {
    await test(a, b, setup);
    console.log(`pass  ${name} (${((Date.now() - started) / 1000).toFixed(1)}s)`);
  } catch (error) {
    failures++;
    console.log(`FAIL  ${name}\n      ${error instanceof Error ? error.message : error}`);
  }
}

const running: LocalNode[] = [];
try {
  const store = await deploy(dir);
  const pairs: [LocalNode, LocalNode][] = [];
  for (let id = 0; id <= restarts.length; id++) {
    pairs.push(await startPair(dir, `pair-${id}`, store));
    running.push(...pairs[id]);
  }
  await Promise.all([
    ...cases.map((test) => run(test, pairs[0])),
    ...restarts.map((test, id) => run(test, pairs[id + 1])),
  ]);
} finally {
  await Promise.all(running.map((node) => node.kill()));
}
if (failures || Deno.args.includes("--keep")) console.log(`logs: ${dir}`);
else fs.rmSync(dir, { recursive: true });
Deno.exit(failures ? 1 : 0);
