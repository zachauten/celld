// Run `celld dev` for a project directory in an end-to-end test.
import { execFileSync, spawn } from "node:child_process";
import dgram from "node:dgram";
import { once } from "node:events";
import net from "node:net";
import { fileURLToPath } from "node:url";
import { setTimeout as sleep } from "node:timers/promises";
import { Peer } from "./peer.js";

const BINARY = process.env.CELLD_BIN ??
  fileURLToPath(new URL("../../../target/lab/celld", import.meta.url));

/** A port that is free on both TCP and UDP, as the SIP listener needs. */
async function freePort() {
  for (;;) {
    const tcp = net.createServer();
    tcp.listen(0, "127.0.0.1");
    await once(tcp, "listening");
    const { port } = tcp.address();
    const udp = dgram.createSocket("udp4");
    const free = await new Promise((resolve) => {
      udp.once("error", () => resolve(false));
      udp.bind(port, "127.0.0.1", () => resolve(true));
    });
    udp.close();
    tcp.close();
    if (free) return port;
  }
}

/**
 * Start `celld dev` and wait until SIP answers. `clean` deletes the state in
 * PROJECT/.celld/dev first; pass false to restart with the state kept.
 */
export async function startCelld(project, { clean = true, timeoutMs = 60_000 } = {}) {
  const sipPort = await freePort();
  const httpPort = await freePort();
  const env = { ...process.env, CELLD_SIP_ADDR: `127.0.0.1:${sipPort}` };
  delete env.CELLD_NO_SIP;
  // Anchored media, and the SDP that offers it, stay on this machine.
  env.CELLD_MEDIA_LISTEN_ADDR = "127.0.0.1";
  delete env.CELLD_MEDIA_ADVERTISE_ADDR;
  const args = ["dev", project, "--port", String(httpPort), "--no-watch", "--logs"];
  if (clean) args.push("--clean");
  const child = spawn(BINARY, args, { env, stdio: ["ignore", "pipe", "pipe"] });

  let output = "";
  child.stdout.on("data", (chunk) => (output += chunk));
  child.stderr.on("data", (chunk) => (output += chunk));
  let exit = null;
  const exited = new Promise((resolve) => {
    child.once("exit", (code, signal) => resolve(exit = signal ?? code));
    child.once("error", (error) => resolve(exit = error.message));
  });
  const killOnExit = () => child.kill("SIGTERM");
  process.once("exit", killOnExit);

  async function stop() {
    process.removeListener("exit", killOnExit);
    if (exit !== null) return;
    // The supervisor forwards SIGTERM to its node and waits for it.
    child.kill("SIGTERM");
    const timer = new AbortController();
    await Promise.race([
      exited,
      sleep(45_000, undefined, { signal: timer.signal }).catch(() => {}),
    ]);
    timer.abort();
    if (exit === null) {
      // SIGKILL would orphan the node, so kill it too.
      for (const pid of childPids(child.pid)) process.kill(pid, "SIGKILL");
      child.kill("SIGKILL");
      await exited;
    }
  }

  const server = {
    sipPort,
    sip: { host: "127.0.0.1", port: sipPort },
    httpPort,
    stop,
    get output() {
      return output;
    },
    async waitForOutput(pattern, { timeoutMs = 5000 } = {}) {
      const deadline = Date.now() + timeoutMs;
      for (;;) {
        const match = output.match(pattern);
        if (match) return match;
        if (Date.now() > deadline) {
          throw new Error(`no output matched ${pattern}:\n${output}`);
        }
        await sleep(50);
      }
    },
  };

  const probe = await Peer.open({ target: server.sip });
  try {
    const deadline = Date.now() + timeoutMs;
    for (;;) {
      if (exit !== null) throw new Error(`celld dev exited (${exit}):\n${output}`);
      if (Date.now() > deadline) {
        throw new Error(`celld dev did not answer SIP:\n${output}`);
      }
      // A new transaction each time: a request that arrives before the
      // application is loaded gets no response at all.
      const sent = probe.request("OPTIONS", `sip:127.0.0.1:${sipPort}`);
      try {
        await probe.waitResponse(sent, undefined, { timeoutMs: 250 });
        return server;
      } catch {
        // Not ready yet.
      }
    }
  } catch (error) {
    await stop();
    throw error;
  } finally {
    await probe.close();
  }
}

function childPids(pid) {
  try {
    return execFileSync("pgrep", ["-P", String(pid)], { encoding: "utf8" })
      .split("\n")
      .filter(Boolean)
      .map(Number);
  } catch {
    return []; // pgrep exits 1 when there is no child.
  }
}
