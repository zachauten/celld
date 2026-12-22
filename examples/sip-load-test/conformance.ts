#!/usr/bin/env -S deno run -A
// SIP conformance runner. Starts `celld dev` on conformance/ and runs every
// case at the same time, because several of them wait on real SIP timers.
//
//   deno run -A examples/sip-load-test/conformance.ts [--celld-bin PATH]
//     [--only NAME[,NAME]] [--list] [--keep]
//
// A case that later work will fix carries `expectFail`: the plan task that fixes
// it, and the error it gives until then. The run fails on any other failure and
// also on an unexpected pass, so the marker has to go in the commit that fixes
// the case.

import { Buffer } from "node:buffer";
import dgram from "node:dgram";
import fs from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

const HERE = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = path.resolve(HERE, "../..");
const HOST = "127.0.0.1";

type Server = { sipPort: number; httpPort: number };
type Context = Server & { name: string; callId: string; dir: string };
type Case = {
  name: string;
  /** The example under test, when it is not conformance/. */
  worker?: "../sip-call-forward";
  /** Absent when the case must pass now. */
  expectFail?: { task: string; error: RegExp };
  run: (ctx: Context) => Promise<void>;
};

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

function check(condition: unknown, message: string): asserts condition {
  if (!condition) throw new Error(message);
}

// ---------------------------------------------------------------------------
// Ports and processes
// ---------------------------------------------------------------------------

/** Bind and release a UDP port, so concurrent cases never share one. */
async function freePort(): Promise<number> {
  const socket = dgram.createSocket("udp4");
  await new Promise<void>((resolve) => socket.bind(0, HOST, resolve));
  const { port } = socket.address();
  await new Promise<void>((resolve) => socket.close(() => resolve()));
  return port;
}

function findCelld(explicit?: string): string {
  const candidates = explicit
    ? [explicit]
    : ["release", "lab", "debug"].map((p) =>
      path.join(REPO_ROOT, "target", p, "celld")
    ).filter((p) => fs.existsSync(p))
      // The newest build, so a stale release binary never hides a change.
      .sort((a, b) => fs.statSync(b).mtimeMs - fs.statSync(a).mtimeMs);
  const found = candidates.find((p) => fs.existsSync(p));
  if (!found) {
    throw new Error("No celld binary. Run `cargo build -p celld` first.");
  }
  return found;
}

async function startCelld(
  bin: string,
  worker: string,
  logPath: string,
): Promise<Server & { stop: () => Promise<void> }> {
  const [sipPort, httpPort] = [await freePort(), await freePort()];
  const log = await Deno.open(logPath, { create: true, write: true });
  const child = new Deno.Command(bin, {
    args: [
      "dev",
      path.join(HERE, worker),
      "--host",
      HOST,
      "--port",
      String(httpPort),
      "--clean",
      "--no-watch",
    ],
    env: { CELLD_SIP_ADDR: `${HOST}:${sipPort}` },
    stdout: "piped",
    stderr: "piped",
  }).spawn();
  const copy = async (from: ReadableStream<Uint8Array>) => {
    for await (const chunk of from) await log.write(chunk);
  };
  const copied = Promise.allSettled([copy(child.stdout), copy(child.stderr)]);
  const deadline = Date.now() + 60_000;
  while (true) {
    try {
      const response = await fetch(`http://${HOST}:${httpPort}/`);
      await response.body?.cancel();
      if (response.ok) break;
    } catch {
      // Not listening yet.
    }
    if (Date.now() > deadline) {
      child.kill("SIGKILL");
      throw new Error(`celld did not start. See ${logPath}`);
    }
    await sleep(100);
  }
  const stop = async () => {
    try {
      child.kill("SIGTERM");
    } catch {
      // Already gone.
    }
    // No SIGKILL: it would orphan the node that `celld dev` supervises.
    await child.status;
    await copied;
    log.close();
  };
  return { sipPort, httpPort, stop };
}

// ---------------------------------------------------------------------------
// SIPp scenarios, written as steps
// ---------------------------------------------------------------------------

/** A receive step. With `expression`, the call fails unless the whole message
 * matches that POSIX regular expression. */
function receive(attributes: string, expression?: string): string {
  if (!expression) return `<recv ${attributes} />`;
  const escaped = expression.replaceAll("&", "&amp;").replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;").replaceAll('"', "&quot;");
  // SIPp rejects a variable that is assigned but never referenced.
  return `<recv ${attributes}><action><ereg regexp="${escaped}" ` +
    `search_in="msg" check_it="true" assign_to="matched" /></action></recv>\n` +
    `<Reference variables="matched" />`;
}
const recv = (code: number, expression?: string) =>
  receive(`response="${code}"`, expression);
const recvOptional = (...codes: number[]) =>
  codes.map((c) => receive(`response="${c}" optional="true"`)).join("\n");
const recvRequest = (method: string, timeoutMs = 15_000, expression?: string) =>
  receive(`request="${method}" timeout="${timeoutMs}"`, expression);
const pause = (ms: number) => `<pause milliseconds="${ms}" />`;
const send = (lines: string[], attributes = "") =>
  `<send ${attributes}><![CDATA[\n${lines.join("\n")}\n]]></send>`;

const sdpLines = [
  "v=0",
  `o=sipp 1 1 IN IP4 ${HOST}`,
  "s=-",
  `c=IN IP4 ${HOST}`,
  "t=0 0",
  "m=audio 10002 RTP/AVP 0",
  "a=rtpmap:0 PCMU/8000",
];

/** The caller side of a call: every request shares these headers. */
function caller(user: string, branch: string) {
  const request = (
    method: string,
    cseq: string,
    viaBranch: string,
    to: string,
    extra: string[],
    body: string[] = [],
  ) => [
    `${method} sip:${user}@[remote_ip]:[remote_port] SIP/2.0`,
    `Via: SIP/2.0/[transport] [local_ip]:[local_port];branch=${viaBranch};rport`,
    "From: <sip:sipp@[local_ip]:[local_port]>;tag=caller[call_number]",
    to,
    "Call-ID: [call_id]",
    `CSeq: ${cseq} ${method}`,
    "Contact: <sip:sipp@[local_ip]:[local_port]>",
    "Max-Forwards: 70",
    ...extra,
    "Content-Length: [len]",
    "",
    ...body,
  ];
  const firstTo = `To: <sip:${user}@[remote_ip]:[remote_port]>`;
  return {
    invite: (extra: string[] = []) =>
      send(
        request("INVITE", "1", branch, firstTo, [
          ...extra,
          "Content-Type: application/sdp",
        ], sdpLines),
        'retrans="500"',
      ),
    /** The ACK for a 2xx is its own transaction. */
    ack: () => send(request("ACK", "1", `${branch}ack`, "[last_To:]", [])),
    /** Another INVITE and its ACK, inside the call. */
    reinvite: () =>
      send(
        request("INVITE", "2", `${branch}re`, "[last_To:]", [
          "Content-Type: application/sdp",
        ], sdpLines),
        'retrans="500"',
      ),
    ackReinvite: () =>
      send(request("ACK", "2", `${branch}reack`, "[last_To:]", [])),
    /** The ACK for a non-2xx belongs to the INVITE transaction. */
    ackFailure: () => send(request("ACK", "1", branch, "[last_To:]", [])),
    cancel: () =>
      send(request("CANCEL", "1", branch, firstTo, []), 'retrans="500"'),
    bye: () =>
      send(
        request("BYE", "3", `${branch}bye`, "[last_To:]", []),
        'retrans="500"',
      ),
  };
}

/** Answer the last request received, from either side of a call. */
const respond = (
  status: string,
  { tag = "", extra = [], body = [] }: {
    tag?: string;
    extra?: string[];
    body?: string[];
  } = {},
) =>
  send([
    `SIP/2.0 ${status}`,
    "[last_Via:]",
    "[last_From:]",
    `[last_To:]${tag && `;tag=${tag}`}`,
    "[last_Call-ID:]",
    "[last_CSeq:]",
    "Contact: <sip:callee@[local_ip]:[local_port]>",
    ...extra,
    ...(body.length ? ["Content-Type: application/sdp"] : []),
    "Content-Length: [len]",
    "",
    ...body,
  ]);

async function sipp(
  ctx: Context,
  role: string,
  steps: string[],
  { port, transport = "u1", server = false }: {
    port?: number;
    transport?: "u1" | "t1";
    server?: boolean;
  } = {},
) {
  const base = path.join(ctx.dir, `${ctx.name}-${role}`);
  fs.writeFileSync(
    `${base}.xml`,
    `<?xml version="1.0" encoding="ISO-8859-1" ?>\n` +
      `<!DOCTYPE scenario SYSTEM "sipp.dtd">\n` +
      `<scenario name="${ctx.name} ${role}">\n${
        steps.join("\n")
      }\n</scenario>\n`,
  );
  const { code, stderr } = await new Deno.Command("sipp", {
    args: [
      ...(server ? [] : [`${HOST}:${ctx.sipPort}`]),
      "-sf",
      `${base}.xml`,
      "-i",
      HOST,
      "-p",
      String(port ?? await freePort()),
      "-t",
      transport,
      "-m",
      "1",
      "-cid_str",
      ctx.callId,
      "-nostdin",
      "-timeout",
      "60s",
      "-timeout_error",
      "-trace_msg",
      "-message_file",
      `${base}.messages.log`,
      "-trace_err",
      "-error_file",
      `${base}.errors.log`,
    ],
    cwd: ctx.dir,
    stdin: "null",
    stdout: "null",
    stderr: "piped",
  }).output();
  if (code !== 0) {
    const errors = fs.existsSync(`${base}.errors.log`)
      ? fs.readFileSync(`${base}.errors.log`, "utf8")
      : new TextDecoder().decode(stderr);
    // Over TCP, SIPp logs a harmless failure to reuse its listening port.
    const summary = errors.split("\n").filter((l) =>
      /^\d{4}-/.test(l) && !l.includes("Unable to bind")
    ).map((l) => l.replace(/^.*?\d+\.\d+: /, "")).join(" ");
    throw new Error(`SIPp ${role} exited ${code}: ${summary || errors}`);
  }
}

type LogEntry = {
  event: string;
  synthetic?: boolean;
  status?: number;
  name?: string;
};

/** Wait until the Worker's log for this call has a matching entry. */
async function waitForLog(
  ctx: Context,
  what: string,
  predicate: (entry: LogEntry) => boolean,
  timeoutMs = 5_000,
) {
  const url = `http://${HOST}:${ctx.httpPort}/log?callId=${
    encodeURIComponent(ctx.callId)
  }`;
  const deadline = Date.now() + timeoutMs;
  let log: LogEntry[] = [];
  do {
    log = await (await fetch(url)).json();
    if (log.some(predicate)) return;
    await sleep(100);
  } while (Date.now() < deadline);
  throw new Error(`Worker never logged ${what}: ${JSON.stringify(log)}`);
}

// ---------------------------------------------------------------------------
// A small caller with real RTP, for the media probes
// ---------------------------------------------------------------------------

type Datagram = { data: Buffer; port: number };

class Udp {
  received: Datagram[] = [];
  constructor(readonly socket: dgram.Socket, readonly port: number) {
    socket.on(
      "message",
      (data, from) =>
        this.received.push({ data: Buffer.from(data), port: from.port }),
    );
    socket.on("error", () => {});
  }
  static async open(): Promise<Udp> {
    const socket = dgram.createSocket("udp4");
    await new Promise<void>((resolve) => socket.bind(0, HOST, resolve));
    return new Udp(socket, socket.address().port);
  }
  send(data: Buffer | string, port: number) {
    this.socket.send(data, port, HOST);
  }
  close() {
    this.socket.close();
  }
}

/** One mu-law packet: 20ms of a loud constant, so echo is easy to see. */
function rtp(seq: number, ssrc: number): Buffer {
  const packet = Buffer.alloc(12 + 160, 0x00);
  packet[0] = 0x80;
  packet[1] = 0;
  packet.writeUInt16BE(seq & 0xffff, 2);
  packet.writeUInt32BE((seq * 160) >>> 0, 4);
  packet.writeUInt32BE(ssrc, 8);
  return packet;
}

class MediaCaller {
  cseq = 0;
  to: string;
  remoteRtp = 0;
  seq = 1000;
  /** The media idle limit the Worker sets for this call. */
  idleMs = 60_000;
  readonly ssrc = 0x1111_1111;
  constructor(readonly ctx: Context, readonly sip: Udp, readonly rtp: Udp) {
    this.to = `<sip:media@${HOST}:${ctx.sipPort}>`;
  }

  static async open(ctx: Context) {
    return new MediaCaller(ctx, await Udp.open(), await Udp.open());
  }

  private request(method: string, cseq: number, body = "") {
    return [
      `${method} sip:media@${HOST}:${this.ctx.sipPort} SIP/2.0`,
      `Via: SIP/2.0/UDP ${HOST}:${this.sip.port};branch=z9hG4bK${this.ctx.callId}${method}${cseq};rport`,
      `From: <sip:probe@${HOST}:${this.sip.port}>;tag=probe`,
      `To: ${this.to}`,
      `Call-ID: ${this.ctx.callId}`,
      `CSeq: ${cseq} ${method}`,
      `Contact: <sip:probe@${HOST}:${this.sip.port}>`,
      "Max-Forwards: 70",
      `X-Idle-Ms: ${this.idleMs}`,
      ...(body ? ["Content-Type: application/sdp"] : []),
      `Content-Length: ${body.length}`,
      "",
      body,
    ].join("\r\n");
  }

  private async final(cseq: string): Promise<string> {
    const deadline = Date.now() + 10_000;
    while (Date.now() < deadline) {
      const hit = this.sip.received.map((d) => d.data.toString()).find((m) =>
        /^SIP\/2\.0 [2-6]/.test(m) && m.includes(`CSeq: ${cseq}`)
      );
      if (hit) return hit;
      await sleep(20);
    }
    throw new Error(`no final response to ${cseq}`);
  }

  /** Send an INVITE or re-INVITE and return its status and SDP answer. */
  async invite(mediaLines: string[]): Promise<{ status: number; sdp: string }> {
    const cseq = ++this.cseq;
    const sdp = [
      "v=0",
      `o=probe 1 ${cseq} IN IP4 ${HOST}`,
      "s=-",
      `c=IN IP4 ${HOST}`,
      "t=0 0",
      ...mediaLines,
      "",
    ].join("\r\n");
    this.sip.send(this.request("INVITE", cseq, sdp), this.ctx.sipPort);
    const response = await this.final(`${cseq} INVITE`);
    const status = Number(response.slice(8, 11));
    this.to = /^To: (.*)$/mi.exec(response)?.[1].trim() ?? this.to;
    this.sip.send(this.request("ACK", cseq), this.ctx.sipPort);
    const answer = response.split("\r\n\r\n")[1] ?? "";
    const port = Number(/^m=audio (\d+)/m.exec(answer)?.[1] ?? 0);
    if (status === 200 && port) this.remoteRtp = port;
    return { status, sdp: answer };
  }

  audio(direction = "sendrecv") {
    return [
      `m=audio ${this.rtp.port} RTP/AVP 0`,
      "a=rtpmap:0 PCMU/8000",
      `a=${direction}`,
    ];
  }

  /** Send a second of audio and count the echoed packets that come back. */
  async echoed(): Promise<number> {
    this.rtp.received = [];
    for (let i = 0; i < 50; i++) {
      this.rtp.send(rtp(this.seq++, this.ssrc), this.remoteRtp);
      await sleep(20);
    }
    await sleep(200);
    return this.rtp.received.filter((d) => d.data.length === 172).length;
  }

  async expectEcho(when: string) {
    const count = await this.echoed();
    check(count >= 25, `only ${count} of 50 packets echoed ${when}`);
  }

  async hangUp() {
    this.sip.send(this.request("BYE", ++this.cseq), this.ctx.sipPort);
    await sleep(100);
    this.sip.close();
    this.rtp.close();
  }
}

const withMediaCall =
  (body: (call: MediaCaller) => Promise<void>) => async (ctx: Context) => {
    const call = await MediaCaller.open(ctx);
    try {
      await body(call);
    } finally {
      await call.hangUp();
    }
  };

async function answeredMediaCall(call: MediaCaller) {
  const { status } = await call.invite(call.audio());
  check(status === 200, `INVITE got ${status}`);
  await call.expectEcho("before the probe");
}

// ---------------------------------------------------------------------------
// Cases
// ---------------------------------------------------------------------------

const RING_MS = 40_000;

/** Run the caller and the callee of a bridged call side by side. */
async function bridged(ctx: Context, a: string[], b: string[], port: number) {
  const results = await Promise.allSettled([
    sipp(ctx, "callee", b, { server: true, port }),
    // Let the callee bind before the caller's INVITE is forwarded to it.
    sleep(500).then(() => sipp(ctx, "caller", a)),
  ]);
  const errors = results.flatMap((r) =>
    r.status === "rejected" ? [String(r.reason?.message ?? r.reason)] : []
  );
  if (errors.length) throw new Error(errors.join("; "));
}

/** The called side of a bridged call hangs up, using the ACK's From and To. */
const calleeHangsUp = [
  `<recv request="ACK" timeout="15000"><action>
    <ereg regexp="<.*" search_in="hdr" header="From:" assign_to="from" />
    <ereg regexp="<.*" search_in="hdr" header="To:" assign_to="to" />
  </action></recv>`.replaceAll('"<.*"', '"&lt;.*"'),
  send([
    "BYE sip:b2bua@[remote_ip]:[remote_port] SIP/2.0",
    "Via: SIP/2.0/[transport] [local_ip]:[local_port];branch=[branch];rport",
    "From: [$to]",
    "To: [$from]",
    "Call-ID: [call_id]",
    "CSeq: 1 BYE",
    "Max-Forwards: 70",
    "Content-Length: 0",
    "",
  ], 'retrans="500"'),
  recv(200),
];

/** Wait until sip-call-forward has stored this outcome for the call. */
async function forwarded(ctx: Context, status: string) {
  const url = `http://${HOST}:${ctx.httpPort}/calls/${ctx.callId}`;
  const deadline = Date.now() + 5_000;
  let last = "";
  do {
    last = await (await fetch(url)).text();
    if (JSON.parse(last).call?.status === status) return;
    await sleep(100);
  } while (Date.now() < deadline);
  throw new Error(`the call never became ${status}: ${last}`);
}

const basicCall = (transport: "u1" | "t1") => async (ctx: Context) => {
  const a = caller("answer", `z9hG4bK${ctx.callId}`);
  await sipp(ctx, "caller", [
    a.invite(),
    recvOptional(100),
    recv(200),
    a.ack(),
    pause(200),
    a.bye(),
    recv(200),
  ], { transport });
};

const cases: Case[] = [
  { name: "basic-call-udp", run: basicCall("u1") },
  { name: "basic-call-tcp", run: basicCall("t1") },
  {
    name: "ring-40s-inbound",
    run: async (ctx) => {
      const a = caller("ring", `z9hG4bK${ctx.callId}`);
      await sipp(ctx, "caller", [
        a.invite([`X-Ring-Ms: ${RING_MS}`]),
        recvOptional(100),
        recv(180),
        recv(200),
        a.ack(),
        a.bye(),
        recv(200),
      ]);
    },
  },
  {
    name: "ring-40s-outbound",
    run: async (ctx) => {
      const port = await freePort();
      const a = caller("b2bua", `z9hG4bK${ctx.callId}`);
      await bridged(ctx, [
        a.invite([`X-Target: ${HOST}:${port}`]),
        recvOptional(100, 180),
        recv(200),
        a.ack(),
        a.bye(),
        recv(200),
      ], [
        recvRequest("INVITE"),
        respond("180 Ringing", { tag: "callee" }),
        pause(RING_MS),
        // [last_To:] is still the INVITE's, which has no tag.
        respond("200 OK", { tag: "callee", body: sdpLines }),
        recvRequest("ACK"),
        recvRequest("BYE"),
        respond("200 OK"),
      ], port);
    },
  },
  {
    name: "cancel-inbound",
    run: async (ctx) => {
      const a = caller("ring-until-cancel", `z9hG4bK${ctx.callId}`);
      await sipp(ctx, "caller", [
        a.invite(),
        recvOptional(100),
        recv(180),
        a.cancel(),
        // The CANCEL's 200 and the INVITE's 487 may arrive in either order.
        recvOptional(200),
        recv(487),
        a.ackFailure(),
      ]);
      await waitForLog(ctx, "CANCEL", (e) => e.event === "CANCEL");
    },
  },
  {
    name: "cancel-outbound",
    run: async (ctx) => {
      const port = await freePort();
      const a = caller("b2bua", `z9hG4bK${ctx.callId}`);
      await bridged(ctx, [
        a.invite([`X-Target: ${HOST}:${port}`]),
        recvOptional(100),
        recv(180),
        a.cancel(),
        recvOptional(200),
        recv(487),
        a.ackFailure(),
      ], [
        recvRequest("INVITE"),
        // The 487 must echo the INVITE's CSeq, not the CANCEL's.
        respond("180 Ringing", { tag: "callee" }),
        recvRequest("CANCEL", 5_000),
        respond("200 OK", { tag: "callee" }),
        send([
          "SIP/2.0 487 Request Terminated",
          "[last_Via:]",
          "[last_From:]",
          "[last_To:];tag=callee",
          "[last_Call-ID:]",
          "CSeq: 1 INVITE",
          "Content-Length: 0",
          "",
        ], 'retrans="500"'),
        recvRequest("ACK"),
      ], port);
    },
  },
  {
    name: "ringback-relay",
    run: async (ctx) => {
      const port = await freePort();
      const a = caller("b2bua", `z9hG4bK${ctx.callId}`);
      await bridged(ctx, [
        a.invite([`X-Target: ${HOST}:${port}`]),
        recvOptional(100),
        recv(180),
        recv(183, "m=audio 10002"),
        recv(200),
        a.ack(),
        a.bye(),
        recv(200),
      ], [
        recvRequest("INVITE"),
        respond("180 Ringing", { tag: "callee" }),
        pause(500),
        respond("183 Session Progress", { tag: "callee", body: sdpLines }),
        pause(500),
        respond("200 OK", { tag: "callee", body: sdpLines }),
        recvRequest("ACK"),
        recvRequest("BYE"),
        respond("200 OK"),
      ], port);
    },
  },
  ...(["u1", "t1"] as const).map((transport): Case => ({
    name: `lost-ack-${transport === "u1" ? "udp" : "tcp"}`,
    run: async (ctx) => {
      const a = caller("lost-ack", `z9hG4bK${ctx.callId}`);
      await sipp(ctx, "caller", [
        a.invite(),
        recvOptional(100),
        recv(200),
        recvRequest("BYE", 38_000),
        respond("200 OK"),
      ], { transport });
      await waitForLog(
        ctx,
        "a synthetic BYE",
        (e) => e.event === "BYE" && e.synthetic === true,
      );
    },
  })),
  {
    name: "record-route",
    run: async (ctx) => {
      const port = await freePort();
      const near = `<sip:${HOST}:${port};lr>`;
      const far = "<sip:far.invalid;lr>";
      const a = caller("record-route", `z9hG4bK${ctx.callId}`);
      await sipp(ctx, "caller", [
        a.invite([`Record-Route: ${near}`, `Record-Route: ${far}`]),
        recvOptional(100),
        recv(200, `Record-Route: ${near}.*${far}`),
        a.ack(),
        recvRequest("BYE", 10_000, `Route: ${near}.*${far}`),
        respond("200 OK"),
      ], { port });
    },
  },
  {
    name: "require-unsupported-420",
    run: async (ctx) => {
      const a = caller("answer", `z9hG4bK${ctx.callId}`);
      await sipp(ctx, "caller", [
        a.invite(["Require: 100rel"]),
        recvOptional(100),
        recv(420, "Unsupported: 100rel"),
        a.ackFailure(),
      ]);
    },
  },
  {
    name: "forward-call",
    worker: "../sip-call-forward",
    run: async (ctx) => {
      const port = await freePort();
      const a = caller("601", `z9hG4bK${ctx.callId}`);
      await bridged(ctx, [
        a.invite([`X-Forward-Target: ${HOST}:${port}`]),
        recvOptional(100),
        recv(183, "m=audio 10002"),
        recv(200, "m=audio 10002"),
        a.ack(),
        recvRequest("BYE"),
        respond("200 OK"),
      ], [
        // The dialled number is kept.
        recvRequest("INVITE", 15_000, "INVITE sip:601@.*m=audio 10002"),
        respond("183 Session Progress", { tag: "callee", body: sdpLines }),
        pause(200),
        respond("200 OK", { tag: "callee", body: sdpLines }),
        ...calleeHangsUp,
      ], port);
      await forwarded(ctx, "ENDED");
    },
  },
  {
    name: "forward-reinvite",
    worker: "../sip-call-forward",
    run: async (ctx) => {
      const port = await freePort();
      const a = caller("601", `z9hG4bK${ctx.callId}`);
      await bridged(ctx, [
        a.invite([`X-Forward-Target: ${HOST}:${port}`]),
        recvOptional(100),
        recv(200),
        a.ack(),
        pause(200),
        a.reinvite(),
        recvOptional(100),
        recv(200, "m=audio 10002"),
        a.ackReinvite(),
        a.bye(),
        recv(200),
      ], [
        recvRequest("INVITE"),
        respond("200 OK", { tag: "callee", body: sdpLines }),
        recvRequest("ACK"),
        recvRequest("INVITE", 5_000, "CSeq: 2 INVITE.*m=audio 10002"),
        respond("200 OK", { body: sdpLines }),
        recvRequest("ACK"),
        recvRequest("BYE", 5_000, "CSeq: 3 BYE"),
        respond("200 OK"),
      ], port);
      await forwarded(ctx, "ENDED");
    },
  },
  {
    name: "forward-cancel",
    worker: "../sip-call-forward",
    run: async (ctx) => {
      const port = await freePort();
      const a = caller("601", `z9hG4bK${ctx.callId}`);
      await bridged(ctx, [
        a.invite([`X-Forward-Target: ${HOST}:${port}`]),
        recvOptional(100),
        recv(180),
        a.cancel(),
        recvOptional(200),
        recv(487),
        a.ackFailure(),
      ], [
        recvRequest("INVITE"),
        respond("180 Ringing", { tag: "callee" }),
        recvRequest("CANCEL", 5_000),
        respond("200 OK", { tag: "callee" }),
      ], port);
      await forwarded(ctx, "CANCELLED");
    },
  },
  {
    name: "forward-busy",
    worker: "../sip-call-forward",
    run: async (ctx) => {
      const port = await freePort();
      const a = caller("601", `z9hG4bK${ctx.callId}`);
      await bridged(ctx, [
        a.invite([`X-Forward-Target: ${HOST}:${port}`]),
        recvOptional(100),
        recv(486),
        a.ackFailure(),
      ], [
        recvRequest("INVITE"),
        respond("486 Busy Here", { tag: "callee" }),
        recvRequest("ACK"),
      ], port);
      await forwarded(ctx, "FAILED_486");
    },
  },
  {
    name: "media-echo",
    run: withMediaCall(answeredMediaCall),
  },
  {
    name: "media-g729-only-488",
    expectFail: { task: "2.4", error: /got 500/ },
    run: withMediaCall(async (call) => {
      const { status } = await call.invite([
        `m=audio ${call.rtp.port} RTP/AVP 18`,
        "a=rtpmap:18 G729/8000",
      ]);
      check(status === 488, `G.729-only INVITE got ${status}`);
    }),
  },
  {
    name: "media-t38-reinvite-488",
    expectFail: { task: "2.4", error: /got 500/ },
    run: withMediaCall(async (call) => {
      await answeredMediaCall(call);
      const { status } = await call.invite([
        `m=image ${call.rtp.port} udptl t38`,
      ]);
      check(status === 488, `T.38 re-INVITE got ${status}`);
      await call.expectEcho("after the refused re-INVITE");
    }),
  },
  {
    name: "media-spoofed-rtp",
    expectFail: { task: "2.1", error: /echoed during the spoofed flood/ },
    run: withMediaCall(async (call) => {
      await answeredMediaCall(call);
      const attacker = await Udp.open();
      let seq = 1;
      const flood = setInterval(
        () => attacker.send(rtp(seq++, 0x2222_2222), call.remoteRtp),
        5,
      );
      try {
        await call.expectEcho("during the spoofed flood");
        check(
          attacker.received.length === 0,
          `attacker received ${attacker.received.length} packets`,
        );
      } finally {
        clearInterval(flood);
        attacker.close();
      }
    }),
  },
  {
    name: "media-forged-rtcp-bye",
    expectFail: { task: "2.2", error: /only 0 of 50/ },
    run: withMediaCall(async (call) => {
      await answeredMediaCall(call);
      const attacker = await Udp.open();
      const bye = Buffer.alloc(8);
      bye[0] = 0x81;
      bye[1] = 203;
      bye.writeUInt16BE(1, 2);
      bye.writeUInt32BE(call.ssrc, 4);
      attacker.send(bye, call.remoteRtp);
      attacker.send(bye, call.remoteRtp + 1);
      await sleep(500);
      attacker.close();
      await call.expectEcho("after the forged RTCP BYE");
    }),
  },
  {
    name: "media-hold-outlives-idle-limit",
    expectFail: { task: "2.4", error: /resume got 500/ },
    run: withMediaCall(async (call) => {
      call.idleMs = 2_000;
      await answeredMediaCall(call);
      const held = await call.invite(call.audio("inactive"));
      check(held.status === 200, `hold got ${held.status}`);
      await sleep(5_000);
      const resumed = await call.invite(call.audio());
      check(resumed.status === 200, `resume got ${resumed.status}`);
      await call.expectEcho("after the hold");
    }),
  },
  {
    name: "sips-never-plaintext",
    expectFail: { task: "3.1", error: /sent over UDP/ },
    run: async (ctx) => {
      const udp = await Udp.open();
      const first: Buffer[] = [];
      const tcp = net.createServer((socket) => {
        socket.on("error", () => {});
        socket.once("data", (data) => {
          first.push(Buffer.from(data));
          socket.destroy();
        });
      });
      await new Promise<void>((r) => tcp.listen(udp.port, HOST, () => r()));
      try {
        const uri = encodeURIComponent(`sips:probe@${HOST}:${udp.port}`);
        // Only what reaches the wire matters, so don't wait out the timeout.
        const sent = fetch(
          `http://${HOST}:${ctx.httpPort}/options?uri=${uri}`,
          { signal: AbortSignal.timeout(3_000) },
        ).then((r) => r.text()).catch(() => {});
        await sent;
        check(udp.received.length === 0, "sips: request sent over UDP");
        // 0x16 opens a TLS handshake record.
        check(first.every((d) => d[0] === 0x16), "sips: request sent over TCP");
      } finally {
        udp.close();
        tcp.close();
      }
    },
  },
];

// ---------------------------------------------------------------------------
// Runner
// ---------------------------------------------------------------------------

function option(name: string): string | undefined {
  const at = Deno.args.indexOf(name);
  return at < 0 ? undefined : Deno.args[at + 1];
}

async function main(): Promise<number> {
  if (Deno.args.includes("--list")) {
    for (const c of cases) {
      console.log(
        `${c.name}${c.expectFail ? ` (fixed by ${c.expectFail.task})` : ""}`,
      );
    }
    return 0;
  }
  const only = option("--only")?.split(",");
  const unknown = only?.filter((n) => !cases.some((c) => c.name === n)) ?? [];
  if (unknown.length) throw new Error(`Unknown case: ${unknown.join(", ")}`);
  const selected = cases.filter((c) => !only || only.includes(c.name));

  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "celld-conformance-"));
  const bin = findCelld(option("--celld-bin"));
  console.log(
    `celld ${path.relative(REPO_ROOT, bin)}, ${selected.length} cases`,
  );
  const workers = [...new Set(selected.map((c) => c.worker ?? "conformance"))];
  const servers = new Map(
    await Promise.all(workers.map(async (worker) => {
      const log = path.join(dir, `celld-${path.basename(worker)}.log`);
      return [worker, await startCelld(bin, worker, log)] as const;
    })),
  );

  let bad = 0;
  try {
    await Promise.all(selected.map(async (c) => {
      const started = Date.now();
      let error: string | undefined;
      try {
        const { sipPort, httpPort } = servers.get(c.worker ?? "conformance")!;
        const callId = `${c.name}-${started}`;
        await c.run({ name: c.name, callId, dir, sipPort, httpPort });
      } catch (e) {
        error = e instanceof Error ? e.message : String(e);
      }
      const expected = error === undefined
        ? !c.expectFail
        : c.expectFail?.error.test(error) === true;
      if (!expected) bad++;
      const verdict = error === undefined
        ? (expected ? "pass" : "UNEXPECTED PASS")
        : (expected ? `expected fail (${c.expectFail?.task})` : "FAIL");
      const seconds = ((Date.now() - started) / 1000).toFixed(1);
      console.log(
        `${verdict.padEnd(22)} ${c.name} ${seconds}s${
          error ? `\n    ${error}` : ""
        }`,
      );
    }));
  } finally {
    await Promise.all([...servers.values()].map((s) => s.stop()));
  }
  const keep = bad > 0 || Deno.args.includes("--keep");
  if (keep) console.log(`logs: ${dir}`);
  else fs.rmSync(dir, { recursive: true });
  console.log(bad ? `${bad} unexpected results` : "all results as expected");
  return bad ? 1 : 0;
}

if (import.meta.main) Deno.exit(await main());
