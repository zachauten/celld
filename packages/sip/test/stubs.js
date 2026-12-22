// Run CallEngine in plain Node, with the runtime's own celld:sip over a fake
// transport. For what fake peers cannot force, such as an RPC that throws.
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { registerHooks } from "node:module";

/** Every request that was sent, in order. */
export const wire = [];

/**
 * Set `answer(request)` to choose the response, `{ status, headers, body }`, or
 * to throw as a send does. Undefined is a 200 with a To tag.
 */
export const network = { answer: undefined };

const encoder = new TextEncoder();

// celld's digest takes MD5, for SIP authentication, and Node's does not.
const digest = crypto.subtle.digest.bind(crypto.subtle);
crypto.subtle.digest = async (algorithm, data) =>
  algorithm === "MD5"
    ? new Uint8Array(createHash("md5").update(data).digest()).buffer
    : await digest(algorithm, data);

globalThis.__celld = {};
globalThis.__sip_send = async (json, destination, transport) => {
  const raw = JSON.parse(json);
  const get = (name) =>
    raw.headers.find(([key]) => key.toLowerCase() === name.toLowerCase())?.[1] ?? null;
  const request = { ...raw, destination, transport, get };
  wire.push(request);
  const to = get("to");
  const response = await network.answer?.(request) ?? {};
  const headers = response.headers ??
    [["CSeq", get("cseq")], ["To", to.includes(";tag=") ? to : `${to};tag=peer`]];
  const meta = encoder.encode(
    JSON.stringify({ status: response.status ?? 200, reason: "x", headers }),
  );
  const body = encoder.encode(response.body ?? "v=0\r\n");
  const framed = new Uint8Array(4 + meta.length + body.length);
  new DataView(framed.buffer).setUint32(0, meta.length, true);
  framed.set(meta, 4);
  framed.set(body, 4 + meta.length);
  return framed;
};
(0, eval)(readFileSync(new URL("../../../crates/celld/js/sip.js", import.meta.url), "utf8"));

const module = (source) => `data:text/javascript,${encodeURIComponent(source)}`;
const STUBS = {
  "celld:sip": module(
    "export const { send, SipHeaders, SipRequest, SipDialog } = globalThis.__celld.__sipModule;",
  ),
  "cloudflare:workers": module(
    "export class DurableObject { constructor(ctx, env) { this.ctx = ctx; this.env = env; } }",
  ),
  "celld:media": module(
    "export const createMediaSession = async () => globalThis.__celld.media();\n" +
      "export const bridge = async () => ({ close: async () => {} });",
  ),
};
registerHooks({
  resolve: (specifier, context, next) =>
    STUBS[specifier] ? { url: STUBS[specifier], shortCircuit: true } : next(specifier, context),
});

/** The media sessions that were made. `end(reason)` closes one, as its peer can. */
export const sessions = [];

globalThis.__celld.media = () => {
  const listeners = [];
  let closed;
  const session = {
    codec: "pcmu",
    ptimeMs: 20,
    format: "pcm_s16le",
    writeSampleRate: 8000,
    // Read by an app, so that no silence is written to it.
    writable: { locked: true },
    closed: new Promise((resolve) => (closed = resolve)),
    addEventListener: (type, listener) => listeners.push(listener),
    end(reason) {
      for (const listener of listeners) listener({ reason });
      closed();
    },
    close: async () => session.end("closed"),
    acceptOffer: async () => "v=0\r\n",
    applyAnswer: async () => {},
    createOffer: () => "v=0\r\n",
    clearOutput: () => {},
  };
  sessions.push(session);
  return session;
};

const { CallEngine } = await import("../src/call.js");
const { SipRequest } = globalThis.__celld.__sipModule;

/** An object context whose storage is in memory. */
export function context(name) {
  const stored = new Map();
  return {
    id: { name },
    waitUntil: (promise) => promise.catch(() => {}),
    storage: {
      kv: {
        get: (key) => stored.get(key),
        put: (key, value) => stored.set(key, structuredClone(value)),
        delete: (key) => stored.delete(key),
      },
      setAlarm: async () => {},
      deleteAlarm: async () => {},
      deleteAll: async () => stored.clear(),
    },
  };
}

export const GATEWAY = { key: "gw", host: "gw.carrier.test", port: 5060, transport: "udp" };

/** A CallEngine, with what it asks of its Trunk and Registrar objects recorded. */
export function engineOf(config, onInvite, { bindings = [], acquire } = {}) {
  const leases = { acquired: [], released: [] };
  const env = {
    TRUNKS: {
      getByName: () => ({
        acquire: async (id) => {
          leases.acquired.push(id);
          return await acquire?.(id) ?? { ok: true, gateways: [GATEWAY] };
        },
        release: async (id) => leases.released.push(id),
        renew: async () => ({ ok: true }),
        report: async () => {},
      }),
    },
    REGISTRAR: {
      getByName: () => ({
        lookup: async () => bindings,
        authenticate: async () => ({ ok: true, username: "alice" }),
      }),
    },
  };
  const hooks = { onInvite, onCallEnd: () => {} };
  const engine = new CallEngine(context("call"), env, () => config, hooks);
  return { engine, leases };
}

/**
 * An inbound request. `from` is the From value, and `headers` are added to the
 * ones every request has.
 */
export function inbound(method, {
  callId,
  from,
  to = "<sip:100@pbx.test>",
  cseq = 1,
  headers = [],
  source = "198.18.0.66:5060",
  uri = "sip:100@pbx.test",
}) {
  return new SipRequest(method, uri, {
    headers: [
      ["From", from],
      ["To", to],
      ["Call-ID", callId],
      ["CSeq", `${cseq} ${method}`],
      ...headers,
    ],
    body: method === "INVITE" ? "v=0\r\n" : "",
    remoteAddress: source,
  });
}

export const tick = (ms = 20) => new Promise((resolve) => setTimeout(resolve, ms));
