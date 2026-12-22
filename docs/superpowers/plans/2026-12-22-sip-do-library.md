# SIP Durable Object Library (Call, Registrar, Trunk) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A reusable JavaScript package with `Call`, `Registrar` and `Trunk` Durable Objects for SIP on celld.

**Architecture:** Plain ES modules in `packages/sip/`, imported by relative path and bundled by `celld deploy`/`dev`. Pure logic lives in `src/core/` (no `celld:*` imports, unit-tested with Node). Durable Objects are thin adapters over it. **No Rust changes.**

**Tech stack:** `celld:sip`, `celld:media`, `cloudflare:workers`, DO SQLite and alarms, `node --test`.

## Context

The `examples/sip-*` projects each rebuild call state, digest auth and routing. This library makes them reusable. Agreed scope:

- Plain JS package in the repo, not a built-in module.
- Call: reject, forward (passthrough or anchored media), answer with media, transfer.
- Trunk: outbound calls, inbound recognition by source, channel/CPS limits, OPTIONS health, outbound REGISTER.
- Library only. Runtime SIP gaps are worked around and documented.

### Runtime facts that shape the design (from reading the code, not tested)

| Fact | Consequence |
|---|---|
| `txId` is a per-node counter; `__sip_respond` acts on the local node | **A DO must never call `request.respond()`/`reply()`.** From another node it can fail or answer an unrelated transaction. The Worker sends all responses. |
| Inbound and outbound transactions end after 32s; a 1xx does not extend it | All setup attempts share one budget (default 25s). |
| `send()` drops 1xx and has no cancel | No ringback or early media; a dead gateway and an unanswered phone look the same. |
| Inbound CANCEL is answered in Rust and never dispatched | Detect it when the 200 is rejected, or when no ACK arrives. |
| `send()` leaves from the DO's node | NAT/TCP phones may be unreachable across nodes; carriers must allow every node's IP. |

## Files

```
packages/sip/
  package.json               "type": "module"
  src/index.js               defineSip(configFn)
  src/router.js              Worker sip() and scheduled() handlers
  src/call.js                Call DO: state machine, B2BUA, alarms
  src/call-media.js          anchored bridge, answer mode, transfer
  src/registrar.js           Registrar DO
  src/trunk.js               Trunk DO
  src/dialog.js              SipDialog wrapper: route set, auth, persistence
  src/core/{callid,headers,net,digest,bindings,leases,timers,outcome}.js
  test/*.test.js             unit tests (core only)
  e2e/{peer.js,*.test.js}    fake SIP/RTP peers against `celld dev`
examples/sip-pbx/{index.js,config.js,wrangler.jsonc,README.md}
```

Also update `docs/services/sip.md`, `examples/README.md` and the workspace layout in `AGENTS.md`.

**Reuse:** `SipUri`, `SipDialog`, `send({auth})`, `buildDigestAuthHeader`, `parseDigestChallenge` (`crates/celld/js/sip.js`); `createMediaSession`, `bridge`, `createOutputQueue`/`detach` (`crates/celld/js/media.js`). Borrow teardown from `examples/sip-call-forward/index.js` and transfer from `examples/sip-front-desk/src/call_session.js`.

## Public interface

```js
import { defineSip } from "../../packages/sip/src/index.js";

const sip = defineSip((env) => ({
  domain: env.SIP_DOMAIN,
  contactHost: env.SIP_CONTACT_HOST,   // required: the listen address may be 0.0.0.0
  nonceSecret: env.SIP_NONCE_SECRET,
  users: { alice: env.ALICE_PASSWORD },
  trunks: [{
    name: "carrier-a",
    sources: ["203.0.113.0/24"],       // ip, ip:port or IPv4 CIDR
    gateways: [{ host: "gw1.example.net", port: 5060, transport: "udp" }],
    auth: { username: "acct", password: env.CARRIER_A_PASSWORD },
    register: { user: "acct", expires: 300 },   // optional
    maxChannels: 30, maxCps: 5,
  }],
}));

export class Call extends sip.Call {
  async onInvite(invite) {             // default: reject 403
    return { action: "forward", media: "anchor", targets: [{ user: "alice" }] };
  }
  async onCallEnd(cdr) {}
}
export const Registrar = sip.Registrar; // override getPassword(aor) for a real user store
export const Trunk = sip.Trunk;
export default { sip: sip.router, scheduled: sip.scheduled };
```

Fixed bindings: `CALLS`, `REGISTRAR`, `TRUNKS`.

- `onInvite(invite)`: `invite = { uri, number, from: { kind: "user"|"trunk"|"anonymous", name }, headers }`
- Actions:
  - `{ action: "reject", status, reason }`
  - `{ action: "forward", targets, media: "passthrough"|"anchor" }`
  - `{ action: "answer", media: <createMediaSession options>, onMedia(session, call) }`
- Targets: `{ uri, auth? }`, `{ user }`, `{ trunk, number }`

## Tasks

Each task: write the failing tests, run them, implement, run again, commit (with the `Co-Authored-By` trailer). Unit: `node --test 'packages/sip/test/*.test.js'`. E2E: `node --test --test-concurrency=1 'packages/sip/e2e/*.test.js'`.

### Task 0: Branch and smoke test

- [ ] `git switch -c feat/sip-do-library`; copy this plan to `docs/superpowers/plans/2026-12-22-sip-do-library.md`.
- [ ] `cargo build --profile lab --locked -p celld`.
- [ ] Skeleton `defineSip` returning stub classes, plus `examples/sip-pbx`. In `e2e/peer.js`, a `node:dgram` peer that sends a request and collects responses.
- [ ] E2E `smoke.test.js`: OPTIONS returns 200. This proves three assumptions: bundling imports from outside the project root, `export const Registrar = sip.Registrar` registering as a DO class, and `request.respond()` from the Worker after an RPC call.

### Task 1: Core helpers

- [ ] `callid.js`, `headers.js` (split comma-joined values without breaking quotes or `<>`), `net.js` (normalize `::ffff:` and brackets; match ip, ip:port, CIDR), `timers.js`, `outcome.js`.

```js
// B-leg Call-IDs are `b2b-<attempt>-<aCallId>`. Strip only when the To tag shows the
// request belongs to our B leg, so a call that loops back into celld stays separate.
export function callKey(callId, toTag) {
  const m = toTag?.startsWith("bleg-") && /^b2b-\d+-(.+)$/.exec(callId);
  return m ? m[1] : callId;
}
// One alarm per DO: deadlines is { name: epochMs }.
export const nextDue = (d) => Object.values(d).length ? Math.min(...Object.values(d)) : null;
export const dueNames = (d, now) => Object.keys(d).filter((k) => d[k] <= now);
```

- [ ] `outcome.js`, `classify(statusOrError)`: `answered` (2xx), `failover` (503 or send error), `next-target` (404, 480, 486), `timeout` (no redial), `rejected` (anything else).

### Task 2: Router

- [ ] `router.js`. Tests cover key choice, ACK producing no response, and `abandon()` only for an initial INVITE.

```js
if (request.method === "REGISTER") return env.REGISTRAR.getByName(aorOf(request)).sip(request);
const call = env.CALLS.getByName(callKey(request.callId, toTag(request)));
const res = await call.sip(request);
if (!res || request.method === "ACK") return;
try {
  await request.respond(res);            // rejects if the caller already cancelled
} catch {
  if (request.method === "INVITE" && !toTag(request) && res.ok) await call.abandon();
}
```

OPTIONS outside a dialog is answered in the Worker.

### Task 3: Registrar (one per `user@domain`)

The key is the To user plus `config.domain`, not the raw To host, because softphones often register to an IP or `host:port`. `aorOf()` in the router and `{ user }` targets use the same function. Other domains are rejected; an unparseable To gets 400.

- [ ] `digest.js`: verify MD5 `qop=auth`; HMAC nonce with 5-minute life and `stale=true`; reject a repeated `(nonce, nc)` (kept in memory). The hash functions are parameters because Node's WebCrypto has no MD5.
- [ ] `bindings.js`: multiple and comma-joined Contacts; per-contact `expires` over the header; `Contact: *` only with `Expires: 0`; query with no Contact; 423 below the minimum; reject a stale CSeq for the same Call-ID.
- [ ] `registrar.js`: RPC `sip(request)`, `authenticate({ method, uri, authorization })`, `lookup()` returning `[{ uri, destination, transport }]` best first, and overridable `getPassword(aor)`. Store the packet's source as `destination`. No storage writes before auth succeeds. Alarm purges expired contacts.
- [ ] E2E: 401 challenge, register, bad password gives 403, refresh, expiry.

### Task 4: Trunk (one per trunk name)

- [ ] `leases.js` and a sliding one-second CPS window (memory only).

```js
// No await between the count and the insert, so two calls cannot both take the last channel.
acquire(id, now, max, ttlMs) {
  this.sql.exec("DELETE FROM leases WHERE expires_at <= ?", now);
  const held = this.sql.exec("SELECT COUNT(*) AS n FROM leases WHERE id = ?", id).one().n;
  const used = this.sql.exec("SELECT COUNT(*) AS n FROM leases").one().n;
  if (!held && used >= max) return false;
  this.sql.exec("INSERT OR REPLACE INTO leases (id, expires_at) VALUES (?, ?)", id, now + ttlMs);
  return true;
}
```

- [ ] `trunk.js` RPC: `ensureStarted(name)`, `acquire(leaseId)` returning `{ ok, gateways }` or `{ ok:false, status, reason }`, `renew`, `release`, `report(gateway, "ok"|"fail"|"suspect")`, `status()`. Config and secrets come from `env`; SQLite holds only runtime state.
- [ ] OPTIONS probe per gateway every 30s, raced against 5s. Two failures mark it down, one success restores it.
- [ ] Outbound REGISTER with `send({ auth })`, refreshed at half the granted expiry, with backoff on failure.
- [ ] `sip.scheduled` calls `ensureStarted` for every trunk. Add a one-minute cron to the example, so registration starts before any call.
- [ ] E2E: channel limit returns 503, expired lease is reclaimed, probe failover order, outbound REGISTER with a challenge. Confirm `send()` works from `alarm()`.

### Task 5: Call, passthrough

- [ ] `dialog.js`: wrap `SipDialog` to
  - store the route set from `Record-Route` (reversed for the caller side) and send it as one comma-joined `Route` header, since `createRequest` uses `set`;
  - pass `auth` on in-dialog requests and add `Contact` to re-INVITEs;
  - copy `Record-Route` into our 2xx;
  - persist after every send, because CSeq changes.
- [ ] Authorization before `onInvite`: a source matching a trunk is `trunk`; a From in our domain must pass `Registrar.authenticate` (407) with the username equal to the From user; otherwise `anonymous`. **A `{ trunk }` target from an anonymous caller is always 403**, whatever the hook returns.
- [ ] `sip()` states: `idle → inviting → unacked → active → ended`.
  - INVITE without SDP: 488.
  - ACK the B leg as soon as it answers.
  - Relay BYE, INFO and re-INVITE; unknown dialog tags get 481.
- [ ] Initial INVITE (no To tag) by state:
  - A 407 leaves the call `idle`: no CDR, no lease. The authenticated retry reuses the Call-ID with a higher CSeq and reaches the same DO.
  - `inviting`/`unacked`: 491. `active`: 482. `ended` with a higher CSeq: start fresh.
  - E2E: challenge, authenticated INVITE, answer.
- [ ] Never persist credentials. For trunk targets store the trunk name and re-read `auth` from config. `{ uri, auth }` targets are stored without `auth`, so their in-dialog requests are unauthenticated in v1 (document it).
- [ ] E2E with a gateway on a closed TCP port. The send path may not report a refused connection, so it can look like a timeout; if it does, document that only 503 and health probes drive failover.
- [ ] Attempts: take targets and gateways in order, following `classify()`, inside the 25s budget. Race each `send()` against the time left. If a late 2xx arrives, ACK then BYE it (inside `ctx.waitUntil`). A timed-out gateway is reported `suspect`.
- [ ] Alarm deadlines: ACK wait (32s, then BYE both legs), lease renewal (30s), maximum duration (default 1h). `abandon()` is idempotent: BYE B, release leases, record.
- [ ] Count inbound trunk calls against that trunk's limit; release all leases on every end path.
- [ ] E2E: forward to a registered user; BYE from each side; caller CANCEL then late answer (B receives ACK then BYE); 503 failover; anonymous to trunk gets 403. Also run `sipp` with `examples/sip-load-test/scenarios/uac_b2bua.xml`.

### Task 6: Call, anchored, answer and transfer

- [ ] `call-media.js`, anchor: accept A's offer, offer B, apply B's answer, `bridge(a, b)`, then return 200 with A's answer. A re-INVITE updates that leg only.
- [ ] Answer mode: one session, `onMedia` under `ctx.waitUntil`.
- [ ] `call.transfer(target)` (anchored and answer calls): dial leg C; on answer, `detach()` any output queue, close the old bridge, bridge A to C, BYE B. On failure, leave the current call up. Apply the trunk authorization rule.
- [ ] Create sessions with `idleTimeoutMs: 0`: the 60s default would close a held or silence-suppressed leg. The call's own deadlines bound the lifetime.
- [ ] A session `"close"` we did not ask for, on an active call, BYEs both legs. Close sessions and bridge on every end path: rejected or timed-out setup, `abandon()`, failed transfer, hangup.
- [ ] A `media-check` alarm every 30s for every anchored or answer call, independent of leases, so a restarted DO wakes. On persisted state with no media session: BYE both legs and record `media_lost`.
- [ ] E2E: RTP sent by one peer reaches the other; hold longer than 60s, then resume with audio; transfer success and failure; restart `celld dev` during a call with no trunk and both legs end.

### Task 7: Example and docs

- [ ] Finish `examples/sip-pbx` (two users, one trunk, an `answer` extension that echoes audio) and its README.
- [ ] Add a library section to `docs/services/sip.md` with a **Limitations** list: the runtime facts above; callee keeps ringing after the caller cancels; a lost B-leg ACK is not re-sent; no forking, inbound REFER, delayed offer or conference; source-IP trunk trust can be spoofed over UDP, so firewall to carrier ranges.

### Optional spike (time-boxed, after Task 5): CANCEL on ring timeout

Set our own `Via` branch on the B-leg INVITE and, on timeout, send a `CANCEL` with the same branch, CSeq number, Call-ID and From. The digest retry must be done by hand with a new branch, because `send({auth})` reuses the headers. Keep it only if a peer receives the CANCEL in E2E.

## Verification

1. `node --test 'packages/sip/test/*.test.js'` passes.
2. E2E suite passes against the built `celld`.
3. Manual: run `celld dev --logs examples/sip-pbx`, register two softphones, call between them, then call the echo extension.
4. `git diff main --stat` shows no changes under `crates/`.

**Not covered:** `celld dev` is one node, so cross-node behavior stays unverified. A phase in `deploy/fly/suite/fleet_suite.ts` would cover it.

## Follow-ups outside this plan

Runtime fixes: node-aware `respond()` (a correctness bug; `examples/sip-call-forward` calls `request.reply(100)` from a DO), 1xx delivery, a cancel API, CANCEL dispatch, and no 32s cap after a 1xx.
