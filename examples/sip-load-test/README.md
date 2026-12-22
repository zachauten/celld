# Serverless SIP Layer Performance Benchmark Suite

This suite benchmarks `celld`'s serverless SIP 2.0 (RFC 3261) layer across the **3 most common SIP call flows**, comparing **Stateless Worker** execution (`sip(request, env, ctx)`) against **Stateful Durable Object** execution (`stub.sip(request)` backed by SQLite and output-gate durability fencing).

---

## The 3 Benchmarked Call Flows

| Flow | Scenario File | SIP Message Sequence | Stateless Target (`-s`) | Stateful DO Target (`-s`) |
| :--- | :--- | :--- | :--- | :--- |
| **1. Call Setup & Teardown (UAS)** | [`scenarios/uac_call.xml`](scenarios/uac_call.xml) | `INVITE` (SDP) → `200 OK` (SDP) → `ACK` → `BYE` → `200 OK` | `stateless-call` | `stateful-call` (`CallSession` DO) |
| **2. Endpoint Registration** | [`scenarios/uac_register.xml`](scenarios/uac_register.xml) | `REGISTER` (`Contact`, `Expires: 3600`) → `200 OK` | `stateless-reg` | `stateful-reg` (`Registrar` DO) |
| **3. B2BUA Outbound Call** | [`scenarios/uac_b2bua.xml`](scenarios/uac_b2bua.xml) | Inbound `INVITE` → `send(INVITE)` to B-leg → `200 OK` → `ACK` → `send(ACK)` → `BYE` → `send(BYE)` → `200 OK` | `stateless-b2bua` | `stateful-b2bua` (`B2buaSession` DO) |

---

## 1. Quickstart: Automated Benchmark Suite

Run [`benchmark.ts`](benchmark.ts) with Deno. It automatically:
1. Starts an embedded downstream B-leg UAS responder (`127.0.0.1:15070`) for Flow 3.
2. Starts `celld dev` (`127.0.0.1:15060` SIP, `127.0.0.1:19876` HTTP) with clean local state.
3. Executes SIPp across all 3 call flows in both `stateless` and `stateful` modes.
4. Outputs a comparative terminal table, `results/summary.json`, and interactive HTML dashboards (via [`../sip-call-state/plot_stat.ts`](../sip-call-state/plot_stat.ts)).

```sh
deno run -A benchmark.ts
```

### Customizing Rate, Calls, Flows, and Transport

```sh
# High-CPS burst (100 CPS, 500 calls per scenario)
deno run -A benchmark.ts --rate 100 --calls 500

# Benchmark both UDP and TCP transports
deno run -A benchmark.ts --transport both --rate 50 --calls 200

# Run only Flow 3 (B2BUA) comparing stateless vs stateful DO
deno run -A benchmark.ts --flow b2bua --rate 50 --calls 200
```

---

## 2. Running Individual SIPp Scenarios Manually

This Worker takes calls from anyone and sends them where the caller says, so it refuses every call until `SIP_OPEN_FOR_TESTING` is `true`. `benchmark.ts` sets it. By hand, do it on a private address only:

```sh
echo 'SIP_OPEN_FOR_TESTING=true' > .dev.vars
celld dev .
```

### Flow 1: Call Setup & Teardown (`INVITE` → `200 OK` → `ACK` → `BYE` → `200 OK`)

```sh
# Stateless Worker UAS
sipp 127.0.0.1:5060 -sf scenarios/uac_call.xml -s stateless-call -r 50 -m 200 -d 0

# Stateful CallSession Durable Object (SQLite + CDR + Watchdog Alarm)
sipp 127.0.0.1:5060 -sf scenarios/uac_call.xml -s stateful-call -r 50 -m 200 -d 0
```

### Flow 2: Endpoint Registration (`REGISTER` → `200 OK`)

```sh
# Stateless Worker Registrar
sipp 127.0.0.1:5060 -sf scenarios/uac_register.xml -s stateless-reg -r 50 -m 200

# Stateful Registrar Durable Object (SQLite AoR bindings)
sipp 127.0.0.1:5060 -sf scenarios/uac_register.xml -s stateful-reg -r 50 -m 200
```

### Flow 3: B2BUA Outbound Call (`INVITE` → `celld:sip send()` → Downstream UAS)

Start a SIPp UAS on port `5070` to act as the downstream B-leg peer:

```sh
sipp -sn uas -i 127.0.0.1 -p 5070 -bg
```

Then run the B2BUA UAC scenario against `celld` on port `5060`:

```sh
# Stateless Worker B2BUA
sipp 127.0.0.1:5060 -sf scenarios/uac_b2bua.xml -s stateless-b2bua -r 50 -m 200 -d 0

# Stateful B2buaSession Durable Object
sipp 127.0.0.1:5060 -sf scenarios/uac_b2bua.xml -s stateful-b2bua -r 50 -m 200 -d 0
```

---

## 3. Conformance Suite

[`conformance.ts`](conformance.ts) starts `celld dev` on the Worker in [`conformance/`](conformance) and runs every case at the same time: long ringing, CANCEL, ringback relay, lost ACK, `Record-Route`, hostile RTP, and logins to the examples. Each example runs from a temporary copy with its own variables. It takes about a minute, because several cases wait on real SIP timers. It needs `sipp` and `esbuild` on `PATH`, and uses the newest `celld` under `target/`.

```sh
cargo build -p celld
deno run -A conformance.ts

# List the cases, or run some of them and keep the SIPp traces
deno run -A conformance.ts --list
deno run -A conformance.ts --only cancel-inbound,record-route --keep
```

A case marked `expectFail` documents a known gap and the error it gives. The run fails if such a case fails differently or starts passing, so remove the marker in the commit that closes the gap.

---

## 4. Flood Check

[`flood.ts`](flood.ts) floods a local node with calls from strangers for a minute, while real calls go on. It fails when one of those calls fails or the node's memory keeps growing. It needs `lsof` as well.

```sh
deno run -A flood.ts --callers trusted  # from a network in CELLD_SIP_TRUSTED
deno run -A flood.ts --callers login    # from a phone that logs in
```

---

## 5. Fleet Cases

[`fleet.ts`](fleet.ts) starts pairs of nodes on this machine, each pair on one local store, and runs [`fleet/cases.ts`](fleet/cases.ts): an answer from the other node, calls to phones behind a NAT, a phone whose connection closed, keepalives, a restart, and a drain with one call ringing and one live. The fleet suite in `deploy/fly/suite` runs the same cases on real machines.

```sh
cargo build --profile lab -p celld
deno run -A fleet.ts
```
