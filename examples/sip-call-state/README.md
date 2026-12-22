# Stateful SIP Server with Durable Objects

This project demonstrates a production-grade, stateful SIP 2.0 (RFC 3261) User Agent Server (UAS) built on `celld`. Every inbound SIP dialog is partitioned by `Call-ID` and routed to a dedicated **Durable Object** (`CallSession`) that transactionalizes dialog state, negotiates SDP offers and answers, sets watchdog alarms, and records Call Detail Records (CDRs) in SQLite storage.

Aggregated metrics across all calls are tracked via a singleton `CallRegistry` Durable Object and exposed over an HTTP REST API.

---

## Architecture Overview

```
                                SIP Ingress (UDP & TCP :5060)
                                              │
                                              ▼
                             ┌──────────────────────────────────┐
                             │  Worker Ingress Handler (sip())  │
                             └────────────────┬─────────────────┘
                                              │
                        Partitioned by Call-ID│
                                              ▼
                                 ┌─────────────────────────┐
 ┌──────────────────────┐        │   CallSession (DO)      │
 │  CallRegistry (DO)   │◄───────┤  Keyed by Call-ID       │
 │  Aggregated stats    │        │  - RFC 3261 Dialog State│
 │  & recent call IDs   │        │  - SQLite storage (CDR) │
 └──────────┬───────────┘        │  - Watchdog Alarm       │
            │                    └────────────┬────────────┘
            │                                 │
            ▼                                 ▼
   GET /metrics                        GET /calls/:callId
   (Fleet-wide metrics)                (Detailed session JSON)
```

### Call Lifecycle & State Machine

1. **`INVITE`**:
   - The Worker checks the login and what the caller may dial, gives the call a signed tag, and routes it to `env.CALL_SESSION.idFromName(callId)`. A refused call leaves nothing in the bucket.
   - `CallSession` creates session state in SQLite: stores caller info, parses SDP offer, and prepares negotiated SDP answer (`PCMU/8000`).
   - Sets a watchdog alarm (`ctx.storage.setAlarm()`) for maximum call holding duration (e.g. 1 hour) to ensure abandoned calls don't leak state.
   - Responds `200 OK` with SDP answer and Contact URI.
2. **`ACK`**:
   - Confirms the three-way handshake (`INVITE -> 200 OK -> ACK`).
   - Transitions state to `ACTIVE` and records `connectedAt` timestamp.
   - RFC 3261 2xx ACKs require no response.
3. **`BYE`**:
   - The Worker passes on only a `BYE` with the tag of the call.
   - Verifies the dialog exists and is active (returns `481 Call/Transaction Does Not Exist` otherwise).
   - Computes exact call duration (`endedAt - connectedAt`).
   - Transitions state to `TERMINATED`, deletes the watchdog alarm, and persists the permanent Call Detail Record (CDR).
   - Responds `200 OK`.
4. **`CANCEL`**:
   - Gracefully cancels early/unanswered dialogs, deletes the watchdog alarm, and marks the session `CANCELLED`.
5. **Watchdog Alarm (`alarm()`)**:
   - Automatically cleans up and generates CDRs for hung calls if the peer abruptly crashes without sending `BYE`.

---

## 1. Start the Server

Callers have to log in. For local use, copy the public development accounts (see [Logins](../sip-common/README.md)):

```sh
cp ../sip-common/.dev.vars.example .dev.vars
```

Set `SIP_OPEN_FOR_TESTING=true` in `.dev.vars` for the SIPp tests below, because SIPp's built-in scenario cannot log in. Then run `celld dev` from this directory:

```sh
celld dev .
```

By default, celld binds:
- **HTTP**: `http://127.0.0.1:9876` (or `--port 8080`)
- **SIP**: `127.0.0.1:5060` (UDP and TCP). Set `CELLD_SIP_ADDR=0.0.0.0:5060` for a phone on another machine

---

## 2. Test with SIPp

You can benchmark call setup throughput and dialog handling with **[SIPp](https://github.com/SIPp/sipp)**.

### Test 1: Single Call Verification

Run a single call (`-m 1`) using SIPp's built-in User Agent Client (`uac`) scenario:

```sh
sipp 127.0.0.1:5060 -sn uac -m 1
```

SIPp executes the complete RFC 3261 dialog:
```
INVITE ----------> 200 OK
ACK    ----------> (connected)
BYE    ----------> 200 OK
```

---

### Test 2: Measure Calls-Per-Second (CPS) Throughput

To benchmark maximum call setup and teardown CPS throughput without holding delays, use `-d 0` (zero pause between ACK and BYE) at a target rate of **50 CPS** for **200 calls**:

```sh
sipp 127.0.0.1:5060 -sn uac -r 50 -m 200 -d 0
```

Key SIPp flags:
- `-r 50`: Target rate of 50 calls per second.
- `-m 200`: Total calls to place before exiting.
- `-d 0`: Set call duration to 0ms (immediate BYE after ACK) to isolate call control throughput.

Expected output:
```
Successful call: 200
Failed call: 0
Call Rate: ~50.000 cps
```

---

### Test 3: High-Concurrency & Sustained CPS Test

To simulate realistic production load with concurrent calls and active call holding times:

```sh
sipp 127.0.0.1:5060 -sn uac -r 100 -l 300 -m 1000 -d 2000 -trace_stat
```

Key options explained:
- `-r 100`: Rate of 100 calls per second.
- `-l 300`: Concurrency ceiling (caps active in-flight calls at 300).
- `-m 1000`: Run for 1,000 total calls.
- `-d 2000`: 2,000ms (2 seconds) call holding time between ACK and BYE.
- `-trace_stat`: Generates a timestamped CSV report logging CPS, response times, and jitter percentiles.

---

### Test 4: SIP over TCP Throughput

Add `-t t1` to test SIP over a multiplexed TCP connection:

```sh
sipp 127.0.0.1:5060 -t t1 -sn uac -r 50 -m 200 -d 0
```

---

## 3. Inspect Stored State & Metrics via HTTP

While the server is running or after load tests complete, inspect the Durable Object state:

### Global Call Metrics
```sh
curl http://127.0.0.1:9876/metrics
```

Output:
```json
{
  "service": "sip-call-state-registry",
  "metrics": {
    "totalCalls": 200,
    "activeCalls": 0,
    "completedCalls": 200,
    "averageDurationSeconds": 0.01,
    "recentCallIds": [
      "200-1467362@127.0.0.1",
      "199-1467362@127.0.0.1",
      "198-1467362@127.0.0.1"
    ]
  }
}
```

### Individual Call Session & CDR Inspection
Query the state of any specific call by its `Call-ID`:

```sh
curl http://127.0.0.1:9876/calls/200-1467362@127.0.0.1
```

Output:
```json
{
  "session": {
    "callId": "200-1467362@127.0.0.1",
    "from": "sipp <sip:sipp@127.0.0.1:5061>;tag=1467362SIPpTag0200",
    "to": "service <sip:service@127.0.0.1:5060>;tag=f81de6c6d08af55fbecb203becd3797ba88dd238d61fd866",
    "localTag": "f81de6c6d08af55fbecb203becd3797ba88dd238d61fd866",
    "contact": "sip:sipp@127.0.0.1:5061",
    "cseq": "1 INVITE",
    "status": "TERMINATED",
    "sdpOffer": "v=0\r\no=user1 53655765 2353687637 IN IP4 127.0.0.1\r\ns=-\r\nc=IN IP4 127.0.0.1\r\nt=0 0\r\nm=audio 6000 RTP/AVP 0\r\na=rtpmap:0 PCMU/8000\r\n",
    "sdpAnswer": "v=0\r\no=celld-uas 1000 1000 IN IP4 127.0.0.1\r\ns=Celld Call Session\r\nc=IN IP4 127.0.0.1\r\nt=0 0\r\nm=audio 10000 RTP/AVP 0 101\r\na=rtpmap:0 PCMU/8000\r\na=rtpmap:101 telephone-event/8000\r\na=fmtp:101 0-16\r\na=sendrecv\r\n",
    "createdAt": 1793770614120,
    "answeredAt": 1793770614120,
    "connectedAt": 1793770614125,
    "endedAt": 1793770614128,
    "durationSeconds": 0.003,
    "terminationReason": "Normal Clearing (BYE)",
    "eventCount": 3
  },
  "cdr": {
    "callId": "200-1467362@127.0.0.1",
    "status": "TERMINATED",
    "durationSeconds": 0.003,
    "terminationReason": "Normal Clearing (BYE)"
  }
}
```

---

## 4. Graphing SIPp Statistics with Deno (`plot_stat.ts`)

A Deno visualization utility [`plot_stat.ts`](plot_stat.ts) is included to parse and graph the CSV statistics output produced by `sipp -trace_stat`:

```sh
# Generate stats with SIPp (-stf outputs to a named file, -fd sets periodic dump interval in seconds)
sipp 127.0.0.1:5060 -sn uac -r 50 -m 500 -d 0 -trace_stat -fd 1 -stf run1_stat.csv

# View ASCII charts in terminal and generate an interactive HTML report
deno run -A plot_stat.ts run1_stat.csv

# Or open directly in your browser:
deno run -A plot_stat.ts run1_stat.csv --open

# Or serve as a local web dashboard:
deno run -A plot_stat.ts run1_stat.csv --serve 8080
```

