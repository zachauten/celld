# Simple SIP Server Example (Tested with SIPp)

This example implements a User Agent Server (UAS) using `celld`'s native SIP support over UDP and TCP. It handles dialogs (`INVITE` -> `200 OK` with SDP -> `ACK` -> `BYE` -> `200 OK`), as well as `OPTIONS` and `REGISTER`.

You can test this server directly with **[SIPp](https://github.com/SIPp/sipp)**, the industry standard SIP benchmarking and test tool.

---

## 1. Start the Server

Callers have to log in. For local use, copy the public development accounts (see [Logins](../sip-common/README.md)):

```sh
cp ../sip-common/.dev.vars.example .dev.vars
```

Set `SIP_OPEN_FOR_TESTING=true` in `.dev.vars` for the SIPp tests below, because SIPp's built-in scenario cannot log in. Then run `celld dev` from this directory (or point to it):

```sh
celld dev .
```

By default, celld binds:
- **HTTP**: `127.0.0.1:9876` (or `--port 8080`)
- **SIP**: `127.0.0.1:5060` (UDP and TCP). Set `CELLD_SIP_ADDR=0.0.0.0:5060` for a phone on another machine

---

## 2. Test with SIPp

### Test 1: Single Call over UDP (Standard UAC Scenario)

Run the built-in SIPp UAC scenario to place a single call (`-m 1`):

```sh
sipp 127.0.0.1:5060 -sn uac -m 1
```

SIPp executes the complete call sequence:
```
INVITE ----------> 200 OK
ACK    ----------> (connected)
BYE    ----------> 200 OK
```

Expected result:
```
Successful call: 1
Failed call: 0
```

---

### Test 2: Single Call over TCP

Add `-t t1` to test SIP over TCP:

```sh
sipp 127.0.0.1:5060 -t t1 -sn uac -m 1
```

Expected result:
```
Successful call: 1
Failed call: 0
```

---

### Test 3: Load / Burst Test (20 Calls at 10 Calls/Second)

To test concurrency and throughput, send 20 calls at a rate of 10 calls per second (`-r 10 -m 20`):

```sh
sipp 127.0.0.1:5060 -sn uac -r 10 -m 20
```

---

### Test 4: Quick OPTIONS Ping with Python or Netcat

You can also send a raw SIP `OPTIONS` ping over UDP using netcat:

```sh
echo -ne "OPTIONS sip:127.0.0.1:5060 SIP/2.0\r\nVia: SIP/2.0/UDP 127.0.0.1:5070;branch=z9hG4bK-test;rport\r\nFrom: <sip:alice@example.com>;tag=123\r\nTo: <sip:127.0.0.1:5060>\r\nCall-ID: test-call-id\r\nCSeq: 1 OPTIONS\r\nContent-Length: 0\r\n\r\n" | nc -u -w1 127.0.0.1 5060
```
