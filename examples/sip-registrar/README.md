# SIP Registrar Example

This example demonstrates how to build a SIP (RFC 3261) registrar
using `celld`'s native SIP support over TCP and UDP.

## What this example demonstrates

1. **Inbound SIP Handler**: `sip(request, env, ctx)` receives SIP requests
   delivered on TCP or UDP port 5060.
2. **Logins**: a user registers only their own address, and calls only what they
   may dial. Each login is good once, because `createNonceCounter()` remembers
   the nonce counts in the Durable Object.
3. **Registration State**: `stub.sip(request)` forwards a `REGISTER` to the
   `Registrar` Durable Object, which stores the contact until it expires. A
   refused request never gets there.
4. **Phones behind a NAT**: the registrar also stores `request.flow`, the way
   back to the phone, and `send(request, { flow })` uses it from any node. Before
   it answers a call, it sends the phone an `OPTIONS` that way, and answers `480`
   when the phone is not there. It grants at most 120 seconds, so that phones
   register again soon after a node restarts.
5. **Outbound SIP Requests**: `send(request)` from `celld:sip` sends outbound SIP
   requests (demonstrated via the `/send-options` HTTP endpoint).
6. **HTTP Inspection**: The `fetch` handler lets you inspect registered contacts
   via standard HTTP `curl`.

It answers a call itself instead of connecting the caller to the phone. See
[sip-call-forward](../sip-call-forward/README.md) for that.

## Running the example

Callers have to log in. For local use, copy the public development accounts (see [Logins](../sip-common/README.md)):

```sh
cp ../sip-common/.dev.vars.example .dev.vars
```

Then run `celld dev` from this directory, and register a phone as `alice` with
the password `alice-dev-only`:

```sh
celld dev .
```

`celld dev` binds HTTP to `127.0.0.1:8080` and SIP to `127.0.0.1:5060` (UDP and
TCP). Set `CELLD_SIP_ADDR=0.0.0.0:5060` for a phone on another machine.

### Sending a SIP OPTIONS Ping

Using netcat or a SIP client (e.g. `sipsak`):

```sh
echo -ne "OPTIONS sip:127.0.0.1:5060 SIP/2.0\r\nVia: SIP/2.0/UDP 127.0.0.1:5070;branch=z9hG4bK-test\r\nFrom: <sip:alice@example.com>;tag=123\r\nTo: <sip:127.0.0.1:5060>\r\nCall-ID: test-call-id@127.0.0.1\r\nCSeq: 1 OPTIONS\r\nContent-Length: 0\r\n\r\n" | nc -u -w1 127.0.0.1 5060
```

Response:
```
SIP/2.0 200 OK
Via: SIP/2.0/UDP 127.0.0.1:5070;branch=z9hG4bK-test;received=127.0.0.1
From: <sip:alice@example.com>;tag=123
To: <sip:127.0.0.1:5060>
Call-ID: test-call-id@127.0.0.1
CSeq: 1 OPTIONS
Allow: INVITE, ACK, CANCEL, OPTIONS, BYE, REGISTER
Content-Length: 0
```

### Inspecting Registrations via HTTP

```sh
curl http://127.0.0.1:8080/
```

### Testing Outbound SIP `send()`

```sh
curl 'http://127.0.0.1:8080/send-options?target=sip:127.0.0.1:5060'
```

Ask a phone that is registered as `alice`, over the way it registered:

```sh
curl 'http://127.0.0.1:8080/send-options?user=alice'
```
