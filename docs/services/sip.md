# SIP (Session Initiation Protocol)

celld provides native support for SIP 2.0 (RFC 3261) over both TCP and UDP.
Inbound requests are handled by a `sip(request, env, ctx)` handler in Workers
and Durable Objects, while outbound requests and responses use the `celld:sip`
module.

## Example

The [sip-registrar example](../../examples/sip-registrar) demonstrates an inbound
SIP registrar that routes registrations and calls to a Durable Object:

```js
import { SipResponse } from "celld:sip";

export default {
  async sip(request, env, ctx) {
    if (request.method === "REGISTER") {
      // Forward to registrar Durable Object
      const id = env.REGISTRAR.idFromName("global");
      const stub = env.REGISTRAR.get(id);
      return stub.sip(request);
    }

    if (request.method === "OPTIONS") {
      return new SipResponse(200, "OK", {
        Allow: "INVITE, ACK, CANCEL, OPTIONS, BYE, REGISTER",
      });
    }

    return new SipResponse(405, "Method Not Allowed");
  },
};
```

## API

### The `celld:sip` Module

Import SIP primitives from the built-in `celld:sip` specifier:

```js
import {
  SipRequest,
  SipResponse,
  SipHeaders,
  SipUri,
  SipDialog,
  send,
  parseDigestChallenge,
  buildDigestAuthHeader,
} from "celld:sip";
```

#### `SipRequest`

Represents an inbound or outbound SIP request.

- `new SipRequest(uri, init)` or `new SipRequest(method, uri, init)`
  - `method`: SIP method string (e.g. `"INVITE"`, `"REGISTER"`, `"OPTIONS"`).
  - `uri`: target SIP URI (e.g. `"sip:alice@example.com"`).
  - `init`: optional object containing `{ method, headers, body }`.
- `request.method`: string method name.
- `request.uri`: string SIP URI.
- `request.headers`: `SipHeaders` instance.
- `request.body`: string or `null`.
- `request.respond(response)`: sends a `SipResponse` for this request asynchronously.
- `request.reply(status, reason, headers, body)`: shorthand helper to construct and send a `SipResponse`.

#### `SipResponse`

Represents a SIP response.

- `new SipResponse(status, reason, headers, body)` or `new SipResponse(status, init)`
  - `status`: integer status code (e.g. `200`, `404`, `486`).
  - `reason`: optional reason phrase string (e.g. `"OK"`, `"Not Found"`).
  - `headers`: optional headers map, array, or `SipHeaders` instance.
  - `body`: optional string or `null`.
- `response.status`: integer status code.
- `response.reason`: string reason phrase.
- `response.headers`: `SipHeaders` instance.
- `response.body`: string or `null`.

#### `SipHeaders`

Manages SIP headers with case-insensitive name matching:

- `new SipHeaders(init)`
- `headers.get(name)`: returns the header value, or `null`.
- `headers.set(name, value)`: sets a header.
- `headers.append(name, value)`: appends to a comma-delimited header.
- `headers.delete(name)`: removes a header.
- `headers.has(name)`: returns `true` if the header exists.
- `headers.entries()`, `headers.keys()`, `headers.values()`: iterable accessors.

#### `send(request, options?)`

Sends an outbound SIP request:

```js
const response = await send(new SipRequest("OPTIONS", "sip:pbx.example.com:5060"), {
  destination: "pbx.example.com:5060",
  transport: "udp",
  auth: { username: "alice", password: "secret" },
});
console.log("Remote PBX status:", response.status);
```

- Returns a `Promise<SipResponse>` resolving when the final response is received.
- Options:
  - `destination`: optional `"host:port"` override for transport routing.
  - `transport`: optional `"udp"` or `"tcp"`.
  - `auth`: optional `{ username, password }` (or `{ user, password }`) for automatic RFC 2617 / RFC 3261 §22.2 Digest authentication. On `401 Unauthorized` (`WWW-Authenticate`) or `407 Proxy Authentication Required` (`Proxy-Authenticate`), `send()` automatically computes the Digest response (`MD5`, `SHA-256`, `-sess`, `qop=auth`), increments `CSeq`, and retries once.
- On UDP, automatically executes RFC 3261 client transaction timers (Timer A retransmissions and Timer B timeout).
- On TCP, writes to the target connection or establishes an outbound TCP connection.

#### `SipUri`

Parses SIP URIs and Name-Addr header values (the SIP equivalent of `URL`):

```js
const uri = new SipUri('"Alice" <sip:alice@pbx.example.com:5060;transport=tcp>;tag=abc123');
uri.scheme;      // "sip"
uri.user;        // "alice"
uri.host;        // "pbx.example.com" (IPv6 preserves brackets, e.g. "[::1]")
uri.port;        // 5060 (defaults to 5060 for sip, 5061 for sips)
uri.hostPort;    // "pbx.example.com:5060"
uri.uri;         // "sip:alice@pbx.example.com:5060;transport=tcp"
uri.displayName; // "Alice"
uri.tag;         // "abc123"
```

- `new SipUri(raw)`: parses a SIP URI or Name-Addr string, throwing `TypeError` on invalid input.
- `SipUri.parse(raw)`: returns a `SipUri` or `null` if invalid/empty.

#### `SipDialog`

Lightweight, JSON-serializable RFC 3261 dialog state and in-dialog request builder (`ACK`, `BYE`, `INFO`, re-`INVITE`):

```js
// UAS (inbound INVITE -> 200 OK)
const okRes = request.createResponse(200, "OK", {
  "Content-Type": "application/sdp",
  Contact: `<sip:bot@${contactHost}>`,
}, answerSdp);
const aDialog = SipDialog.fromServerTransaction(request, okRes);

// UAC (outbound INVITE -> 200 OK -> ACK)
const bRes = await send(bInvite, { destination: target.hostPort, auth });
const bDialog = SipDialog.fromClientTransaction(bInvite, bRes, { destination: target.hostPort });
await bDialog.ack();

// In-dialog teardown (automatically swaps From/To, increments CSeq, targets Contact)
await bDialog.bye();
await aDialog.bye();

// Persist in Durable Object storage
await ctx.storage.put("dialog", aDialog.toJSON());
const restored = SipDialog.fromJSON(await ctx.storage.get("dialog"));
```

- `SipDialog.fromServerTransaction(inviteRequest, response)`
- `SipDialog.fromClientTransaction(inviteRequest, response, sendOptions?)`
- `SipDialog.generateTag(prefix?)`
- `SipDialog.fromJSON(obj)` / `dialog.toJSON()`
- `dialog.createRequest(method, init?)`
- `dialog.send(method, init?, sendOptions?)`
- `dialog.ack(init?, sendOptions?)` / `dialog.bye(init?, sendOptions?)`

### Handlers

#### `sip(request, env, ctx)`

Workers and Durable Objects can export a `sip` handler:

- `request`: the inbound `SipRequest`.
- `env`: worker environment bindings.
- `ctx`: execution context (provides `ctx.waitUntil(promise)`).
- Return value:
  - A `SipResponse` object (sends immediate response).
  - `null` or `undefined` (if the request was answered via `request.respond()` or `request.reply()`).

#### Durable Object RPC (`stub.sip`)

A Durable Object stub exposes `stub.sip(request)` to dispatch SIP requests directly to a target cell:

```js
const id = env.ROOMS.idFromName(roomId);
const stub = env.ROOMS.get(id);
const response = await stub.sip(request);
```

## Architecture

```
Peer (UDP/TCP :5060)
         │
         ▼
[celld node-level listener]
         │
         ▼
[logic/sip: framing & datagram gate]
         │
         ▼
[rsip parser]
    ├── Inbound Request ──► [ServerTransactions Actor] ──► Worker / DO sip()
    │                             ▲ (caches response,
    │                             │  absorbs retransmissions & non-2xx ACKs)
    └── Inbound Response ─► [ClientTransactions Actor] ──► send() Promise resolve
```

### Ingress Binding

SIP is a node-level host service (analogous to HTTP ingress) bound when the celld process starts:
- Port defaults to `5060` on both TCP and UDP.
- Override with `--sip-listen <IP:PORT>` or `CELLD_SIP_ADDR=<IP:PORT>`.
- Disable with `--no-sip` or `CELLD_NO_SIP=1`.

### Retransmission Absorption

Because UDP is an unreliable transport, RFC 3261 peers retransmit requests until acknowledged. `celld` shields JavaScript isolates from duplicate execution:
- **Server Transactions**: Duplicate inbound requests (matching method, CSeq, Call-ID, and top Via branch) are detected in Rust. The cached response is immediately resent to the peer without invoking worker JavaScript a second time.
- **Non-2xx ACKs**: For error or redirect responses (3xx-6xx), RFC 3261 requires hop-by-hop ACKs. `celld` absorbs these ACKs inside the server transaction state machine.
- **Client Transactions**: Outbound requests sent via `send()` manage RFC 3261 Timer A (exponential backoff) and Timer B (transaction timeout) automatically in the background transaction actor.

### Deferred Responses

For long-running or asynchronous operations (e.g., ringing, database lookups, or user authorization), handlers do not need to block the initial return:
1. Return `null` or `undefined` from `sip(request, env, ctx)`.
2. Keep a reference to `request`.
3. Call `await request.respond(response)` or `await request.reply(status, reason, headers, body)` when ready.

## Configuration

| CLI Flag | Environment Variable | Purpose |
| --- | --- | --- |
| `--sip-listen IP:PORT` | `CELLD_SIP_ADDR` | SIP listener address for TCP and UDP (default: `0.0.0.0:5060`) |
| `--no-sip` | `CELLD_NO_SIP=1` | Disable SIP listener |

## Real-Time Media (RTP / SRTP)

For audio media streams (`ArrayBuffer` Web Streams), SDP offer/answer negotiation, SRTP, DTMF, and B2BUA fast-path bridging alongside `celld:sip`, see [Real-Time Media (`celld:media`)](media.md).
