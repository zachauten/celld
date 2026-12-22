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

Do this only in the Worker that received the request. Transaction IDs are local to a node, so `respond()` or `reply()` in a Durable Object on another node can fail or answer an unrelated transaction. Return the response from the Durable Object instead.

## Configuration

| CLI Flag | Environment Variable | Purpose |
| --- | --- | --- |
| `--sip-listen IP:PORT` | `CELLD_SIP_ADDR` | SIP listener address for TCP and UDP (default: `127.0.0.1:5060`) |
| `--no-sip` | `CELLD_NO_SIP=1` | Disable SIP listener |

## Real-Time Media (RTP / SRTP)

For audio media streams (`ArrayBuffer` Web Streams), SDP offer/answer negotiation, SRTP, DTMF, and B2BUA fast-path bridging alongside `celld:sip`, see [Real-Time Media (`celld:media`)](media.md).

## Durable Object Library

[`packages/sip`](../../packages/sip) has `Call`, `Registrar` and `Trunk` Durable Objects that make a back-to-back user agent. It is plain JavaScript that you import by relative path; it is not built into celld. [`examples/sip-pbx`](../../examples/sip-pbx) uses it.

```js
import { defineSip } from "../../packages/sip/src/index.js";

const sip = defineSip((env) => ({
  domain: "pbx.example.com",
  contactHost: "192.0.2.10",
  nonceSecret: env.SIP_NONCE_SECRET,
  users: { alice: env.ALICE_PASSWORD },
}));

export class Call extends sip.Call {
  async onInvite(invite) {
    if (invite.from.kind !== "user") return { action: "reject", status: 403 };
    return { action: "forward", media: "anchor", targets: [{ user: invite.number }] };
  }
}
export const Registrar = sip.Registrar;
export const Trunk = sip.Trunk;
export default { sip: sip.router, scheduled: sip.scheduled };
```

Bind the three classes, with SQLite storage, as `CALLS`, `REGISTRAR` and `TRUNKS`. There is one `Call` per Call-ID, one `Registrar` per `user@domain` and one `Trunk` per trunk name. `sip.router` answers every SIP request. `sip.scheduled` starts each trunk, so add a Cron Trigger if you have trunks.

### Configuration

The function given to `defineSip` returns:

| Field | Meaning |
| --- | --- |
| `domain` | Required. The digest realm and the domain of users. |
| `contactHost` | Required. The `host` or `host:port` that peers use to reach the node. |
| `nonceSecret` | Required for authentication, which fails with 500 without it. |
| `users` | `{ name: password }`. |
| `trunks` | A list of trunks, below. |
| `minExpires` | Shortest registration accepted, in seconds. Default 60. |
| `maxExpires` | Longest registration granted, in seconds. Default 3600. A number, not a string. |
| `setupTimeoutMs` | Time to set up a call. Default 25000, at most 30000. |
| `ackTimeoutMs` | Wait for the caller's `ACK`. Default 32000. |
| `maxDurationMs` | Longest call. Default 3600000 (one hour). |
| `leaseRenewMs` | How often a call renews its trunk channel. Default 30000. |
| `mediaCheckMs` | How often a call checks that its media is still there. Default 30000. |
| `endedRetentionMs` | How long an ended call is stored. Default 600000. |

Each trunk has:

| Field | Meaning |
| --- | --- |
| `name` | Required. |
| `sources` | Addresses that inbound calls come from: `ip`, `ip:port` or IPv4 CIDR. Over TCP the port is ignored, as the peer's is ephemeral. Any other entry, such as a host name or an IPv6 CIDR, is an error when the config is read. |
| `gateways` | `{ host, port, transport }`, in order of preference. Port defaults to 5060, transport to `"udp"`. |
| `auth` | `{ username, password }` for outbound calls and registration. |
| `register` | `{ user, expires }`: keep a registration with the carrier. `expires` defaults to 300. |
| `maxChannels`, `maxCps` | Limits on concurrent calls and on new calls per second, counting both directions. No limit by default. A call over a limit gets 503. |
| `leaseTtlMs` | A channel that is not renewed is freed after this. Default 90000. |
| `probeIntervalMs`, `probeTimeoutMs` | `OPTIONS` health checks. Defaults 30000 and 5000. Two failures mark a gateway down, and one answer other than 503 restores it. |
| `registerTimeoutMs`, `registerRetryMs`, `registerRetryMaxMs` | Outbound `REGISTER` timeout and retry backoff. Defaults 10000, 5000 and 300000. |

### Callers

The source address and `From` decide `invite.from.kind`:

- `trunk`: the source matches a trunk's `sources`. No password is asked.
- `user`: `From` is in `domain`, the host of `contactHost` or any IP address. The caller must pass digest authentication (407) with that user name.
- `anonymous`: anyone else. A `{ trunk }` target is refused with 403, whatever `onInvite` returns.

An `INVITE` without a `From` tag gets 400.

### Keeping carriers out of reach

A carrier that trusts celld's address takes any call that celld sends it, so only a `{ trunk }` target, and a call that a trunk made, can reach one. A carrier's addresses are the `gateways` hosts and the `sources` of every trunk. The port counts only on loopback, and host names are compared as written.

For a leg that is not a trunk's:

- Requests go to where the `INVITE` came from or was sent to. `Record-Route` and `Contact` never choose the destination.
- A `Contact`, `Record-Route` or Request-URI that names a carrier refuses the leg: the caller gets 403, and an answer counts as 502. A `Contact` that names one later is ignored.
- A `{ uri }` or `{ user }` target at a carrier is not called. Use `{ trunk, number }`.
- A `REGISTER` from a carrier, or with a `Contact` at one, gets 403.

A phone behind a NAT gives a private address (RFC 1918, 100.64.0.0/10, link-local or IPv6 `fc00::/7`) as its `Contact`. When that is not the address its packets come from, a trunk's `sources` do not count for it, so a range such as `10.0.0.0/8` does not refuse the phone. Gateway hosts still do.

A 2xx without a `To` tag also counts as 502, and nothing is sent in a dialog that lacks a tag. An answer that is refused for what it names gets an `ACK` and a `BYE` where the `INVITE` went, without the routes and Contact that name a carrier.

For a trunk's leg, `Record-Route` chooses the destination. Without it, `ACK` and `BYE` to the callee go to the `Contact` of the 2xx, unless that is another trunk's address. A trunk with `auth` follows the `Contact` only to one of its own addresses, and otherwise keeps sending to the gateway, with the `Contact` as the Request-URI. To the caller of a trunk's call, its credentials are given only at one of its own addresses. List a carrier's other SBCs in `sources`.

### Hooks and actions

Override these:

- `Call.onInvite(invite)`: returns an action. `invite` is `{ uri, number, from: { kind, name }, headers }`, where `number` is the user part of the request URI. The default rejects with 403. A hook that throws, or takes longer than the setup time, gives 500.
- `Call.onCallEnd(cdr)`: `cdr` is `{ callId, from, uri, number, target, startedAt, answeredAt, endedAt, duration, status, reason }`, with `duration` in seconds.
- `Registrar.getPassword(aor)`: the password of `user@domain`, for a user store other than `users`.

The actions are:

- `{ action: "reject", status, reason }`.
- `{ action: "forward", targets, media }`: `media` is `"passthrough"` (default), where RTP goes between the two ends, or `"anchor"`, where the node bridges it.
- `{ action: "answer", media, onMedia }`: `media` holds `createMediaSession()` options. `onMedia(session, call)` runs after the caller's `ACK`, with `call` being the `Call` object. Call `session.close()` to hang up.

A target is one of:

- `{ user }`: the registered contacts of a user.
- `{ uri, auth }`: a `sip:` URI, with optional `{ username, password }`.
- `{ trunk, number }`: a number through a trunk's gateways. The number is up to 64 digits, letters and `+*#._()-`. A `%` is refused, so decode a `%23` that a phone sent before you pass it on.

Targets are tried in order, and so are the contacts or gateways of each one. A 503 or a send error moves to the next contact or gateway. A 404, 480 or 486, or a target that cannot be used (nothing registered, trunk at its limit), moves to the next target. Anything else, including no answer, stops there.

### Transfer

`call.transfer(target)`, or `env.CALLS.getByName(callId).transfer(target)`, connects the caller to `target` in place of the current party, who gets a `BYE`. It works on established anchored and answered calls, and resolves to `{ ok: true }` or `{ ok: false, status, reason }`. On failure the call stays as it was, unless the party to be replaced hung up meanwhile, which then ends the call. After a transfer, `onMedia` has no more audio and its output queues are detached.

### Limitations

Signalling:

- A Durable Object must not call `request.respond()` or `reply()`. Transaction IDs are local to a node. This is from reading the code and has not been reproduced.
- Setup has to end within the 32-second SIP transaction.
- There is no ringback or early media: `send()` drops provisional responses.
- `CANCEL` is answered by celld and not passed to the application, and the library cannot send it. The callee keeps ringing after the caller cancels or the setup times out. If it answers within 32 seconds of its `INVITE`, it gets an `ACK` and a `BYE`; a later answer is ignored.
- celld does not report a 2xx that is sent again, so the `ACK` of one is sent again 0.5, 1.5 and 3.5 seconds later. If all four are lost, the callee drops the call.
- There is no forking. If the first contact of a user is busy or does not answer, the others do not ring.
- A gateway that does not answer, whose name does not resolve or whose TCP port is closed does not cause failover: the call gets 408. Health checks only change the order for later calls, and a down gateway is still tried last.
- There is no inbound `REFER`, delayed offer (an `INVITE` without SDP gets 488), conference or TLS.
- A proxy must be the one that the `INVITE` came from or was sent to. Outside trunks, requests are not sent to another first hop that `Record-Route` names.
- The `auth` of a `{ uri }` target answers only the initial `INVITE`, not later requests in the dialog.

Deployment and security:

- Requests leave from the node of the Durable Object. A phone behind NAT or on TCP may be unreachable from another node, and a carrier must accept every node's address.
- Behaviour across nodes is untested.
- Trunk calls are trusted by source address, which can be forged over UDP. Firewall the SIP port to the carrier's ranges.
- A gateway that is given by host name is not recognized by its IP address. List the address in `sources`. Without that, a registered user who forges the source of a `REGISTER` can bind the carrier.
- The host of a `{ uri }` target is checked as written, not resolved. Do not build it from what a caller sent.
- After 10 failed passwords in a minute for a user from one IP address, further attempts from it get 403. Forged packets can lock out a user's address this way. The count is in memory.
- An unauthenticated `INVITE` or `REGISTER` for an unknown user still creates Durable Objects.

Media:

- An RTCP `BYE` ends an anchored or answered call. Its source is not checked, so without SRTP anyone who can reach the port can send one. A `BYE` that is not the first packet of its datagram is missed.
- `onMedia` returning or throwing does not end the call.
- If a call answered with `format: "encoded"` is transferred and the caller then changes codec, the caller hears nothing. This is from reading the code.
- A node restart loses the media. The call is ended at its next media check.
