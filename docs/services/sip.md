# SIP (Session Initiation Protocol)

celld provides native support for SIP 2.0 (RFC 3261) over UDP, TCP and TLS.
Inbound requests are handled by a `sip(request, env, ctx)` handler in Workers
and Durable Objects, while outbound requests and responses use the `celld:sip`
module.

## Example

This registrar lets a user register only their own address, and only after a
login:

```js
import { createDigestAuthenticator, SipResponse, SipUri } from "celld:sip";

export default {
  async sip(request, env, ctx) {
    if (request.method === "OPTIONS") {
      return new SipResponse(200, "OK", { Allow: "OPTIONS, REGISTER" });
    }
    if (request.method !== "REGISTER") {
      return new SipResponse(405, "Method Not Allowed");
    }

    const auth = createDigestAuthenticator({
      realm: "sip.example.com",
      secret: env.SIP_NONCE_SECRET,
      getHa1: ({ username, algorithm }) => env.USERS.get(`${username}:${algorithm}`),
    });
    const login = await auth.verify(request);
    if (!login.ok) return login.response;
    if (SipUri.parse(request.headers.get("To"))?.user !== login.username) {
      return new SipResponse(403, "Forbidden");
    }

    return await env.REGISTRAR.getByName("global").sip(request);
  },
};
```

The [sip-registrar example](../../examples/sip-registrar) is a complete one that
also looks up registered users for calls, and reaches phones behind a NAT.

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
  createDigestAuthenticator,
  computeDigestHa1,
  createNonceCounter,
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
- `request.createResponse(status, reason, headers, body)`: builds a response that carries the request's `Via`, `From`, `To`, `Call-ID` and `CSeq`. Every response to one request gets the same `To` tag. A 101-299 response to an `INVITE` also copies its `Record-Route` headers, so later requests in the call pass through the same proxies.
- `request.toTag`: our tag in the call. That is the one the peer sent back in `To` or, before that, the one that every response to this request gets. Set it before the first response to choose the tag. It cannot be set on a request that already has one in `To`.
- `request.peer.trusted`: `true` when the request came from a source that the operator trusts, such as a carrier trunk.
- `request.flow`: the way back to whoever sent the request, as an opaque string for the `flow` option of `send()`. See [Phones behind a NAT](#phones-behind-a-nat).
- `request.synthetic`: `true` when celld itself reports the end of a call. See [Calls that end early](#calls-that-end-early).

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
- `response.peer`: who sent a response that `send()` received, in the shape of `request.peer`. Pass `response.peer.remoteAddress` to [`applyAnswer()`](./media.md#who-is-heard).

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
  - `destination`: optional URI, `"host"` or `"host:port"` to send to instead of the first `Route` or the request URI.
  - `transport`: optional `"udp"`, `"tcp"` or `"tls"`. Any other value is an error. See [Where a request goes](#where-a-request-goes).
  - `flow`: the `flow` of an earlier `SipRequest`, to send over the way that request came. It cannot be combined with `destination` or `transport`. See [Phones behind a NAT](#phones-behind-a-nat).
  - `auth`: optional `{ username, password }` (or `{ user, password }`) for digest authentication. On a `401` or `407`, `send()` answers the challenge, increments `CSeq`, and retries once. Of several challenges it takes the strongest it supports: `SHA-256` before `MD5`, each also as `-sess`, and `qop=auth` before none. It rejects with an error that lists the offers when it supports none of them, as with `SHA-512-256` or `qop=auth-int` alone.
  - `onProvisional`: called with each 101-199 `SipResponse`, such as `180 Ringing` or `183 Session Progress`. celld waits for the promise it returns before it delivers the next one. If it throws, `send()` cancels the call and rejects with that error.
  - `signal`: an `AbortSignal`. Aborting it cancels an `INVITE` (RFC 3261 `CANCEL`), and `send()` rejects with the abort reason at once. Another event can abort it, for example the one that handles the caller's own `CANCEL`.
  - `ringTimeoutMs`: how long an `INVITE` may go without a final response. The default is 32 seconds until the first provisional response, then 180 seconds after each one.
- Adds the headers that every request needs if yours leaves them out: `From` (anonymous), `To`, `Call-ID`, `CSeq` and `Max-Forwards`, besides `Via`, which is always celld's own.
- Rejects with a `DOMException` named `TimeoutError` when no final response arrives in time.
- When `send()` ends without a final response, or its event ends first, celld cancels the `INVITE`. If the peer had already answered, celld acknowledges the answer and hangs up, so no call is left open.
- On UDP, automatically executes RFC 3261 client transaction timers (Timer A retransmissions and Timer B timeout).
- On TCP and TLS, writes to an open connection to the target or opens one.
- Rejects at once when a name does not resolve, a connection fails, or a certificate is not valid, and no other server is left to try.

To pass ringing through a call forwarder:

```js
const response = await send(invite, {
  onProvisional: (r) =>
    request.reply(r.status, r.reason, {
      Contact: contact,
      "Content-Type": r.headers.get("Content-Type") ?? "application/sdp",
    }, r.body),
  signal: abort.signal, // aborted when the caller sends CANCEL
  ringTimeoutMs: 120_000,
});
```

#### Where a request goes

Without a port in the URI, celld asks DNS for `NAPTR` and `SRV` records (RFC 3263), and orders them by priority and weight. With a port, or without such records, it uses the `A` and `AAAA` records. Note that `SipUri.hostPort` always has a port, so pass the URI or the bare host name to use `SRV`.

When a server refuses the connection, answers `503`, or stays silent for 8 seconds, celld tries the next one, up to 8 in total. It does not once the call has had a 101-199 response, because the phone may already ring.

A request of more than 1300 bytes goes over TCP if nothing names a transport, and over UDP if the server does not accept TCP.

`sips:` URIs always use TLS, on port 5061 by default, and never fall back to another transport. The server's certificate must be valid for the host name in the URI, whatever DNS says. celld trusts the public certificate authorities and those in `CELLD_SIP_TLS_CA`.

#### Phones behind a NAT

A phone at home writes a private address in its `Contact`, and its router lets nothing in but answers from the address and port it called. So store `request.flow` with each registration, and send calls over it:

```js
// REGISTER
await ctx.storage.put(`user:${user}`, { contact, flow: request.flow, expiresAt });

// INVITE for that user, on any node
try {
  response = await send(invite, { flow: phone.flow });
} catch (error) {
  if (error.code !== "SIP_FLOW_CLOSED") throw error;
  return request.createResponse(480, "Temporarily Unavailable");
}
```

The request leaves through the node, socket and connection that the phone used, whichever node runs the application.

- **UDP**: a flow survives a restart of the node, if the node belongs to a fleet and keeps its `CELLD_NODE` name and SIP address. Without `CELLD_NODE`, the name is new at each start.
- **TCP and TLS**: a flow ends with its connection. `send()` then rejects at once with an error whose `code` is `"SIP_FLOW_CLOSED"`. It does the same when the node of the phone is not in the fleet any more, and for a string that is no flow of this fleet.
- A flow is signed, so a changed one is refused. Whoever has it can reach the phone, so do not show it to others.
- celld sends each registered UDP phone an empty line every 25 seconds, which keeps the router's port open, and answers the keepalives of phones on TCP and TLS. It keeps that list in memory, so after a restart a phone gets keepalives again from its next `REGISTER`. Grant a short `Expires`, such as 120 seconds.

A `SipDialog` keeps the flow of the call. Its `BYE` and re-`INVITE` reach a caller behind a NAT without any code of yours.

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
- `dialog.routeSet`: the proxies that asked to stay on the path (`Record-Route`). Requests go to the first one. A dialog saved without this field loads with an empty route set.
- `dialog.flow`: the way back to the peer, taken from the `INVITE` that came in, or from the `flow` option in `sendOptions`. `ACK`, `BYE` and other requests use it, unless the call has a route set or you pass a `destination` or `transport`. When the flow has closed, a UDP peer is tried at the address in the dialog, and a TCP or TLS peer at its `Contact`, since the port it connected from was for that connection only. A call that began over TLS stays on TLS or fails, with or without a flow. If the peer opens a new connection during a call, set `dialog.flow = request.flow` from its latest request.
- `dialog.remoteCSeq`: the `CSeq` number of the peer's `INVITE`, or `null` when celld started the call.
- `SipDialog.fromJSON(obj)` / `dialog.toJSON()`
- `dialog.createRequest(method, init?)`
- `dialog.send(method, init?, sendOptions?)`
- `dialog.ack(init?, sendOptions?)` / `dialog.bye(init?, sendOptions?)`

### Authenticating callers

A SIP port on the internet gets login attempts and calls to expensive numbers within hours. Check every request in the Worker, before it reaches a Durable Object: the first request to a new object writes an ownership record to the bucket that is never removed, so a stranger could fill the bucket.

#### `createDigestAuthenticator(options)`

Asks callers for a password with digest authentication (RFC 3261 section 22, RFC 7616, RFC 8760). It throws a `TypeError` for a missing or invalid option.

- `realm`: the name of the service. It is part of each password hash, so changing it invalidates them.
- `secret`: signs the nonces. At least 16 bytes, as a string or `Uint8Array`, and the same on every node. No state is kept, so any node can check a nonce that another one issued.
- `getHa1({ username, realm, algorithm })`: returns the user's HA1 for `algorithm` (`"SHA-256"` or `"MD5"`) in hexadecimal, or nothing for an unknown user. May be async. An unknown user and a wrong password get the same answer after the same hashing, but a slow lookup for one of them can still tell them apart.
- `algorithms`: what to offer, in order. The default is `["SHA-256", "MD5"]`, because many phones know only MD5.
- `nonceTtlMs`: how long a nonce is good (default: `300000`).
- `replayStore`: makes each login good once. See [Replays](#replays).
- `proxy`: `true` asks with `407` and `Proxy-Authenticate` instead of `401` and `WWW-Authenticate`.

`await auth.verify(request, { allowTrusted })` returns one of these:

| Result | Meaning |
| --- | --- |
| `{ ok: true, via: "digest", username }` | The password was right |
| `{ ok: true, via: "trusted" }` | `request.peer.trusted` is set. Only with `allowTrusted: true` |
| `{ ok: true, via: "exempt" }` | An `ACK`, a `CANCEL` or a synthetic request. Nobody was checked |
| `{ ok: false, response }` | Return `response`, which asks for a login |

A login says who is calling, not what they may do. Check separately which address they register and which numbers they dial. A stolen password is worth most to someone who can call premium numbers, so allow outside numbers per user.

A nonce is bound to the IP address that it was sent to, but not to the port. The `uri` in the credentials must name the target of the request, apart from parameters. `SHA-512-256`, `-sess`, `auth-int` and `userhash` are not supported.

#### Requests that cannot log in

SIP does not allow a challenge for `ACK` or `CANCEL`, and celld sends synthetic requests itself. `verify()` lets them through as `"exempt"`, but anyone can send an `ACK`. A `CANCEL` also reaches `sip()` for an `INVITE` that was just refused or is still being checked. So use an exempt request only for a call that was let in, and never let it create a Durable Object.

Our tag in the call can show that without a lookup:

1. After the login, set `request.toTag` to a random part and an HMAC over that part and the Call-ID.
2. Send the tag in a `100` before the first use of a Durable Object. If that rejects, the caller has already cancelled: stop there.

   ```js
   const To = `${request.headers.get("To")};tag=${request.toTag}`;
   await request.reply(100, "Trying", { To });
   ```

3. For an exempt request, or one with a tag in `To`, check the HMAC in `request.toTag`. An `ACK` or `BYE` from the caller carries the tag. A `CANCEL` does not, but celld adds the one it saw in the responses.

For a call that celld places, use such a tag in `From`, and the requests of the other side carry it too.

The tag also stands in for a login within the call, so a `BYE` or a re-`INVITE` needs no second one. Someone who can read unencrypted SIP on the way can copy it. The HMAC shows only that some login was let in with this Call-ID, so also compare the tag with the one stored for the call when users must not reach each other's calls. [`examples/sip-common/auth.js`](../../examples/sip-common/auth.js) has the login, the tag, accounts and dial rules, but not that comparison.

#### Replays

Without a `replayStore`, whoever can read a login on the way can use it again from the same IP address until the nonce expires. A store refuses that:

- `check({ nonce, nc, username, expiresAt })` returns whether `nc` is higher than any count seen with this nonce. May be async. It is called only after the password was right.
- `createNonceCounter(ctx.storage, { maxPerUser })` is such a store in the SQL storage of a Durable Object. A user can have 1000 unexpired nonces by default. Beyond that, their logins are refused until some expire.

The object with the counter must be the same for all requests of a user, so expose `check()` as a method of one object:

```js
export class Registrar extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.nonces = createNonceCounter(ctx.storage);
  }
  checkNonce(use) {
    return this.nonces.check(use);
  }
}

// In the Worker
replayStore: { check: (use) => env.REGISTRAR.getByName("global").checkNonce(use) },
```

#### `computeDigestHa1({ username, realm, password, algorithm })`

Returns the HA1 to store for a user, for `"SHA-256"` (the default) or `"MD5"`. Within its realm an HA1 is as good as the password, so protect it as one.

#### `buildDigestAuthHeader({ challengeHeader, username, password, method, uri })`

Returns the credentials for a challenge, for code that does not use the `auth` option of `send()`. `challengeHeader` is one header value or an array of them, and the choice is the same as in `send()`. `nc` and `cnonce` are optional, for a nonce that is used again. Returns `null` without a digest challenge.

### Handlers

#### `sip(request, env, ctx)`

Workers and Durable Objects can export a `sip` handler:

- `request`: the inbound `SipRequest`. `request.peer` says who sent it: `transport`, `remoteAddress`, `localAddress`, `address`, `port`, and `trusted`, which is `true` for the networks in `CELLD_SIP_TRUSTED`.
- `env`: worker environment bindings.
- `ctx`: execution context (provides `ctx.waitUntil(promise)`).
- Return value:
  - A `SipResponse` object (sends immediate response).
  - `null` or `undefined` (if the request was answered via `request.respond()` or `request.reply()`).

#### Calls that end early

celld answers a `CANCEL` with `200` and the `INVITE` with `487`, and then passes the `CANCEL` to `sip()` so the application can stop its work. When a call ends without a request from the peer, celld passes a request of its own, with `request.synthetic` set and a `Reason` header:

| Event | Peer receives | `sip()` receives |
| --- | --- | --- |
| The caller cancels | `200`, and `487` for the `INVITE` | the `CANCEL` |
| The call rings for too long | `408` | a synthetic `CANCEL` |
| No `ACK` arrives within 32 seconds of a 2xx | `BYE` | a synthetic `BYE` |
| The handler returns a 2xx after the caller cancelled or the ringing expired | nothing more | a synthetic `BYE` |

Return values for these requests are ignored. The same cleanup code can serve real and synthetic requests.

A `CANCEL` whose `To` header has a tag ends a re-`INVITE`, not the call: `SipUri.parse(request.headers.get("To"))?.tag`. celld answers a `CANCEL` that matches no pending `INVITE` with `481` and does not pass it on.

An inbound `INVITE` has 32 seconds to get its first 101-199 response from the application. After that it may ring for 180 seconds, restarted by each further one, up to `CELLD_SIP_MAX_RING_S` in total. celld repeats the last one every 60 seconds so that proxies on the path keep the call. A handler that waits longer than `CELLD_HANDLER_BUDGET_S` for the call to be answered is stopped, so raise that limit too for longer ringing.

celld answers some requests without calling `sip()`: `420` when `Require` names an extension celld does not have, such as `100rel`, and `503` when no application is ready.

#### Durable Object RPC (`stub.sip`)

A Durable Object stub exposes `stub.sip(request)` to dispatch SIP requests directly to a target cell:

```js
const id = env.ROOMS.idFromName(roomId);
const stub = env.ROOMS.get(id);
const response = await stub.sip(request);
```

## Architecture

```
Peer (UDP/TCP :5060, TLS :5061)
         │
         ▼
[celld node-level listener]
         │
         ▼
[logic/sip: framing & datagram gate]
         │
         ▼
[logic/sip_admission: networks and limits per source]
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
- The default address is `127.0.0.1:5060`, on both TCP and UDP. Nothing outside the machine can reach it.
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

### More than one node

Phones and carriers must reach each node directly. Give each node a public address of its own, set it in `CELLD_SIP_ADVERTISE_ADDR`, and list the nodes in DNS: `SRV` records, or several `A` records. A load balancer in front of SIP is not supported. The retransmissions, `CANCEL`, `ACK` and `BYE` of a call have to reach the node that has the call, and a phone behind a NAT accepts packets only from the address it registered with.

The application can run anywhere. When a Durable Object on another node answers a request, now or later, the answer goes back over the internal network to the node that received the request, and leaves from there. `respond()` rejects if that node restarted in the meantime. During a rolling upgrade, it also rejects when the other node runs a version without this feature.

Verify logins in the Worker, before you call a Durable Object. The node that received the request counts failed logins against their source, and it does not hear of those that another node checked.

### Stopping a node

By default a node that is told to stop drops its calls. Set `CELLD_SIP_DRAIN_MAX_S` to let them finish first, and give the process manager more time than that before it kills the process:

| Part of the stop | Longest time |
| --- | --- |
| Calls finish | `CELLD_SIP_DRAIN_MAX_S` |
| Applications hang up on the calls that are left | 5 seconds |
| Cells are handed over and the process ends | `CELLD_SHUTDOWN_TOTAL_MS` |

While calls finish, the health check fails, new `INVITE`, `REGISTER` and `OPTIONS` requests get `503`, and requests inside a call work as usual. The node goes on as soon as no `INVITE` is unanswered in either direction and no media session is open, and gives the last `BYE` and the last answers up to 5 seconds to be confirmed. At the limit, calls that still ring get `503` and the application a synthetic `CANCEL`, and each open media session gets a [`draining` event](./media.md#mediasession) so that the application can send `BYE`. Close the media session after the `BYE` was answered, not at the same time, because the node may stop once no session is open. A second stop signal skips the wait.

**celld does not wait for an answered call whose audio does not pass through this node**, because it cannot tell that the call is still up. Nothing plays or breaks on this node then, but the `BYE` of such a call finds the node gone.

### Metrics

`GET /metrics` on the internal listener has these numbers for Prometheus, next to those of the [audio](./media.md#metrics). `/state` has some of them as JSON. No label tells who called or which call it was.

| Metric | Meaning |
| --- | --- |
| `celld_sip_calls_total{direction,result}` | First `INVITE`s by how they ended. `result` is `answered`, `busy`, `cancelled`, `no_answer`, `not_found`, `declined`, `redirected`, `refused`, `challenged` (asked to log in first), `unavailable` (`503`), `server_error`, or, for outbound calls that no server took, `failed` |
| `celld_sip_call_setup_seconds{direction}` | Histogram of the time from the `INVITE` until the call rings or is answered |
| `celld_sip_logins_total{result}` | Logins that `verify()` checked, `passed` or `failed` |
| `celld_sip_messages_dropped_total{reason}` | Messages turned away: `denied`, `rate_limited`, `queue_full`, `transactions_full`, `dispatches_full`, `connections_full`, `malformed` |
| `celld_sip_active_calls` | Answered calls. One that this node passes on counts twice |
| `celld_sip_transactions`, `celld_sip_dispatches`, `celld_sip_connections` | What the limits below apply to |
| `celld_sip_sources` | Addresses that have a limit of their own at the moment |
| `celld_sip_draining` | `1` while the node waits for its calls before it stops |

Watch for calls that end `unavailable`, `server_error` or `failed`, for failed logins that jump, and for `transactions_full` or `dispatches_full`. An inbound call refused at a limit is in the last two only.

## On the open internet

A public SIP port is scanned and attacked within hours. Before you open one:

1. Authenticate every request that is not from a trusted network.
2. List the networks of your carriers in `CELLD_SIP_TRUSTED`. A busy trunk sends more from one address than the limit per source allows.
3. Prefer TLS for trunks and phones.
4. Set `CELLD_SIP_ADVERTISE_ADDR` to the public address of the node.
5. Set `CELLD_SIP_DRAIN_MAX_S`, so that a restart does not cut calls off. See [Stopping a node](#stopping-a-node).

### Limits

celld checks the source of each message before it parses it.

- A network in `CELLD_SIP_DENY` is refused. If `CELLD_SIP_ALLOW` is set, so is every network that is in neither that list nor `CELLD_SIP_TRUSTED`.
- One source may send `CELLD_SIP_SOURCE_RATE` messages per second, and twice that in a burst. IPv6 addresses count by their /64. Excess datagrams are dropped, and a connection is read more slowly. Failed logins cost extra.
- The node as a whole holds at most `CELLD_SIP_MAX_TRANSACTIONS` transactions, `CELLD_SIP_MAX_DISPATCHES` running handlers and `CELLD_SIP_MAX_CONNECTIONS` connections. A large request counts as several transactions. The last quarter of each is kept for trusted networks. Sources that logged in within the last hour, and requests inside an answered call, also get the last quarter of the first two.

A flood can invent a new source address for each UDP packet, so celld does not answer datagrams from unknown sources that it has no room for. Known sources, and peers on TCP or TLS, get a `503`.

A UDP transaction stays open for 32 seconds after it ends, so 65,536 transactions allow about 1,000 calls per second of one `INVITE` and one `BYE` each. Under a flood they take a few hundred MB of memory. Lower `CELLD_SIP_MAX_TRANSACTIONS` on a small machine.

[`/metrics`](#metrics) shows how close the node is to these limits, and what it dropped.

A malformed request does not reach the application. That is one without a `Via`, `From`, `To`, `Call-ID` or `CSeq` that fits, with two of the last four, or with a wrong `Content-Length`. celld answers `400` where it answers `503` above, and counts it as `malformed`.

### Before launch

celld is tested with SIPp and with test phones on one machine. Before you depend on it for real calls:

1. Run the [conformance, flood and fleet checks](../../examples/sip-load-test/README.md) on your hardware.
2. Run twice your busiest hour for 24 hours. Memory, `celld_media_ports_in_use` and open file descriptors must stay flat.
3. Have someone else review the security of your SIP and audio setup, and of celld.
4. Test with your carrier and at least two kinds of phone, behind a NAT too, with hold and transfer.
5. Start with a few numbers, alerts on the [metrics](#metrics), and a spending limit with the carrier.

### What `trusted` means over UDP

`CELLD_SIP_TRUSTED` goes by the source address. Over TCP and TLS nobody can fake that. Over UDP anyone can, unless the network in front of the node drops packets that arrive from outside with your carrier's addresses. If you cannot be sure that it does, use TLS for the trunk, or have the application require credentials from UDP peers as well.

### TLS

Set `CELLD_SIP_TLS_ADDR`, `CELLD_SIP_TLS_CERT` and `CELLD_SIP_TLS_KEY` together. celld reads the files again every 30 seconds and uses a new certificate for new connections. If the files are missing or do not match, it logs a warning and keeps the old one.

Connections close when a message takes more than 10 seconds to arrive, and after 15 minutes without one. A source that logged in gets 4 hours, and a trusted one is never cut off.

Give a peer on TCP or TLS a `Contact` that names its transport, as in `<sip:me@pbx.example.com:5061;transport=tls>`. Without that it may send the next request of the call over UDP. `request.peer` has both parts, `localAddress` and `transport`.

## Configuration

| CLI Flag | Environment Variable | Purpose |
| --- | --- | --- |
| `--sip-listen IP:PORT` | `CELLD_SIP_ADDR` | SIP listener address for TCP and UDP (default: `127.0.0.1:5060`) |
| `--sip-udp-listen IP:PORT` | `CELLD_SIP_UDP_ADDR` | UDP listeners, if they differ. Repeat the flag, or separate addresses with commas |
| `--sip-tcp-listen IP:PORT` | `CELLD_SIP_TCP_ADDR` | TCP listener, if it differs |
| | `CELLD_SIP_TLS_ADDR` | TLS listener, usually on port 5061 (default: none) |
| | `CELLD_SIP_TLS_CERT`, `CELLD_SIP_TLS_KEY` | PEM files with the certificate chain and private key of the TLS listener |
| | `CELLD_SIP_TLS_CA` | PEM file with certificates to trust for outbound TLS, besides the public ones |
| `--sip-advertise HOST[:PORT]` | `CELLD_SIP_ADVERTISE_ADDR` | Address given to peers in `Via` and `request.peer.localAddress`. Set it when peers reach celld through a different address than the bound one. Without it, a wildcard listener uses the local address that reaches each peer. The port is that of UDP and TCP; TLS uses the port of its listener |
| | `CELLD_SIP_MAX_RING_S` | Longest time an inbound call may ring, in seconds (default: `600`) |
| | `CELLD_SIP_TRUSTED` | Networks, such as `192.0.2.0/24,2001:db8::/32`, that skip the limits per source and have `request.peer.trusted` set |
| | `CELLD_SIP_ALLOW` | If set, only these networks and the trusted ones may send SIP |
| | `CELLD_SIP_DENY` | Networks that may never send SIP |
| | `CELLD_SIP_SOURCE_RATE` | Messages per second from one source (default: `100`) |
| | `CELLD_SIP_MAX_TRANSACTIONS` | Open inbound transactions (default: `65536`) |
| | `CELLD_SIP_MAX_DISPATCHES` | `sip()` handlers running at once (default: `4096`) |
| | `CELLD_SIP_MAX_CONNECTIONS` | Inbound TCP and TLS connections (default: `4096`) |
| | `CELLD_SIP_MAX_CONNECTIONS_PER_IP` | The same from one address (default: `64`) |
| | `CELLD_SIP_DRAIN_MAX_S` | How long a stopping node waits for its calls, in seconds (default: `0`, with a warning at startup) |
| `--no-sip` | `CELLD_NO_SIP=1` | Disable SIP listener |

## Real-Time Media (RTP / SRTP)

For audio media streams (`ArrayBuffer` Web Streams), SDP offer/answer negotiation, SRTP, DTMF, and B2BUA fast-path bridging alongside `celld:sip`, see [Real-Time Media (`celld:media`)](media.md).
