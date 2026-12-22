# SIP Call Forward Example (Stateful B2BUA)

This example implements a stateful SIP Back-to-Back User Agent (B2BUA) using `celld`'s native `celld:sip` module and Durable Objects. It accepts inbound calls from a SIP phone or `sipp`, forwards them to a downstream SIP server (such as a local Asterisk echo server), passes SDP offers and answers through verbatim so RTP audio flows directly peer-to-peer, and supports SIP Digest authentication (`401` / `407`) as well as bidirectional `BYE`, re-`INVITE`, and `INFO` (DTMF).

The caller hears the target's own ringing, because `180` and `183` responses are passed on. When the caller hangs up first, the target's phone stops ringing. Each leg is a `SipDialog`, saved in the Durable Object so the call outlives an eviction.

## Configuration

Callers have to log in. For local use, copy the public development accounts (see [Logins](../sip-common/README.md)):

```sh
cp ../sip-common/.dev.vars.example .dev.vars
```

A caller logs in to this Worker, and the Worker logs in to the target with its own credentials. A caller's credentials are never passed on, and a target that refuses ours shows up as `502`. The number that the caller dials reaches the target only if that caller may dial it, so give each user a `dial` list when the target can reach the phone network.

Variables can be set in `wrangler.jsonc` or in a local `.dev.vars` file for `celld dev`:

- `FORWARD_TARGET` (default: `127.0.0.1:5060`): Host/port (preserves the dialed user, e.g. `sip:601@127.0.0.1:5062` forwards to `sip:601@127.0.0.1:5060`) or full SIP URI (`sip:echo@127.0.0.1:5060`) to rewrite the target user. With `SIP_OPEN_FOR_TESTING=true`, a caller can choose another one in the `X-Forward-Target` SIP header.
- `FORWARD_TRANSPORT` (optional): Force `"udp"` or `"tcp"` for the outbound B-leg. When empty, `celld:sip` follows RFC 3261 §18.1.1 (UDP up to 1300 bytes, TCP above).
- `FORWARD_USER` / `FORWARD_PASSWORD` (optional): Credentials used for outbound B-leg `From` identity and automatic SIP Digest (`MD5` / `SHA-256`) authentication if the downstream server replies with `401` or `407`.
- `SIP_CONTACT_HOST` (optional): Overrides the host/port advertised in `Contact` headers (defaults to the listener that the caller used). Set it when the caller and the target use different transports, because their ports differ.

## Running Locally Alongside a Port-5060 Echo Server

If your downstream SIP/echo server is already listening on port `5060`, start `celld dev` on another SIP port (such as `5062`):

```sh
CELLD_SIP_ADDR=127.0.0.1:5062 celld dev . --logs
```

By default, `celld dev` serves:
- **SIP**: `127.0.0.1:5062` (UDP and TCP)
- **HTTP**: `127.0.0.1:9876`

## Testing with a SIP Phone or SIPp

Register your softphone at `127.0.0.1:5062` as `alice` with the password `alice-dev-only`, and dial your echo extension (for example `601`). For `sipp`, whose built-in scenario cannot log in, set `SIP_OPEN_FOR_TESTING=true` in `.dev.vars` first:

```sh
sipp 127.0.0.1:5062 -sn uac -s 601 -m 1 -d 1500
```

`OPTIONS` keepalives get `200 OK`, and so does a `REGISTER` after a login for the user's own address, so softphones that require registration work.

## Inspecting Calls via HTTP

```sh
curl http://127.0.0.1:9876/
curl http://127.0.0.1:9876/calls
curl http://127.0.0.1:9876/calls/<Call-ID>
```
