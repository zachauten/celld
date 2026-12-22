# SIP Call Forward Example (Stateful B2BUA)

This example implements a stateful SIP Back-to-Back User Agent (B2BUA) using `celld`'s native `celld:sip` module and Durable Objects. It accepts inbound calls from a SIP phone or `sipp`, forwards them to a downstream SIP server (such as a local Asterisk echo server), passes SDP offers and answers through verbatim so RTP audio flows directly peer-to-peer, and supports SIP Digest authentication (`401` / `407`) as well as bidirectional `BYE`, re-`INVITE`, and `INFO` (DTMF).

The caller hears the target's own ringing, because `180` and `183` responses are passed on. When the caller hangs up first, the target's phone stops ringing. Each leg is a `SipDialog`, saved in the Durable Object so the call outlives an eviction.

## Configuration

Variables can be set in `wrangler.jsonc` or in a local `.dev.vars` file for `celld dev`:

- `FORWARD_TARGET` (default: `127.0.0.1:5060`): Host/port (preserves the dialed user, e.g. `sip:601@127.0.0.1:5062` forwards to `sip:601@127.0.0.1:5060`) or full SIP URI (`sip:echo@127.0.0.1:5060`) to rewrite the target user. Can also be overridden per call via the `X-Forward-Target` SIP header.
- `FORWARD_TRANSPORT` (optional): Force `"udp"` or `"tcp"` for the outbound B-leg. When empty, `celld:sip` follows RFC 3261 §18.1.1 (UDP up to 1300 bytes, TCP above).
- `FORWARD_USER` / `FORWARD_PASSWORD` (optional): Credentials used for outbound B-leg `From` identity and automatic SIP Digest (`MD5` / `SHA-256`) authentication if the downstream server replies with `401` or `407`.
- `SIP_CONTACT_HOST` (optional): Overrides the host/port advertised in `Contact` headers (defaults to the local SIP listener address).

## Running Locally Alongside a Port-5060 Echo Server

If your downstream SIP/echo server is already listening on port `5060`, start `celld dev` on another SIP port (such as `5062`):

```sh
CELLD_SIP_ADDR=127.0.0.1:5062 celld dev . --logs
```

By default, `celld dev` serves:
- **SIP**: `127.0.0.1:5062` (UDP and TCP)
- **HTTP**: `127.0.0.1:9876`

## Testing with a SIP Phone or SIPp

Point your softphone (or `sipp`) at `127.0.0.1:5062` and dial your echo extension (for example `601`):

```sh
sipp 127.0.0.1:5062 -sn uac -s 601 -m 1 -d 1500
```

Registration (`REGISTER`) and keepalive (`OPTIONS`) requests sent to `127.0.0.1:5062` are answered with `200 OK` so softphones that require registration work out of the box.

## Inspecting Calls via HTTP

```sh
curl http://127.0.0.1:9876/
curl http://127.0.0.1:9876/calls
curl http://127.0.0.1:9876/calls/<Call-ID>
```
