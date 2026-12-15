# SIP + Media Echo Example

Demonstrates a stateful SIP call session backed by a Durable Object and `celld:media`:

- Answers `REGISTER` and `OPTIONS` (`Allow: INVITE, ACK, CANCEL, BYE, OPTIONS, REGISTER`) so SIP softphones can register and call `sip:echo@127.0.0.1:5060`.
- Routes `INVITE`, `ACK`, `CANCEL`, and `BYE` requests by `Call-ID` to a `MediaCall` Durable Object.
- Negotiates SDP offer/answer (PCMU/PCMA, optional SRTP) via `media.acceptOffer()`.
- Streams inbound 16 kHz PCM `ArrayBuffer` frames (configured via `READ_FRAME_MS` in `wrangler.jsonc`, defaulting to 100 ms) from `media.readable` back to `media.writable`.
- Handles RFC 4733 DTMF barge-in (`#` calls `media.clearOutput()`).
- Inspects live RTP statistics via `GET /?callId=<Call-ID>`.

## Running Locally

From the repository root:

```sh
cargo build --profile lab --locked -p celld

CELLD_SIP_ADDR=127.0.0.1:5060 \
CELLD_MEDIA_LISTEN_ADDR=0.0.0.0 \
CELLD_MEDIA_PORT_RANGE=20000-20100 \
./target/lab/celld dev --logs examples/sip-media-echo
```

Dial `sip:echo@127.0.0.1:5060` from a SIP client (e.g., GNOME Calls or Linphone), speak to hear echoed audio, press `#` for DTMF barge-in, and inspect live RTP counters at:

```sh
curl "http://127.0.0.1:9876/?callId=<Call-ID>"
```
