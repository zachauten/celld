# Real-Time Media (RTP / SRTP)

`celld` provides native, 100% pure-Rust real-time audio media support for Workers and Durable Objects via the `celld:media` built-in module, backed by `rtp-engine`.

Media streams are exposed directly as standard Web Streams over `ArrayBuffer`:
- `session.readable`: `ReadableStream<ArrayBuffer>` yielding exact audio frames (never coalesced).
- `session.writable`: `WritableStream<ArrayBuffer | ArrayBufferView>` accepting PCM or encoded payloads, segmented and paced in Rust.

## Example

See [sip-media-echo](../../examples/sip-media-echo) for a complete SIP + Durable Object media echo and DTMF barge-in server, or [sip-gemini-live](../../examples/sip-gemini-live) for a bidirectional SIP voice agent streaming audio to and from the Gemini Live API over `WebSocket`.

```js
import { DurableObject } from "cloudflare:workers";
import { createMediaSession } from "celld:media";

export class VoiceSession extends DurableObject {
  media = null;

  async sip(request) {
    if (request.method === "INVITE") {
      const media = await createMediaSession({
        codecs: ["pcmu", "pcma"],
        format: "pcm_s16le",
        sampleRate: 16000,
        srtp: "optional",
      });
      const answerSdp = await media.acceptOffer(await request.text(), {
        signalingAddress: request.peer.remoteAddress, // hear callers behind a NAT
      });
      this.media = media;

      media.addEventListener("dtmf", (ev) => {
        if (ev.digit === "#") media.clearOutput(); // barge-in
      });

      this.ctx.waitUntil((async () => {
        const writer = media.writable.getWriter();
        for await (const frame of media.readable) {
          // `frame` is an ArrayBuffer (20ms of 16kHz s16le = 640 bytes)
          await writer.write(frame);
        }
      })());

      return request.createResponse(200, "OK", {
        "Content-Type": "application/sdp",
      }, answerSdp);
    }

    if (request.method === "BYE") {
      await this.media?.close();
      this.media = null;
      return request.createResponse(200, "OK");
    }

    return request.createResponse(405, "Method Not Allowed");
  }
}
```

## API (`celld:media`)

```js
import {
  createMediaSession,
  bridge,
  parseSdp,
  readFrames,
  MediaSession,
  MediaBridge,
  MediaOutputQueue,
  UnsupportedMediaError,
} from "celld:media";
```

### `createMediaSession(options?)`

Creates and binds a headless RTP/SRTP `MediaSession` and returns `Promise<MediaSession>`.

Options:
- `remote`: `"ip:port"` or `{ hostname, port }` (optional when using SDP offer/answer).
- `codec` / `codecs`: `"pcmu"` | `"pcma"` (default `["pcmu", "pcma"]`).
- `format`: `"pcm_s16le"` (default), `"pcm_f32le"`, or `"encoded"`.
- `sampleRate`: PCM sample rate in Hz (`8000`–`96000`, default `8000`). When different from the wire codec rate (`8000` Hz), Rust resamples transparently.
- `readSampleRate`: optional inbound PCM sample rate in Hz (`8000`–`96000`, defaults to `sampleRate`). Useful for asymmetric voice AI APIs (e.g., `16000` Hz STT/model input).
- `writeSampleRate`: optional outbound PCM sample rate in Hz (`8000`–`96000`, defaults to `sampleRate`). Useful for asymmetric voice AI APIs (e.g., `24000` Hz TTS/model output).
- `ptimeMs`: packetization interval in ms (`10`, `20`, `30`, `40`, or `60`; default `20`).
- `readFrameMs`: PCM read batching interval in ms (must be a multiple of `ptimeMs` between `ptimeMs` and `1000`; default `ptimeMs`). Accumulates decoded PCM in Rust before resampling and waking `session.readable` (and flushes trailing samples on silence gaps or `close()`). Only supported for PCM formats (`pcm_s16le`, `pcm_f32le`).
- `direction`: `"sendrecv"` (default), `"sendonly"`, `"recvonly"`, or `"inactive"`.
- `srtp`: `"disabled"` (default), `"optional"`, `"required"`, or `{ mode, suite, localKey, remoteKey }`. Supports `AES_CM_128_HMAC_SHA1_80` (RFC 3711 / RFC 4568 SDES). See [SRTP keys](#srtp-keys).
- `symmetricRtp`: boolean (default `true`). Sends audio to the address the peer's RTP comes from. When `false`, audio always goes to the SDP address, and the peer may send from any port on that host. See [Who is heard](#who-is-heard).
- `allowAnySource`: boolean (default `false`). Lets the first RTP packet from any address claim the call. See the warning in [Who is heard](#who-is-heard).
- `rtcpMux`: boolean (default `true`). Multiplexes RTCP on the RTP port (RFC 5761); `false` binds an even/odd port pair when using `CELLD_MEDIA_PORT_RANGE`.
- `dtmfPayloadType`: RFC 4733 payload type (default `101`, or `null` to disable).
- `jitterBuffer`: `{ mode?: "adaptive" | "fixed" | "none", minMs?: number, maxMs?: number }`.
- `maxInboundBufferedMs`: bounded drop-oldest inbound ring buffer (default `400` ms).
- `maxOutboundBufferedMs`: bounded outbound playout FIFO before `WritableStream` backpressure (default `2000` ms).
- `idleTimeoutMs`: automatic close timeout when no RTP/RTCP arrives from the peer (`0` disables; default `60000` ms). Outbound writes alone do not reset the watchdog.
- `holdTimeoutMs`: replaces `idleTimeoutMs` while the call is on hold (default 30 minutes; `0` disables, and so does `idleTimeoutMs: 0` unless this is set). A call is on hold when the peer's SDP says `sendonly`, `recvonly`, `inactive` or `c=0.0.0.0`, or when the session's own direction does not receive.
- `comfortSilence`: boolean (default `false`). When `false`, silence gaps do not transmit packets and resume with an RFC 3550 talkspurt marker bit.

Inbound jitter buffering drains up to 8 packets per pacer tick to assemble `ptimeMs` output frames cleanly (supporting sub-ptime streams such as `10 ms` G.711 packets at `100 pkt/s` as well as larger packetizations), caps consecutive PLC silence synthesis frames at `5` across silence/DTX gaps, and resyncs to the newest buffered packets on overflow.

### `MediaSession`

Properties:
- `id`, `localAddress`, `localIp`, `localPort`, `rtcpPort`, `remoteAddress`
- `codec`, `format`, `sampleRate`, `readSampleRate`, `writeSampleRate`, `ptimeMs`, `readFrameMs`, `direction`, `srtpActive`, `rtcpMux`, `dtmfPayloadType`
- `closed`: `Promise<void>`
- `readable`: `ReadableStream<ArrayBuffer>`
- `writable`: `WritableStream<ArrayBuffer | ArrayBufferView>`

Methods:
- `createOffer(options?)`: builds an SDP offer string.
- `acceptOffer(offerSdp, { signalingAddress? })`: negotiates codec/SRTP/direction/RTCP-mux, configures remote, and returns `Promise<string>` answer SDP. `signalingAddress` is where the SIP message came from, as `"ip:port"`, `"[v6]:port"`, or a bare IP; pass `request.peer.remoteAddress`. Without it, the address from the previous negotiation still applies. A malformed address rejects and changes nothing. The answer covers every `m=` line: the first audio line that works is accepted and the others are refused with port 0. See [Refusing a call](#refusing-a-call).
- `applyAnswer(answerSdp, { signalingAddress? })`: negotiates and applies a peer's SDP answer. Pass `response.peer.remoteAddress` from the response that carried it.
- `update(patch)`: mid-call updates (`{ remote, codec, direction, srtp }`).
- `setMuted(muted)`, `setDirection(direction)`
- `clearOutput()`: immediately discards queued outbound audio in Rust (for conversational AI barge-in).
- `sendDtmf(digits, { durationMs?, gapMs?, volume? })`: sends RFC 4733 telephone-event digits (`0-9`, `*`, `#`, `A-D`).
- `getStats()`: returns packet/byte/loss/jitter counters and buffer depth.
- `createOutputQueue(options?)`: creates a `MediaOutputQueue` bound to `session.writable` for non-blocking `enqueue(chunk)`, epoch-fenced barge-in via `interrupt()`, and clean stream lock release via `await queue.detach()` (useful before calling `bridge()`).
- `readFrames(onFrame, { signal? })`: reads inbound frames from `session.readable` until `signal` aborts or the session closes, automatically canceling and releasing the reader lock.
- `close()`: sends RTCP BYE, releases sockets/ports, and closes streams.

Events (`EventTarget`):
- `"dtmf"`: `{ digit, durationMs, volume }`
- `"remotechange"`: `{ remoteAddress }`
- `"rtcp"`: `{ packetsLost, jitterMs }`
- `"rtcpbye"`: `{ ssrc }`. The peer sent an RTCP BYE for the stream it is sending. It fires once per SSRC and does **not** close the session, because a transfer or a new stream can also cause it and plain RTCP can be forged. End the call when SIP says so (`BYE`), and let `idleTimeoutMs` cover a peer that vanished.
- `"error"`: `{ message }`
- `"draining"`: the node stops in 5 seconds, and the call is still up. Send `BYE` now: `ctx.waitUntil(dialog.bye())`. It comes only when `CELLD_SIP_DRAIN_MAX_S` is set. See [Stopping a node](./sip.md#stopping-a-node).
- `"close"`: `{ reason }`, such as `"idle_timeout"` or `"hold_timeout"`

Events arrive only while the event that created the session is still open. Reading the audio in `ctx.waitUntil()` keeps it open. Without that, as with a bridge, use `ctx.waitUntil(media.closed)`.

### Refusing a call

celld speaks G.711 (PCMU and PCMA) only. When an offer has no audio that the session can use, such as G.729 alone, a switch to T.38 fax, or SRTP that does not match the `srtp` option, `acceptOffer()` rejects with an `UnsupportedMediaError`. Answer with `488`:

```js
let answerSdp;
try {
  answerSdp = await media.acceptOffer(await request.text(), { signalingAddress });
} catch (error) {
  if (isNewCall) await media.close();
  return error.name === "UnsupportedMediaError"
    ? request.createResponse(488, "Not Acceptable Here")
    : request.createResponse(500);
}
```

A refused re-INVITE changes nothing: the call goes on with the media it had, so close the session only when the call is new. Any other error means a malformed SDP or a fault on this node. `applyAnswer()` rejects in the same way, but the peer has already picked up by then, so send `ACK` and then `BYE`.

### Who is heard

A session plays RTP from one source at a time, and with `symmetricRtp` sends its own audio there. The first permitted packet locks that source. Until then, only these are permitted:

- the exact address in the peer's SDP (or `remote`);
- any port on the IP of `signalingAddress`, because a NAT chooses the port;
- any packet that passes SRTP authentication.

A session that knows none of these hears nothing. In particular, media that arrives before `applyAnswer()` is dropped.

Once locked, the source moves only when:

- a new offer, answer, or `update({ remote })` changes the peer's address. Repeating the same address keeps the lock, as does a hold, with or without `c=0.0.0.0`;
- an SRTP-authenticated packet arrives from a new address;
- the locked source has been silent for at least one second, and the same SSRC continues from elsewhere with a plausible sequence number.

After a change of address, the old one cannot claim the call for a second, because packets from it may still be in flight. They are dropped, or played if SRTP authenticates them.

Pass `signalingAddress` whenever callers may be behind a NAT. If a proxy or SBC relays the signalling, its IP is the one permitted, which helps only if it relays the media too.

**`allowAnySource` lets anyone who finds the port take the call**: whoever sends first after the call is set up, or after its address changes, is heard and receives the audio. Use it only for a carrier whose media comes from an address in neither its SDP nor its signalling, and prefer SRTP or a firewall rule.

RTP whose payload type was not negotiated is dropped. Telephone events are heard on the negotiated number.

RTCP counts only when it comes from the locked source: from its RTP address, or without rtcp-mux also from the next port up, the negotiated `a=rtcp` port, or the one other port on that IP that first reported with the peer's SSRC. SRTCP is accepted from any address once it authenticates. Before the lock, RTCP from a permitted source keeps the session of a listen-only peer alive.

Dropped RTP and RTCP never postpone `idleTimeoutMs`, and neither does an RTCP BYE. RTP from the locked stream does, even when its payload type is dropped, because some phones send comfort noise without negotiating it.

An offer with `c=0.0.0.0` puts the call on hold: the session keeps listening, sends nothing, and answers `recvonly` or `inactive`.

### SRTP keys

A re-INVITE that repeats the peer's key keeps its rollover counter, so long calls survive session refreshes, and the answer repeats the session's own key. The answer names the `a=crypto` tag it chose. Each packet is played once: replays, and packets more than 64 behind the newest, are dropped.

A local key that has encrypted anything is never restarted, because that would repeat its keystream. Setting the current `localKey` again changes nothing, and `update()` rejects one that this session used earlier and then replaced. After a spell of plain RTP, the next offer or answer carries a new key.

### Fast-Path `bridge(sessionA, sessionB, options?)`

Connects two `MediaSession` legs directly in Rust without waking JavaScript on every 20 ms frame:
- `mode`: `"auto"` (default), `"passthrough"`, or `"transcode"`.
  - `"passthrough"` (auto-selected when codecs and `ptimeMs` match): unprotects SRTP (if active), rewrites SSRC/sequence/timestamp/PT (including DTMF), protects SRTP (if active), and sends directly on the peer UDP socket.
  - `"transcode"` (auto-selected when codecs differ, e.g. `pcmu` ↔ `pcma`): decodes ingress audio to PCM and pushes directly into the peer's outbound FIFO in Rust.
- `direction`: `"both"` (default), `"a_to_b"`, or `"b_to_a"`.
- `bridge.close()` cleanly detaches the bridge without closing the underlying `MediaSession`s.

### `parseSdp(sdp)`

Parses an SDP offer/answer string into `{ origin, sessionName, connection, audioPort, proto, payloadTypes, rtpmaps, cryptos, ptimeMs, rtcpMux, rtcpPort, direction }`.

## Lifecycle & Guarantees

- **Output Gate (RPO=0):** Opening a remote session, applying SDP, writing audio, sending DTMF, or creating a bridge passes through `Channel::Media` on the cell output gate. Steady-state audio turns with no uncommitted SQLite writes run with zero actor round-trip overhead.
- **Stateless Workers:** Sessions opened in a Worker `fetch` / `sip` handler are bound to the request `IoContext` and closed automatically when the request and its `waitUntil` work finish.
- **Durable Objects:** Sessions opened inside a Durable Object persist across requests (`INVITE` → `ACK` → `BYE`), pin the cell from idle eviction while active, and are closed cleanly if the cell resets, drains, or is evicted. Like outbound WebSockets, active RTP sessions do not migrate across nodes mid-call.

## Metrics

`GET /metrics` on the internal listener has these numbers for Prometheus, next to those of [SIP](./sip.md#metrics):

| Metric | Meaning |
| --- | --- |
| `celld_media_sessions`, `celld_media_sessions_limit` | Open sessions, and `CELLD_MAX_MEDIA_SESSIONS_PER_NODE` |
| `celld_media_ports_in_use`, `celld_media_ports` | How much of `CELLD_MEDIA_PORT_RANGE` is taken. Missing without a range |
| `celld_media_packets_sent_total`, `celld_media_packets_received_total` | RTP packets |
| `celld_media_sessions_closed_total{reason}` | `local` means that the application closed it |
| `celld_media_session_loss_ratio` | Histogram of the part of the inbound packets that was lost, `0` to `1`, one value for each closed session that heard something |
| `celld_media_session_jitter_seconds` | Histogram of the inbound jitter at the end of those sessions |

celld also logs one `media_session_closed` line for each session, with its cell, duration, codec, packets, loss and jitter.

## Configuration

| CLI Flag | Environment Variable | Purpose |
| --- | --- | --- |
| `--media-listen IP` | `CELLD_MEDIA_LISTEN_ADDR` | Local IP to bind RTP/RTCP UDP sockets (default: `0.0.0.0`) |
| `--media-advertise IP` | `CELLD_MEDIA_ADVERTISE_ADDR` | Public/6PN IP placed in SDP `c=`/`o=` lines |
| `--media-port-range START-END` | `CELLD_MEDIA_PORT_RANGE` | Inclusive RTP/RTCP UDP port pool (`1024 <= start <= end <= 65535`) |
| — | `CELLD_MAX_MEDIA_SESSIONS_PER_CELL` | Concurrent media sessions allowed per Durable Object (default: `8`) |
| — | `CELLD_MAX_MEDIA_SESSIONS_PER_NODE` | Node-wide active media session cap (default: `1024`) |

> **SDP Advertise Address:** Unspecified addresses (`0.0.0.0` / `::`) are never emitted into SDP `c=`/`o=` lines. When `CELLD_MEDIA_LISTEN_ADDR` is unspecified and no routable `CELLD_MEDIA_ADVERTISE_ADDR` is set, `celld` automatically probes the OS-routed local interface IP toward the peer's `remoteAddress` during `acceptOffer()` / `applyAnswer()` / `update()` (falling back to `127.0.0.1` / `::1` when no remote is set yet).

## Running Locally

Start the SIP + media echo example with `celld dev`:

```sh
cp examples/sip-common/.dev.vars.example examples/sip-media-echo/.dev.vars
CELLD_SIP_ADDR=127.0.0.1:5060 \
CELLD_MEDIA_LISTEN_ADDR=0.0.0.0 \
CELLD_MEDIA_PORT_RANGE=20000-20100 \
celld dev --logs examples/sip-media-echo
```

Then dial `sip:echo@127.0.0.1:5060` from a SIP client with the user `alice` and the password `alice-dev-only` and inspect live session stats at `http://127.0.0.1:9876/?callId=<Call-ID>`.
