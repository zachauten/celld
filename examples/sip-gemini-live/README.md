# SIP + Gemini Live Voice Agent Example

Demonstrates a stateful SIP voice assistant backed by a Durable Object, `celld:media`, and the Gemini Live API (`BidiGenerateContent` over `WebSocket`):

- Answers `OPTIONS`, and `REGISTER` after a login, so SIP softphones can register and dial `sip:gemini@127.0.0.1:5060`.
- Refuses callers that do not log in, before a Durable Object exists or Gemini is asked.
- Routes `INVITE`, `ACK`, `CANCEL`, and `BYE` requests by `Call-ID` to a `GeminiVoiceCall` Durable Object.
- Negotiates SDP offer/answer (PCMU/PCMA, optional SRTP) via `media.acceptOffer()` at 24 kHz linear PCM.
- Downsamples inbound 24 kHz caller audio frames from `media.readable` to 16 kHz mono PCM (`audio/pcm;rate=16000`) and streams them over `WebSocket` as `realtimeInput.audio` messages.
- Writes Gemini's 24 kHz native audio replies directly into `media.writable` so `celld:media` handles resampling, packetization, and RTP/SRTP pacing back to the caller.
- Handles barge-in from both Gemini server-side VAD (`serverContent.interrupted`) and RFC 4733 DTMF (`#`), flushing queued outbound audio with `media.clearOutput()`.
- Exposes live call state, RTP stats, and conversation transcripts via `GET /?callId=<Call-ID>`.

## Configuration

Callers have to log in. The first command copies public development accounts, such as `alice` with the password `alice-dev-only` (see [Logins](../sip-common/README.md)).

Put your Gemini API key in the same file:

```sh
cp examples/sip-common/.dev.vars.example examples/sip-gemini-live/.dev.vars
echo 'GEMINI_API_KEY=AIza...' >> examples/sip-gemini-live/.dev.vars
```

Optional variables in `examples/sip-gemini-live/wrangler.jsonc`:

- `GEMINI_MODEL`: Gemini Live model name (default: `gemini-2.5-flash-native-audio-preview-12-2025`).
- `GEMINI_VOICE`: Prebuilt voice name (default: `Aoede`).
- `GEMINI_SYSTEM_INSTRUCTION`: System prompt guiding the voice assistant.
- `GEMINI_GREETING`: Initial prompt sent once the Live session completes setup (`setupComplete`); set to `""` to wait for the caller to speak first.

## Running Locally

From the repository root:

```sh
cargo build --profile lab --locked -p celld

CELLD_SIP_ADDR=127.0.0.1:5060 \
CELLD_MEDIA_LISTEN_ADDR=0.0.0.0 \
CELLD_MEDIA_PORT_RANGE=20000-20100 \
./target/lab/celld dev --logs examples/sip-gemini-live
```

Dial `sip:gemini@127.0.0.1:5060` from a SIP client (e.g., GNOME Calls or Linphone) to talk with Gemini. Press `#` at any time to interrupt playback, and inspect live stats and transcripts at:

```sh
curl "http://127.0.0.1:9876/?callId=<Call-ID>"
```
