# Carrier AI Front Desk & Back-Office Worker (`sip-front-desk`)

A carrier-sellable, multi-tenant VoIP product running on `celld` that attaches an AI Front Desk & Back-Office Worker to any customer DID:

- **Multi-Tenant DID Routing (`TenantRegistry` DO + SQLite):** Carriers provision DIDs (`sip:acme@...`, `sip:+15551234567@...`) with per-tenant voices, prompts, Fly.io Sprite names, human transfer targets, and durable CDR/transcript/tool audit logs.
- **Real-Time Voice + Live Tool Calling (`celld:media` + Gemini Live API):** Terminates SIP/RTP/SRTP at 24 kHz PCM, streams bidirectional audio to Gemini Live (`BidiGenerateContent`), supports server-side VAD and DTMF `#` barge-in, and executes live `toolCall` / `toolResponse` rounds mid-call.
- **Per-Tenant Back-Office Execution (Fly.io Sprites):** Executes real Python/Node scripts (`lookup_order`, `create_ticket`, `generate_quote`, or custom commands) inside each customer's persistent, scale-to-zero Firecracker microVM via `https://api.sprites.dev/v1/sprites/{name}/exec`, with **checkpoint & restore** controls.
  - When `SPRITES_TOKEN` is unset, automatically runs in **local simulated mode** (backed by SQLite in `TenantRegistry`) so you can test every workflow locally with `celld dev`.
- **Warm Human SIP Transfer (`celld:sip` + `celld:media` `bridge()`):** When Gemini calls `transfer_to_human` (or the caller presses DTMF `0`), the Call DO places an outbound SIP `INVITE` with `X-AI-Summary`, negotiates SDP, tears down the Gemini WebSocket, and hands both media legs to `celld:media`'s Rust fast-path `bridge()`.

## Configuration

Callers have to log in. The first command copies public development accounts, such as `alice` with the password `alice-dev-only` (see [Logins](../sip-common/README.md)).

Create `.dev.vars` inside `examples/sip-front-desk/`:

```sh
cp examples/sip-common/.dev.vars.example examples/sip-front-desk/.dev.vars
cat <<'EOF' >> examples/sip-front-desk/.dev.vars
GEMINI_API_KEY=AIza...
# Optional: omit to use the built-in local SQLite Sprite simulator
SPRITES_TOKEN=your-fly-sprites-token
EOF
```

For calls from a carrier trunk, list its addresses as trusted sources of the node and its DIDs in `SIP_TRUNK_DIAL`. The dashboard and its API have no login, and can change where calls are transferred, so keep the HTTP port private.

## Running Locally

From the repository root:

```sh
cargo build --profile lab --locked -p celld

CELLD_SIP_ADDR=127.0.0.1:5060 \
CELLD_MEDIA_LISTEN_ADDR=0.0.0.0 \
CELLD_MEDIA_PORT_RANGE=20000-20100 \
./target/lab/celld dev --logs examples/sip-front-desk
```

1. Open the Carrier Portal Dashboard at `http://127.0.0.1:9876/`.
2. Click **Seed Back-Office Tools** (if using a live Fly.io Sprite) or test `lookup_order(1042)` / `generate_quote(25)` directly from the dashboard.
3. Dial `sip:acme@127.0.0.1:5060` from a SIP client (e.g., Linphone or GNOME Calls):
   - Ask about order `1042`, `1043`, or `1044`, open a support ticket, or request a seat quote.
   - Press `#` to barge in, or press `0` / ask for a human specialist to trigger a warm SIP transfer to `transferUri`.

### Testing Warm SIP Transfer Locally

To test the human handoff leg locally, start `examples/sip-media-echo` on port `5070` in a second terminal, with `SIP_OPEN_FOR_TESTING=true` in its `.dev.vars` or with `transferUser` and `transferPassword` set for the tenant:

```sh
CELLD_SIP_ADDR=127.0.0.1:5070 \
CELLD_MEDIA_LISTEN_ADDR=0.0.0.0 \
CELLD_MEDIA_PORT_RANGE=20200-20300 \
./target/lab/celld dev --port 9877 --logs examples/sip-media-echo
```

The default `acme` tenant is pre-configured with `transferUri: "sip:echo@127.0.0.1:5070"`, so transferring bridges your call directly to the echo server in Rust.
