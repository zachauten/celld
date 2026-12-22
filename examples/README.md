# Examples

These small Wrangler projects demonstrate the Workers platform that `celld`
supports, one service or API at a time:

- `hello/` — a stateless Worker `fetch` handler
- `webapi/` — common Web Platform APIs
- `static-assets/` — an asset-only website with headers and redirects
- `counter/` — a SQLite-backed Durable Object
- `vectordb/` — nearest-color search with a per-object `vec0` index
- `d1/` — a guestbook on a D1 database
- `r2/` — object reads, writes, and deletes on an R2 bucket
- `kv/` — key reads, writes, and deletes in a KV namespace
- `queues/` — a producer and a consumer, with retries and a dead-letter queue
- `async/` — a timer and asynchronous Durable Object storage
- `body/` — request and response bodies
- `router/` — Worker-to-Durable-Object routing
- `wsecho/` — WebSocket echo with hibernation
- `wsclient/` — outbound WebSocket client from a Durable Object
- `alarm/` — a Durable Object alarm handler
- `cron/` — a cron trigger that logs each tick
- `workflow/` — a Workflow that builds a report in one durable step
- `rpc/` — Durable Object method calls through JS RPC
- `dynamic-worker-tails/` — a runtime-loaded Worker with a Tail Worker
- `facets/` — a Durable Object facet over a class the Worker Loader starts
- `container/` — a Durable Object that supervises a container with
  `@cloudflare/containers`; needs `npm install` and a Docker or Podman CLI
- `sandbox/` — the Cloudflare Sandbox SDK: commands, files, and processes
  in a container per sandbox; needs `npm install` and a Docker or Podman CLI
- `pi/` — the PiHarness agent loop in a Durable Object
- `opencode/` — the OpenCode Workerd SDK in a Durable Object
- `python/` — a Python Worker that summarizes HTML with a vendored package;
  needs `uv run pywrangler sync` first (see [Python Workers](../docs/services/workers.md#python-workers))
- `wasm/` — a Durable Object counter in Rust, compiled to Wasm with
  [workers-rs](https://github.com/cloudflare/workers-rs); needs a build step
  first (see its [README](wasm/README.md))
- `udp-client/` — an outbound UDP client sending and receiving datagrams with
  `cloudflare:sockets`
- `udp-inbound/` — an inbound UDP echo service with `triggers.udp` and a
  `connect(socket, env, ctx)` handler
- `udp-dgram/` — a UDP server virtualized over inbound listeners with
  `node:dgram` and `cloudflare:node`'s `connectHandler`
- `sip-registrar/` — an inbound and outbound SIP registrar/proxy using `celld:sip`,
  `sip(request, env, ctx)` handler, and Durable Object `stub.sip(request)`
- `sip-server/` — a simple SIP UAS server that handles calls (`INVITE` -> `200 OK` -> `ACK` -> `BYE`), tested with SIPp
- `sip-call-forward/` — a stateful SIP B2BUA call forwarder that relays calls, SDP media descriptions, and Digest auth to a downstream SIP server
- `sip-call-state/` — a stateful SIP call session and CDR server backed by Durable Objects and `celld:sip`
- `sip-media-echo/` — a stateful SIP + RTP/SRTP media echo and DTMF barge-in Durable Object using `celld:sip` and `celld:media`
- `sip-gemini-live/` — a stateful SIP voice agent streaming RTP/SRTP audio to and from the Gemini Live API (`BidiGenerateContent` over `WebSocket`) using `celld:sip` and `celld:media`
- `sip-front-desk/` — a multi-tenant carrier AI Front Desk & Back-Office Worker combining `celld:sip`, `celld:media` (`bridge()` warm SIP transfer), Gemini Live API tool calling, and per-tenant Fly.io Sprites microVMs
- `sip-pbx/` — a small PBX on the SIP Durable Object library in `packages/sip`:
  registration, calls between users, a trunk and an echo extension
  (see its [README](sip-pbx/README.md))
- `sip-load-test/` — a self-contained SIPp performance benchmark suite covering 3 core call flows (Call Setup/Teardown, Registration, and B2BUA Outbound Call) across Stateless Worker and Stateful Durable Object modes

Deploy an example from its directory to the same bucket the nodes use:

```sh
celld deploy . --bucket s3://my-cells-bucket
```

The counter example uses the `name` query parameter as the Durable Object
name. It uses `default` when the parameter is absent. Send requests for
different names to demonstrate independent cells:

```sh
curl 'http://127.0.0.1:8080/increment?name=alpha'
curl 'http://127.0.0.1:8080/increment?name=beta'
curl 'http://127.0.0.1:8080/increment?name=alpha'
```

A fleet can place the named cells on different nodes, and each cell keeps an
independent counter.

They are examples, not the complete compatibility test suite.
