# Deploy `celld` on Fly.io with OpenTofu

This guide deploys a 3-node `celld` fleet on Fly.io (`shared-cpu-4x`, 8 GB RAM per node in `iad`), backed by Cloudflare R2 (`enam`) and a private 4th Fly Machine running `grafana/otel-lgtm` for OTLP traces and logs.

## Architecture

- **Fleet compute (`celld-node`)**: 3 Fly Machines (`shared-cpu-4x`, 8192 MB RAM) in `iad` (Ashburn, VA), each with a 10 GB local NVMe Fly Volume mounted at `/var/lib/celld`.
  - Public HTTPS traffic enters through Fly Proxy on ports `80`/`443` and forwards to `[::]:8080` (`CELLD_TRUST_FORWARDED_HEADERS=1`).
  - Public SIP (`5060` TCP/UDP) and per-node disjoint RTP UDP port ranges (`20000-20003`, `20010-20013`, `20020-20023` by default) are routed via Fly's dedicated `public_v4` IP when `celld_public_udp = true` (\$2.00/mo; set `celld_public_udp = false` to use free `shared_v4` for HTTP-only/6PN-only tests).
  - Internal peer HTTP and operator APIs listen on `[$FLY_PRIVATE_IP]:8081` over Fly's WireGuard-encrypted 6PN IPv6 mesh and are never exposed publicly.
  - Each machine sets `CELLD_NODE=fly-$FLY_MACHINE_ID`, so a restarted machine recovers its own open node log on startup.
- **Observability (`celld-lgtm`)**: 1 private Fly Machine (`shared-cpu-2x`, 4096 MB RAM) running `grafana/otel-lgtm` with a 10 GB Fly Volume mounted at `/data`.
  - No public IP addresses are allocated to the LGTM app.
  - Grafana and the bundled OTel Collector bind to IPv6 (`::`) so `celld` exports OTLP/HTTP traces and logs directly over 6PN to `http://celld-lgtm.internal:4318` every 5 seconds (`CELLD_OTEL_FLUSH_MS=5000`).
- **Object storage (`celld-storage`)**: OpenTofu creates a `Standard` Cloudflare R2 bucket with location hint `enam` and provisions a bucket-scoped `cloudflare_account_token` (`Workers R2 Storage Bucket Item Write`), deriving the S3 Access Key ID and Secret Access Key (`sha256` of the token value) and storing them as Fly app secrets (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`).

## Prerequisites

1. [OpenTofu](https://opentofu.org/docs/intro/install/) `>= 1.8.0`.
2. [`flyctl`](https://fly.io/docs/flyctl/install/) authenticated with Fly.io.
3. [`esbuild`](https://esbuild.github.io) on `PATH` and the `celld` CLI for deploying Worker code.
4. API tokens exported in your shell (or placed in gitignored `deploy/tofu/fly/.env`):
   - **`FLY_API_TOKEN`**: an org token from `fly tokens create org <your-org-slug>`.
   - **`CLOUDFLARE_API_TOKEN`**: a Cloudflare API token with **Workers R2 Storage:Edit** and **Account API Tokens:Edit** permissions.

## Build and push a custom image (for `celld:sip` / `celld:media`)

Examples that use `celld:sip` or `celld:media` (such as `examples/sip-media-echo`) require an image built from this branch rather than upstream `ghcr.io/denoland/celld`:

```sh
tofu -chdir=deploy/tofu/fly init
tofu -chdir=deploy/tofu/fly apply -target=fly_app.celld

fly auth docker
DOCKER_BUILDKIT=1 docker build -f deploy/fly/Dockerfile --target fleet --build-arg CELLD_PROFILE=lab -t registry.fly.io/celld-node:latest .
docker push registry.fly.io/celld-node:latest
```

## Provision the infrastructure

```sh
cd deploy/tofu/fly
cp terraform.tfvars.example terraform.tfvars
```

Edit `terraform.tfvars` with your `fly_org_slug` (note: if your personal org uses the `"personal"` alias, pass your actual Fly org slug such as `"zach-603"` from `fly apps show` or your Fly dashboard URL), `celld_app_name`, `lgtm_app_name`, `r2_bucket_name`, and `cloudflare_account_id`.

Initialize and apply:

```sh
export FLY_API_TOKEN="$(fly tokens create org personal -x 24h)"
export CLOUDFLARE_API_TOKEN="..."

tofu init
tofu apply
```

> **Note:** On the initial apply, `celld_http_health_check` defaults to `false` so Fly Proxy uses a TCP `:8080` check. `celld` returns `503` on `/.well-known/celld/health` until a Worker deployment exists in R2.

## Deploy `examples/sip-media-echo`

The example refuses every call until its login variables are set. Copy its `wrangler.jsonc` to `wrangler.production.jsonc` beside it, add the variables from [Logins](../examples/sip-common/README.md) under `vars`, and keep the copy out of version control.

Export the generated R2 credentials and bucket settings from OpenTofu outputs, then deploy from the repository root:

```sh
export AWS_ACCESS_KEY_ID="$(tofu -chdir=deploy/tofu/fly output -raw r2_access_key_id)"
export AWS_SECRET_ACCESS_KEY="$(tofu -chdir=deploy/tofu/fly output -raw r2_secret_access_key)"
export AWS_REGION=auto
export S3_ENDPOINT="$(tofu -chdir=deploy/tofu/fly output -raw r2_endpoint)"
export CELLD_BUCKET="s3://$(tofu -chdir=deploy/tofu/fly output -raw r2_bucket_name)"

celld deploy --config examples/sip-media-echo/wrangler.production.jsonc \
  --bucket "$CELLD_BUCKET" \
  --endpoint "$S3_ENDPOINT" \
  --region "$AWS_REGION"
```

Verify the fleet health endpoint:

```sh
PUBLIC_URL="$(tofu -chdir=deploy/tofu/fly output -raw celld_public_url)"
curl -i "$PUBLIC_URL/.well-known/celld/health"
```

Once `/.well-known/celld/health` returns `200 {"ok":true}`, set `celld_http_health_check = true` in `terraform.tfvars` and run `tofu apply` so Fly Proxy gates public routing on `celld` readiness (including draining `503` during rolling restarts).

### Restarts and calls

A machine that stops waits up to `celld_sip_drain_max_s` (240 seconds) for its calls. Fly kills a machine 300 seconds after the stop signal, so with the 5 seconds for applications to hang up, `celld_shutdown_total_ms` (40 seconds) and a margin, that is the most it can be. `tofu plan` fails when the sum is too large. See [Stopping a node](services/sip.md#stopping-a-node).

### Real phones and carriers

With more than one machine, this setup is for tests. Its public address belongs to the whole app, and Fly picks a machine for each packet flow, so a `BYE` or a retransmission can reach a machine that does not know the call. That layout is [not supported](services/sip.md#more-than-one-node). For real calls, give each node a public address of its own. On Fly, that means an app with one machine for each node, all on the same bucket and private network.

## Verify fleet peers and telemetry

### Check peer connectivity with `celld diagnose`

Peer ports (`8081`) are only reachable over Fly 6PN. To probe every node lease and peer directly, run `celld diagnose` inside one of the machines:

```sh
APP_NAME="$(tofu -chdir=deploy/tofu/fly output -raw celld_app_name)"
fly ssh console -a "$APP_NAME" -C "/usr/local/bin/celld diagnose"
```

### Open Grafana privately

Read the generated admin password and open a local tunnel to the private LGTM machine:

```sh
LGTM_APP="$(tofu -chdir=deploy/tofu/fly output -raw lgtm_app_name)"
tofu -chdir=deploy/tofu/fly output -raw grafana_admin_password
fly proxy 3000:3000 -a "$LGTM_APP"
```

Open `http://localhost:3000` in your browser, sign in as `admin`, and go to **Explore**:

- **Tempo**: inspect `celld` request, Durable Object, and outbound `fetch()` spans.
- **Loki**: inspect `console.log` entries correlated with `trace_id` and `span_id`.

## Media Load Testing (6PN)

Public Fly Proxy UDP requires one service entry per port, so `celld_media_ports_per_node` defaults to `4` ports per node (`12` concurrent public calls across 3 nodes). To test high-concurrency RTP media without releasing the dedicated `public_v4` IP, toggle `celld_media_6pn = true` so `celld` binds RTP sockets directly on private 6PN IPv6 (`$FLY_PRIVATE_IP`) across `20000-29999` and raises `CELLD_MAX_MEDIA_SESSIONS_PER_NODE` to `2048`. For sustained high-concurrency media workloads, also set `celld_cpu_kind = "performance"` (`performance-4x` dedicated CPUs); `celld_idle_evict_s` defaults to `30` (`CELLD_IDLE_EVICT_S=30`) so completed call DOs are reclaimed 30 s after `BYE` while active media sessions remain pinned:

```sh
set -a && . deploy/tofu/fly/.env && set +a
export FLY_API_TOKEN="$(fly auth token)"
export TF_VAR_cloudflare_account_id="$CLOUDFLARE_ACCOUNT_ID"

tofu -chdir=deploy/tofu/fly apply -auto-approve -input=false -var="celld_media_6pn=true" -var="celld_cpu_kind=performance"
```

### Driving 1,000 Concurrent Calls with SIPp from a 6PN Runner

1. Launch a temporary 4-vCPU `performance-4x` runner VM in `iad` (no public IPs, avoids local WAN/WireGuard bottlenecks) and install `sip-tester` + `ffmpeg`:

```sh
fly apps create celld-media-runner --org personal
fly machine run debian:bookworm-slim \
  --app celld-media-runner --region iad \
  --vm-cpu-kind performance --vm-cpus 4 --vm-memory 8192 \
  --entrypoint /bin/sh -- -c "sleep infinity"

fly ssh console -a celld-media-runner -C "bash -lc '
  apt-get update && apt-get install -y --no-install-recommends sip-tester ffmpeg procps iproute2 curl ca-certificates
  ffmpeg -y -f lavfi -i sine=frequency=1000:sample_rate=8000:duration=10 -ac 1 -ar 8000 -f mulaw /tmp/tone.ulaw
  sysctl -w net.core.rmem_max=16777216 net.core.wmem_max=16777216
'"
```

2. Deploy the example with `SIP_OPEN_FOR_TESTING` set to `"true"` for the length of the test, and only on private addresses. Write a SIPp UAC scenario (`/tmp/uac_media.xml`) using `[rtpstream_audio_port]` and `<exec rtp_stream="/tmp/tone.ulaw,-1,0,PCMU/8000" />`, then run 3 parallel shards (one per `celld-node` 6PN IP from `tofu -chdir=deploy/tofu/fly output -json celld_private_ips`) at `-r 10 -rp 3000` per shard (10 CPS total) with `-d 130000` (130 s call hold) and `ulimit -n 65536`:

```sh
# Example per shard (shard 0..2 with ports 16100..16102 and -mp 30000 / 34000 / 38000)
ulimit -n 65536
sipp "[<node_private_ip>]:5060" \
  -sf /tmp/uac_media.xml -s echo \
  -i "$FLY_PRIVATE_IP" -mi "$FLY_PRIVATE_IP" \
  -p 16100 -mp 30000 -t u1 \
  -r 10 -rp 3000 -m 334 -l 334 -d 130000 \
  -rtp_threadtasks 50 -rtp_buffsize 4194304 \
  -recv_timeout 10000 -send_timeout 10000 -nd \
  -trace_stat -fd 2 -stf /tmp/shard_0.csv -trace_err -error_file /tmp/shard_0.err
```

3. Inspect live call RTP stats and per-node health during the plateau, then destroy the temporary runner and revert `celld-node` back to public UDP when finished:

```sh
# Inside runner (for a specific Call-ID) or via fly ssh console on celld-node (/proc/1/status, /proc/net/snmp6):
curl -sS "http://[<node_private_ip>]:8080/?callId=<Call-ID>"

# Clean up temporary runner VM and restore public UDP media binding:
fly apps destroy celld-media-runner --yes
tofu -chdir=deploy/tofu/fly apply -auto-approve -input=false
```

### Baseline Results (3× `shared-cpu-4x`, 8 GB RAM, `examples/sip-media-echo`)

Ramping 0 → 1,000 concurrent calls at 10 CPS total (130 s hold, 16 kHz JS PCM echo, 1 DO per `Call-ID`):

| Metric | Observed |
| :--- | :--- |
| Completed / Failed calls | **990 / 1,000** (`10` `INVITE` 10 s timeouts starting at ~880–992 calls; `0` failures through ~780 calls) |
| Periodic `INVITE` RTT | **268–325 ms** (≤780 calls) → **580–616 ms** (880–980 calls) |
| Peak plateau (~990 active) | **~41.9k RX / ~42.5k TX** UDP6 pkt/s aggregate (~85% of 49.5k theoretical), **0** `Udp6InErrors` / `Udp6RcvbufErrors` |
| Per-node peak resources | **273–278 MB** RSS (of 8 GB), **3,323–3,373** open FDs, **2.46–3.08** 1m load avg (`shared-cpu-4x`) |
| Runner headroom (`performance-4x`) | **23.5%** total CPU across 3 SIPp shards |

## Save cost between test runs

Fly.io bills compute per second while machines are running. To pause compute charges without destroying the fleet or volumes:

```sh
fly machine list -a "$(tofu -chdir=deploy/tofu/fly output -raw celld_app_name)"
fly machine stop <machine-id>... -a "$(tofu -chdir=deploy/tofu/fly output -raw celld_app_name)"
fly machine stop <lgtm-machine-id> -a "$(tofu -chdir=deploy/tofu/fly output -raw lgtm_app_name)"
```

Start them again with `fly machine start` when ready to resume testing.

## Teardown

To delete all Fly Machines, Volumes, Apps, and the R2 bucket/token, pass `-var="r2_force_destroy=true"` and destroy:

```sh
tofu -chdir=deploy/tofu/fly destroy -var="r2_force_destroy=true"
```
