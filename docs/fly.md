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

Export the generated R2 credentials and bucket settings from OpenTofu outputs, then deploy from the repository root:

```sh
export AWS_ACCESS_KEY_ID="$(tofu -chdir=deploy/tofu/fly output -raw r2_access_key_id)"
export AWS_SECRET_ACCESS_KEY="$(tofu -chdir=deploy/tofu/fly output -raw r2_secret_access_key)"
export AWS_REGION=auto
export S3_ENDPOINT="$(tofu -chdir=deploy/tofu/fly output -raw r2_endpoint)"
export CELLD_BUCKET="s3://$(tofu -chdir=deploy/tofu/fly output -raw r2_bucket_name)"

celld deploy examples/sip-media-echo \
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
