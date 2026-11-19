#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
ENV_FILE="${SCRIPT_DIR}/.env.fly"

if [ -f "${ENV_FILE}" ]; then
  # shellcheck disable=SC1090
  source "${ENV_FILE}"
fi

FLY_ORG="${FLY_ORG:-personal}"
FLY_REGION="${FLY_REGION:-iad}"
FLEET_VM_SIZE="${FLEET_VM_SIZE:-performance-2x}"
CELLD_PROFILE="${CELLD_PROFILE:-release}"

if [ -z "${FLEET_APP:-}" ]; then
  RAND_SUFFIX="$(od -An -tx1 -N3 /dev/urandom | tr -d ' \n')"
  FLEET_APP="celld-fleet-${RAND_SUFFIX}"
  RUNNER_APP="celld-runner-${RAND_SUFFIX}"
  BUCKET_NAME="celld-bucket-${RAND_SUFFIX}"
else
  RUNNER_APP="${RUNNER_APP:-${FLEET_APP}-runner}"
  BUCKET_NAME="${BUCKET_NAME:-${FLEET_APP}-bucket}"
fi

echo "==> Provisioning celld Fly.io fleet"
echo "    Org:     ${FLY_ORG}"
echo "    Region:  ${FLY_REGION}"
echo "    Fleet:   ${FLEET_APP} (${FLEET_VM_SIZE}, profile=${CELLD_PROFILE})"
echo "    Runner:  ${RUNNER_APP}"
echo "    Tigris:  ${BUCKET_NAME}"

fly auth whoami >/dev/null

create_app_if_missing() {
  local app="$1"
  if fly apps list --json | jq -e --arg app "${app}" '.[] | select(.Name == $app)' >/dev/null 2>&1; then
    echo "    App ${app} already exists"
  else
    fly apps create "${app}" --org "${FLY_ORG}"
  fi
}

create_app_if_missing "${FLEET_APP}"
create_app_if_missing "${RUNNER_APP}"

# Provision Tigris bucket outside any app directory so flyctl outputs the raw credentials.
if [ -z "${AWS_ACCESS_KEY_ID:-}" ] || [ -z "${AWS_SECRET_ACCESS_KEY:-}" ]; then
  echo "==> Creating Tigris storage bucket ${BUCKET_NAME}..."
  STORAGE_OUT="$(cd /tmp && fly storage create -o "${FLY_ORG}" -n "${BUCKET_NAME}" -y 2>&1 | sed -E 's/\x1B\[[0-9;]*[mK]//g' || true)"
  echo "${STORAGE_OUT}"
  extract_val() {
    local key="$1"
    printf '%s\n' "${STORAGE_OUT}" | sed -n -E "s/.*${key}[=:][[:space:]]*([^[:space:]]+).*/\1/p" | head -n1
  }
  AWS_ACCESS_KEY_ID="$(extract_val AWS_ACCESS_KEY_ID)"
  AWS_SECRET_ACCESS_KEY="$(extract_val AWS_SECRET_ACCESS_KEY)"
  AWS_ENDPOINT_URL_S3="$(extract_val AWS_ENDPOINT_URL_S3)"
  AWS_REGION="$(extract_val AWS_REGION)"
  PARSED_BUCKET="$(extract_val BUCKET_NAME)"
  if [ -n "${PARSED_BUCKET}" ]; then
    BUCKET_NAME="${PARSED_BUCKET}"
  fi
  AWS_ENDPOINT_URL_S3="${AWS_ENDPOINT_URL_S3:-https://fly.storage.tigris.dev}"
  AWS_REGION="${AWS_REGION:-auto}"
fi

if [ -z "${AWS_ACCESS_KEY_ID:-}" ] || [ -z "${AWS_SECRET_ACCESS_KEY:-}" ]; then
  echo "ERROR: Could not extract Tigris credentials from 'fly storage create' output." >&2
  echo "       You can export AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, BUCKET_NAME and re-run." >&2
  exit 1
fi

echo "==> Creating scoped deploy token for runner..."
FLY_API_TOKEN="$(fly tokens create deploy -a "${FLEET_APP}" -x 48h | tr -d '\r\n')"

echo "==> Staging secrets on ${FLEET_APP} and ${RUNNER_APP}..."
fly secrets set --stage -a "${FLEET_APP}" \
  "BUCKET_NAME=${BUCKET_NAME}" \
  "AWS_ENDPOINT_URL_S3=${AWS_ENDPOINT_URL_S3}" \
  "AWS_REGION=${AWS_REGION}" \
  "AWS_ACCESS_KEY_ID=${AWS_ACCESS_KEY_ID}" \
  "AWS_SECRET_ACCESS_KEY=${AWS_SECRET_ACCESS_KEY}"

# Allocate dedicated IPv4 (required for Fly UDP :5060) and IPv6
echo "==> Allocating dedicated IPv4 and IPv6 on ${FLEET_APP}..."
if ! fly ips list -a "${FLEET_APP}" --json | jq -e '.[] | select(.Type == "v4")' >/dev/null 2>&1; then
  fly ips allocate-v4 --yes -a "${FLEET_APP}"
fi
if ! fly ips list -a "${FLEET_APP}" --json | jq -e '.[] | select(.Type == "v6")' >/dev/null 2>&1; then
  fly ips allocate-v6 -a "${FLEET_APP}"
fi
FLEET_IPV4="$(fly ips list -a "${FLEET_APP}" --json | jq -r '.[] | select(.Type == "v4") | .Address' | head -n1)"
FLEET_IPV6="$(fly ips list -a "${FLEET_APP}" --json | jq -r '.[] | select(.Type == "v6") | .Address' | head -n1)"

fly secrets set --stage -a "${RUNNER_APP}" \
  "FLEET_APP=${FLEET_APP}" \
  "FLEET_IPV4=${FLEET_IPV4}" \
  "BUCKET_NAME=${BUCKET_NAME}" \
  "CELLD_BUCKET=s3://${BUCKET_NAME}" \
  "S3_ENDPOINT=${AWS_ENDPOINT_URL_S3}" \
  "AWS_ENDPOINT_URL_S3=${AWS_ENDPOINT_URL_S3}" \
  "AWS_REGION=${AWS_REGION}" \
  "AWS_ACCESS_KEY_ID=${AWS_ACCESS_KEY_ID}" \
  "AWS_SECRET_ACCESS_KEY=${AWS_SECRET_ACCESS_KEY}" \
  "FLY_API_TOKEN=${FLY_API_TOKEN}"

# Save non-secret state + credentials locally in gitignored .env.fly for teardown/rerun
cat > "${ENV_FILE}" <<EOF
FLY_ORG=${FLY_ORG}
FLY_REGION=${FLY_REGION}
FLEET_APP=${FLEET_APP}
RUNNER_APP=${RUNNER_APP}
BUCKET_NAME=${BUCKET_NAME}
FLEET_IPV4=${FLEET_IPV4}
FLEET_IPV6=${FLEET_IPV6}
AWS_ENDPOINT_URL_S3=${AWS_ENDPOINT_URL_S3}
AWS_REGION=${AWS_REGION}
EOF
chmod 600 "${ENV_FILE}"

echo "==> Deploying 6PN runner (${RUNNER_APP})..."
cd "${REPO_ROOT}"
fly deploy . \
  -a "${RUNNER_APP}" \
  -c deploy/fly/fly.runner.toml \
  --dockerfile deploy/fly/Dockerfile \
  --build-target runner \
  --build-arg "CELLD_PROFILE=${CELLD_PROFILE}" \
  --ha=false \
  --remote-only \
  --yes

echo "==> Publishing initial Worker deployment to Tigris from ${RUNNER_APP}..."
DEPLOYED_OK=false
for attempt in 1 2 3 4 5; do
  if fly ssh console -a "${RUNNER_APP}" -C "celld deploy /app/worker --json"; then
    DEPLOYED_OK=true
    break
  fi
  echo "    Waiting for runner SSH readiness (attempt ${attempt}/5)..."
  sleep 4
done
if [ "${DEPLOYED_OK}" != "true" ]; then
  echo "ERROR: failed to run initial celld deploy from ${RUNNER_APP}" >&2
  exit 1
fi

echo "==> Deploying 3-node celld fleet (${FLEET_APP})..."
fly deploy . \
  -a "${FLEET_APP}" \
  -c deploy/fly/fly.toml \
  --dockerfile deploy/fly/Dockerfile \
  --build-target fleet \
  --build-arg "CELLD_PROFILE=${CELLD_PROFILE}" \
  --vm-size "${FLEET_VM_SIZE}" \
  --ha=false \
  --remote-only \
  --yes

# Ensure 3 Machines exist and are running (with volumes allocated on hosts with VM capacity)
MACHINE_COUNT="$(fly machines list -a "${FLEET_APP}" --json | jq 'length')"
if [ "${MACHINE_COUNT}" -lt 3 ]; then
  echo "==> Scaling ${FLEET_APP} to 3 Machines..."
  fly scale count 3 --region "${FLY_REGION}" -a "${FLEET_APP}" --with-new-volumes --yes
fi

echo "==> Waiting for all 3 fleet Machines to pass /.well-known/celld/health..."
for i in $(seq 1 60); do
  READY="$(fly machines list -a "${FLEET_APP}" --json | jq '[.[] | select(.state == "started" and ((.checks // []) | length == 0 or all(.status == "passing")))] | length')"
  if [ "${READY}" -ge 3 ]; then
    break
  fi
  sleep 3
done

fly machines list -a "${FLEET_APP}"
echo ""
echo "==> Provisioning complete!"
echo "    Public HTTPS: https://${FLEET_APP}.fly.dev"
echo "    Public SIP:   ${FLEET_IPV4}:5060 (UDP + TCP)"
echo "    Run suite:    fly ssh console -a ${RUNNER_APP} -C \"deno run -A /app/suite/fleet_suite.ts --fleet-app ${FLEET_APP} --fleet-ipv4 ${FLEET_IPV4} --phase all --out-dir /tmp/results\""
