#!/usr/bin/env bash
set -euo pipefail

# Map Fly Tigris secrets (`fly storage create`) if explicit celld vars are unset.
if [ -z "${CELLD_BUCKET:-}" ] && [ -n "${BUCKET_NAME:-}" ]; then
  if [ -n "${CELLD_BUCKET_PREFIX:-}" ]; then
    export CELLD_BUCKET="s3://${BUCKET_NAME}/${CELLD_BUCKET_PREFIX}"
  else
    export CELLD_BUCKET="s3://${BUCKET_NAME}"
  fi
fi

if [ -z "${S3_ENDPOINT:-}" ] && [ -n "${AWS_ENDPOINT_URL_S3:-}" ]; then
  export S3_ENDPOINT="${AWS_ENDPOINT_URL_S3}"
fi

# Stable per-machine identity so restarts engage celld predecessor recovery.
export CELLD_NODE="${CELLD_NODE:-fly-${FLY_MACHINE_ID:-local}}"
export CELLD_WATCH="${CELLD_WATCH:-/data/state}"
mkdir -p "${CELLD_WATCH}"

PRIVATE_IP="${FLY_PRIVATE_IP:-127.0.0.1}"
if [[ "${PRIVATE_IP}" == *:* ]]; then
  BRACKETED_PRIVATE="[${PRIVATE_IP}]"
else
  BRACKETED_PRIVATE="${PRIVATE_IP}"
fi

# Dual-stack public HTTP listener; 6PN IPv6 internal peer & operator listener.
export CELLD_ADDR="${CELLD_ADDR:-[::]:8080}"
export CELLD_INTERNAL_ADDR="${CELLD_INTERNAL_ADDR:-${BRACKETED_PRIVATE}:8081}"
export CELLD_ADVERTISE="${CELLD_ADVERTISE:-${BRACKETED_PRIVATE}:8081}"

# Fly external UDP requires binding explicitly to `fly-global-services` so
# reply datagrams carry the proxy source IP; 6PN SIP + B2BUA uses FLY_PRIVATE_IP.
if [ -z "${CELLD_SIP_UDP_ADDR:-}" ]; then
  FLY_GLOBAL_IP="$(getent ahostsv4 fly-global-services 2>/dev/null | awk 'NR==1{print $1}' || true)"
  if [ -n "${FLY_GLOBAL_IP}" ] && [ "${FLY_GLOBAL_IP}" != "${PRIVATE_IP}" ]; then
    export CELLD_SIP_UDP_ADDR="${FLY_GLOBAL_IP}:5060,${BRACKETED_PRIVATE}:5060"
  else
    export CELLD_SIP_UDP_ADDR="${BRACKETED_PRIVATE}:5060"
  fi
fi
export CELLD_SIP_TCP_ADDR="${CELLD_SIP_TCP_ADDR:-[::]:5060}"

echo "[entrypoint] node=${CELLD_NODE} region=${FLY_REGION:-local} bucket=${CELLD_BUCKET:-unset} endpoint=${S3_ENDPOINT:-unset}" >&2
echo "[entrypoint] listen=${CELLD_ADDR} internal=${CELLD_INTERNAL_ADDR} advertise=${CELLD_ADVERTISE}" >&2
echo "[entrypoint] sip_udp=${CELLD_SIP_UDP_ADDR} sip_tcp=${CELLD_SIP_TCP_ADDR} watch=${CELLD_WATCH}" >&2

exec /usr/local/bin/celld "$@"
