#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ENV_FILE="${SCRIPT_DIR}/.env.fly"

DESTROY_STORAGE=false
for arg in "$@"; do
  case "${arg}" in
    --destroy-storage) DESTROY_STORAGE=true ;;
    -h|--help)
      echo "Usage: $0 [--destroy-storage]"
      exit 0
      ;;
    *)
      echo "Unknown flag: ${arg}" >&2
      exit 1
      ;;
  esac
done

if [ ! -f "${ENV_FILE}" ]; then
  echo "No ${ENV_FILE} found; nothing to tear down." >&2
  exit 1
fi

# shellcheck disable=SC1090
source "${ENV_FILE}"

echo "==> Tearing down Fly.io celld fleet"
echo "    Fleet app:  ${FLEET_APP}"
echo "    Runner app: ${RUNNER_APP}"
echo "    Tigris:     ${BUCKET_NAME} (destroy=${DESTROY_STORAGE})"

if [ -n "${RUNNER_APP:-}" ]; then
  fly apps destroy "${RUNNER_APP}" --yes || true
fi

if [ -n "${FLEET_APP:-}" ]; then
  fly apps destroy "${FLEET_APP}" --yes || true
fi

if [ "${DESTROY_STORAGE}" = "true" ] && [ -n "${BUCKET_NAME:-}" ]; then
  fly storage destroy "${BUCKET_NAME}" --yes || true
fi

rm -f "${ENV_FILE}"
echo "==> Teardown complete."
