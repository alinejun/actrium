#!/usr/bin/env bash
set -euo pipefail

bundle="$(cd -- "$(dirname -- "$0")" && pwd)"
if [[ ! -f "$bundle/responses-service.actr" ]]; then
  bundle="$bundle/dist/service"
fi
export RESPONSES_CONFIG="${RESPONSES_CONFIG:-$bundle/actr.toml}"
if [[ -z ${RESPONSES_MODEL_API_KEY:-} && -t 0 ]]; then
  printf 'Model API key: ' >&2
  IFS= read -rs RESPONSES_MODEL_API_KEY
  printf '\n' >&2
  export RESPONSES_MODEL_API_KEY
fi

case "${1:-}" in
  "") mode=--serve-package ;;
  --verify) mode=--verify-package ;;
  *) printf 'Usage: %s [--verify]\n' "$0" >&2; exit 2 ;;
esac
exec "$bundle/actr-responses-demo" "$mode" "$bundle"
