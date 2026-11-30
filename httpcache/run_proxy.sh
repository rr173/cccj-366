#!/usr/bin/env bash
# Run one cache proxy web process sharing CACHE_DIR (run several with
# different PROXY_PORT values to exercise multi-process coordination).
set -euo pipefail
cd "$(dirname "$0")"
export PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}"
export CACHE_DIR="${CACHE_DIR:-$PWD/cache-data}"
export ORIGIN_BASE="${ORIGIN_BASE:-http://127.0.0.1:9001}"
export CACHE_POLL_INTERVAL="${CACHE_POLL_INTERVAL:-0.01}"
exec python3 -m uvicorn cacheproxy.app:app \
    --host "${PROXY_HOST:-127.0.0.1}" \
    --port "${PROXY_PORT:-8080}"
