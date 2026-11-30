#!/usr/bin/env bash
# Run the independent origin server.
set -euo pipefail
cd "$(dirname "$0")"
export PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}"
exec python3 -m uvicorn origin_server.app:app \
    --host "${ORIGIN_HOST:-127.0.0.1}" \
    --port "${ORIGIN_PORT:-9001}"
