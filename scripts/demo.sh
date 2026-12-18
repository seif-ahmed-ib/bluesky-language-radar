#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "$0")/.."
exec "${BLR_PY:-$HOME/blr-runtime/venv/bin/python}" -B scripts/demo.py "$@"
