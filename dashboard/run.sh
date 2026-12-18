#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "$0")"
exec "${BLR_DASHBOARD_PY:-$HOME/blr-runtime/phase4-dashboard/venv/bin/python}" -m streamlit run streamlit_app.py     --server.address=127.0.0.1 --server.port=8501 --server.headless=true --browser.gatherUsageStats=false -- "$@"
