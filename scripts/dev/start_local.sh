#!/usr/bin/env bash
set -euo pipefail

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
RUN_LOCAL="${PROJECT_ROOT}/scripts/dev/run_local.sh"
LOG_DIR="${PROJECT_ROOT}/docker/volumes/aap/runtime/local/logs"
mkdir -p "$LOG_DIR"

if [ ! -f "${PROJECT_ROOT}/.env" ]; then
  echo "Error: .env file not found at ${PROJECT_ROOT}/.env" >&2
  exit 1
fi

start_if_free() {
  local name="$1" check="$2" cwd="$3"; shift 3
  local log="${LOG_DIR}/${name}.log"
  if [[ "$check" =~ ^[0-9]+$ ]]; then
    if lsof -ti:"$check" >/dev/null 2>&1; then
      echo "[skip] ${name} already running (port ${check} in use)"
      return 0
    fi
  else
    if pgrep -f "$check" >/dev/null 2>&1; then
      echo "[skip] ${name} already running"
      return 0
    fi
  fi
  echo "[start] ${name} -> ${log}"
  ( cd "$cwd" && nohup "$@" >> "$log" 2>&1 < /dev/null & )
}

start_if_free api     5050                                       "${PROJECT_ROOT}/backend" "$RUN_LOCAL" exec uv run uvicorn server.main:app --host 127.0.0.1 --port 5050 --reload --reload-dir server --reload-dir package --timeout-graceful-shutdown 5
start_if_free worker  'arq server.worker_main.WorkerSettings'   "${PROJECT_ROOT}/backend" "$RUN_LOCAL" exec uv run python -m arq server.worker_main.WorkerSettings
start_if_free web     5173                                       "${PROJECT_ROOT}/web"     pnpm dev
start_if_free erp-api 8080                                       "${PROJECT_ROOT}/erp"     uv run python main.py
start_if_free erp-mcp 8081                                       "${PROJECT_ROOT}/erp"     uv run python mcp_server.py

sleep 3
echo ""
echo "==> Started. Status:"
for p in 5050 5173 8080 8081; do
  lsof -ti:"$p" >/dev/null 2>&1 && echo "  port :$p   UP" || echo "  port :$p   DOWN"
done
pgrep -f 'arq server.worker_main.WorkerSettings' >/dev/null && echo "  worker      UP" || echo "  worker      DOWN"
echo ""
echo "Logs: ${LOG_DIR}"
echo "Stop: make dev-stop"