#!/usr/bin/env bash
# AAP local runner for debugging outside Docker (PyCharm / terminal).
#
# Infra services (postgres, redis, minio, milvus, neo4j, sandbox-provisioner...)
# keep running in Docker with ports published to 127.0.0.1. This script loads
# .env, redirects every service connection to localhost, points data dirs at the
# host, and execs the backend process so a debugger can attach.
#
# Usage:
#   cd backend && ../scripts/dev/run_local.sh exec uv run uvicorn server.main:app --host 127.0.0.1 --port 5050 --reload
#   cd backend && ../scripts/dev/run_local.sh exec uv run python -m arq server.worker_main.WorkerSettings
#   scripts/dev/run_local.sh print-env     # print KEY=VALUE pairs for the PyCharm Run Configuration

set -euo pipefail

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
ENV_FILE="${PROJECT_ROOT}/.env"

if [ ! -f "${ENV_FILE}" ]; then
  echo "ERROR: .env not found at ${ENV_FILE}" >&2
  echo "Create it from .env.template (or run 'bash scripts/init.sh')." >&2
  exit 1
fi

set -a
# shellcheck disable=SC1090
source "${ENV_FILE}"
set +a

# Infra runs in Docker; its ports are published to 127.0.0.1. Redirect all
# connections to localhost instead of the Docker-internal service hostnames.
export POSTGRES_URL="postgresql+asyncpg://${POSTGRES_USER:-postgres}:${POSTGRES_PASSWORD:-postgres}@localhost:5432/${POSTGRES_DB:-aap}"
export REDIS_URL="redis://localhost:6379/0"
export MINIO_URI="http://localhost:9000"
export NEO4J_URI="bolt://localhost:7687"
export MILVUS_URI="http://localhost:19530"
export MILVUS_DB_NAME="${MILVUS_DB_NAME:-default}"
export SANDBOX_PROVISIONER_URL="http://localhost:8002"
export MINERU_API_URI="http://localhost:30001"
export PADDLEX_URI="http://localhost:8080"

# Must NOT look like we run inside Docker, otherwise localhost is rewritten to
# host.docker.internal (see aap.utils.get_docker_safe_url / minio client).
unset RUNNING_IN_DOCKER HOST_IP

# Local debugging bypasses any system/HTTP proxy for loopback addresses, so the
# host-run API/Worker can reach local MCP servers (e.g. erp-mcp on :8081) and
# other infra directly. httpx/requests honor the OS proxy on macOS and would
# otherwise route 127.0.0.1 through the proxy and fail (502). External calls
# (LLM, search) still go through the configured proxy.
_LOCAL_NO_PROXY="127.0.0.1,localhost,::1,0.0.0.0"
case ",${NO_PROXY:-}," in
  *",127.0.0.1,"*) ;;
  *) NO_PROXY="${NO_PROXY:+${NO_PROXY},}${_LOCAL_NO_PROXY}" ;;
esac
export NO_PROXY
export no_proxy="${NO_PROXY}"

export AAP_ENV="${AAP_ENV:-development}"
export LITE_MODE="${LITE_MODE:-false}"

# Host-side data dirs mirror the docker-compose bind mounts so the locally-run
# API/Worker share state with the Docker sandbox-provisioner.
AAP_STATE_DIR="${AAP_STATE_DIR:-${PROJECT_ROOT}/docker/volumes}"
case "${AAP_STATE_DIR}" in
  /*) ;;
  *) AAP_STATE_DIR="${PROJECT_ROOT}/${AAP_STATE_DIR#./}" ;;
esac
export AAP_USER_DATA_DIR="${AAP_STATE_DIR}/aap/threads"
export AAP_SKILL_DATA_DIR="${PROJECT_ROOT}/backend/skill-sources"
export AAP_SKILL_PROJECTION_DIR="${AAP_STATE_DIR}/aap/skill-projections"
export AAP_RUNTIME_DIR="${AAP_STATE_DIR}/aap/runtime/local"
export NLTK_DATA="${NLTK_DATA:-${HOME}/nltk_data}"
export RAPIDOCR_MODEL_DIR="${RAPIDOCR_MODEL_DIR:-${HOME}/.cache/rapidocr/models}"

mkdir -p "${AAP_USER_DATA_DIR}" "${AAP_SKILL_DATA_DIR}" "${AAP_SKILL_PROJECTION_DIR}" "${AAP_RUNTIME_DIR}" "${NLTK_DATA}"

mode="${1:-}"
if [ -z "${mode}" ]; then
  echo "Usage: $0 {exec <cmd...> | print-env}" >&2
  exit 2
fi

if [ "${mode}" = "print-env" ]; then
  # Collect every key declared in .env plus the overrides added above, then
  # print KEY=VALUE using the final (post-override) process values. PyCharm's
  # "Environment variables" field accepts newline-separated pairs.
  keys=()
  while IFS='=' read -r key _rest; do
    case "${key}" in
      ''|\#*) continue ;;
    esac
    keys+=("${key}")
  done < "${ENV_FILE}"
  keys+=(POSTGRES_URL REDIS_URL MINIO_URI NEO4J_URI MILVUS_URI MILVUS_DB_NAME \
         SANDBOX_PROVISIONER_URL MINERU_API_URI PADDLEX_URI \
         AAP_USER_DATA_DIR AAP_SKILL_DATA_DIR AAP_SKILL_PROJECTION_DIR AAP_RUNTIME_DIR \
         NLTK_DATA RAPIDOCR_MODEL_DIR NO_PROXY)
  seen=""
  for key in "${keys[@]}"; do
    case " ${seen} " in *" ${key} "*) continue ;; esac
    seen="${seen} ${key}"
    printf '%s=%s\n' "${key}" "${!key:-}"
  done
  exit 0
fi

if [ "${mode}" = "exec" ]; then
  shift
  exec "$@"
fi

echo "Unknown mode: ${mode}" >&2
exit 2