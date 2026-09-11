#!/usr/bin/env bash
# AAP local development environment initializer
#
# This script prepares all runtime directories and workspace structure
# required to run AAP backend + worker outside Docker.
#
# Usage:
#   cd <project-root>
#   bash scripts/dev/init_dev.sh

set -euo pipefail

PROJECT_ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
BACKEND_DIR="${PROJECT_ROOT}/backend"
ENV_FILE="${PROJECT_ROOT}/.env"

if [ ! -f "${ENV_FILE}" ]; then
  echo "ERROR: .env file not found at ${ENV_FILE}"
  echo "Please run 'bash scripts/init.sh' first to create one."
  exit 1
fi

echo "==> Loading environment from ${ENV_FILE}"
set -a
# shellcheck disable=SC1090
source "${ENV_FILE}"
set +a

PYTHON="${PYTHON:-python3}"

# ---------------------------------------------------------------------------
# 1. Resolve all relevant directories
# ---------------------------------------------------------------------------
resolve_dir() {
  local name="$1"
  local default="$2"
  local value
  value="${!name:-}"
  if [ -z "${value}" ]; then
    value="${default}"
  fi
  if [[ "${value}" = /* ]]; then
    echo "${value}"
  else
    # strip leading ./ to avoid ugly /path/./foo output
    value="${value#./}"
    echo "${PROJECT_ROOT}/${value}"
  fi
}

USER_DATA_DIR="$(resolve_dir AAP_USER_DATA_DIR "")"
RUNTIME_DIR="$(resolve_dir AAP_RUNTIME_DIR "")"
AAP_STATE_DIR="$(resolve_dir AAP_STATE_DIR "./docker/volumes")"

# Docker Compose default: user-data is mounted from
#   ${AAP_STATE_DIR}/aap/threads  ->  /app/user-data
EXPECTED_DOCKER_USER_DATA="${AAP_STATE_DIR}/aap/threads"

echo "==> Resolved paths:"
echo "    AAP_USER_DATA_DIR  = ${USER_DATA_DIR}"
echo "    AAP_RUNTIME_DIR    = ${RUNTIME_DIR}"
echo "    AAP_STATE_DIR      = ${AAP_STATE_DIR}"
echo ""

# ---------------------------------------------------------------------------
# 1b. Validate: if sandbox-provisioner runs in Docker,
#     AAP_USER_DATA_DIR must point to the same volume.
# ---------------------------------------------------------------------------
if [ -n "${USER_DATA_DIR}" ]; then
  REAL_USER_DATA="$(cd "${USER_DATA_DIR}" 2>/dev/null && pwd -P || echo "${USER_DATA_DIR}")"
  REAL_EXPECTED="$(cd "${EXPECTED_DOCKER_USER_DATA}" 2>/dev/null && pwd -P || echo "${EXPECTED_DOCKER_USER_DATA}")"

  if [ "${REAL_USER_DATA}" != "${REAL_EXPECTED}" ]; then
    cat << WARN

⚠️  WARNING: AAP_USER_DATA_DIR does not match the Docker Compose volume mount.

   API/Worker are using:
     ${USER_DATA_DIR}
   But sandbox-provisioner (in Docker) expects:
     ${EXPECTED_DOCKER_USER_DATA}

   If sandbox-provisioner is running (docker-compose up sandbox-provisioner),
   the API/Worker and Provisioner MUST share the same user-data directory,
   otherwise the Provisioner will fail with:
     "workdir_path must reference an existing directory without symlinks"

   Fix: change in .env:
     AAP_USER_DATA_DIR=${EXPECTED_DOCKER_USER_DATA}

WARN
  else
    echo "✅  AAP_USER_DATA_DIR matches the Docker volume mount — good."
  fi
fi

# ---------------------------------------------------------------------------
# 2. Create base runtime & data directories
# ---------------------------------------------------------------------------
echo "==> Creating runtime directories..."
mkdir -p "${RUNTIME_DIR}" "${USER_DATA_DIR}"

# ---------------------------------------------------------------------------
# 2b. Ensure backend/.env symlink so API & Worker load env vars
# ---------------------------------------------------------------------------
BACKEND_ENV="${BACKEND_DIR}/.env"
if [ ! -e "${BACKEND_ENV}" ] || [ "$(readlink "${BACKEND_ENV}" 2>/dev/null)" != "${ENV_FILE}" ]; then
  echo "==> Linking backend/.env -> ${ENV_FILE}"
  ln -sf "${ENV_FILE}" "${BACKEND_ENV}"
else
  echo "==> backend/.env already linked correctly"
fi

# ---------------------------------------------------------------------------
# 3. Create workspace directories for all users / projects in the database
# ---------------------------------------------------------------------------
echo "==> Pre-creating workspace directories from database..."

if ! command -v "${PYTHON}" >/dev/null 2>&1; then
  echo "ERROR: ${PYTHON} not found"
  exit 1
fi

PYTHON_SCRIPT="${BACKEND_DIR}/.venv/bin/python"
if [ ! -x "${PYTHON_SCRIPT}" ]; then
  PYTHON_SCRIPT="${PYTHON}"
fi

(
  cd "${BACKEND_DIR}"
  # shellcheck disable=SC2086
  set -a && source "${ENV_FILE}" && set +a && \
  "${PYTHON_SCRIPT}" - << 'PYEOF'
import os, sys, asyncio

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "package"))

from aap.storage.postgres.manager import pg_manager
from aap.workspace.paths import ensure_user_workspace, ensure_bound_user_workdir

async def main():
    try:
        pg_manager.initialize()
    except Exception as e:
        print(f"  [skip] Cannot connect to PostgreSQL: {e}")
        print("         Make sure PostgreSQL is running, then re-run this script.")
        return

    from sqlalchemy import text

    async with pg_manager.get_async_session_context() as session:
        users_result = await session.execute(text("SELECT uid FROM users"))
        uids = [row[0] for row in users_result.fetchall()]

        projects_result = await session.execute(text("SELECT uid, workdir_path FROM projects"))
        projects = projects_result.fetchall()

    if not uids and not projects:
        print("  [skip] No users or projects found in database.")
        print("         Run 'uv run python scripts/seed_initial_users.py' in backend/ first.")
        return

    created_users = set()
    created_workdirs = 0

    for uid in uids:
        if uid in created_users:
            continue
        ensure_user_workspace(uid)
        created_users.add(uid)
        print(f"  [user]   workspace  -> uid={uid}")

    for uid, workdir_path in projects:
        if workdir_path is None:
            continue
        if uid not in created_users:
            ensure_user_workspace(uid)
            created_users.add(uid)
        ensure_bound_user_workdir(uid, workdir_path)
        created_workdirs += 1
        print(f"  [project] {workdir_path}  -> uid={uid}")

    print(f"  Done: {len(created_users)} users, {created_workdirs} workdirs.")

asyncio.run(main())
PYEOF
)

echo ""
echo "==> Local dev environment is ready =="
echo ""
echo "Start services:"
echo "  1) PostgreSQL  (liteserver or docker-compose up postgres)"
echo "  2) Redis       (liteserver or docker-compose up redis)"
echo "  3) MinIO       (liteserver or docker-compose up minio)"
echo "  4) API         cd backend && source .venv/bin/activate && uvicorn server.main:app --host 0.0.0.0 --port 5050 --reload"
echo "  5) Worker      cd backend && source .venv/bin/activate && python -m arq server.worker_main.WorkerSettings"
echo "  6) Web         cd web && pnpm dev"
echo ""
echo "Or, to start everything via Docker Compose:"
echo "  make up"