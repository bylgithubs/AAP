#!/usr/bin/env bash
# Shebang：让 env 去 PATH 里找 bash，跨平台（macOS/Linux/Cygwin）兼容性更好。
# AAP local development environment initializer
#
# This script prepares all runtime directories and workspace structure
# required to run AAP backend + worker outside Docker.
# 本地开发环境初始化：在 Docker 外运行 API + Worker 时，准备运行时目录、校验路径一致性、
# 预创建用户工作目录（从数据库读取 uid）。
#
# Usage:
#   cd <project-root>
#   bash scripts/dev/init_dev.sh

set -euo pipefail
# -e：任何命令失败立即退出（errexit）。
# -u：引用未定义变量时报错（nounset），防止拼写错误导致静默空值。
# -o pipefail：管道中任一命令失败则整条管道视为失败（如 cat a | grep b | wc -l 中 cat 失败也会退出）。

PROJECT_ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
# dirname "$0"：取脚本所在目录（scripts/dev/）；
# ../../：往上回两级到项目根；
# cd ... && pwd：解析成绝对路径并规范符号链接。
BACKEND_DIR="${PROJECT_ROOT}/backend"
# 后端源码根目录，init_dev.sh 需要在里面找到 .venv 和运行 Python。
ENV_FILE="${PROJECT_ROOT}/.env"
# 项目根目录下的 .env 文件（与 init.sh 创建的位置一致）。

if [ ! -f "${ENV_FILE}" ]; then
  # ! -f：文件不存在 或 不是普通文件。
  echo "ERROR: .env file not found at ${ENV_FILE}"
  echo "Please run 'bash scripts/init.sh' first to create one."
  exit 1
fi

echo "==> Loading environment from ${ENV_FILE}"
set -a
# set -a：此后导出的所有变量自动 export（变成环境变量），这样 source .env 里的每一行 KEY=VALUE
# 都会被正确地导出到当前 shell 的子进程（包括后面的 Python 脚本）。
# shellcheck disable=SC1090
# 告诉 shellcheck 忽略对 source 变量路径的静态分析警告（因为此时文件肯定存在，但 shellcheck 看不出来）。
source "${ENV_FILE}"
set +a
# 关掉 set -a，避免后续自己定义的普通变量也被 export 出去。

PYTHON="${PYTHON:-python3}"
# 允许通过环境变量 PYTHON 覆盖默认解释器；未设置时用 python3。

# ---------------------------------------------------------------------------
# 1. Resolve all relevant directories
# ---------------------------------------------------------------------------
resolve_dir() {
  # 把一个环境变量（可能是相对路径或绝对路径）解析成绝对路径。
  local name="$1"
  # name：环境变量名（如 AAP_USER_DATA_DIR）。
  local default="$2"
  # default：环境变量未设置时使用的默认值（相对项目根的相对路径或绝对路径）。
  local value
  value="${!name:-}"
  # "${!name}"：间接展开——把 name 的值当成变量名去取它的值。
  # 如 name=AAP_USER_DATA_DIR，则等价于 ${AAP_USER_DATA_DIR}。
  if [ -z "${value}" ]; then
    # 环境变量未设置 或 值为空 → 使用 default。
    value="${default}"
  fi
  if [[ "${value}" = /* ]]; then
    # [[ ... = /* ]]：Bash 内建字符串匹配，判断 value 是否以 / 开头（即已是绝对路径）。
    echo "${value}"
    # 绝对路径直接返回，不再拼接。
  else
    # strip leading ./ to avoid ugly /path/./foo output
    value="${value#./}"
    # "${value#./}"：参数展开，去掉 value 开头的 "./" 前缀（最短匹配）。
    # 避免最终出现 /path/to/root/./docker/volumes 这种带 ./ 的不美观路径。
    echo "${PROJECT_ROOT}/${value}"
    # 拼接项目根 + 相对路径 → 得到规范化的绝对路径。
  fi
}

USER_DATA_DIR="$(resolve_dir AAP_USER_DATA_DIR "")"
# 解析出实际的用户数据目录绝对路径。
# 默认值为空字符串 ""（此时 resolve_dir 会直接返回空，后续 mkdir -p 会跳过）。
RUNTIME_DIR="$(resolve_dir AAP_RUNTIME_DIR "")"
# 解析运行时临时文件目录（默认空）。
AAP_STATE_DIR="$(resolve_dir AAP_STATE_DIR "./docker/volumes")"
# 解析持久化状态根目录，默认 ./docker/volumes（与 docker-compose-bak.yml 里的 AAP_STATE_DIR 默认值一致）。

# Docker Compose default: user-data is mounted from
#   ${AAP_STATE_DIR}/aap/threads  ->  /app/user-data
EXPECTED_DOCKER_USER_DATA="${AAP_STATE_DIR}/aap/threads"
# 沙箱（运行在 Docker 里）会把这个路径 bind mount 到沙箱容器内。
# 本地跑 API/Worker 时，AAP_USER_DATA_DIR 也应该指向同一个物理目录，
# 否则本地 API 写的文件，沙箱里运行的 Agent 代码看不到，反之亦然。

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
  # 只有当用户显式设置了 AAP_USER_DATA_DIR 时才做一致性校验。
  # 如果是空（resolve_dir 没设置），说明不走本地模式，跳过。

  REAL_USER_DATA="$(cd "${USER_DATA_DIR}" 2>/dev/null && pwd -P || echo "${USER_DATA_DIR}")"
  # pwd -P：解析符号链接，得到真实物理路径（去掉所有 symlink 环节）。
  # 2>/dev/null 丢弃 cd 失败输出；|| echo "${USER_DATA_DIR}" 在 cd 失败（目录尚不存在）时
  # 回退为原样输出，避免脚本因 cd 失败（set -e）直接退出。
  REAL_EXPECTED="$(cd "${EXPECTED_DOCKER_USER_DATA}" 2>/dev/null && pwd -P || echo "${EXPECTED_DOCKER_USER_DATA}")"
  # 对 Docker Compose 期望路径也做同样的解析。

  if [ "${REAL_USER_DATA}" != "${REAL_EXPECTED}" ]; then
    # 真实路径不一致 → API/Worker 和沙箱对不上，必须警告。
    cat << WARN
# << WARN 是 here-document：直接把下面多行原样输出到 stdout，直到单独一行的 WARN 结束。
# 这种写法可以在 echo 多行文本时不用重复加引号、也不用担心转义。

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
# -p：路径不存在时递归创建，已存在时不报错。
# 注意：如果上面两个变量中有空字符串，mkdir -p "" 行为取决于 Bash 版本（通常会报错）；
# 但因为 set -e，空值时脚本会在这里退出——这其实是一种保护，迫使开发者显式设置 AAP_USER_DATA_DIR。

# ---------------------------------------------------------------------------
# 2b. Ensure backend/.env symlink so API & Worker load env vars
# ---------------------------------------------------------------------------
BACKEND_ENV="${BACKEND_DIR}/.env"
# 目标符号链接位置：backend/.env。
if [ ! -e "${BACKEND_ENV}" ] || [ "$(readlink "${BACKEND_ENV}" 2>/dev/null)" != "${ENV_FILE}" ]; then
  # [ ! -e ... ]：目标文件不存在（包括不存在 symlink 本身）。
  # 或者（||）目标存在，但 readlink 解析出来的链接目标 ≠ 我们期望的 ENV_FILE → 需要重建。
  # readlink 在文件不是 symlink 或文件不存在时会失败，2>/dev/null 抑制报错。
  echo "==> Linking backend/.env -> ${ENV_FILE}"
  ln -sf "${ENV_FILE}" "${BACKEND_ENV}"
  # -s：创建符号链接（symlink）而不是硬链接。
  # -f：强制覆盖已存在的目标（哪怕目标已存在且是普通文件），保证幂等。
else
  echo "==> backend/.env already linked correctly"
fi

# ---------------------------------------------------------------------------
# 3. Create workspace directories for all users / projects in the database
# ---------------------------------------------------------------------------
echo "==> Pre-creating workspace directories from database..."

if ! command -v "${PYTHON}" >/dev/null 2>&1; then
  # 如果找不到指定的 Python 可执行文件 → 报错退出。
  echo "ERROR: ${PYTHON} not found"
  exit 1
fi

PYTHON_SCRIPT="${BACKEND_DIR}/.venv/bin/python"
# 优先使用 backend/.venv 里的虚拟环境 Python（保证依赖版本一致）。
if [ ! -x "${PYTHON_SCRIPT}" ]; then
  # .venv 还没建或里面的 python 不可执行 → 退回到系统级 PYTHON。
  PYTHON_SCRIPT="${PYTHON}"
fi

(
  # 圆括号 ( ... ) 创建子 shell：里面的 cd 不会影响外面的工作目录。
  cd "${BACKEND_DIR}"
  # shellcheck disable=SC2086
  # SC2086 警告双引号变量展开可能导致分词，但这里我们故意用 `${PYTHON_SCRIPT}` 不带引号（单变量无需引号）。
  set -a && source "${ENV_FILE}" && set +a && \
  # 再导出一次环境变量，因为子 shell 里不会自动继承父进程修改过的 env。
  "${PYTHON_SCRIPT}" - << 'PYEOF'
# << 'PYEOF'：Python 代码通过 heredoc 直接内嵌执行。
# 注意 PYEOF 两边的单引号会让 Bash 完全不做变量展开，所有 $ 原样传给 Python。
import os, sys, asyncio

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "package"))
# 把 backend/package 目录加到 Python 搜索路径最前面，
# 因为 AAP 的业务包（aap.*）实际代码在 package/ 下。

from aap.storage.postgres.manager import pg_manager
# PostgreSQL 异步连接管理器。
from aap.workspace.paths import ensure_user_workspace, ensure_bound_user_workdir
# 工具函数：确保某个 uid 的用户工作目录存在、确保某个项目 workdir_path 已绑定。

async def main():
    try:
        pg_manager.initialize()
        # 初始化连接池（不真正连接数据库，只是准备连接参数）。
    except Exception as e:
        print(f"  [skip] Cannot connect to PostgreSQL: {e}")
        print("         Make sure PostgreSQL is running, then re-run this script.")
        return
        # 初始化失败不致命（数据库没起），只是跳过目录预创建。

    from sqlalchemy import text

    async with pg_manager.get_async_session_context() as session:
        # 异步上下文管理器：自动管理 session 生命周期（提交/回滚/关闭）。
        users_result = await session.execute(text("SELECT uid FROM users"))
        # 取出所有用户的 uid（UUID 或字符串）。
        uids = [row[0] for row in users_result.fetchall()]
        # fetchall() 返回 Row 对象列表，每个 Row[0] 就是第一列的值。

        projects_result = await session.execute(text("SELECT uid, workdir_path FROM projects"))
        projects = projects_result.fetchall()
        # 同时取出 projects 表，因为某些 workdir_path 可能引用了还没查过的 uid。

    if not uids and not projects:
        # 数据库里既没用户也没项目 → 空库，没东西要预创建。
        print("  [skip] No users or projects found in database.")
        print("         Run 'uv run python scripts/seed_initial_users.py' in backend/ first.")
        return

    created_users = set()
    created_workdirs = 0

    for uid in uids:
        if uid in created_users:
            continue
            # 防止重复创建同一个用户的 workspace。
        ensure_user_workspace(uid)
        # 调用业务层工具函数，创建 <AAP_USER_DATA_DIR>/<uid>/ 等约定目录。
        created_users.add(uid)
        print(f"  [user]   workspace  -> uid={uid}")

    for uid, workdir_path in projects:
        if workdir_path is None:
            continue
            # workdir_path 为空的项目不需要预创建绑定目录。
        if uid not in created_users:
            # 如果项目引用的 uid 还没见过，先确保它的基础 workspace 存在。
            ensure_user_workspace(uid)
            created_users.add(uid)
        ensure_bound_user_workdir(uid, workdir_path)
        # 在用户 workspace 下绑定/创建一个指向 workdir_path 的目录结构。
        created_workdirs += 1
        print(f"  [project] {workdir_path}  -> uid={uid}")

    print(f"  Done: {len(created_users)} users, {created_workdirs} workdirs.")

asyncio.run(main())
# asyncio.run：创建新的事件循环并运行 main() 协程直到完成（Python 3.7+ 推荐入口）。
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