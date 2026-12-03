
.PHONY: up up-lite down logs lint format seed reset test verify-trust audit-dependencies audit-licenses dev-sync dev-infra dev-infra-lite dev-init dev-seed dev-api dev-worker dev-web dev-erp dev-start dev-stop dev-down pycharm-env

PYTEST_ARGS ?=
BACKEND_PYTHON ?= $(shell cat backend/.python-version)

up:
	@if [ ! -f .env ]; then \
		echo "Error: .env file not found. Please create it from .env.template"; \
		exit 1; \
	fi
	docker compose up -d

down:
	docker compose down

reset:
	@if [ ! -f .env ]; then \
		echo "Error: .env file not found. Please create it from .env.template"; \
		exit 1; \
	fi
	@if [ -n "$$AAP_STATE_DIR" ] || grep -Eq '^[[:space:]]*AAP_STATE_DIR[[:space:]]*=[[:space:]]*[^[:space:]#]' .env; then \
		echo "Refusing to delete an external AAP_STATE_DIR; stop the slot and remove its exact state directory explicitly." >&2; \
		exit 1; \
	fi
	docker compose down
	rm -rf docker/volumes
	docker compose up -d
	@echo "Waiting for api to be ready..."
	@until docker compose exec -T api true >/dev/null 2>&1; do sleep 2; done
	$(MAKE) seed

up-lite:
	@if [ ! -f .env ]; then \
		echo "Error: .env file not found. Please create it from .env.template"; \
		exit 1; \
	fi
	LITE_MODE=true docker compose up -d postgres redis minio api worker web

logs:
	@docker compose logs --tail=50 api
	@echo "\n\nBranch: $$(git branch --show-current)"
	@echo "Commit ID: $$(git rev-parse HEAD)"
	@echo "System: $$(uname -a)"

seed:
	docker compose exec api uv run --no-sync --no-dev python scripts/seed_initial_users.py

######################
# LOCAL DEBUG (PyCharm / host run)
######################
# Infra services keep running in Docker with ports published to 127.0.0.1;
# API + Worker run on the host so a debugger can attach. scripts/dev/run_local.sh
# loads .env and redirects every service connection to localhost.
#
# Typical local-debug flow:
#   make dev-sync          # create/sync the backend virtualenv
#   make dev-infra         # start infra containers (postgres/redis/minio/milvus/neo4j/etcd/sandbox)
#   make dev-init          # prepare runtime dirs + workspace dirs from DB
#   make dev-api           # terminal 1: API on http://127.0.0.1:5050 (--reload)
#   make dev-worker        # terminal 2: ARQ worker
#   make dev-web           # terminal 3: Vite dev server on http://127.0.0.1:5173
#   make dev-erp           # terminal 4: ERP API (:8080) + ERP MCP server (:8081)
#   make pycharm-env       # print env vars for a PyCharm Run/Debug Configuration
#   make dev-start         # one-shot background start of api / worker / web / erp (logs to runtime/local/logs)
#   make dev-stop          # one-shot stop of host-run api / worker / web frontend / erp
#   make dev-down          # stop infra containers (run dev-stop first to kill host processes)

dev-sync:
	cd backend && UV_PYTHON=$(BACKEND_PYTHON) uv sync

dev-infra:
	@if [ ! -f .env ]; then \
		echo "Error: .env file not found. Please create it from .env.template"; \
		exit 1; \
	fi
	docker compose up -d postgres redis minio milvus graph etcd sandbox-provisioner storage-migrator

dev-infra-lite:
	@if [ ! -f .env ]; then \
		echo "Error: .env file not found. Please create it from .env.template"; \
		exit 1; \
	fi
	LITE_MODE=true docker compose up -d postgres redis minio sandbox-provisioner storage-migrator

dev-init:
	@if [ ! -f .env ]; then \
		echo "Error: .env file not found. Please create it from .env.template"; \
		exit 1; \
	fi
	bash scripts/dev/run_local.sh exec bash scripts/dev/init_dev.sh

dev-seed:
	@if [ ! -f .env ]; then \
		echo "Error: .env file not found. Please create it from .env.template"; \
		exit 1; \
	fi
	cd backend && ../scripts/dev/run_local.sh exec uv run --no-sync python scripts/seed_initial_users.py

dev-api:
	@if [ ! -f .env ]; then \
		echo "Error: .env file not found. Please create it from .env.template"; \
		exit 1; \
	fi
	cd backend && ../scripts/dev/run_local.sh exec uv run uvicorn server.main:app --host 127.0.0.1 --port 5050 --reload --reload-dir server --reload-dir package --timeout-graceful-shutdown 5

dev-worker:
	@if [ ! -f .env ]; then \
		echo "Error: .env file not found. Please create it from .env.template"; \
		exit 1; \
	fi
	cd backend && ../scripts/dev/run_local.sh exec uv run python -m arq server.worker_main.WorkerSettings

dev-web:
	cd web && pnpm dev

dev-erp:
	cd erp && (trap 'kill 0' INT TERM; uv run python main.py & uv run python mcp_server.py & wait)

dev-start:
	@if [ ! -f .env ]; then \
		echo "Error: .env file not found. Please create it from .env.template"; \
		exit 1; \
	fi
	bash scripts/dev/start_local.sh

# One-shot stop of every host-run local-debug process (nothing containerized is touched).
# Matches by command line so processes launched from PyCharm Run/Debug are caught too;
# ports are only a fallback. TERM first, KILL any stragglers after 1s.
dev-stop:
	@echo "==> Stopping local PyCharm debug host processes (api / worker / web / erp) ..."
	@echo "[1/4] api (uvicorn :5050) ..."; pkill -TERM -f 'uvicorn server.main:app' 2>/dev/null; sleep 1; pkill -KILL -f 'uvicorn server.main:app' 2>/dev/null; true
	@echo "[2/4] worker (arq) ..."; pkill -TERM -f 'arq server.worker_main' 2>/dev/null; sleep 1; pkill -KILL -f 'arq server.worker_main' 2>/dev/null; true
	@echo "[3/4] web frontend (vite :5173) ..."; lsof -ti:5173 2>/dev/null | xargs -r kill 2>/dev/null; pkill -TERM -f 'vite/bin/vite' 2>/dev/null; sleep 1; lsof -ti:5173 2>/dev/null | xargs -r kill -9 2>/dev/null; pkill -KILL -f 'vite/bin/vite' 2>/dev/null; true
	@echo "[4/4] erp (api :8080 / mcp :8081) ..."; pkill -TERM -f 'erp/main.py' 2>/dev/null; pkill -TERM -f 'erp/mcp_server.py' 2>/dev/null; lsof -ti:8080 2>/dev/null | xargs -r kill 2>/dev/null; lsof -ti:8081 2>/dev/null | xargs -r kill 2>/dev/null; sleep 1; pkill -KILL -f 'erp/main.py' 2>/dev/null; pkill -KILL -f 'erp/mcp_server.py' 2>/dev/null; lsof -ti:8080 2>/dev/null | xargs -r kill -9 2>/dev/null; lsof -ti:8081 2>/dev/null | xargs -r kill -9 2>/dev/null; true
	@echo "==> Done. Remaining matches (should be empty):"; ps -eo pid,command | grep -E 'uvicorn server\.main:app|arq server\.worker_main|vite/bin/vite|erp/main\.py|erp/mcp_server\.py' | grep -v grep || echo "  (none - all stopped)"

dev-down:
	docker compose down

pycharm-env:
	@if [ ! -f .env ]; then \
		echo "Error: .env file not found. Please create it from .env.template"; \
		exit 1; \
	fi
	@echo "=================================================================="
	@echo " PyCharm Run/Debug Configuration (Backend API)"
	@echo "=================================================================="
	@echo " Module name:        uvicorn"
	@echo " Parameters:         server.main:app --host 127.0.0.1 --port 5050"
	@echo " Working directory:  $$(pwd)/backend"
	@echo " Python interpreter: $$(pwd)/backend/.venv/bin/python"
	@echo " (uncheck 'Run with Python Console'; drop --reload to hit breakpoints)"
	@echo "------------------------------------------------------------------"
	@echo " Environment variables (copy the block below into the field):"
	@echo ""
	@bash scripts/dev/run_local.sh print-env
	@echo ""
	@echo " Worker config: module 'arq', parameters:"
	@echo "   -m arq server.worker_main.WorkerSettings"
	@echo "=================================================================="

######################
# LINTING AND FORMATTING
######################

format:
	cd backend && UV_PYTHON=$(BACKEND_PYTHON) uv run ruff format package
	cd backend && UV_PYTHON=$(BACKEND_PYTHON) uv run ruff check package --fix
	cd backend && UV_PYTHON=$(BACKEND_PYTHON) uv run ruff check --select I package --fix
	cd web && pnpm run format
	cd web && pnpm run lint

# 只检查不修改，供提交前与 CI 使用（与 ruff.yml 的命令保持一致）
lint:
	cd backend && UV_PYTHON=$(BACKEND_PYTHON) uv run ruff check package
	cd backend && UV_PYTHON=$(BACKEND_PYTHON) uv run ruff check --select I package
	cd web && pnpm run lint:check

# 后端单元测试（不依赖 docker 服务）；integration/e2e 需在容器环境运行
test:
	cd backend && UV_PYTHON=$(BACKEND_PYTHON) uv run pytest test/unit -m "not slow" $(PYTEST_ARGS)

verify-trust:
	python3 scripts/verify_engineering_contracts.py
	python3 -m unittest scripts.test_verify_engineering_contracts scripts.test_bump_version

audit-dependencies:
	cd backend && uv audit --locked --no-dev
	cd packages/aap-cli && uv audit --locked --no-dev
	cd web && pnpm audit --audit-level=high --prod
	cd docs && pnpm audit --audit-level=high --prod
	@if uv audit --script scripts/dependency-audit-fixtures/vulnerable.py > /tmp/aap-python-audit-negative.log 2>&1; then echo "Expected the vulnerable Python fixture to fail"; exit 1; fi
	grep -q "aiohttp 3.14.1 has" /tmp/aap-python-audit-negative.log
	grep -q "GHSA-cq5v-8q36-5273" /tmp/aap-python-audit-negative.log
	@if cd scripts/dependency-audit-fixtures/node && pnpm audit --audit-level=high --prod > /tmp/aap-node-audit-negative.log 2>&1; then echo "Expected the vulnerable Node.js fixture to fail"; exit 1; fi
	grep -q "js-yaml" /tmp/aap-node-audit-negative.log
	grep -q "GHSA-5p4m-2wfm-xmqj" /tmp/aap-node-audit-negative.log

audit-licenses:
	cd backend && UV_PYTHON=$(BACKEND_PYTHON) uv run --isolated --no-dev --with pip-licenses pip-licenses --from mixed --format markdown
	cd packages/aap-cli && uv run --isolated --no-dev --with pip-licenses pip-licenses --from mixed --format markdown