from __future__ import annotations

import os

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

DATABASE_URL = os.environ.get(
    "ERP_DATABASE_URL",
    f"sqlite+aiosqlite:///{os.path.join(BASE_DIR, 'erp.db')}",
)

MCP_HOST = os.environ.get("ERP_MCP_HOST", "0.0.0.0")
MCP_PORT = int(os.environ.get("ERP_MCP_PORT", "8081"))
API_HOST = os.environ.get("ERP_API_HOST", "0.0.0.0")
API_PORT = int(os.environ.get("ERP_API_PORT", "8080"))
