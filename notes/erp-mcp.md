# 进入项目目录
cd /Users/baoyuliao/develop/workspaces/python-workspaces/20260723/AAP/erp

# 1. 填充测试数据（首次运行）
PYTHONPATH=. python scripts/seed_data.py

# 2. 启动 REST API（可选，用于直接 HTTP 调试）
main.py          # http://localhost:8080

# 3. 启动 MCP 服务（AAP 对接用的核心）
mcp_server.py    # http://localhost:8081/mcp

在 AAP 的 MCP 服务器管理中添加：
传输类型: streamable_http
URL: http://<erp-host>:8081/mcp