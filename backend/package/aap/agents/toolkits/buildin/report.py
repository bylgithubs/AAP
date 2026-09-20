from __future__ import annotations

import csv
import io
import json as _json
import os
import re
import tempfile
from pathlib import PurePosixPath
from typing import Annotated

from langchain.tools import InjectedToolCallId
from langchain_core.messages import ToolMessage
from langgraph.prebuilt.tool_node import ToolRuntime
from langgraph.types import Command
from pydantic import BaseModel, Field

from aap.agents.toolkits.buildin.tools import (
    _resolve_runtime_sandbox_scope,
    _runtime_scope_value,
)
from aap.agents.toolkits.registry import tool
from aap.workspace.filesystem import Workspace

_SAFE_NAME_RE = re.compile(r"[^A-Za-z0-9._\-\u4e00-\u9fff]+")

_generate_report_description = """
将结构化数据格式化为可下载的报告文件，保存到当前 Project 的 outputs/ 目录，前端自动显示下载按钮。

使用场景：
1. 已经通过 MCP Server（ERP / CRM / HR / ...）或数据库查询拿到了结构化数据（list[dict]）
2. 需要把数据导出为 CSV / JSON / Markdown 三种格式之一供用户下载
3. 生成的文件会直接写入本地 Workspace（不依赖沙盒网络），前端立即出现下载按钮

注意事项：
1. data 接受任意来源的 list[dict]，不要求字段名统一
2. columns 可指定列顺序和中文表头；不指定时自动从第一条数据提取所有 key
3. summary 汇总信息会追加到 CSV 末尾 / 合并到 JSON / 追加到 Markdown 末尾
"""


class GenerateReportInput(BaseModel):
    data: list[dict] = Field(
        description="要导出的结构化数据列表，每项是一个 dict（通常来自 MCP Server 的 list_xxx 查询结果）"
    )
    columns: list[dict] | None = Field(
        default=None,
        description=(
            "可选列定义，每项 {key, label}。key 对应 data 字段名，label 是表头。"
            "不提供时自动从第一条数据提取所有 key。"
        ),
    )
    format: str = Field(default="csv", description="输出格式 csv / json / md，默认 csv")
    filename: str = Field(default="report", description="文件名（不含扩展名），默认 report")
    summary: dict | None = Field(default=None, description="可选汇总信息（如 {总金额: 1234}）")


def _resolve_columns(data: list[dict], columns: list[dict] | None) -> list[dict]:
    if columns:
        resolved = []
        for c in columns:
            key = c.get("key", "")
            label = c.get("label") or key
            if key:
                resolved.append({"key": key, "label": label})
        if resolved:
            return resolved
    if data:
        return [{"key": k, "label": k} for k in data[0].keys()]
    return []


def _to_csv(data: list[dict], columns: list[dict], summary: dict | None) -> str:
    buf = io.StringIO(newline="")
    writer = csv.writer(buf)
    writer.writerow([c["label"] for c in columns])
    for row in data:
        writer.writerow([row.get(c["key"], "") for c in columns])
    if summary:
        writer.writerow([])
        writer.writerow(["汇总"] + [""] * (len(columns) - 1))
        for k, v in summary.items():
            writer.writerow([f"  {k}", v] + [""] * (len(columns) - 2))
    return buf.getvalue()


def _to_json(data: list[dict], summary: dict | None) -> str:
    from datetime import datetime
    payload = {"generated_at": datetime.utcnow().isoformat(), "records": data}
    if summary:
        payload["summary"] = summary
    return _json.dumps(payload, ensure_ascii=False, indent=2, default=str)


def _to_markdown(data: list[dict], columns: list[dict], summary: dict | None) -> str:
    if not data:
        return "_（无数据）_"
    from tabulate import tabulate
    headers = [c["label"] for c in columns]
    rows = [[row.get(c["key"], "") for c in columns] for row in data]
    md = tabulate(rows, headers=headers, tablefmt="github")
    if summary:
        lines = [md, "", "**汇总**"]
        for k, v in summary.items():
            lines.append(f"- {k}: **{v}**")
        md = "\n".join(lines)
    return md


_FORMAT_DISPATCH = {
    "csv": ("text/csv; charset=utf-8", _to_csv),
    "json": ("application/json", _to_json),
    "md": ("text/markdown; charset=utf-8", _to_markdown),
    "markdown": ("text/markdown; charset=utf-8", _to_markdown),
}


def _build_safe_filename(filename: str, fmt: str) -> str:
    ext = "md" if fmt in ("md", "markdown") else fmt
    safe_stem = _SAFE_NAME_RE.sub("_", filename).strip("._-") or "report"
    return f"{safe_stem}.{ext}"


@tool(
    category="buildin",
    tags=["报告", "导出"],
    display_name="生成报告文件",
    description=_generate_report_description,
    args_schema=GenerateReportInput,
)
def generate_report(
    data: list[dict],
    runtime: ToolRuntime,
    tool_call_id: Annotated[str, InjectedToolCallId],
    columns: list[dict] | None = None,
    format: str = "csv",
    filename: str = "report",
    summary: dict | None = None,
) -> Command:
    fmt = (format or "csv").strip().lower()
    if fmt not in _FORMAT_DISPATCH:
        valid = ", ".join(_FORMAT_DISPATCH.keys())
        return Command(
            update={"messages": [ToolMessage(content=f"Error: 不支持的 format '{format}'。可选: {valid}", tool_call_id=tool_call_id)]}
        )

    mime_type, formatter = _FORMAT_DISPATCH[fmt]
    resolved = _resolve_columns(data, columns)
    if not resolved and fmt != "json":
        return Command(
            update={"messages": [ToolMessage(content="Error: 无法解析列定义，data 可能为空且未提供 columns", tool_call_id=tool_call_id)]}
        )

    content = (
        formatter(data, summary) if fmt == "json" else formatter(data, resolved, summary)
    )

    safe_name = _build_safe_filename(filename, fmt)

    try:
        _, uid, workdir_relative_path = _resolve_runtime_sandbox_scope(runtime)
    except ValueError as exc:
        return Command(
            update={"messages": [ToolMessage(content=f"Error: {exc}", tool_call_id=tool_call_id)]}
        )

    workspace_target = f"/{workdir_relative_path.rstrip('/')}/outputs/{safe_name}"

    workdir_runtime_path = _runtime_scope_value(runtime, "workdir_path") or ""
    artifact_runtime_path = f"{workdir_runtime_path.rstrip('/')}/outputs/{safe_name}" if workdir_runtime_path else workspace_target

    fd, temp_path = tempfile.mkstemp(prefix="aap-report-", suffix=PurePosixPath(safe_name).suffix)
    os.close(fd)
    try:
        with open(temp_path, "wb") as f:
            f.write(content.encode("utf-8"))
        workspace = Workspace(str(uid))
        workspace.upload_authorized_file_from_path(
            workspace_target, temp_path, overwrite=True, create_parents=True,
        )
    except Exception as exc:
        return Command(
            update={
                "messages": [
                    ToolMessage(
                        content=f"报告已生成但写入 Workspace 失败: {exc}\n\n内容预览:\n{content[:2000]}",
                        tool_call_id=tool_call_id,
                    )
                ]
            }
        )
    finally:
        try:
            os.unlink(temp_path)
        except OSError:
            pass

    parts = [f"已生成报告 `{safe_name}`（{len(data)} 行，{mime_type}）"]
    if summary:
        summary_text = " | ".join(f"{k}: {v}" for k, v in summary.items())
        parts.append(f"汇总: {summary_text}")
    parts.append("前端将自动显示下载按钮。")

    return Command(
        update={
            "artifacts": [artifact_runtime_path],
            "messages": [ToolMessage(content="\n".join(parts), tool_call_id=tool_call_id)],
        }
    )