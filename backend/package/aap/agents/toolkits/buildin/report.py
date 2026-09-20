from __future__ import annotations

import csv
import io
import json as _json
from typing import Annotated

from langgraph.prebuilt.tool_node import ToolRuntime
from pydantic import BaseModel, Field

from aap.agents.toolkits.registry import tool

_generate_report_description = """
将结构化数据格式化为可下载的报告文件，返回内容字符串，前端可直接用 Blob 创建下载。

使用场景：
1. 已经通过 MCP Server（ERP / CRM / HR / ...）或数据库查询拿到了结构化数据（list[dict]）
2. 需要把数据导出为 CSV / JSON / Markdown 三种格式之一供用户下载

注意事项：
1. data 参数接受任意来源的 list[dict]，不要求字段名统一
2. columns 可以指定列顺序和中文表头；不指定时自动从第一条数据提取所有 key 并保持出现顺序
3. summary 中的汇总信息会追加到 CSV 末尾 / 合并到 JSON 结构中 / 追加到 Markdown 末尾
4. 本工具只生成文件内容字符串，不写磁盘、不依赖外部网络
"""


class GenerateReportInput(BaseModel):
    data: list[dict] = Field(
        description="要导出的结构化数据列表，每项是一个 dict（通常来自 MCP Server 的 list_xxx 查询结果）"
    )
    columns: list[dict] | None = Field(
        default=None,
        description=(
            "可选列定义列表，每项为 {key, label}。key 对应 data 中 dict 的字段名，label 是表头显示名称。"
            "不提供时自动从第一条数据提取所有 key 作为列，label 与 key 相同。"
        ),
    )
    format: str = Field(
        default="csv",
        description="输出格式，可选 csv / json / md，默认 csv。",
    )
    filename: str = Field(
        default="report",
        description="文件名（不含扩展名），默认 report。",
    )
    summary: dict | None = Field(
        default=None,
        description="可选的汇总信息（如 {总金额: 1234, 低库存: 5}），会追加到报告末尾。",
    )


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
        first = data[0]
        return [{"key": k, "label": k} for k in first.keys()]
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
    payload = {
        "generated_at": None,
        "records": data,
    }
    from datetime import datetime

    payload["generated_at"] = datetime.utcnow().isoformat()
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


@tool(
    category="buildin",
    tags=["报告", "导出"],
    display_name="生成报告文件",
    description=_generate_report_description,
    args_schema=GenerateReportInput,
)
def generate_report(
    data: list[dict],
    columns: list[dict] | None = None,
    format: str = "csv",
    filename: str = "report",
    summary: dict | None = None,
    runtime: Annotated[ToolRuntime, "langgraph runtime context, injected automatically"] = None,
) -> dict:
    """将结构化数据格式化为可下载的报告文件，返回文件内容字符串。"""
    fmt = (format or "csv").strip().lower()
    if fmt not in _FORMAT_DISPATCH:
        valid = ", ".join(_FORMAT_DISPATCH.keys())
        return {"error": f"不支持的 format '{format}'。可选: {valid}"}

    mime_type, formatter = _FORMAT_DISPATCH[fmt]

    resolved = _resolve_columns(data, columns)
    if not resolved and fmt != "json":
        return {"error": "无法解析列定义，data 可能为空且未提供 columns"}

    if fmt == "json":
        content = formatter(data, summary)
    else:
        content = formatter(data, resolved, summary)

    safe_filename = "".join(ch for ch in filename if ch.isalnum() or ch in ("-", "_")).strip() or "report"
    ext = "md" if fmt in ("md", "markdown") else fmt
    full_name = f"{safe_filename}.{ext}"

    return {
        "filename": full_name,
        "mime_type": mime_type,
        "content": content,
        "summary": summary or {},
        "row_count": len(data),
    }