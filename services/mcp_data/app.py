"""mcp-data: Read-only MCP server for CRM, ERP, Gold lakehouse, and OpenLineage."""

from __future__ import annotations

import os
import re
from typing import Any

import httpx
import psycopg
from mcp.server.fastmcp import FastMCP
from psycopg.rows import dict_row

from services.common.mcp_base import create_mcp_fastapi_app, require_tool_role

APP_DSN = os.getenv("APP_DSN", "")
PIPELINE_URL = os.getenv("PIPELINE_URL", "http://pipeline:8000")
PIPELINE_TOKEN = os.getenv("PIPELINE_TOKEN", "")
ACCOUNT_ID_RE = re.compile(r"^C-[0-9]+$")


def _pipeline_get(path: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
    with httpx.Client(timeout=20.0) as client:
        resp = client.get(
            f"{PIPELINE_URL}{path}",
            params=params,
            headers={"Authorization": f"Bearer {PIPELINE_TOKEN}"},
        )
        resp.raise_for_status()
        return resp.json()


def register_tools(mcp: FastMCP) -> None:
    @mcp.tool()
    def describe_dataset(name: str | None = None) -> dict[str, Any]:
        """Mô tả các tập dữ liệu nội bộ (CRM, ERP, Gold, Documents) và định nghĩa chỉ số.
        Quyền: viewer, analyst, admin, research. Tham số: name (tùy chọn: crm, erp, gold, documents).
        """
        require_tool_role("mcp-data", "describe_dataset")
        datasets = {
            "crm": {
                "table": "crm.accounts",
                "columns": ["id", "display_name", "region", "segment", "status", "credit_vnd", "updated_at"],
                "segments": {"sme": 400_000_000, "mid": 2_000_000_000, "enterprise": 10_000_000_000},
            },
            "erp": {
                "tables": ["erp.orders", "erp.credit_requests"],
                "note": "Chỉ analyst và admin được đọc trực tiếp ERP.",
            },
            "gold": {
                "views": ["account_facts", "region_summary"],
                "definition": "confirmed_total_vnd = SUM(amount_vnd) với đơn status IN ('confirmed', 'paid').",
            },
            "documents": {
                "collection": "docs",
                "note": "Tài liệu chính sách nội bộ trên Qdrant, lọc theo min_role.",
            },
        }
        if name:
            key = name.strip().lower()
            if key not in datasets:
                raise ValueError(f"Unknown dataset '{name}'. Valid: {list(datasets.keys())}")
            return {"dataset": key, "spec": datasets[key]}
        return {"datasets": datasets}

    @mcp.tool()
    def read_crm(
        account_id: str | None = None,
        region: str | None = None,
        segment: str | None = None,
        limit: int = 20,
    ) -> dict[str, Any]:
        """Đọc thông tin khách hàng từ CRM (crm.accounts): mã, tên, vùng, phân khúc, trạng thái, hạn mức credit_vnd.
        Quyền: viewer, analyst, admin.
        """
        require_tool_role("mcp-data", "read_crm")
        if limit < 1 or limit > 100:
            raise ValueError("limit must be between 1 and 100")
        if account_id and not ACCOUNT_ID_RE.match(account_id):
            raise ValueError("account_id must match C-<digits>")
        if segment and segment not in {"sme", "mid", "enterprise"}:
            raise ValueError("segment must be one of sme, mid, enterprise")

        clauses = ["1=1"]
        params: list[Any] = []
        if account_id:
            clauses.append("id = %s")
            params.append(account_id)
        if region:
            clauses.append("region = %s")
            params.append(region)
        if segment:
            clauses.append("segment = %s")
            params.append(segment)
        params.append(limit)

        sql = (
            "SELECT id, display_name, region, segment, status, credit_vnd, updated_at::text "
            f"FROM crm.accounts WHERE {' AND '.join(clauses)} ORDER BY id LIMIT %s"
        )
        with psycopg.connect(APP_DSN, row_factory=dict_row) as conn:
            rows = conn.execute(sql, params).fetchall()
        return {"count": len(rows), "accounts": rows}

    @mcp.tool()
    def read_erp(
        account_id: str | None = None,
        kind: str = "orders",
        status: str | None = None,
        limit: int = 20,
    ) -> dict[str, Any]:
        """Đọc dữ liệu ERP chi tiết: đơn hàng (kind='orders') hoặc yêu cầu nâng hạn mức (kind='credit_requests').
        Quyền: CHỈ analyst và admin (viewer bị từ chối).
        """
        require_tool_role("mcp-data", "read_erp")
        if kind not in {"orders", "credit_requests"}:
            raise ValueError("kind must be 'orders' or 'credit_requests'")
        if limit < 1 or limit > 100:
            raise ValueError("limit must be between 1 and 100")
        if account_id and not ACCOUNT_ID_RE.match(account_id):
            raise ValueError("account_id must match C-<digits>")

        clauses = ["1=1"]
        params: list[Any] = []
        if account_id:
            clauses.append("account_id = %s")
            params.append(account_id)
        if status:
            clauses.append("status = %s")
            params.append(status)
        params.append(limit)

        if kind == "orders":
            sql = (
                "SELECT id, account_id, amount_vnd, status, updated_at::text "
                f"FROM erp.orders WHERE {' AND '.join(clauses)} ORDER BY updated_at DESC, id LIMIT %s"
            )
        else:
            sql = (
                "SELECT id, account_id, requested_vnd, reason, status, idempotency_key, updated_at::text "
                f"FROM erp.credit_requests WHERE {' AND '.join(clauses)} ORDER BY updated_at DESC, id LIMIT %s"
            )

        with psycopg.connect(APP_DSN, row_factory=dict_row) as conn:
            rows = conn.execute(sql, params).fetchall()
        return {"kind": kind, "count": len(rows), "rows": rows}

    @mcp.tool()
    def query_gold(
        view: str = "account_facts",
        account_id: str | None = None,
    ) -> dict[str, Any]:
        """Truy vấn tầng Gold đã công bố: view='account_facts' (theo account_id) hoặc view='region_summary'.
        Luôn trả kèm gold_version. Quyền: viewer, analyst, admin.
        """
        require_tool_role("mcp-data", "query_gold")
        if view not in {"account_facts", "region_summary"}:
            raise ValueError("view must be 'account_facts' or 'region_summary'")

        if view == "region_summary":
            return _pipeline_get("/gold/region_summary")

        if account_id:
            if not ACCOUNT_ID_RE.match(account_id):
                raise ValueError("account_id must match C-<digits>")
            return _pipeline_get(f"/facts/{account_id}")

        pub = _pipeline_get("/publication")
        with psycopg.connect(APP_DSN, row_factory=dict_row) as conn:
            rows = conn.execute(
                "SELECT account_id, display_name, region, segment, status, credit_vnd, "
                "confirmed_orders_count, confirmed_total_vnd, open_credit_requests, gold_version "
                "FROM serving.account_features ORDER BY account_id LIMIT 20"
            ).fetchall()
        return {"gold_version": pub.get("gold_version"), "rows": rows}

    @mcp.tool()
    def get_lineage(limit: int = 10) -> dict[str, Any]:
        """Lấy thông tin phiên bản Gold đã công bố và các sự kiện OpenLineage gần nhất.
        Quyền: viewer, analyst, admin.
        """
        require_tool_role("mcp-data", "get_lineage")
        if limit < 1 or limit > 50:
            raise ValueError("limit must be between 1 and 50")
        pub = _pipeline_get("/publication")
        lineage = _pipeline_get("/lineage/events", params={"limit": limit})
        return {
            "publication": pub,
            "gold_version": pub.get("gold_version"),
            "events": lineage.get("events", []),
        }


app = create_mcp_fastapi_app("mcp-data", register_tools)

