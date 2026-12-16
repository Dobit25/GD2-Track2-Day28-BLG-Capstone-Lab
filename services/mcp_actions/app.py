"""mcp-actions: Idempotent ERP write actions with strict JWT RBAC."""

from __future__ import annotations

import hashlib
import os
import re
from typing import Any

import psycopg
from mcp.server.fastmcp import FastMCP
from psycopg.rows import dict_row

from services.common.mcp_base import create_mcp_fastapi_app, require_tool_role

APP_DSN = os.getenv("APP_DSN", "")
ACCOUNT_ID_RE = re.compile(r"^C-[0-9]+$")


def _derive_request_id(idempotency_key: str) -> str:
    digest = hashlib.sha256(idempotency_key.encode("utf-8")).hexdigest()
    num = 100_000 + (int(digest[:10], 16) % 900_000)
    return f"R-{num}"


def register_tools(mcp: FastMCP) -> None:
    @mcp.tool()
    def create_credit_request(
        account_id: str,
        requested_vnd: int,
        reason: str,
        idempotency_key: str,
    ) -> dict[str, Any]:
        """Tạo yêu cầu nâng hạn mức tín dụng vào ERP (erp.credit_requests) một cách idempotent.
        Tham số: account_id (C-<số>), requested_vnd (1..5.000.000.000), reason, idempotency_key (8..80 ký tự).
        Quyền: CHỈ analyst và admin.
        """
        require_tool_role("mcp-actions", "create_credit_request")

        if not ACCOUNT_ID_RE.match(account_id or ""):
            raise ValueError("account_id must match C-<digits>")
        if not isinstance(requested_vnd, int) or requested_vnd <= 0 or requested_vnd > 5_000_000_000:
            raise ValueError("requested_vnd must satisfy 0 < requested_vnd <= 5000000000")
        reason_clean = (reason or "").strip()
        if not reason_clean or len(reason_clean) > 500:
            raise ValueError("reason must be 1..500 characters")
        idem = (idempotency_key or "").strip()
        if len(idem) < 8 or len(idem) > 80:
            raise ValueError("idempotency_key must be 8..80 characters")

        derived_id = _derive_request_id(idem)
        with psycopg.connect(APP_DSN, row_factory=dict_row, autocommit=False) as conn:
            acc = conn.execute(
                "SELECT id FROM crm.accounts WHERE id = %s", [account_id]
            ).fetchone()
            if not acc:
                raise ValueError(f"Account '{account_id}' does not exist in crm.accounts")

            inserted = conn.execute(
                """
                INSERT INTO erp.credit_requests (
                    id, account_id, requested_vnd, reason, status, idempotency_key, updated_at
                )
                VALUES (%s, %s, %s, %s, 'submitted', %s, NOW())
                ON CONFLICT (idempotency_key) DO NOTHING
                RETURNING id, status
                """,
                [derived_id, account_id, requested_vnd, reason_clean, idem],
            ).fetchone()

            if inserted:
                conn.commit()
                return {
                    "request_id": inserted["id"],
                    "status": inserted["status"],
                    "created": True,
                    "idempotent_replay": False,
                }

            existing = conn.execute(
                "SELECT id, status FROM erp.credit_requests WHERE idempotency_key = %s",
                [idem],
            ).fetchone()
            conn.commit()
            if not existing:
                raise RuntimeError("Idempotent lookup failed after conflict")
            return {
                "request_id": existing["id"],
                "status": existing["status"],
                "created": False,
                "idempotent_replay": True,
            }


app = create_mcp_fastapi_app("mcp-actions", register_tools)

