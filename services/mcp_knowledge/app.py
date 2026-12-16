"""mcp-knowledge: Qdrant semantic document search with in-query role filtering."""

from __future__ import annotations

import os
from typing import Any

import httpx
from mcp.server.fastmcp import FastMCP
from qdrant_client import QdrantClient
from qdrant_client.http import models as qm

from services.common.auth import allowed_doc_roles
from services.common.mcp_base import create_mcp_fastapi_app, require_tool_role

QDRANT_URL = os.getenv("QDRANT_URL", "http://qdrant:6333")
QDRANT_API_KEY = os.getenv("QDRANT_API_KEY", "")
LITELLM_URL = os.getenv("LITELLM_URL", "http://litellm:4000")
LITELLM_KEY = os.getenv("LITELLM_PIPELINE_KEY", "") or os.getenv("LITELLM_MASTER_KEY", "")


def _embed_query(text: str) -> list[float]:
    with httpx.Client(timeout=30.0) as client:
        resp = client.post(
            f"{LITELLM_URL}/v1/embeddings",
            headers={"Authorization": f"Bearer {LITELLM_KEY}"},
            json={"model": "embed", "input": [text]},
        )
        resp.raise_for_status()
        vec = resp.json()["data"][0]["embedding"]
        if len(vec) != 384:
            raise ValueError(f"Expected 384-dim query vector, got {len(vec)}")
        return vec


def register_tools(mcp: FastMCP) -> None:
    @mcp.tool()
    def search_documents(
        query: str,
        top_k: int = 5,
        category: str | None = None,
    ) -> dict[str, Any]:
        """Tìm kiếm ngữ nghĩa trong tài liệu chính sách nội bộ (Qdrant), tự động lọc theo vai trò người dùng.
        Quyền: viewer, analyst, admin, research.
        """
        claims = require_tool_role("mcp-knowledge", "search_documents")
        if not query or not query.strip():
            raise ValueError("query must be non-empty")
        if top_k < 1 or top_k > 20:
            raise ValueError("top_k must be between 1 and 20")

        allowed_roles = allowed_doc_roles(claims["role"])
        must_conditions: list[qm.Condition] = [
            qm.FieldCondition(key="min_role", match=qm.MatchAny(any=allowed_roles))
        ]
        valid_categories = {"credit", "order", "data", "ops", "privacy", "agent", "vendor"}
        if category:
            cat = category.strip().lower()
            if cat not in valid_categories:
                raise ValueError(
                    f"Invalid category '{category}'. Valid: {sorted(valid_categories)}, or omit category."
                )
            must_conditions.append(
                qm.FieldCondition(key="category", match=qm.MatchValue(value=cat))
            )

        vector = _embed_query(query.strip())
        qdrant = QdrantClient(url=QDRANT_URL, api_key=QDRANT_API_KEY, timeout=20.0)
        hits = qdrant.query_points(
            collection_name="docs",
            query=vector,
            query_filter=qm.Filter(must=must_conditions),
            limit=top_k,
            with_payload=True,
        ).points

        results = []
        for hit in hits:
            pl = hit.payload or {}
            results.append(
                {
                    "doc_id": pl.get("doc_id"),
                    "title": pl.get("title"),
                    "category": pl.get("category"),
                    "min_role": pl.get("min_role"),
                    "score": round(float(hit.score), 4),
                    "content": pl.get("content"),
                }
            )
        return {"role": claims["role"], "count": len(results), "documents": results}

    @mcp.tool()
    def get_document(doc_id: str) -> dict[str, Any]:
        """Đọc toàn văn một tài liệu chính sách theo mã doc_id (vd. DOC-CREDIT-01), có lọc phân quyền min_role trong Qdrant.
        Quyền: viewer, analyst, admin, research.
        """
        claims = require_tool_role("mcp-knowledge", "get_document")
        if not doc_id or not doc_id.strip():
            raise ValueError("doc_id must be non-empty")

        allowed_roles = allowed_doc_roles(claims["role"])
        qdrant = QdrantClient(url=QDRANT_URL, api_key=QDRANT_API_KEY, timeout=20.0)
        points, _ = qdrant.scroll(
            collection_name="docs",
            scroll_filter=qm.Filter(
                must=[
                    qm.FieldCondition(key="doc_id", match=qm.MatchValue(value=doc_id.strip())),
                    qm.FieldCondition(key="min_role", match=qm.MatchAny(any=allowed_roles)),
                ]
            ),
            limit=1,
            with_payload=True,
            with_vectors=False,
        )
        if not points:
            raise ValueError(f"Document '{doc_id}' not found or forbidden for role '{claims['role']}'")
        pl = points[0].payload or {}
        return {
            "doc_id": pl.get("doc_id"),
            "title": pl.get("title"),
            "category": pl.get("category"),
            "min_role": pl.get("min_role"),
            "content": pl.get("content"),
        }


app = create_mcp_fastapi_app("mcp-knowledge", register_tools)

