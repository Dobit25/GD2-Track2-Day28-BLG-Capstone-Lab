"""Shared FastAPI + FastMCP streamable HTTP base with JWT verification and Prometheus metrics."""

from __future__ import annotations

import contextvars
from contextlib import asynccontextmanager
from typing import Any, Callable

from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse
from mcp.server.fastmcp import FastMCP
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest

from services.common.auth import AuthError, extract_bearer_token, is_tool_allowed, verify_token

_current_auth_header: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "mcp_auth_header", default=None
)

TOOL_DENIED_COUNTER = Counter(
    "day28_agent_tool_denied_total",
    "Total number of tool calls denied due to RBAC",
    ["tool", "role"],
)

MCP_CALLS_COUNTER = Counter(
    "day28_mcp_tool_calls_total",
    "Total MCP tool calls handled",
    ["server", "tool", "outcome"],
)


def extract_mcp_auth_from_headers(headers: Any, server_name: str) -> str | None:
    """Extract Authorization or forwarded x-mcp-<server>-authorization header."""
    lowered = {k.lower(): v for k, v in headers.items()}
    if "authorization" in lowered and lowered["authorization"]:
        return lowered["authorization"]
    server_slug = server_name.lower()
    dash_key = f"x-mcp-{server_slug}-authorization"
    under_key = f"x-mcp-{server_slug.replace('-', '_')}-authorization"
    for key in (dash_key, under_key, "x-mcp-authorization"):
        if lowered.get(key):
            return lowered[key]
    for k, v in lowered.items():
        if k.startswith("x-mcp-") and k.endswith("-authorization") and v:
            return v
    return None


def require_tool_role(server_name: str, tool_name: str) -> dict[str, Any]:
    """Verify JWT from current MCP request context and enforce TOOL_ROLES matrix."""
    header_val = _current_auth_header.get()
    try:
        token = extract_bearer_token(header_val)
        claims = verify_token(token)
    except AuthError as exc:
        TOOL_DENIED_COUNTER.labels(tool=tool_name, role="anonymous").inc()
        MCP_CALLS_COUNTER.labels(server=server_name, tool=tool_name, outcome="denied").inc()
        raise PermissionError(f"UNAUTHORIZED ({exc.status_code}): {exc.message}") from exc

    role = claims["role"]
    if not is_tool_allowed(tool_name, role):
        TOOL_DENIED_COUNTER.labels(tool=tool_name, role=role).inc()
        MCP_CALLS_COUNTER.labels(server=server_name, tool=tool_name, outcome="denied").inc()
        raise PermissionError(f"FORBIDDEN (403): role '{role}' is not allowed to call '{tool_name}'")

    MCP_CALLS_COUNTER.labels(server=server_name, tool=tool_name, outcome="ok").inc()
    return claims


def create_mcp_fastapi_app(
    server_name: str,
    register_tools_fn: Callable[[FastMCP], None],
) -> FastAPI:
    """Create FastAPI wrapping FastMCP streamable HTTP at /mcp, /health, and /metrics."""
    mcp = FastMCP(
        server_name,
        stateless_http=True,
        json_response=True,
        streamable_http_path="/mcp",
    )
    register_tools_fn(mcp)
    mcp_app = mcp.streamable_http_app()

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        async with mcp.session_manager.run():
            yield

    app = FastAPI(title=server_name, lifespan=lifespan)

    @app.middleware("http")
    async def mcp_jwt_context_middleware(request: Request, call_next: Any) -> Response:
        if request.url.path.startswith("/mcp"):
            auth_header = extract_mcp_auth_from_headers(request.headers, server_name)
            try:
                token = extract_bearer_token(auth_header)
                verify_token(token)
            except AuthError as exc:
                return JSONResponse(
                    status_code=exc.status_code,
                    content={"detail": exc.message},
                )
            ctx_token = _current_auth_header.set(auth_header)
            try:
                return await call_next(request)
            finally:
                _current_auth_header.reset(ctx_token)
        return await call_next(request)

    @app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok", "service": server_name}

    @app.get("/metrics")
    def metrics() -> Response:
        return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)

    app.mount("/", mcp_app)
    return app

