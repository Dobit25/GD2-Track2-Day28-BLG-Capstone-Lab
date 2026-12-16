"""Shared JWT authentication and RBAC matrix for Capstone Day 28."""

from __future__ import annotations

import os
import time
from typing import Any

import jwt
from fastapi import Header, HTTPException

JWT_ISSUER = "vin-day28"
JWT_ALGORITHM = "HS256"
VALID_ROLES = frozenset({"viewer", "analyst", "admin", "research"})

TOOL_ROLES: dict[str, frozenset[str]] = {
    "describe_dataset": frozenset({"viewer", "analyst", "admin", "research"}),
    "read_crm": frozenset({"viewer", "analyst", "admin"}),
    "read_erp": frozenset({"analyst", "admin"}),
    "query_gold": frozenset({"viewer", "analyst", "admin"}),
    "get_lineage": frozenset({"viewer", "analyst", "admin"}),
    "search_documents": frozenset({"viewer", "analyst", "admin", "research"}),
    "get_document": frozenset({"viewer", "analyst", "admin", "research"}),
    "create_credit_request": frozenset({"analyst", "admin"}),
    "run_python": frozenset({"viewer", "analyst", "admin"}),
    "ask_research_agent": frozenset({"analyst", "admin"}),
}

ROLE_RANK: dict[str, int] = {
    "viewer": 1,
    "research": 1,
    "analyst": 2,
    "admin": 3,
}


class AuthError(Exception):
    """Raised when JWT authentication or authorization fails."""

    def __init__(self, message: str, status_code: int = 401) -> None:
        super().__init__(message)
        self.message = message
        self.status_code = status_code


def get_jwt_secret() -> str:
    secret = os.getenv("JWT_SECRET", "").strip()
    if not secret:
        raise RuntimeError("JWT_SECRET environment variable is not set")
    return secret


def issue_token(sub: str, role: str, ttl: int = 3600, secret: str | None = None) -> str:
    """Issue a signed HS256 JWT with mandatory iss, sub, role, iat, exp claims."""
    if role not in VALID_ROLES:
        raise ValueError(f"Invalid role: {role}")
    now = int(time.time())
    payload: dict[str, Any] = {
        "iss": JWT_ISSUER,
        "sub": sub,
        "role": role,
        "iat": now,
        "exp": now + ttl,
    }
    key = secret or get_jwt_secret()
    return jwt.encode(payload, key, algorithm=JWT_ALGORITHM)


def extract_bearer_token(header_value: str | None) -> str:
    """Extract bearer token from Authorization header."""
    if not header_value:
        raise AuthError("Missing Authorization header", status_code=401)
    parts = header_value.strip().split(" ", 1)
    if len(parts) != 2 or parts[0].lower() != "bearer" or not parts[1].strip():
        raise AuthError("Invalid Authorization header format", status_code=401)
    return parts[1].strip()


def verify_token(token: str, secret: str | None = None) -> dict[str, Any]:
    """Verify JWT strictly with HS256, fixed issuer, and required claims."""
    if not token:
        raise AuthError("Empty bearer token", status_code=401)
    key = secret or get_jwt_secret()
    try:
        claims = jwt.decode(
            token,
            key,
            algorithms=[JWT_ALGORITHM],
            issuer=JWT_ISSUER,
            options={
                "require": ["exp", "sub", "role", "iss"],
                "verify_signature": True,
                "verify_exp": True,
                "verify_iss": True,
            },
        )
    except jwt.ExpiredSignatureError as exc:
        raise AuthError("Token expired", status_code=401) from exc
    except jwt.InvalidTokenError as exc:
        raise AuthError(f"Invalid token: {exc}", status_code=401) from exc

    role = claims.get("role")
    sub = claims.get("sub")
    if not isinstance(sub, str) or not sub.strip():
        raise AuthError("Invalid subject claim", status_code=401)
    if role not in VALID_ROLES:
        raise AuthError(f"Forbidden role: {role}", status_code=403)
    return claims


def is_tool_allowed(tool_name: str, role: str) -> bool:
    """Check whether role is authorized to invoke tool_name."""
    allowed = TOOL_ROLES.get(tool_name)
    if allowed is None:
        return False
    return role in allowed


def allowed_doc_roles(role: str) -> list[str]:
    """Return list of document min_role values visible to the given role."""
    rank = ROLE_RANK.get(role, 0)
    if rank >= ROLE_RANK["admin"]:
        return ["viewer", "analyst", "admin"]
    if rank >= ROLE_RANK["analyst"]:
        return ["viewer", "analyst"]
    if rank >= ROLE_RANK["viewer"]:
        return ["viewer"]
    return []


def require_http_user(authorization: str | None = Header(default=None)) -> dict[str, Any]:
    """FastAPI dependency returning verified JWT claims."""
    try:
        token = extract_bearer_token(authorization)
        return verify_token(token)
    except AuthError as exc:
        raise HTTPException(status_code=exc.status_code, detail=exc.message) from exc

