"""JWT + ma trận quyền dùng chung cho agent-api, 3 MCP server và research-agent.

Mỗi service tự verify token bằng module này (không tin service khác).
"""
import os
import time

import jwt
from prometheus_client import Counter

ISSUER = "vin-day28"
ROLES = {"viewer", "analyst", "admin", "research"}
DENIED = Counter("day28_agent_tool_denied_total", "Tool bị từ chối theo vai trò", ["tool", "role"])

_ALL = {"viewer", "analyst", "admin", "research"}
_USERS = {"viewer", "analyst", "admin"}
_WRITERS = {"analyst", "admin"}

# Ma trận quyền: docs/API-SPEC.md
TOOL_ROLES = {
    "describe_dataset": _ALL,
    "read_crm": _USERS,
    "read_erp": _WRITERS,
    "query_gold": _USERS,
    "get_lineage": _USERS,
    "search_documents": _ALL,
    "get_document": _ALL,
    "create_credit_request": _WRITERS,
    "run_python": _USERS,
    "ask_research_agent": _WRITERS,
}

# min_role của tài liệu mà mỗi vai trò được thấy (viewer < analyst < admin).
# research chỉ được analyst/admin gọi qua ask_research_agent nên xem ngang analyst.
DOC_ROLES = {
    "viewer": ["viewer"],
    "analyst": ["viewer", "analyst"],
    "admin": ["viewer", "analyst", "admin"],
    "research": ["viewer", "analyst"],
}


class AuthError(Exception):
    def __init__(self, message: str, status: int = 401):
        super().__init__(message)
        self.status = status


def _secret() -> str:
    secret = os.environ.get("JWT_SECRET", "")
    if len(secret) < 24:
        raise RuntimeError("JWT_SECRET thiếu hoặc ngắn hơn 24 ký tự")
    return secret


def issue(sub: str, role: str, ttl: int = 3600) -> str:
    if role not in ROLES:
        raise ValueError(f"vai trò lạ: {role}")
    now = int(time.time())
    claims = {"iss": ISSUER, "sub": sub, "role": role, "iat": now, "exp": now + ttl}
    return jwt.encode(claims, _secret(), algorithm="HS256")


def verify(token: str) -> dict:
    try:
        claims = jwt.decode(
            token,
            _secret(),
            algorithms=["HS256"],  # cố định: không nhận "none" hay thuật toán khác
            issuer=ISSUER,
            options={"require": ["exp", "iat", "iss", "sub", "role"]},
        )
    except jwt.PyJWTError as e:
        raise AuthError(f"token không hợp lệ: {e}") from e
    if claims["role"] not in ROLES:
        raise AuthError("vai trò không được phép", status=403)
    return claims


def bearer(header: str | None) -> str:
    scheme, _, token = (header or "").partition(" ")
    if scheme.lower() != "bearer" or not token:
        raise AuthError("thiếu header Authorization: Bearer <token>")
    return token.strip()


def allowed(tool: str, role: str) -> bool:
    return role in TOOL_ROLES.get(tool, ())
