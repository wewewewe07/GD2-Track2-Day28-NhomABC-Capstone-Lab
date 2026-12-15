"""Khung chung cho 3 MCP server: FastMCP streamable HTTP + /health + /metrics + kiểm quyền mỗi tool."""
import os

from mcp.server.fastmcp import Context, FastMCP
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest
from starlette.requests import Request
from starlette.responses import JSONResponse, Response

from auth import DENIED, AuthError, allowed, bearer, verify

TOOL_CALLS = Counter("day28_mcp_tool_calls_total", "Lượt gọi tool MCP", ["server", "tool"])


def make_server(name: str) -> FastMCP:
    mcp = FastMCP(
        name,
        host="0.0.0.0",
        port=int(os.environ.get("PORT", "8000")),
        stateless_http=True,
        json_response=True,
    )

    @mcp.custom_route("/health", methods=["GET"])
    async def health(_: Request) -> Response:
        return JSONResponse({"status": "ok"})

    @mcp.custom_route("/metrics", methods=["GET"])
    async def metrics(_: Request) -> Response:
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    return mcp


async def sql(query: str, params: tuple = ()) -> list[dict]:
    """Chạy một câu SQL (tham số hóa) trên db capstone bằng vai trò agent_app."""
    import psycopg
    from psycopg.rows import dict_row

    # shortcut: mở kết nối mỗi lần gọi, đủ cho lab; tải cao thì đổi sang psycopg_pool
    async with await psycopg.AsyncConnection.connect(os.environ["APP_DB_DSN"], row_factory=dict_row) as conn:
        cur = await conn.execute(query, params)
        rows = await cur.fetchall() if cur.description else []
        await conn.commit()
        return rows


def authorize(ctx: Context, server: str, tool: str) -> dict:
    """Verify JWT lấy từ header của request MCP (không từ tham số tool), rồi kiểm ma trận quyền."""
    TOOL_CALLS.labels(server, tool).inc()
    request = ctx.request_context.request
    try:
        claims = verify(bearer(request.headers.get("authorization") if request else None))
    except AuthError as e:
        raise PermissionError(f"TỪ CHỐI: {e}") from e
    if not allowed(tool, claims["role"]):
        DENIED.labels(tool, claims["role"]).inc()
        raise PermissionError(f"TỪ CHỐI: vai trò {claims['role']} không được dùng {tool}")
    return claims
