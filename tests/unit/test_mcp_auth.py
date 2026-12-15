"""Chạy một MCP server thật (HTTP) và gọi qua langchain-mcp-adapters: JWT phải được kiểm trong từng tool."""
import socket
import threading
import time

import pytest
import uvicorn
from langchain_mcp_adapters.client import MultiServerMCPClient
from mcp.server.fastmcp import Context

from auth import issue
from common import authorize, make_server


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture(scope="module")
def server_url():
    mcp = make_server("mcp-test")

    @mcp.tool()
    async def read_erp(ctx: Context) -> dict:
        """tool thử"""
        claims = authorize(ctx, "mcp-test", "read_erp")
        return {"ok": True, "sub": claims["sub"]}

    port = _free_port()
    server = uvicorn.Server(uvicorn.Config(mcp.streamable_http_app(), port=port, log_level="error"))
    threading.Thread(target=server.run, daemon=True).start()
    while not server.started:
        time.sleep(0.05)
    yield f"http://127.0.0.1:{port}/mcp"
    server.should_exit = True


async def _call(url: str, token: str | None):
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    client = MultiServerMCPClient({"t": {"transport": "streamable_http", "url": url, "headers": headers}})
    (tool,) = await client.get_tools()
    tool.handle_tool_error = True
    return await tool.ainvoke({})


async def test_analyst_allowed(server_url):
    result = str(await _call(server_url, issue("analyst", "analyst")))
    assert '"ok":true' in result.replace(" ", "")


async def test_viewer_denied_at_mcp(server_url):
    assert "TỪ CHỐI" in str(await _call(server_url, issue("viewer", "viewer")))


async def test_missing_token_denied(server_url):
    assert "TỪ CHỐI" in str(await _call(server_url, None))
