"""Luồng duyệt người + idempotency + từ chối theo vai trò, với mô hình giả và tool MCP giả (không cần mạng)."""
from langchain_core.language_models.fake_chat_models import GenericFakeChatModel
from langchain_core.messages import AIMessage
from langchain_core.tools import tool
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.types import Command

from agent import build_agent, run_turn

CALLS: list[dict] = []


@tool
async def create_credit_request(account_id: str, requested_vnd: int, reason: str, idempotency_key: str) -> str:
    """giả lập mcp-actions"""
    CALLS.append({"account_id": account_id, "idempotency_key": idempotency_key})
    return '{"request_id": "R-1", "created": true}'


@tool
async def read_erp(account_id: str) -> str:
    """giả lập mcp-data"""
    return "orders"


class FakeModel(GenericFakeChatModel):
    def bind_tools(self, tools, **kwargs):
        return self


def _credit_call(call_id: str) -> AIMessage:
    args = {"account_id": "C-1001", "requested_vnd": 200_000_000, "reason": "mở rộng kinh doanh"}
    return AIMessage("", tool_calls=[{"name": "create_credit_request", "args": args, "id": call_id}])


def _agent(role: str, replies: list[AIMessage], saver):
    tools = {"create_credit_request": create_credit_request, "read_erp": read_erp}
    return build_agent(role, f"{role}:t1", tools, FakeModel(messages=iter(replies)), saver)


async def test_interrupt_then_approve_then_replay_same_key():
    CALLS.clear()
    saver = InMemorySaver()
    replies = [_credit_call("a"), AIMessage("Đã tạo R-1"), _credit_call("b"), AIMessage("Vẫn là R-1")]
    agent = _agent("analyst", replies, saver)

    first = await run_turn(agent, "analyst:t1", {"messages": [{"role": "user", "content": "tạo yêu cầu"}]})
    assert first["status"] == "approval_required" and not CALLS
    assert first["interrupt"]["account_id"] == "C-1001"

    done = await run_turn(agent, "analyst:t1", Command(resume={"approved": True}))
    assert done["status"] == "done" and done["answer"] == "Đã tạo R-1"
    assert "create_credit_request" in done["tool_calls"] and len(CALLS) == 1

    await run_turn(agent, "analyst:t1", {"messages": [{"role": "user", "content": "gửi lại"}]})
    await run_turn(agent, "analyst:t1", Command(resume={"approved": True}))
    assert len(CALLS) == 2 and CALLS[0]["idempotency_key"] == CALLS[1]["idempotency_key"]


async def test_reject_writes_nothing():
    CALLS.clear()
    agent = _agent("analyst", [_credit_call("a"), AIMessage("Đã bị từ chối")], InMemorySaver())
    await run_turn(agent, "analyst:t1", {"messages": [{"role": "user", "content": "tạo yêu cầu"}]})
    result = await run_turn(agent, "analyst:t1", Command(resume={"approved": False}))
    assert result["status"] == "done" and not CALLS


async def test_viewer_gets_denied_stub():
    CALLS.clear()
    call_erp = AIMessage("", tool_calls=[{"name": "read_erp", "args": {"account_id": "C-1001"}, "id": "x"}])
    agent = _agent("viewer", [_credit_call("a"), call_erp, AIMessage("Bạn không có quyền")], InMemorySaver())
    result = await run_turn(agent, "viewer:t1", {"messages": [{"role": "user", "content": "đơn hàng và tạo yêu cầu"}]})
    assert result["status"] == "done" and not CALLS
    assert set(result["denied_tools"]) == {"create_credit_request", "read_erp"}


async def test_tools_cached_per_token(monkeypatch):
    import agent

    calls = []

    class FakeClient:
        def __init__(self, conns):
            calls.append(conns)

        async def get_tools(self):
            return [read_erp.model_copy()]

    monkeypatch.setattr(agent, "MultiServerMCPClient", FakeClient)
    monkeypatch.setenv("LITELLM_KEY", "sk-test")
    agent._tools_cache.clear()
    await agent.load_mcp_tools("token-a")
    await agent.load_mcp_tools("token-a")
    assert len(calls) == 1  # cùng token -> dùng cache
    await agent.load_mcp_tools("token-b")
    assert len(calls) == 2  # token khác -> không dùng chung
    assert "Bearer token-b" in str(calls[1])
