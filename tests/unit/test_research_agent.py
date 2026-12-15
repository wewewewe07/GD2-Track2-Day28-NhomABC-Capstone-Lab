"""research-agent nói đúng giao thức A2A v1.0 (và v0.3), tìm kiếm/LLM được giả lập."""
import importlib.util
import os
from pathlib import Path

import httpx
import pytest

os.environ.setdefault("A2A_TOKEN", "a2a-test-token-0123456789")
_path = Path(__file__).resolve().parents[2] / "services" / "research-agent" / "app.py"
_spec = importlib.util.spec_from_file_location("research_app", _path)
ra = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(ra)

AUTH = {"Authorization": f"Bearer {os.environ['A2A_TOKEN']}", "A2A-Version": "1.0"}


def _send(text: str) -> dict:
    return {
        "jsonrpc": "2.0",
        "id": "1",
        "method": "SendMessage",
        "params": {"message": {"messageId": "m1", "role": "ROLE_USER", "parts": [{"text": text}]}},
    }


@pytest.fixture
def client():
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=ra.app), base_url="http://t")


async def test_card_public_and_post_needs_token(client):
    card = (await client.get("/.well-known/agent-card.json")).json()
    assert card["name"] == "research-agent" and card["skills"][0]["id"] == "policy-research"
    assert card["url"] == card["supportedInterfaces"][0]["url"]
    assert (await client.post("/", json=_send("x"))).status_code == 401
    assert (await client.post("/", json=_send("x"), headers={"Authorization": "Bearer sai"})).status_code == 401


async def test_completed_with_answer_and_sources(client, monkeypatch):
    async def search(q, top_k=4):
        return [{"doc_id": "DOC-CREDIT-02", "title": "Trần", "content": "sme 400 triệu"}]

    async def summarize(q, docs):
        return "Trần sme là 400 triệu [DOC-CREDIT-02]."

    monkeypatch.setattr(ra, "search_documents", search)
    monkeypatch.setattr(ra, "summarize", summarize)
    task = (await client.post("/", json=_send("Trần hạn mức?"), headers=AUTH)).json()["result"]["task"]
    assert task["status"]["state"] == "TASK_STATE_COMPLETED"
    artifacts = {a["name"]: a["parts"][0]["text"] for a in task["artifacts"]}
    assert "[DOC-CREDIT-02]" in artifacts["answer"] and artifacts["sources"] == "DOC-CREDIT-02"
    states = [m["parts"][0]["text"] for m in task["history"] if m["role"] == "ROLE_AGENT"]
    assert states[:2] == ["Đang tìm tài liệu", "Tìm thấy 1 tài liệu"]


async def test_error_ends_failed_not_hanging(client, monkeypatch):
    async def broken(q, top_k=4):
        raise ConnectionError("qdrant down")

    monkeypatch.setattr(ra, "search_documents", broken)
    task = (await client.post("/", json=_send("x"), headers=AUTH)).json()["result"]["task"]
    assert task["status"]["state"] == "TASK_STATE_FAILED"
    assert "qdrant down" in task["status"]["message"]["parts"][0]["text"]
