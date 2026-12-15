"""Exercise the real HTTP adapter with controlled upstream failures and responses."""

import httpx
import pytest

from data.generate import generate
from pipeline.integrations import index_documents


@pytest.fixture
def http_adapters(monkeypatch):
    actual_client = httpx.Client
    requests = []
    state = {"dims": 384, "points": [], "count": 0}

    def handler(request):
        import json

        body = json.loads(request.content) if request.content else {}
        requests.append((request.method, request.url.path, body))
        if request.url.path == "/v1/embeddings":
            assert body["model"] == "embed"
            assert len(body["input"]) <= 16
            return httpx.Response(
                200,
                json={
                    "data": [
                        {"index": i, "embedding": [0.1] * state["dims"]}
                        for i in range(len(body["input"]))
                    ]
                },
            )
        if request.url.path == "/collections/docs" and request.method == "GET":
            return httpx.Response(
                200, json={"result": {"config": {"params": {"vectors": {"size": 384}}}}}
            )
        if request.url.path.endswith("/count"):
            return httpx.Response(200, json={"result": {"count": state["count"]}})
        if request.url.path.endswith("/points"):
            state["points"].extend(body["points"])
        return httpx.Response(200, json={"result": {"status": "completed"}})

    def client(*args, **kwargs):
        return actual_client(*args, **kwargs, transport=httpx.MockTransport(handler))

    monkeypatch.setattr("pipeline.integrations.httpx.Client", client)
    monkeypatch.setenv("QDRANT_API_KEY", "test-only-qdrant")
    monkeypatch.setenv("LITELLM_KEY_PIPELINE", "test-only-embed")
    return requests, state


def test_index_batches_payloads_stable_ids_and_deletes(http_adapters):
    requests, state = http_adapters
    documents = generate(99)["documents"]
    assert index_documents(documents)
    assert len(state["points"]) == 49
    for document, point in zip(documents, state["points"]):
        assert point["payload"] == {**document, "doc_id": document["id"]}
    first_ids = [p["id"] for p in state["points"]]
    state["points"] = []
    assert index_documents(documents)
    assert first_ids == [p["id"] for p in state["points"]]
    delete = next(body for method, path, body in requests if path.endswith("/delete"))
    assert delete["filter"]["must_not"][0]["match"]["any"] == [
        d["id"] for d in documents
    ]
    assert {
        body["field_name"] for _, path, body in requests if path.endswith("/index")
    } == {"doc_id", "category", "min_role"}


def test_wrong_vector_dimensions_stop_before_upsert(http_adapters):
    _, state = http_adapters
    state["dims"] = 12
    with pytest.raises(ValueError, match="384"):
        index_documents(generate()["documents"])
    assert state["points"] == []


def test_unchanged_index_repopulates_missing_collection_data(http_adapters):
    requests, state = http_adapters
    documents = generate()["documents"]
    state["count"] = len(documents)
    assert index_documents(documents, unchanged=True) is False
    assert not any(path == "/v1/embeddings" for _, path, _ in requests)
    state["count"] -= 1
    assert index_documents(documents, unchanged=True) is True
