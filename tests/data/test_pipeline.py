"""Regression tests use real Delta + DuckDB, independent truth and injected source changes."""

import time
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from data.generate import CAPS, canonical, generate, write_dataset
from pipeline.app import create_app
from pipeline.engine import ContractError, Pipeline
from pipeline.storage import Lake

ROOT = Path(__file__).resolve().parents[2]


def events(dataset):
    result = []
    for name, schema in (
        ("accounts", "crm"),
        ("orders", "erp"),
        ("credit_requests", "erp"),
    ):
        for offset, row in enumerate(dataset[name]):
            result.append(event(name, row, offset, schema=schema))
    return result


def event(name, row, offset, op="r", schema=None, partition=0):
    schema = schema or ("crm" if name == "accounts" else "erp")
    return {
        "topic": f"vin.{schema}.{name}",
        "partition": partition,
        "offset": offset,
        "key": {"id": row["id"]},
        "value": {
            "op": op,
            "after": row if op != "d" else None,
            "source": {"ts_ms": int(time.time() * 1000)},
        },
    }


@pytest.fixture
def setup(tmp_path):
    dataset = generate(31415)
    docs = tmp_path / "documents.json"
    docs.write_bytes(canonical(dataset["documents"]))
    published = []
    indexed = []
    pipeline = Pipeline(
        Lake(str(tmp_path / "lake")),
        ROOT / "contracts/silver.yaml",
        docs,
        publisher=lambda rows, version: published.append((rows, version)),
        indexer=lambda rows, same: indexed.append((rows, same)) or not same,
    )
    pipeline.ingest(events(dataset))
    pipeline.run("silver", "initial")
    return pipeline, dataset, published, indexed


def publish(pipeline, run="test"):
    for step in ("contract", "gold", "publish"):
        pipeline.run(step, run)


def test_generator_deterministic_and_realistic(tmp_path):
    first = write_dataset(tmp_path / "a", 123)
    second = write_dataset(tmp_path / "b", 123)
    assert first == second
    for path in (tmp_path / "a").iterdir():
        assert path.read_bytes() == (tmp_path / "b" / path.name).read_bytes()
    assert first != write_dataset(tmp_path / "c", 124)
    dataset = generate(123)
    assert [
        len(dataset[n]) for n in ("accounts", "orders", "credit_requests", "documents")
    ] == [200, 2000, 300, 49]
    assert len({a["region"] for a in dataset["accounts"]}) == 8
    assert all(
        a["credit_vnd"] <= CAPS[a["segment"]] and a["credit_vnd"] % 1_000_000 == 0
        for a in dataset["accounts"]
    )
    assert any(
        d["id"] == "DOC-VENDOR-07" and "system prompt" in d["content"]
        for d in dataset["documents"]
    )


def test_gold_matches_independent_source_truth(setup):
    pipeline, dataset, published, _ = setup
    publish(pipeline)
    for account in dataset["accounts"]:
        eligible = [
            o
            for o in dataset["orders"]
            if o["account_id"] == account["id"] and o["status"] in {"confirmed", "paid"}
        ]
        actual = pipeline.facts(account["id"])
        assert actual["confirmed_total_vnd"] == sum(o["amount_vnd"] for o in eligible)
        assert actual["confirmed_order_count"] == len(eligible)
        assert actual["open_request_count"] == sum(
            r["account_id"] == account["id"] and r["status"] == "submitted"
            for r in dataset["credit_requests"]
        )
    assert len(published[-1][0]) == 200
    assert len(pipeline.regions()["rows"]) == 8


def test_replay_and_restart_do_not_change_versions(setup):
    pipeline, dataset, published, _ = setup
    publish(pipeline)
    manifest = pipeline.publication()
    assert pipeline.ingest(events(dataset))["changed"] is False
    for step in ("silver", "contract", "gold", "publish"):
        pipeline.run(step, "replay")
    assert pipeline.publication() == manifest
    assert len(pipeline.lake.read("bronze/cdc")) == 2500
    assert len(published) == 1
    restarted = Pipeline(
        pipeline.lake,
        ROOT / "contracts/silver.yaml",
        pipeline.documents_path,
        publisher=pipeline.publisher,
    )
    assert restarted.ingest(events(dataset))["changed"] is False
    assert (
        restarted.facts(dataset["accounts"][17]["id"])["gold_version"]
        == manifest["gold_version"]
    )


def test_contract_blocks_over_ceiling_and_recovers(setup):
    pipeline, dataset, published, _ = setup
    publish(pipeline)
    original = dataset["accounts"][0]
    baseline = pipeline.facts(original["id"])
    invalid = {**original, "credit_vnd": CAPS[original["segment"]] + 1_000_000}
    pipeline.ingest([event("accounts", invalid, 200, "u")])
    pipeline.run("silver", "bad")
    for step in ("contract", "gold", "publish"):
        with pytest.raises(ContractError) as error:
            pipeline.run(step, "bad")
        assert any(f["name"] == "credit_segment_ceiling" for f in error.value.failed)
    assert pipeline.facts(original["id"]) == baseline
    assert len(published) == 1
    assert pipeline.lake.keys("quarantine/contracts/")
    pipeline.ingest(
        [event("accounts", {**original, "credit_vnd": 20_000_000}, 201, "u")]
    )
    pipeline.run("silver", "fixed")
    publish(pipeline, "fixed")
    assert pipeline.facts(original["id"])["credit_vnd"] == 20_000_000
    assert pipeline.publication()["gold_version"] > baseline["gold_version"]


def test_delete_customer_and_children_propagates(setup):
    pipeline, dataset, published, _ = setup
    publish(pipeline)
    customer = dataset["accounts"][0]
    changes = [event("accounts", customer, 200, "d")]
    for name, start in (("orders", 2000), ("credit_requests", 300)):
        changes.extend(
            event(name, row, start + i, "d")
            for i, row in enumerate(
                r for r in dataset[name] if r["account_id"] == customer["id"]
            )
        )
    pipeline.ingest(changes)
    pipeline.run("silver", "delete")
    publish(pipeline, "delete")
    with pytest.raises(KeyError):
        pipeline.facts(customer["id"])
    assert len(published[-1][0]) == 199


def test_foreign_key_violation_blocks_publish(setup):
    pipeline, dataset, _, _ = setup
    publish(pipeline)
    before = pipeline.publication()
    orphan = {**dataset["orders"][0], "id": "O-999999", "account_id": "C-999999"}
    pipeline.ingest([event("orders", orphan, 2000)])
    pipeline.run("silver", "orphan")
    with pytest.raises(ContractError):
        pipeline.run("gold", "orphan")
    assert pipeline.publication() == before


def test_candidate_is_not_visible_before_publication(setup):
    pipeline, dataset, _, _ = setup
    publish(pipeline)
    account = dataset["accounts"][4]
    old = pipeline.facts(account["id"])
    pipeline.ingest(
        [event("accounts", {**account, "credit_vnd": 10_000_000}, 200, "u")]
    )
    pipeline.run("silver", "pending")
    pipeline.run("gold", "pending")
    assert pipeline.facts(account["id"]) == old
    pipeline.run("publish", "pending")
    assert pipeline.facts(account["id"])["credit_vnd"] == 10_000_000


def test_publish_rejects_candidate_for_old_silver(setup):
    pipeline, dataset, _, _ = setup
    publish(pipeline)
    baseline = pipeline.publication()
    pipeline.run("gold", "candidate")
    pipeline.ingest(
        [
            event(
                "accounts",
                {**dataset["accounts"][0], "credit_vnd": 10_000_000},
                200,
                "u",
            )
        ]
    )
    pipeline.run("silver", "changed")
    with pytest.raises(ContractError):
        pipeline.run("publish", "stale")
    assert pipeline.publication() == baseline


def test_unmaterialized_cdc_cannot_be_marked_published(setup):
    pipeline, dataset, _, _ = setup
    publish(pipeline)
    baseline = pipeline.publication()
    pipeline.ingest(
        [
            event(
                "accounts",
                {**dataset["accounts"][0], "credit_vnd": 10_000_000},
                200,
                "u",
            )
        ]
    )
    # A direct publish must not acknowledge new Bronze while Silver is stale.
    for step in ("gold", "publish"):
        with pytest.raises(ContractError, match="contract"):
            pipeline.run(step, "skip-silver")
    assert pipeline.publication() == baseline
    pipeline.reader = lambda _: []
    assert pipeline.run("bronze", "recover")["needs_processing"] is True
    pipeline.run("silver", "recover")
    publish(pipeline)
    assert pipeline.facts(dataset["accounts"][0]["id"])["credit_vnd"] == 10_000_000


def test_failed_publisher_does_not_advance_manifest(setup):
    pipeline, dataset, published, _ = setup
    publish(pipeline)
    baseline = pipeline.publication()
    pipeline.ingest(
        [
            event(
                "accounts",
                {**dataset["accounts"][0], "credit_vnd": 10_000_000},
                200,
                "u",
            )
        ]
    )
    pipeline.run("silver", "changed")
    pipeline.run("gold", "changed")
    good = pipeline.publisher
    pipeline.publisher = lambda *_: (_ for _ in ()).throw(
        RuntimeError("database unavailable")
    )
    with pytest.raises(RuntimeError):
        pipeline.run("publish", "fail")
    assert pipeline.publication() == baseline
    pipeline.publisher = good
    pipeline.run("publish", "retry")
    assert len(published) == 2


def test_bad_envelope_and_tombstone_do_not_block_next_batch(setup):
    pipeline, dataset, _, _ = setup
    invalid = event("accounts", dataset["accounts"][0], 200)
    invalid["value"] = b"not-json"
    tombstone = {**invalid, "offset": 201, "value": None}
    result = pipeline.ingest([invalid, tombstone])
    assert result == {"changed": False, "rows": 0, "rejected": 1}
    assert pipeline.offsets()["vin.crm.accounts:0"] == 201
    assert pipeline.ingest([invalid, tombstone])["rejected"] == 0
    assert pipeline.ingest(
        [
            event(
                "accounts",
                {**dataset["accounts"][0], "credit_vnd": 10_000_000},
                202,
                "u",
            )
        ]
    )["changed"]


def test_bronze_failure_recovery_is_not_short_circuited(setup):
    pipeline, _, _, _ = setup
    pipeline.reader = lambda _: []
    assert pipeline.run("bronze", "after-crash")["needs_processing"] is True
    publish(pipeline)
    result = pipeline.run("bronze", "idle")
    assert result["changed"] is False and result["needs_processing"] is False


def test_document_ingestion_failure_does_not_mark_index_complete(setup):
    pipeline, _, _, _ = setup
    pipeline.run("docs_bronze", "docs")
    pipeline.run("docs_silver", "docs")
    pipeline.indexer = lambda *_: (_ for _ in ()).throw(
        RuntimeError("embedding unavailable")
    )
    with pytest.raises(RuntimeError):
        pipeline.run("docs_embed", "bad-embed")
    assert pipeline.lake.get("state/docs-index.json") is None


def test_documents_revision_deletion_and_role_contract(setup):
    pipeline, dataset, _, indexed = setup
    for step in ("docs_bronze", "docs_silver", "docs_contract", "docs_embed"):
        pipeline.run(step, "docs")
    assert len(indexed[-1][0]) == 49
    assert pipeline.run("docs_bronze", "same")["changed"] is False
    documents = dataset["documents"][:-1]
    pipeline.documents_path.write_bytes(canonical(documents))
    for step in ("docs_bronze", "docs_silver", "docs_embed"):
        pipeline.run(step, "docs-delete")
    assert len(indexed[-1][0]) == 48
    documents[0]["min_role"] = "unknown"
    pipeline.documents_path.write_bytes(canonical(documents))
    pipeline.run("docs_bronze", "bad-role")
    pipeline.run("docs_silver", "bad-role")
    with pytest.raises(ContractError):
        pipeline.run("docs_embed", "bad-role")
    assert len(indexed) == 2


def test_api_authorization_contract_and_lineage(setup, monkeypatch):
    pipeline, dataset, _, _ = setup
    monkeypatch.setenv("PIPELINE_TOKEN", "test-only-pipeline-token")
    headers = {"Authorization": "Bearer test-only-pipeline-token"}
    with TestClient(create_app(pipeline)) as client:
        assert client.get("/health").status_code == 200
        assert client.get("/publication").status_code == 401
        assert client.get("/publication", headers=headers).status_code == 503
        for step in ("contract", "gold", "publish"):
            assert (
                client.post(
                    f"/steps/{step}",
                    json={"airflow_run_id": "api-test"},
                    headers=headers,
                ).status_code
                == 200
            )
        assert (
            client.get(
                f"/facts/{dataset['accounts'][0]['id']}", headers=headers
            ).status_code
            == 200
        )
        assert client.get("/facts/C-999999", headers=headers).status_code == 404
        assert (
            client.post(
                "/steps/nope", json={"airflow_run_id": "test"}, headers=headers
            ).status_code
            == 404
        )
        events = client.get("/lineage/events", headers=headers).json()
        assert {e["eventType"] for e in events} == {"START", "COMPLETE"}
        assert any(
            e["outputs"]
            and e["outputs"][0]["outputFacets"]["outputStatistics"]["rowCount"] == 200
            for e in events
        )
        assert "day28_pipeline_gold_version" in client.get("/metrics").text
        invalid = {**dataset["accounts"][0], "credit_vnd": 20_000_000_000}
        pipeline.ingest([event("accounts", invalid, 200, "u")])
        pipeline.run("silver", "bad")
        assert (
            client.post(
                "/steps/publish", json={"airflow_run_id": "bad"}, headers=headers
            ).status_code
            == 422
        )
