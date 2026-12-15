"""CDC -> Delta -> contract -> Gold -> publication, with pinned read versions."""

from __future__ import annotations

import hashlib
import json
import re
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import pyarrow as pa
import yaml
from prometheus_client import CollectorRegistry, Counter, Gauge

from .schemas import SCHEMAS, TOPICS
from .storage import Lake, canonical


class ContractError(Exception):
    def __init__(self, failed):
        self.failed = failed
        super().__init__("Silver violates the data contract")


class NotPublished(Exception):
    pass


class Pipeline:
    STEPS = (
        "bronze",
        "silver",
        "contract",
        "gold",
        "publish",
        "docs_bronze",
        "docs_silver",
        "docs_contract",
        "docs_embed",
    )

    def __init__(
        self,
        lake: Lake,
        contract_path: Path,
        documents_path: Path,
        reader=None,
        publisher=None,
        indexer=None,
    ):
        self.lake, self.documents_path = lake, documents_path
        self.checks = yaml.safe_load(contract_path.read_text(encoding="utf-8"))[
            "checks"
        ]
        self.reader, self.publisher, self.indexer = reader, publisher, indexer
        self.lock = (
            threading.RLock()
        )  # one worker/replica; serialize steps and publication reads
        self.registry = CollectorRegistry()
        self.steps = Counter(
            "day28_pipeline_steps_total",
            "Completed pipeline steps",
            ["step", "outcome"],
            registry=self.registry,
        )
        self.gold_metric = Gauge(
            "day28_pipeline_gold_version",
            "Published Gold version",
            registry=self.registry,
        )
        self.published_metric = Gauge(
            "day28_pipeline_published_seconds",
            "Last publication Unix timestamp",
            registry=self.registry,
        )
        self.delay_metric = Gauge(
            "day28_pipeline_cdc_delay_seconds",
            "Latest published CDC delay",
            registry=self.registry,
        )
        self.reject_metric = Counter(
            "day28_pipeline_rejected_events_total",
            "Quarantined CDC envelopes",
            registry=self.registry,
        )
        self._refresh_metrics()

    def _refresh_metrics(self):
        manifest = self.lake.get("manifests/latest.json")
        if manifest:
            self.gold_metric.set(manifest["gold_version"])
            self.published_metric.set(manifest["published_seconds"])
            self.delay_metric.set(manifest["cdc_delay"])

    def versions(self, stream="data"):
        names = (
            ["accounts", "orders", "credit_requests"]
            if stream == "data"
            else ["documents"]
        )
        return {name: self.lake.version(f"silver/{name}") for name in names}

    def connection(self):
        connection = duckdb.connect()
        for name in ("accounts", "orders", "credit_requests", "documents"):
            connection.register(name, self.lake.arrow(f"silver/{name}"))
        return connection

    def lineage(self, step, run_id, event, rows=0, error=None):
        now = datetime.now(timezone.utc)
        datasets = {
            "bronze": (["kafka/vin.*"], ["bronze/cdc"]),
            "silver": (
                ["bronze/cdc"],
                ["silver/accounts", "silver/orders", "silver/credit_requests"],
            ),
            "contract": (
                ["silver/accounts", "silver/orders", "silver/credit_requests"],
                [],
            ),
            "gold": (
                ["silver/accounts", "silver/orders", "silver/credit_requests"],
                ["gold/account_facts", "gold/region_summary"],
            ),
            "publish": (
                ["gold/account_facts", "gold/region_summary"],
                ["serving.account_features", "manifests/latest.json"],
            ),
            "docs_bronze": (["documents.json"], ["bronze/documents"]),
            "docs_silver": (["bronze/documents"], ["silver/documents"]),
            "docs_contract": (["silver/documents"], []),
            "docs_embed": (["silver/documents"], ["qdrant/docs"]),
        }
        inputs, outputs = datasets[step]

        def dataset(name, output=False):
            row_count = (
                len(self.lake.read(name))
                if event == "COMPLETE" and name in SCHEMAS
                else rows
            )
            return {
                "namespace": self.lake.root,
                "name": name,
                "facets": {},
                **(
                    {
                        "outputFacets": {
                            "outputStatistics": {
                                "_producer": "https://github.com/OpenLineage/OpenLineage",
                                "_schemaURL": "https://openlineage.io/spec/facets/1-0-1/OutputStatisticsOutputDatasetFacet.json",
                                "rowCount": row_count,
                            }
                        }
                    }
                    if output
                    else {}
                ),
            }

        payload = {
            "eventType": event,
            "eventTime": now.isoformat(),
            "producer": "https://github.com/wewewewe07/GD2-Track2-Day28-NhomABC-Capstone-Lab",
            "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json",
            "run": {
                "runId": str(uuid.uuid5(uuid.NAMESPACE_URL, f"{run_id}:{step}")),
                "facets": {},
            },
            "job": {"namespace": "vin-day28", "name": step, "facets": {}},
            "inputs": [dataset(n) for n in inputs],
            "outputs": [dataset(n, True) for n in outputs],
        }
        if error:
            payload["run"]["facets"]["errorMessage"] = {
                "_producer": payload["producer"],
                "_schemaURL": "https://openlineage.io/spec/facets/1-0-0/ErrorMessageRunFacet.json",
                "message": error,
                "programmingLanguage": "python",
            }
        self.lake.put(
            f"lineage/{now:%Y%m%d}/{time.time_ns()}-{uuid.uuid4().hex}.json", payload
        )

    def run(self, step: str, run_id: str):
        if step not in self.STEPS:
            raise KeyError(step)
        with self.lock:
            self.lineage(step, run_id, "START")
            try:
                result = getattr(self, step)(run_id)
            except Exception as exc:
                self.steps.labels(
                    step,
                    "contract_failure" if isinstance(exc, ContractError) else "error",
                ).inc()
                self.lineage(step, run_id, "FAIL", error=type(exc).__name__)
                raise
            self.steps.labels(
                step, "ok"
            ).inc()  # also increments bronze heartbeat when idle
            self.lineage(step, run_id, "COMPLETE", result.get("rows", 0))
            return {"changed": False, **result}

    def offsets(self):
        offsets = self.lake.get("state/skipped-offsets.json", {})
        for row in self.lake.read("bronze/cdc"):
            key = f"{row['topic']}:{row['partition_id']}"
            offsets[key] = max(offsets.get(key, -1), row["offset_id"])
        return offsets

    def ingest(self, records: list[dict]):
        """The reader supplies raw Kafka records; useful for independent regression tests too."""
        offsets = self.offsets()
        valid, rejected, skipped = [], [], {}
        seen = set()
        for record in records:
            topic, partition, offset = (
                record["topic"],
                record["partition"],
                record["offset"],
            )
            key = f"{topic}:{partition}"
            identity = (topic, partition, offset)
            if offset <= offsets.get(key, -1) or identity in seen:
                continue
            seen.add(identity)
            try:
                raw = record["value"]
                if (
                    raw is None
                ):  # tombstone: the preceding delete event carries the semantics
                    skipped[key] = max(skipped.get(key, -1), offset)
                    continue
                envelope = json.loads(raw) if isinstance(raw, (str, bytes)) else raw
                envelope = envelope.get("payload", envelope)
                raw_key = record["key"]
                raw_key = (
                    json.loads(raw_key)
                    if isinstance(raw_key, (str, bytes))
                    else raw_key
                )
                raw_key = raw_key.get("payload", raw_key)
                row_id = raw_key["id"]
                prefix = {"accounts": "C", "orders": "O", "credit_requests": "R"}[
                    TOPICS[topic]
                ]
                if not re.fullmatch(prefix + r"-[0-9]+", row_id) or envelope[
                    "op"
                ] not in {"c", "r", "u", "d"}:
                    raise ValueError("invalid key or op")
                after = envelope.get("after")
                if envelope["op"] != "d" and (
                    not isinstance(after, dict) or after.get("id") != row_id
                ):
                    raise ValueError("missing after or key mismatch")
                valid.append(
                    {
                        "topic": topic,
                        "partition_id": partition,
                        "offset_id": offset,
                        "key_id": row_id,
                        "op": envelope["op"],
                        "after_json": canonical(after),
                        "source_ms": int(
                            envelope.get("source", {}).get("ts_ms")
                            or envelope.get("ts_ms")
                            or 0
                        ),
                    }
                )
            except (ValueError, TypeError, KeyError, AttributeError):
                # Do not store raw bytes: a malformed envelope might contain credentials.
                rejected.append(
                    {
                        "topic": topic,
                        "partition": partition,
                        "offset": offset,
                        "reason": "invalid CDC envelope",
                        "sha256": hashlib.sha256(
                            str(record.get("value")).encode()
                        ).hexdigest(),
                    }
                )
                skipped[key] = max(skipped.get(key, -1), offset)
        if rejected:
            self.lake.put(f"quarantine/envelopes/{uuid.uuid4().hex}.json", rejected)
            self.reject_metric.inc(len(rejected))
        changed = self.lake.write("bronze/cdc", valid, append=True)
        # Only advance skipped offsets AFTER accepted rows are durably appended.
        previous = self.lake.get("state/skipped-offsets.json", {})
        for key, value in skipped.items():
            previous[key] = max(previous.get(key, -1), value)
        if skipped:
            self.lake.put("state/skipped-offsets.json", previous)
        return {"changed": changed, "rows": len(valid), "rejected": len(rejected)}

    def bronze(self, _):
        if self.reader is None:
            raise RuntimeError("Kafka reader is not configured")
        result = self.ingest(self.reader(self.offsets()))
        completed = self.lake.get("state/processed-data.json", {})
        return {
            **result,
            "needs_processing": self.lake.version("bronze/cdc")
            != completed.get("bronze_version"),
        }

    def silver(self, _):
        bronze = self.lake.arrow("bronze/cdc")
        with duckdb.connect() as connection:
            connection.register("cdc", bronze)
            latest = (
                connection.execute(
                    "SELECT * FROM cdc QUALIFY row_number() OVER (PARTITION BY topic, key_id ORDER BY offset_id DESC) = 1"
                )
                .fetch_arrow_table()
                .to_pylist()
            )
        changed, rows = False, 0
        for topic, name in TOPICS.items():
            records = [
                json.loads(r["after_json"])
                for r in latest
                if r["topic"] == topic and r["op"] != "d"
            ]
            try:
                changed = self.lake.write(f"silver/{name}", records) or changed
            except (pa.ArrowException, TypeError, OverflowError) as exc:
                self.lake.put(
                    f"quarantine/types/{uuid.uuid4().hex}.json",
                    {"table": name, "error": type(exc).__name__},
                )
                raise ContractError(
                    [{"name": "silver_types", "dataset": name, "violations": 1}]
                ) from None
            rows += len(records)
        self.lake.put(
            "state/materialized-data.json",
            {"bronze_version": self.lake.version("bronze/cdc")},
        )
        return {"changed": changed, "rows": rows}

    def require_materialized(self):
        materialized = self.lake.get("state/materialized-data.json", {})
        if materialized.get("bronze_version") != self.lake.version("bronze/cdc"):
            raise ContractError([{"name": "silver_matches_bronze", "violations": 1}])

    def check(self, stream, run_id):
        results = []
        with self.connection() as connection:
            for check in self.checks:
                if check["stream"] != stream:
                    continue
                result = connection.execute(check["sql"]).fetchone()
                results.append({"name": check["name"], "violations": int(result[0])})
        failed = [r for r in results if r["violations"]]
        digest = hashlib.sha256(run_id.encode()).hexdigest()[:24]
        report = {
            "stream": stream,
            "silver_versions": self.versions(stream),
            "checks": results,
            "ok": not failed,
        }
        self.lake.put(f"contracts/{stream}/{digest}.json", report)
        if failed:
            self.lake.put(f"quarantine/contracts/{stream}-{digest}.json", report)
            raise ContractError(failed)
        self.lake.put(f"state/validated-{stream}.json", report)
        return {"ok": True, "checks": len(results), "rows": 0}

    def contract(self, run_id):
        return self.check("data", run_id)

    def gold(self, run_id):
        self.require_materialized()
        self.contract(run_id)  # cannot bypass the gate by calling /steps/gold directly
        with self.connection() as connection:
            facts = connection.execute("""
                WITH o AS (SELECT account_id, count(*) AS confirmed_order_count,
                    sum(amount_vnd)::BIGINT AS confirmed_total_vnd FROM orders
                    WHERE status IN ('confirmed','paid') GROUP BY account_id),
                r AS (SELECT account_id, count(*) AS open_request_count FROM credit_requests
                    WHERE status='submitted' GROUP BY account_id)
                SELECT a.id AS account_id, a.display_name, a.region, a.segment, a.status, a.credit_vnd,
                    coalesce(o.confirmed_order_count,0)::BIGINT AS confirmed_order_count,
                    coalesce(o.confirmed_total_vnd,0)::BIGINT AS confirmed_total_vnd,
                    coalesce(r.open_request_count,0)::BIGINT AS open_request_count
                FROM accounts a LEFT JOIN o ON a.id=o.account_id LEFT JOIN r ON a.id=r.account_id ORDER BY a.id
            """).fetch_arrow_table()
            connection.register("facts", facts)
            regions = (
                connection.execute("""SELECT region, count(*)::BIGINT AS account_count,
                sum(credit_vnd)::BIGINT AS credit_total_vnd, sum(confirmed_order_count)::BIGINT AS confirmed_order_count,
                sum(confirmed_total_vnd)::BIGINT AS confirmed_total_vnd, sum(open_request_count)::BIGINT AS open_request_count
                FROM facts GROUP BY region ORDER BY region""")
                .fetch_arrow_table()
                .to_pylist()
            )
        changed = self.lake.write("gold/account_facts", facts.to_pylist())
        changed = self.lake.write("gold/region_summary", regions) or changed
        pending = {
            "gold_version": self.lake.version("gold/account_facts"),
            "region_version": self.lake.version("gold/region_summary"),
            "silver_versions": self.versions(),
        }
        self.lake.put("state/pending-publication.json", pending)
        return {"changed": changed, "rows": facts.num_rows, **pending}

    def publish(self, run_id):
        self.require_materialized()
        self.contract(run_id)
        pending = self.lake.get("state/pending-publication.json")
        if not pending or pending["silver_versions"] != self.versions():
            raise ContractError(
                [{"name": "gold_matches_validated_silver", "violations": 1}]
            )
        existing = self.lake.get("manifests/latest.json")
        if existing and all(existing[k] == pending[k] for k in pending):
            self.lake.put(
                "state/processed-data.json",
                {"bronze_version": self.lake.version("bronze/cdc")},
            )
            return {
                "changed": False,
                "gold_version": existing["gold_version"],
                "rows": len(
                    self.lake.read("gold/account_facts", existing["gold_version"])
                ),
            }
        if self.publisher is None:
            raise RuntimeError("Postgres publisher is not configured")
        rows = self.lake.read("gold/account_facts", pending["gold_version"])
        now = time.time()
        self.publisher(rows, pending["gold_version"])
        source_ms = max(
            (r["source_ms"] for r in self.lake.read("bronze/cdc")), default=0
        )
        manifest = {
            **pending,
            "published_at": datetime.fromtimestamp(now, timezone.utc).isoformat(),
            "published_seconds": now,
            "cdc_delay": max(0, now - source_ms / 1000) if source_ms else 0,
        }
        self.lake.put("manifests/latest.json", manifest)
        self.lake.put(
            "state/processed-data.json",
            {"bronze_version": self.lake.version("bronze/cdc")},
        )
        self._refresh_metrics()
        return {
            "changed": True,
            "gold_version": pending["gold_version"],
            "rows": len(rows),
        }

    def publication(self):
        manifest = self.lake.get("manifests/latest.json")
        if not manifest:
            raise NotPublished("Gold has not been published")
        return manifest

    def facts(self, account_id):
        manifest = self.publication()
        for row in self.lake.read("gold/account_facts", manifest["gold_version"]):
            if row["account_id"] == account_id:
                return {**row, "gold_version": manifest["gold_version"]}
        raise KeyError(account_id)

    def regions(self):
        manifest = self.publication()
        return {
            "gold_version": manifest["gold_version"],
            "rows": self.lake.read("gold/region_summary", manifest["region_version"]),
        }

    def docs_bronze(self, _):
        documents = json.loads(self.documents_path.read_text(encoding="utf-8"))
        if not isinstance(documents, list) or not all(
            isinstance(d, dict) for d in documents
        ):
            raise ContractError([{"name": "documents_array", "violations": 1}])
        content = canonical(documents)
        revision = hashlib.sha256(content.encode()).hexdigest()
        previous = self.lake.read("bronze/documents")
        if (
            previous
            and max(previous, key=lambda r: r["sequence"])["revision"] == revision
        ):
            return {"changed": False, "rows": 0}
        sequence = max((r["sequence"] for r in previous), default=-1) + 1
        self.lake.write(
            "bronze/documents",
            [{"revision": revision, "sequence": sequence, "content_json": content}],
            append=True,
        )
        return {"changed": True, "rows": len(documents)}

    def docs_silver(self, _):
        previous = self.lake.read("bronze/documents")
        if not previous:
            raise ContractError(
                [{"name": "documents_snapshot_required", "violations": 1}]
            )
        documents = json.loads(
            max(previous, key=lambda r: r["sequence"])["content_json"]
        )
        try:
            changed = self.lake.write("silver/documents", documents)
        except (pa.ArrowException, TypeError, OverflowError) as exc:
            self.lake.put(
                f"quarantine/types/{uuid.uuid4().hex}.json",
                {"table": "documents", "error": type(exc).__name__},
            )
            raise ContractError([{"name": "document_types", "violations": 1}]) from None
        return {"changed": changed, "rows": len(documents)}

    def docs_contract(self, run_id):
        return self.check("documents", run_id)

    def docs_embed(self, run_id):
        self.docs_contract(run_id)
        if self.indexer is None:
            raise RuntimeError("Qdrant indexer is not configured")
        documents = self.lake.read("silver/documents")
        digest = hashlib.sha256(canonical(documents).encode()).hexdigest()
        changed = self.indexer(
            documents,
            self.lake.get("state/docs-index.json", {}).get("revision") == digest,
        )
        self.lake.put(
            "state/docs-index.json", {"revision": digest, "documents": len(documents)}
        )
        return {"changed": changed, "rows": len(documents)}
