"""Real adapters. No source-DB reads are used to construct Bronze/Silver/Gold."""

from __future__ import annotations

import math
import os
import time
import uuid

import httpx
import psycopg
from confluent_kafka import Consumer, KafkaError, TopicPartition

from .schemas import TOPICS


def kafka_records(offsets: dict) -> list[dict]:
    consumer = Consumer(
        {
            "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
            "group.id": "day28-delta-reader",
            "enable.auto.commit": False,
            "enable.partition.eof": True,
            "auto.offset.reset": "error",
            "log_level": 0,
        }
    )
    try:
        assignments, ends = [], {}
        for topic in TOPICS:
            metadata = consumer.list_topics(topic, timeout=10).topics.get(topic)
            if metadata is None or metadata.error:
                raise RuntimeError("CDC topics are not ready")
            for partition in metadata.partitions:
                low, high = consumer.get_watermark_offsets(
                    TopicPartition(topic, partition), timeout=10
                )
                start = offsets.get(f"{topic}:{partition}", -1) + 1
                # Never silently skip events removed by Kafka retention.
                if start < low:
                    raise RuntimeError(
                        "Kafka retention exceeded the durable Bronze offset; restore/re-snapshot explicitly"
                    )
                if start < high:
                    assignments.append(TopicPartition(topic, partition, start))
                    ends[(topic, partition)] = high
        if not assignments:
            return []
        consumer.assign(assignments)
        records = []
        deadline = time.monotonic() + 20
        while ends and time.monotonic() < deadline and len(records) < 10000:
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                if message.error().code() == KafkaError._PARTITION_EOF:
                    ends.pop((message.topic(), message.partition()), None)
                    continue
                raise RuntimeError("Kafka poll failed")
            identity = (message.topic(), message.partition())
            if identity not in ends or message.offset() >= ends[identity]:
                continue
            records.append(
                {
                    "topic": message.topic(),
                    "partition": message.partition(),
                    "offset": message.offset(),
                    "key": message.key(),
                    "value": message.value(),
                }
            )
            if message.offset() + 1 >= ends[identity]:
                ends.pop(identity)
        return records
    finally:
        consumer.close()


def publish_postgres(rows: list[dict], gold_version: int):
    columns = (
        "account_id",
        "display_name",
        "region",
        "segment",
        "status",
        "credit_vnd",
        "confirmed_order_count",
        "confirmed_total_vnd",
        "open_request_count",
    )
    with psycopg.connect(os.environ["INGEST_DB_DSN"]) as connection:
        with connection.cursor() as cursor:
            cursor.execute("SELECT pg_advisory_xact_lock(hashtext('day28-publish'))")
            ids = [r["account_id"] for r in rows]
            cursor.execute(
                "DELETE FROM serving.account_features WHERE NOT (account_id = ANY(%s))",
                (ids,),
            )
            cursor.executemany(
                """
                INSERT INTO serving.account_features
                (account_id, display_name, region, segment, status, credit_vnd, confirmed_order_count, confirmed_total_vnd, open_request_count, gold_version)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT (account_id) DO UPDATE SET
                display_name=EXCLUDED.display_name, region=EXCLUDED.region, segment=EXCLUDED.segment,
                status=EXCLUDED.status, credit_vnd=EXCLUDED.credit_vnd, confirmed_order_count=EXCLUDED.confirmed_order_count,
                confirmed_total_vnd=EXCLUDED.confirmed_total_vnd, open_request_count=EXCLUDED.open_request_count,
                gold_version=EXCLUDED.gold_version, published_at=now()
            """,
                [tuple(r[c] for c in columns) + (gold_version,) for r in rows],
            )


def index_documents(documents: list[dict], unchanged: bool = False) -> bool:
    qdrant_url = os.getenv("QDRANT_URL", "http://qdrant:6333")
    with httpx.Client(
        base_url=qdrant_url,
        headers={"api-key": os.environ["QDRANT_API_KEY"]},
        timeout=60,
    ) as qdrant:
        response = qdrant.get("/collections/docs")
        created = response.status_code == 404
        if created:
            qdrant.put(
                "/collections/docs",
                json={"vectors": {"size": 384, "distance": "Cosine"}},
            ).raise_for_status()
        else:
            response.raise_for_status()
            if response.json()["result"]["config"]["params"]["vectors"]["size"] != 384:
                raise ValueError(
                    "Existing Qdrant docs collection must have 384 dimensions"
                )
        for field in ("doc_id", "category", "min_role"):
            qdrant.put(
                "/collections/docs/index?wait=true",
                json={"field_name": field, "field_schema": "keyword"},
            ).raise_for_status()
        # A restart/recreated collection must be repopulated even if the Delta digest is unchanged.
        count = qdrant.post("/collections/docs/points/count", json={"exact": True})
        count.raise_for_status()
        if (
            unchanged
            and not created
            and count.json()["result"]["count"] == len(documents)
        ):
            return False
        with httpx.Client(
            base_url=os.getenv("LITELLM_URL", "http://litellm:4000"),
            headers={"Authorization": f"Bearer {os.environ['LITELLM_KEY_PIPELINE']}"},
            timeout=120,
        ) as embeddings:
            for start in range(0, len(documents), 16):
                batch = documents[start : start + 16]
                response = embeddings.post(
                    "/v1/embeddings",
                    json={
                        "model": "embed",
                        "input": [f"{d['title']}\n{d['content']}" for d in batch],
                    },
                )
                response.raise_for_status()
                data = sorted(response.json()["data"], key=lambda d: d["index"])
                if [item["index"] for item in data] != list(range(len(batch))):
                    raise ValueError(
                        "Embedding result indices do not match the input batch"
                    )
                points = []
                for document, item in zip(batch, data):
                    vector = item["embedding"]
                    if len(vector) != 384 or not all(
                        isinstance(v, (int, float)) and math.isfinite(v) for v in vector
                    ):
                        raise ValueError("Embedding must contain 384 finite numbers")
                    points.append(
                        {
                            "id": str(uuid.uuid5(uuid.NAMESPACE_URL, document["id"])),
                            "vector": vector,
                            "payload": {**document, "doc_id": document["id"]},
                        }
                    )
                qdrant.put(
                    "/collections/docs/points?wait=true", json={"points": points}
                ).raise_for_status()
        qdrant.post(
            "/collections/docs/points/delete?wait=true",
            json={
                "filter": {
                    "must_not": [
                        {
                            "key": "doc_id",
                            "match": {"any": [d["id"] for d in documents]},
                        }
                    ]
                }
            },
        ).raise_for_status()
    return True
