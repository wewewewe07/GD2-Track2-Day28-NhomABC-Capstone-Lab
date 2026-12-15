"""Live semantic retrieval, Qdrant role filters and stale-document deletion."""

import subprocess
import time
from datetime import datetime, timezone

import httpx

from manage import ROOT, compose, read_env


def main():
    env = read_env(ROOT / ".env")
    keys = read_env(ROOT / ".virtual_keys.env")
    key = env.get("LITELLM_KEY_PIPELINE") or keys.get("PIPELINE_LITELLM_KEY")
    lines = [
        f"Timestamp: {datetime.now(timezone.utc).isoformat()}",
        "Real LiteLLM alias embed -> 384-dimensional local embeddings -> Qdrant",
        "",
    ]

    def print_line(value):
        lines.append(value)
        print(value, flush=True)

    with (
        httpx.Client(
            base_url="http://127.0.0.1:28116",
            headers={"Authorization": f"Bearer {env['PIPELINE_TOKEN']}"},
            timeout=240,
        ) as pipeline,
        httpx.Client(
            base_url="http://127.0.0.1:28107",
            headers={"api-key": env["QDRANT_API_KEY"]},
            timeout=60,
        ) as qdrant,
        httpx.Client(
            base_url="http://127.0.0.1:28108",
            headers={"Authorization": f"Bearer {key}"},
            timeout=120,
        ) as llm,
    ):

        def index():
            for step in ("docs_bronze", "docs_silver", "docs_contract", "docs_embed"):
                response = pipeline.post(
                    f"/steps/{step}",
                    json={"airflow_run_id": f"verify-docs-{time.time_ns()}"},
                )
                response.raise_for_status()

        def count():
            response = qdrant.post(
                "/collections/docs/points/count", json={"exact": True}
            )
            response.raise_for_status()
            return response.json()["result"]["count"]

        def edit_docs(restore=False):
            # Run on the seed volume; pipeline's own /data mount stays read-only.
            code = "from pathlib import Path; import json; p=Path('/data/documents.json'); b=Path('/data/verify-documents.backup'); "
            if restore:
                code += "p.write_bytes(b.read_bytes()); b.unlink()"
            else:
                code += "b.write_bytes(p.read_bytes()); rows=json.loads(p.read_bytes()); assert len(rows)>40; p.write_text(json.dumps(rows[:-1],ensure_ascii=False),encoding='utf-8')"
            result = subprocess.run(
                compose(
                    "run", "--rm", "-T", "--no-deps", "seed-data", "python", "-c", code
                ),
                cwd=ROOT,
                capture_output=True,
                text=True,
            )
            if result.returncode:
                raise RuntimeError(
                    "Temporary document edit failed (private stderr omitted)"
                )

        edited = False
        try:
            index()
            original_count = count()
            assert original_count >= 40
            response = llm.post(
                "/v1/embeddings",
                json={
                    "model": "embed",
                    "input": ["Ai được phê duyệt hạn mức tín dụng?"],
                },
            )
            response.raise_for_status()
            vector = response.json()["data"][0]["embedding"]
            assert len(vector) == 384
            role_counts = {}
            for role, allowed in (
                ("viewer", ["viewer"]),
                ("analyst", ["viewer", "analyst"]),
                ("admin", ["viewer", "analyst", "admin"]),
            ):
                role_filter = {"must": [{"key": "min_role", "match": {"any": allowed}}]}
                response = qdrant.post(
                    "/collections/docs/points/search",
                    json={
                        "vector": vector,
                        "limit": 5,
                        "filter": role_filter,
                        "with_payload": True,
                    },
                )
                response.raise_for_status()
                hits = response.json()["result"]
                assert hits and all(h["payload"]["min_role"] in allowed for h in hits)
                assert any(h["payload"]["doc_id"] == "DOC-CREDIT-03" for h in hits)
                response = qdrant.post(
                    "/collections/docs/points/count",
                    json={"exact": True, "filter": role_filter},
                )
                response.raise_for_status()
                role_counts[role] = response.json()["result"]["count"]
                print_line(
                    f"[PASS] {role} role filter in Qdrant query; top-5={[h['payload']['doc_id'] for h in hits]}"
                )
            assert (
                role_counts["viewer"]
                < role_counts["analyst"]
                < role_counts["admin"]
                == original_count
            )
            print_line(
                f"[PASS] 384 dimensions, {original_count} indexed docs; visible counts={role_counts}"
            )
            edit_docs()
            edited = True
            index()
            assert count() == original_count - 1
            print_line(
                "[PASS] Removed source document disappears from Silver and Qdrant"
            )
            edit_docs(restore=True)
            edited = False
            index()
            assert count() == original_count
            print_line("[PASS] Original documents restored and reindexed")
            return 0
        except Exception as exc:
            print_line(f"[FAIL] {type(exc).__name__} (upstream details omitted)")
            return 1
        finally:
            if edited:
                edit_docs(restore=True)
                index()
            text = "\n".join(lines) + "\n"
            for value in {**env, **keys}.values():
                if len(value) >= 20:
                    text = text.replace(value, "[REDACTED]")
            (ROOT / "evidence").mkdir(exist_ok=True)
            (ROOT / "evidence/cp3-documents.txt").write_text(text, encoding="utf-8")


if __name__ == "__main__":
    raise SystemExit(main())
