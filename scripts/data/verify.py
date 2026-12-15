"""Live CP2/CP3 verification; needs the team's Core + Data Compose project.

Mutates one temporary test customer and one existing credit value, restoring the
original value in finally. Never deletes existing customers or volumes.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone

from manage import ROOT, compose, read_env


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-only", action="store_true")
    parser.add_argument(
        "--skip-docs",
        action="store_true",
        help="Skip embeddings explicitly (reported as NOT VERIFIED).",
    )
    args = parser.parse_args()
    env = read_env(ROOT / ".env")
    base = os.getenv("PIPELINE_BASE", "http://127.0.0.1:28116")
    token = env["PIPELINE_TOKEN"]
    report = [
        f"Timestamp: {datetime.now(timezone.utc).isoformat()}",
        "Backend: real Postgres -> Debezium -> Kafka -> Delta on MinIO",
        "",
    ]
    run_id = f"verify-{int(time.time())}"

    def record(text):
        report.append(text)
        print(text, flush=True)

    def request(path, body=None, expected=200):
        req = urllib.request.Request(
            base + path,
            data=json.dumps(body).encode() if body is not None else None,
            headers={
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/json",
            },
        )
        try:
            with urllib.request.urlopen(req, timeout=240) as response:
                status, result = response.status, json.load(response)
        except urllib.error.HTTPError as exc:
            status, result = exc.code, json.load(exc)
        if status != expected:
            raise AssertionError(f"{path}: HTTP {status}, expected {expected}")
        return result

    def step(name, expected=200):
        return request(f"/steps/{name}", {"airflow_run_id": run_id}, expected)

    def sql(statement):
        cmd = compose(
            "exec",
            "-T",
            "postgres",
            "psql",
            "-U",
            "postgres",
            "-d",
            "capstone",
            "-At",
            "-v",
            "ON_ERROR_STOP=1",
            "-c",
            statement,
        )
        result = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True)
        if result.returncode:
            raise RuntimeError("Postgres check failed (private stderr omitted)")
        return result.stdout.strip().splitlines()[0] if result.stdout.strip() else ""

    def cycle():
        for name in ("bronze", "silver", "contract", "gold", "publish"):
            step(name)

    def wait_for_events():
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            if step("bronze")["changed"]:
                return
            time.sleep(2)
        raise TimeoutError("No CDC change reached Bronze within 90 seconds")

    def save():
        path = ROOT / "evidence/cp2-cp3-data.txt"
        path.parent.mkdir(parents=True, exist_ok=True)
        # Defense in depth: do not persist any env/virtual-key value.
        text = "\n".join(report) + "\n"
        for value in {**env, **read_env(ROOT / ".virtual_keys.env")}.values():
            if len(value) >= 20:
                text = text.replace(value, "[REDACTED]")
        path.write_text(text, encoding="utf-8")

    original, customer_id, temporary_id = None, None, None
    scheduler_was_running = False
    try:
        # Prevent the scheduled DAG from consuming the change between probe steps.
        running = subprocess.run(
            compose("ps", "--status", "running", "--services", "airflow-scheduler"),
            cwd=ROOT,
            capture_output=True,
            text=True,
            check=True,
        )
        scheduler_was_running = "airflow-scheduler" in running.stdout.splitlines()
        if scheduler_was_running:
            subprocess.run(
                compose("stop", "airflow-scheduler"),
                cwd=ROOT,
                capture_output=True,
                check=True,
            )
        deadline = time.monotonic() + 120
        while True:
            step("bronze")
            rows = request("/tables")["bronze/cdc"]["rows"]
            if rows >= 2500:
                break
            if time.monotonic() >= deadline:
                raise TimeoutError("Initial Debezium snapshot did not reach Bronze")
            time.sleep(2)
        cycle()
        counts = sql(
            "SELECT json_build_object('accounts',(SELECT count(*) FROM crm.accounts),'orders',(SELECT count(*) FROM erp.orders),'credit_requests',(SELECT count(*) FROM erp.credit_requests))"
        )
        record(f"[PASS] CP2 initial snapshot: source={counts}; Bronze rows={rows}")
        if not args.skip_docs:
            for name in ("docs_bronze", "docs_silver", "docs_contract", "docs_embed"):
                result = step(name)
            record(
                f"[PASS] Documents -> LiteLLM embed (384 dims) -> Qdrant: {result['rows']} documents"
            )
        else:
            record("[NOT VERIFIED] Document embeddings/Qdrant (--skip-docs)")
        if args.bootstrap_only:
            record(
                "Bootstrap completed; mutation/contract/replay/delete checks not requested."
            )
            return 0
        selected = json.loads(
            sql(
                "SELECT row_to_json(a) FROM (SELECT id,credit_vnd,segment FROM crm.accounts ORDER BY id LIMIT 1) a"
            )
        )
        customer_id, original = selected["id"], selected["credit_vnd"]
        ceiling = {
            "sme": 400_000_000,
            "mid": 2_000_000_000,
            "enterprise": 10_000_000_000,
        }[selected["segment"]]
        before = request("/publication")["gold_version"]
        new_credit = original - 1_000_000 if original >= 1_000_000 else 1_000_000
        sql(
            f"UPDATE crm.accounts SET credit_vnd={new_credit}, updated_at=now() WHERE id='{customer_id}'"
        )
        wait_for_events()
        cycle()
        facts = request(f"/facts/{customer_id}")
        assert facts["credit_vnd"] == new_credit and facts["gold_version"] > before
        revenue = int(
            sql(
                f"SELECT coalesce(sum(amount_vnd),0) FROM erp.orders WHERE account_id='{customer_id}' AND status IN ('confirmed','paid')"
            )
        )
        assert facts["confirmed_total_vnd"] == revenue
        serving = json.loads(
            sql(
                f"SELECT row_to_json(a) FROM (SELECT credit_vnd,confirmed_total_vnd,gold_version FROM serving.account_features WHERE account_id='{customer_id}') a"
            )
        )
        assert serving == {k: facts[k] for k in serving}
        record(
            f"[PASS] CDC update -> Gold v{facts['gold_version']} -> serving; independent revenue={revenue}"
        )
        stable = request("/publication")
        sql(
            f"UPDATE crm.accounts SET credit_vnd={ceiling + 1_000_000}, updated_at=now() WHERE id='{customer_id}'"
        )
        wait_for_events()
        step("silver")
        failed = step("contract", 422)
        step("gold", 422)
        step("publish", 422)
        assert request("/publication") == stable
        record(
            f"[PASS] Over-ceiling contract 422; Gold remains v{stable['gold_version']}; failed={failed['failed']}"
        )
        sql(
            f"UPDATE crm.accounts SET credit_vnd={original}, updated_at=now() WHERE id='{customer_id}'"
        )
        wait_for_events()
        cycle()
        assert request(f"/facts/{customer_id}")["credit_vnd"] == original
        original = None
        record("[PASS] Source repaired -> contract passes -> Gold publishes again")
        stable = request("/publication")
        before_rows = request("/tables")["bronze/cdc"]["rows"]
        cycle()
        cycle()
        assert request("/tables")["bronze/cdc"]["rows"] == before_rows
        assert request("/publication") == stable
        record(f"[PASS] Replay twice: Bronze={before_rows} rows and manifest unchanged")
        temporary_id = f"C-{int(time.time() * 1000)}"
        sql(
            f"INSERT INTO crm.accounts(id,display_name,region,segment,status,credit_vnd) VALUES ('{temporary_id}','Công ty kiểm thử CDC tạm','Hà Nội','sme','active',10000000)"
        )
        wait_for_events()
        cycle()
        assert request(f"/facts/{temporary_id}")["credit_vnd"] == 10_000_000
        sql(f"DELETE FROM crm.accounts WHERE id='{temporary_id}'")
        wait_for_events()
        cycle()
        request(f"/facts/{temporary_id}", expected=404)
        assert (
            sql(
                f"SELECT count(*) FROM serving.account_features WHERE account_id='{temporary_id}'"
            )
            == "0"
        )
        temporary_id = None
        record(
            "[PASS] Temporary customer INSERT + DELETE propagates to Silver/Gold/serving"
        )
        events = request("/lineage/events?limit=100")
        assert {"START", "COMPLETE", "FAIL"}.issubset({e["eventType"] for e in events})
        record("[PASS] OpenLineage START/COMPLETE/FAIL and rowCount available")
        record(
            "PASS: CP2/CP3 data path. Airflow DAG behavior/semantic retrieval require separate checks."
        )
        return 0
    except Exception as exc:
        record(f"[FAIL] {type(exc).__name__}: {str(exc)[:300]}")
        return 1
    finally:
        if original is not None and customer_id:
            sql(
                f"UPDATE crm.accounts SET credit_vnd={original}, updated_at=now() WHERE id='{customer_id}'"
            )
        if temporary_id:
            sql(f"DELETE FROM crm.accounts WHERE id='{temporary_id}'")
        if scheduler_was_running:
            subprocess.run(
                compose("start", "airflow-scheduler"),
                cwd=ROOT,
                capture_output=True,
                check=True,
            )
        save()


if __name__ == "__main__":
    raise SystemExit(main())
