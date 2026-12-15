"""Execute the actual DAG and inspect persisted Airflow task-instance states.

Pauses both scheduled DAGs, uses `airflow dags test` on unique logical dates,
temporarily changes one credit value, restores the value and original pause state.
"""

import json
import subprocess
import time
from datetime import datetime, timezone

import httpx

from manage import ROOT, compose, read_env


def main():
    env = read_env(ROOT / ".env")
    dag_id = "day28_cdc_lakehouse"
    dags = (dag_id, "day28_documents_qdrant")
    lines = [
        f"Timestamp: {datetime.now(timezone.utc).isoformat()}",
        "Real Airflow 2.11.1 / LocalExecutor DAG and metadata DB",
        "",
    ]

    def record(value):
        lines.append(value)
        print(value, flush=True)

    def sql(statement, database="capstone"):
        result = subprocess.run(
            compose(
                "exec",
                "-T",
                "postgres",
                "psql",
                "-U",
                "postgres",
                "-d",
                database,
                "-At",
                "-v",
                "ON_ERROR_STOP=1",
                "-c",
                statement,
            ),
            cwd=ROOT,
            capture_output=True,
            text=True,
        )
        if result.returncode:
            raise RuntimeError("Postgres check failed")
        return result.stdout.strip().splitlines()[0]

    def airflow(*args):
        return subprocess.run(
            compose("exec", "-T", "airflow", "airflow", *args),
            cwd=ROOT,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
        )

    def run_dag():
        logical_date = datetime.now(timezone.utc).isoformat()
        result = airflow("dags", "test", dag_id, logical_date)
        # Dag test persists a genuine DagRun + TaskInstances even when the DAG fails.
        rows = json.loads(
            sql(
                f"SELECT coalesce(json_agg(row_to_json(t)), '[]'::json) FROM (SELECT ti.task_id,ti.state,ti.try_number FROM task_instance ti JOIN dag_run dr ON ti.dag_id=dr.dag_id AND ti.run_id=dr.run_id WHERE ti.dag_id='{dag_id}' AND dr.execution_date='{logical_date}'::timestamptz ORDER BY ti.task_id) t",
                "airflow",
            )
        )
        if not rows:
            raise RuntimeError(
                f"No Airflow task states persisted (CLI exit={result.returncode})"
            )
        return {r["task_id"]: r for r in rows}

    original, account, pause_states = None, None, {}
    with httpx.Client(
        base_url="http://127.0.0.1:28116",
        headers={"Authorization": f"Bearer {env['PIPELINE_TOKEN']}"},
        timeout=240,
    ) as client:
        try:
            for name in dags:
                value = sql(
                    f"SELECT is_paused FROM dag WHERE dag_id='{name}'", "airflow"
                )
                pause_states[name] = value == "t"
                result = airflow("dags", "pause", name)
                if result.returncode:
                    raise RuntimeError("Could not pause scheduled DAG")
            deadline = time.monotonic() + 240
            while int(
                sql(
                    "SELECT count(*) FROM dag_run WHERE dag_id IN ('day28_cdc_lakehouse','day28_documents_qdrant') AND state='running'",
                    "airflow",
                )
            ):
                if time.monotonic() > deadline:
                    raise TimeoutError("An existing DAG run did not finish")
                time.sleep(3)
            response = client.get("/publication")
            response.raise_for_status()
            baseline = response.json()
            row = json.loads(
                sql(
                    "SELECT row_to_json(t) FROM (SELECT id,credit_vnd,segment FROM crm.accounts ORDER BY id LIMIT 1)t"
                )
            )
            account, original = row["id"], row["credit_vnd"]
            ceiling = {
                "sme": 400_000_000,
                "mid": 2_000_000_000,
                "enterprise": 10_000_000_000,
            }[row["segment"]]
            sql(
                f"UPDATE crm.accounts SET credit_vnd={ceiling + 1_000_000},updated_at=now() WHERE id='{account}'"
            )
            time.sleep(2)
            bad = run_dag()
            assert bad["contract_check"]["state"] == "failed"
            assert bad["contract_check"]["try_number"] == 1
            assert bad["silver_to_gold"]["state"] == "upstream_failed"
            assert bad["publish"]["state"] == "upstream_failed"
            assert client.get("/publication").json() == baseline
            record(
                f"[PASS] Over-ceiling DAG task states: {json.dumps(bad, sort_keys=True)}"
            )
            record(
                f"[PASS] HTTP 422 failed immediately without retry; published Gold stayed v{baseline['gold_version']}"
            )
            sql(
                f"UPDATE crm.accounts SET credit_vnd={original},updated_at=now() WHERE id='{account}'"
            )
            time.sleep(2)
            fixed = run_dag()
            assert len(fixed) == 5 and all(
                r["state"] == "success" for r in fixed.values()
            )
            assert client.get(f"/facts/{account}").json()["credit_vnd"] == original
            original = None
            record(
                f"[PASS] Source repaired, actual DAG succeeded: {json.dumps(fixed, sort_keys=True)}"
            )
            return 0
        except Exception as exc:
            record(f"[FAIL] {type(exc).__name__}: {str(exc)[:180]}")
            return 1
        finally:
            if original is not None and account:
                sql(
                    f"UPDATE crm.accounts SET credit_vnd={original},updated_at=now() WHERE id='{account}'"
                )
            for name, paused in pause_states.items():
                airflow("dags", "pause" if paused else "unpause", name)
            text = "\n".join(lines) + "\n"
            for value in env.values():
                if len(value) >= 20:
                    text = text.replace(value, "[REDACTED]")
            (ROOT / "evidence").mkdir(exist_ok=True)
            (ROOT / "evidence/cp3-airflow.txt").write_text(text, encoding="utf-8")


if __name__ == "__main__":
    raise SystemExit(main())
