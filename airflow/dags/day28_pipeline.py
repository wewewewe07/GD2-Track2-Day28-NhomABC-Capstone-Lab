"""Two DAGs; data stays in the pipeline, only changed/run IDs travel through XCom."""

import json
import os
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.python import PythonOperator, ShortCircuitOperator


def step(name, run_id, **_):
    body = json.dumps({"airflow_run_id": run_id}).encode()
    request = urllib.request.Request(
        f"{os.environ['PIPELINE_URL']}/steps/{name}",
        data=body,
        method="POST",
        headers={
            "Authorization": f"Bearer {os.environ['PIPELINE_TOKEN']}",
            "Content-Type": "application/json",
        },
    )
    try:
        with urllib.request.urlopen(request, timeout=240) as response:
            result = json.load(response)
    except urllib.error.HTTPError as exc:
        if exc.code == 422:
            # Fail immediately (no retries); downstream Gold is upstream_failed.
            raise AirflowFailException(
                "Data contract failed; inspect MinIO contracts/quarantine"
            ) from None
        raise RuntimeError(f"Pipeline step {name} failed HTTP {exc.code}") from None
    if name in {"bronze", "docs_bronze"}:
        return result["changed"] or result.get("needs_processing", False)
    return {"changed": result.get("changed", False)}


def make_dag(dag_id, schedule, tasks):
    dag = DAG(
        dag_id,
        schedule=schedule,
        start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
        catchup=False,
        max_active_runs=1,
        default_args={"retries": 2, "retry_delay": timedelta(seconds=20)},
        dagrun_timeout=timedelta(minutes=9),
        tags=["day28", "data"],
    )
    previous = None
    for task_id, name in tasks:
        # Skip idle CDC only AFTER the Bronze version has been successfully published.
        # A crash/contract failure after Bronze must remain eligible for a retry.
        operator = ShortCircuitOperator if name == "bronze" else PythonOperator
        task = operator(
            task_id=task_id,
            python_callable=step,
            op_kwargs={"name": name, "run_id": "{{ run_id }}"},
            dag=dag,
        )
        if previous:
            previous >> task
        previous = task
    return dag


cdc_lakehouse = make_dag(
    "day28_cdc_lakehouse",
    "* * * * *",
    [
        ("cdc_to_bronze", "bronze"),
        ("bronze_to_silver", "silver"),
        ("contract_check", "contract"),
        ("silver_to_gold", "gold"),
        ("publish", "publish"),
    ],
)
documents_qdrant = make_dag(
    "day28_documents_qdrant",
    "*/10 * * * *",
    [
        ("docs_bronze", "docs_bronze"),
        ("docs_silver", "docs_silver"),
        ("docs_contract", "docs_contract"),
        ("docs_embed", "docs_embed"),
    ],
)
