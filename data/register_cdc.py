"""Idempotent Debezium registration; credentials are read from env, never printed."""

import os
import time

import httpx

NAME = "day28-postgres"


def config():
    return {
        "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
        "tasks.max": "1",
        "database.hostname": "postgres",
        "database.port": "5432",
        "database.user": "cdc",
        "database.password": os.environ["CDC_PASSWORD"],
        "database.dbname": "capstone",
        "topic.prefix": "vin",
        "plugin.name": "pgoutput",
        "slot.name": "day28_slot",
        "publication.name": "day28_publication",
        "publication.autocreate.mode": "disabled",
        "table.include.list": "crm.accounts,erp.orders,erp.credit_requests",
        "snapshot.mode": "initial",
        "tombstones.on.delete": "true",
        "key.converter": "org.apache.kafka.connect.json.JsonConverter",
        "value.converter": "org.apache.kafka.connect.json.JsonConverter",
        "key.converter.schemas.enable": "false",
        "value.converter.schemas.enable": "false",
        "time.precision.mode": "connect",
        "decimal.handling.mode": "string",
        "heartbeat.interval.ms": "10000",
    }


def register():
    base = os.getenv("CONNECT_URL", "http://connect:8083")
    with httpx.Client(base_url=base, timeout=15) as client:
        desired = config()
        current = client.get(f"/connectors/{NAME}/config")
        if current.status_code == 404:
            response = client.post(
                "/connectors", json={"name": NAME, "config": desired}
            )
            if response.status_code != 201:
                raise RuntimeError(
                    f"CDC registration failed HTTP {response.status_code}"
                )
        else:
            current.raise_for_status()
            actual = current.json()
            if any(str(actual.get(k)) != str(v) for k, v in desired.items()):
                response = client.put(f"/connectors/{NAME}/config", json=desired)
                if response.status_code != 200:
                    raise RuntimeError(f"CDC update failed HTTP {response.status_code}")
        for _ in range(90):
            response = client.get(f"/connectors/{NAME}/status")
            if response.status_code in (404, 409, 503):
                # Connect acknowledges config before its asynchronous worker assignment.
                time.sleep(2)
                continue
            response.raise_for_status()
            status = response.json()
            tasks = status.get("tasks", [])
            if (
                status["connector"]["state"] == "RUNNING"
                and tasks
                and all(t["state"] == "RUNNING" for t in tasks)
            ):
                print("day28-postgres: connector + tasks RUNNING")
                return
            if status["connector"]["state"] == "FAILED" or any(
                t["state"] == "FAILED" for t in tasks
            ):
                raise RuntimeError(
                    "CDC task failed; inspect private Connect logs (not printed to evidence)"
                )
            time.sleep(2)
    raise TimeoutError("CDC connector did not become RUNNING")


if __name__ == "__main__":
    register()
