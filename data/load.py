"""One-shot seed loader; never runs on pipeline startup or overwrites live source edits."""

import argparse
import json
import os
import time
from pathlib import Path

import psycopg
from psycopg import sql

from data.generate import write_dataset


def wait_database():
    for _ in range(60):
        try:
            return psycopg.connect(os.environ["SEED_DB_DSN"], connect_timeout=3)
        except psycopg.OperationalError:
            time.sleep(2)
    raise RuntimeError("Postgres did not finish bootstrap within 120 seconds")


def load(connection, directory: Path, seed: int):
    with connection.cursor() as cursor:
        cursor.execute("SELECT pg_advisory_xact_lock(hashtext('day28-seed'))")
        cursor.execute("CREATE SCHEMA IF NOT EXISTS day28_bootstrap")
        cursor.execute(
            "CREATE TABLE IF NOT EXISTS day28_bootstrap.seed (singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton), seed bigint NOT NULL)"
        )
        cursor.execute("SELECT seed FROM day28_bootstrap.seed")
        existing = cursor.fetchone()
        if existing:
            if existing[0] != seed:
                raise ValueError(
                    "Existing database has another seed; use a NEW isolated volume/project, never reseed live data"
                )
            return False
        cursor.execute(
            "SELECT (SELECT count(*) FROM crm.accounts) + (SELECT count(*) FROM erp.orders) + (SELECT count(*) FROM erp.credit_requests)"
        )
        if cursor.fetchone()[0]:
            raise ValueError(
                "Source tables already contain data without a seed marker; refusing to overwrite them"
            )
        for name, schema in (
            ("accounts", "crm"),
            ("orders", "erp"),
            ("credit_requests", "erp"),
        ):
            rows = json.loads((directory / f"{name}.json").read_text(encoding="utf-8"))
            columns = list(rows[0])
            statement = sql.SQL("INSERT INTO {}.{} ({}) VALUES ({})").format(
                sql.Identifier(schema),
                sql.Identifier(name),
                sql.SQL(",").join(map(sql.Identifier, columns)),
                sql.SQL(",").join(sql.Placeholder() for _ in columns),
            )
            cursor.executemany(
                statement, [tuple(row[c] for c in columns) for row in rows]
            )
        cursor.execute("INSERT INTO day28_bootstrap.seed(seed) VALUES (%s)", (seed,))
        return True


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seed", type=int, default=int(os.getenv("DATA_SEED", "28")))
    parser.add_argument(
        "--output", type=Path, default=Path(os.getenv("DATA_OUTPUT", "/data"))
    )
    args = parser.parse_args()
    # Validate the DB marker BEFORE writing docs for a different seed.
    with wait_database() as connection:
        with connection.cursor() as cursor:
            cursor.execute("SELECT to_regclass('day28_bootstrap.seed')")
            if cursor.fetchone()[0]:
                cursor.execute("SELECT seed FROM day28_bootstrap.seed")
                existing = cursor.fetchone()
                if existing and existing[0] != args.seed:
                    raise ValueError("Refusing to change an existing seed")
        manifest_path = args.output / "checksums.json"
        if manifest_path.exists():
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            if manifest["seed"] != args.seed:
                raise ValueError("Generated files belong to another seed")
        else:
            manifest = write_dataset(args.output, args.seed)
        changed = load(connection, args.output, args.seed)
    print(json.dumps({"changed": changed, **manifest}, ensure_ascii=False))
