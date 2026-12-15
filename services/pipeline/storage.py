"""Delta tables plus atomic JSON objects; local backend exercises the same Delta code."""

from __future__ import annotations

import json
import os
from pathlib import Path

import boto3
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake
from deltalake.exceptions import TableNotFoundError

from .schemas import SCHEMAS


def canonical(value) -> str:
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )


class Lake:
    def __init__(self, root: str, options: dict | None = None):
        self.root = root.rstrip("/")
        self.options = options or {}
        self.s3 = None
        if root.startswith("s3://"):
            self.bucket, _, self.prefix = self.root[5:].partition("/")
            self.s3 = boto3.client(
                "s3",
                endpoint_url=self.options.get("AWS_ENDPOINT_URL"),
                aws_access_key_id=self.options.get("AWS_ACCESS_KEY_ID"),
                aws_secret_access_key=self.options.get("AWS_SECRET_ACCESS_KEY"),
                region_name="us-east-1",
            )

    @classmethod
    def from_env(cls):
        return cls(
            os.getenv("LAKE_URI", "s3://lake"),
            {
                "AWS_ENDPOINT_URL": os.getenv("S3_ENDPOINT", "http://minio:9000"),
                "AWS_ACCESS_KEY_ID": os.environ["MINIO_ROOT_USER"],
                "AWS_SECRET_ACCESS_KEY": os.environ["MINIO_ROOT_PASSWORD"],
                "AWS_REGION": "us-east-1",
                "AWS_ALLOW_HTTP": "true",
                "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
                "AWS_VIRTUAL_HOSTED_STYLE_REQUEST": "false",
            },
        )

    def uri(self, key: str) -> str:
        return f"{self.root}/{key}"

    def table(self, name: str, version: int | None = None):
        try:
            return DeltaTable(
                self.uri(name), version=version, storage_options=self.options
            )
        except TableNotFoundError:
            return None

    def version(self, name: str):
        table = self.table(name)
        return table.version() if table else None

    def read(self, name: str, version: int | None = None) -> list[dict]:
        table = self.table(name, version)
        return table.to_pyarrow_table().to_pylist() if table else []

    def arrow(self, name: str):
        return pa.Table.from_pylist(self.read(name), schema=SCHEMAS[name])

    def write(self, name: str, rows: list[dict], append: bool = False) -> bool:
        data = pa.Table.from_pylist(rows, schema=SCHEMAS[name])
        normalized = data.to_pylist()
        if (
            not append
            and self.version(name) is not None
            and canonical(sorted(self.read(name), key=canonical))
            == canonical(sorted(normalized, key=canonical))
        ):
            return False
        if append and not rows:
            return False
        write_deltalake(
            self.uri(name),
            data,
            mode="append" if append else "overwrite",
            schema_mode=None if append else "overwrite",
            storage_options=self.options,
        )
        return True

    def put(self, key: str, value):
        raw = canonical(value).encode("utf-8")
        if self.s3:
            self.s3.put_object(
                Bucket=self.bucket,
                Key=f"{self.prefix}/{key}".lstrip("/"),
                Body=raw,
                ContentType="application/json",
            )
        else:
            path = Path(self.root, key)
            path.parent.mkdir(parents=True, exist_ok=True)
            temporary = path.with_suffix(path.suffix + ".tmp")
            temporary.write_bytes(raw)
            temporary.replace(path)

    def get(self, key: str, default=None):
        if self.s3:
            try:
                obj = self.s3.get_object(
                    Bucket=self.bucket, Key=f"{self.prefix}/{key}".lstrip("/")
                )
                return json.loads(obj["Body"].read())
            except self.s3.exceptions.NoSuchKey:
                return default
        path = Path(self.root, key)
        return (
            json.loads(path.read_text(encoding="utf-8")) if path.exists() else default
        )

    def keys(self, prefix: str) -> list[str]:
        if self.s3:
            result = []
            for page in self.s3.get_paginator("list_objects_v2").paginate(
                Bucket=self.bucket, Prefix=f"{self.prefix}/{prefix}".lstrip("/")
            ):
                result.extend(
                    x["Key"][len(self.prefix) + 1 :] if self.prefix else x["Key"]
                    for x in page.get("Contents", [])
                )
            return sorted(result)
        return sorted(
            str(p.relative_to(self.root)).replace("\\", "/")
            for p in Path(self.root, prefix).rglob("*.json")
        )
