"""Delta Lake and MinIO/local JSON object storage abstraction."""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

import boto3
from botocore.exceptions import ClientError
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake
from deltalake.exceptions import TableNotFoundError

from .config import Settings

_SAFE_KEY_RE = re.compile(r"[^A-Za-z0-9._-]+")


def safe_run_id(run_id: str) -> str:
    """Sanitize Airflow run_id for deterministic S3/file object names."""
    cleaned = _SAFE_KEY_RE.sub("_", (run_id or "manual").strip())
    return cleaned.strip("._") or "manual"


class LakeStore:
    """Manages Delta tables and JSON objects on MinIO S3 or a local directory."""

    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._local_root = Path(settings.local_lake_dir) if settings.local_lake_dir else None
        if self._local_root is not None:
            self._local_root.mkdir(parents=True, exist_ok=True)
            self._storage_options: dict[str, str] = {}
            self._s3 = None
        else:
            self._storage_options = {
                "AWS_ENDPOINT_URL": settings.minio_endpoint,
                "AWS_ACCESS_KEY_ID": settings.minio_access_key,
                "AWS_SECRET_ACCESS_KEY": settings.minio_secret_key,
                "AWS_ALLOW_HTTP": "true",
                "AWS_REGION": "us-east-1",
                "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
            }
            self._s3 = boto3.client(
                "s3",
                endpoint_url=settings.minio_endpoint,
                aws_access_key_id=settings.minio_access_key,
                aws_secret_access_key=settings.minio_secret_key,
                region_name="us-east-1",
            )

    def table_uri(self, name: str) -> str:
        clean_name = name.strip("/")
        if self._local_root is not None:
            return str((self._local_root / clean_name).resolve())
        return f"s3://{self._settings.lake_bucket}/{clean_name}"

    def open_table(self, name: str, version: int | None = None) -> DeltaTable | None:
        uri = self.table_uri(name)
        try:
            if version is None:
                return DeltaTable(uri, storage_options=self._storage_options)
            return DeltaTable(uri, version=version, storage_options=self._storage_options)
        except TableNotFoundError:
            return None

    def read_table(
        self, name: str, empty_schema: pa.Schema | None = None, version: int | None = None
    ) -> tuple[pa.Table, int | None]:
        dt = self.open_table(name, version=version)
        if dt is None:
            if empty_schema is not None:
                return pa.Table.from_pylist([], schema=empty_schema), None
            return pa.table({}), None
        return dt.to_pyarrow_table(), dt.version()

    def write_table(self, name: str, table: pa.Table, mode: str) -> int:
        uri = self.table_uri(name)
        if self._local_root is not None:
            Path(uri).mkdir(parents=True, exist_ok=True)
        kwargs: dict[str, Any] = {
            "mode": mode,
            "storage_options": self._storage_options,
        }
        if mode == "overwrite":
            kwargs["schema_mode"] = "overwrite"
        write_deltalake(uri, table, **kwargs)
        dt = DeltaTable(uri, storage_options=self._storage_options)
        return int(dt.version())

    def table_info(self, name: str) -> dict[str, Any]:
        dt = self.open_table(name)
        if dt is None:
            return {"table": name, "exists": False, "version": None, "rows": 0}
        tbl = dt.to_pyarrow_table()
        return {
            "table": name,
            "exists": True,
            "version": int(dt.version()),
            "rows": int(tbl.num_rows),
        }

    def put_json(self, key: str, payload: Any) -> None:
        clean_key = key.lstrip("/")
        body = (json.dumps(payload, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
        if self._local_root is not None:
            target = self._local_root / clean_key
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(body)
            return
        self._s3.put_object(
            Bucket=self._settings.lake_bucket,
            Key=clean_key,
            Body=body,
            ContentType="application/json",
        )

    def get_json(self, key: str) -> Any | None:
        clean_key = key.lstrip("/")
        if self._local_root is not None:
            target = self._local_root / clean_key
            if not target.is_file():
                return None
            return json.loads(target.read_text(encoding="utf-8"))
        try:
            resp = self._s3.get_object(Bucket=self._settings.lake_bucket, Key=clean_key)
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            if code in ("NoSuchKey", "404", "NotFound"):
                return None
            raise
        return json.loads(resp["Body"].read().decode("utf-8"))

    def list_keys(self, prefix: str) -> list[str]:
        clean_prefix = prefix.lstrip("/")
        if self._local_root is not None:
            base = self._local_root / clean_prefix
            if not base.exists():
                return []
            if base.is_file():
                return [clean_prefix]
            keys = [
                str(p.relative_to(self._local_root)).replace("\\", "/")
                for p in base.rglob("*")
                if p.is_file()
            ]
            return sorted(keys)
        paginator = self._s3.get_paginator("list_objects_v2")
        keys: list[str] = []
        for page in paginator.paginate(Bucket=self._settings.lake_bucket, Prefix=clean_prefix):
            for obj in page.get("Contents", []):
                keys.append(obj["Key"])
        return sorted(keys)
