"""Documents Lakehouse & Qdrant pipeline steps: docs_bronze, docs_silver, docs_contract, docs_embed."""

from __future__ import annotations

import hashlib
import json
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Protocol

import httpx
import pyarrow as pa
from qdrant_client import QdrantClient, models

from .config import Settings
from .contracts import ContractViolationError, run_contract_checks
from .lineage import LineageTracker
from .metrics import PipelineMetrics
from .schemas import BRONZE_DOCUMENTS_SCHEMA, SILVER_DOCUMENTS_SCHEMA, coerce_str
from .storage import LakeStore, safe_run_id

DOCS_COLLECTION = "docs"
EMBED_DIM = 384
EMBED_BATCH_SIZE = 16


class Embedder(Protocol):
    def embed_texts(self, texts: list[str]) -> list[list[float]]: ...


class QdrantSink(Protocol):
    def sync_documents(self, docs: list[dict[str, Any]], vectors: list[list[float]]) -> int: ...


class LiteLLMEmbedder:
    """Calls LiteLLM OpenAI-compatible /v1/embeddings in batches of 16."""

    def __init__(self, settings: Settings) -> None:
        self._settings = settings

    def embed_texts(self, texts: list[str]) -> list[list[float]]:
        if not texts:
            return []
        api_key = self._settings.resolve_embed_key()
        url = f"{self._settings.litellm_url.rstrip('/')}/v1/embeddings"
        headers = {"Authorization": f"Bearer {api_key}"}

        vectors: list[list[float]] = []
        with httpx.Client(timeout=60.0) as client:
            for start in range(0, len(texts), EMBED_BATCH_SIZE):
                batch = texts[start : start + EMBED_BATCH_SIZE]
                resp = client.post(
                    url,
                    headers=headers,
                    json={"model": "embed", "input": batch},
                )
                resp.raise_for_status()
                body = resp.json()
                data = sorted(body["data"], key=lambda item: item["index"])
                if len(data) != len(batch):
                    raise RuntimeError(
                        f"Expected {len(batch)} embeddings, got {len(data)}"
                    )
                for item in data:
                    vec = [float(x) for x in item["embedding"]]
                    if len(vec) != EMBED_DIM:
                        raise RuntimeError(
                            f"Expected {EMBED_DIM}-dim embedding, got {len(vec)}"
                        )
                    vectors.append(vec)
        return vectors


def doc_point_id(doc_id: str) -> str:
    """Deterministic UUIDv5 point ID derived from document ID."""
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"vin-doc:{doc_id}"))


class QdrantDocsSink:
    """Ensures Qdrant `docs` collection, upserts Silver docs, removes stale points."""

    def __init__(self, qdrant_url: str, qdrant_api_key: str) -> None:
        self._url = qdrant_url
        self._api_key = qdrant_api_key

    def _ensure_collection(self, client: QdrantClient) -> None:
        if not client.collection_exists(DOCS_COLLECTION):
            client.create_collection(
                collection_name=DOCS_COLLECTION,
                vectors_config=models.VectorParams(
                    size=EMBED_DIM,
                    distance=models.Distance.COSINE,
                ),
            )
        for field_name in ("doc_id", "category", "min_role"):
            client.create_payload_index(
                collection_name=DOCS_COLLECTION,
                field_name=field_name,
                field_schema=models.PayloadSchemaType.KEYWORD,
            )

    def sync_documents(self, docs: list[dict[str, Any]], vectors: list[list[float]]) -> int:
        client = QdrantClient(url=self._url, api_key=self._api_key or None, timeout=30.0)
        try:
            self._ensure_collection(client)

            points: list[models.PointStruct] = []
            active_ids: set[str] = set()
            for doc, vec in zip(docs, vectors, strict=True):
                pid = doc_point_id(str(doc["id"]))
                active_ids.add(pid)
                points.append(
                    models.PointStruct(
                        id=pid,
                        vector=vec,
                        payload={
                            "doc_id": doc["id"],
                            "title": doc["title"],
                            "category": doc["category"],
                            "min_role": doc["min_role"],
                            "content": doc["content"],
                        },
                    )
                )

            if points:
                client.upsert(collection_name=DOCS_COLLECTION, points=points, wait=True)

            existing_ids: set[str] = set()
            offset = None
            while True:
                records, offset = client.scroll(
                    collection_name=DOCS_COLLECTION,
                    limit=256,
                    offset=offset,
                    with_payload=False,
                    with_vectors=False,
                )
                for rec in records:
                    existing_ids.add(str(rec.id))
                if offset is None:
                    break

            stale_ids = sorted(existing_ids - active_ids)
            if stale_ids:
                client.delete(
                    collection_name=DOCS_COLLECTION,
                    points_selector=models.PointIdsList(points=stale_ids),
                    wait=True,
                )
            return len(stale_ids)
        finally:
            client.close()


def _compute_revision(doc: dict[str, Any]) -> str:
    canonical = json.dumps(
        {
            "id": doc.get("id"),
            "title": doc.get("title"),
            "category": doc.get("category"),
            "min_role": doc.get("min_role"),
            "content": doc.get("content"),
        },
        sort_keys=True,
        ensure_ascii=False,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _load_source_documents(documents_path: str | Path) -> list[dict[str, Any]]:
    raw = json.loads(Path(documents_path).read_text(encoding="utf-8"))
    if not isinstance(raw, list):
        raise ValueError("documents.json must contain a JSON array")
    return [item for item in raw if isinstance(item, dict)]


def run_docs_bronze(
    *,
    store: LakeStore,
    lineage: LineageTracker,
    documents_path: str | Path,
    run_id: str,
) -> dict[str, Any]:
    lineage.emit(
        step="docs_bronze",
        event_type="START",
        airflow_run_id=run_id,
        inputs=["documents.json"],
    )
    try:
        source_docs = _load_source_documents(documents_path)
        bronze_tbl, _ = store.read_table(
            "bronze/documents", empty_schema=BRONZE_DOCUMENTS_SCHEMA
        )
        silver_tbl, silver_ver = store.read_table(
            "silver/documents", empty_schema=SILVER_DOCUMENTS_SCHEMA
        )

        latest_bronze: dict[str, dict[str, Any]] = {}
        for row in bronze_tbl.to_pylist():
            latest_bronze[str(row["doc_id"])] = row

        silver_revs: dict[str, str] = {}
        if silver_ver is not None:
            for row in silver_tbl.to_pylist():
                if row.get("id") is not None:
                    silver_revs[str(row["id"])] = str(row.get("revision") or "")

        now = datetime.now(timezone.utc)
        new_rows: list[dict[str, Any]] = []
        current_ids: set[str] = set()

        for doc in source_docs:
            doc_id = coerce_str(doc.get("id")) or ""
            rev = _compute_revision(doc)
            current_ids.add(doc_id)

            prev_bronze = latest_bronze.get(doc_id)
            bronze_matches = (
                prev_bronze is not None
                and not bool(prev_bronze.get("deleted"))
                and prev_bronze.get("revision") == rev
            )
            silver_matches = (
                silver_ver is None
                or (doc_id in silver_revs and silver_revs[doc_id] == rev)
            )
            if not bronze_matches or not silver_matches:
                new_rows.append(
                    {
                        "doc_id": doc_id,
                        "revision": rev,
                        "title": coerce_str(doc.get("title")),
                        "category": coerce_str(doc.get("category")),
                        "min_role": coerce_str(doc.get("min_role")),
                        "content": coerce_str(doc.get("content")),
                        "deleted": False,
                        "ingested_at": now,
                        "run_id": run_id,
                    }
                )

        known_active_ids = {
            did for did, row in latest_bronze.items() if not bool(row.get("deleted"))
        } | set(silver_revs.keys())
        for deleted_id in sorted(known_active_ids - current_ids):
            new_rows.append(
                {
                    "doc_id": deleted_id,
                    "revision": "deleted",
                    "title": None,
                    "category": None,
                    "min_role": None,
                    "content": None,
                    "deleted": True,
                    "ingested_at": now,
                    "run_id": run_id,
                }
            )

        if new_rows:
            arrow_rows = pa.Table.from_pylist(new_rows, schema=BRONZE_DOCUMENTS_SCHEMA)
            store.write_table("bronze/documents", arrow_rows, mode="append")

        changed = len(new_rows) > 0
        lineage.emit(
            step="docs_bronze",
            event_type="COMPLETE",
            airflow_run_id=run_id,
            inputs=["documents.json"],
            outputs=[("bronze/documents", len(new_rows))],
        )
        return {"step": "docs_bronze", "changed": changed, "rows": len(new_rows)}
    except Exception as exc:
        lineage.emit(
            step="docs_bronze",
            event_type="FAIL",
            airflow_run_id=run_id,
            inputs=["documents.json"],
            error_message=str(exc),
        )
        raise


def run_docs_silver(
    *,
    store: LakeStore,
    lineage: LineageTracker,
    documents_path: str | Path,
    run_id: str,
) -> dict[str, Any]:
    lineage.emit(
        step="docs_silver",
        event_type="START",
        airflow_run_id=run_id,
        inputs=["bronze/documents", "documents.json"],
    )
    try:
        source_docs = _load_source_documents(documents_path)
        bronze_tbl, _ = store.read_table(
            "bronze/documents", empty_schema=BRONZE_DOCUMENTS_SCHEMA
        )

        bronze_by_key: dict[tuple[str, str], dict[str, Any]] = {}
        latest_non_deleted: dict[str, dict[str, Any]] = {}
        for row in bronze_tbl.to_pylist():
            if not bool(row.get("deleted")):
                doc_id = str(row["doc_id"])
                rev = str(row["revision"])
                bronze_by_key[(doc_id, rev)] = row
                latest_non_deleted[doc_id] = row

        silver_rows: list[dict[str, Any]] = []
        for doc in source_docs:
            doc_id = coerce_str(doc.get("id")) or ""
            rev = _compute_revision(doc)
            rec = bronze_by_key.get((doc_id, rev)) or latest_non_deleted.get(doc_id)
            if rec is not None:
                silver_rows.append(
                    {
                        "id": coerce_str(rec.get("doc_id")),
                        "title": coerce_str(rec.get("title")),
                        "category": coerce_str(rec.get("category")),
                        "min_role": coerce_str(rec.get("min_role")),
                        "content": coerce_str(rec.get("content")),
                        "revision": coerce_str(rec.get("revision")),
                    }
                )
            else:
                silver_rows.append(
                    {
                        "id": coerce_str(doc.get("id")),
                        "title": coerce_str(doc.get("title")),
                        "category": coerce_str(doc.get("category")),
                        "min_role": coerce_str(doc.get("min_role")),
                        "content": coerce_str(doc.get("content")),
                        "revision": rev,
                    }
                )

        silver_tbl = pa.Table.from_pylist(silver_rows, schema=SILVER_DOCUMENTS_SCHEMA)
        store.write_table("silver/documents", silver_tbl, mode="overwrite")

        lineage.emit(
            step="docs_silver",
            event_type="COMPLETE",
            airflow_run_id=run_id,
            inputs=["bronze/documents", "documents.json"],
            outputs=[("silver/documents", len(silver_rows))],
        )
        return {"step": "docs_silver", "changed": True, "rows": len(silver_rows)}
    except Exception as exc:
        lineage.emit(
            step="docs_silver",
            event_type="FAIL",
            airflow_run_id=run_id,
            inputs=["bronze/documents", "documents.json"],
            error_message=str(exc),
        )
        raise


def run_docs_contract(
    *,
    store: LakeStore,
    lineage: LineageTracker,
    metrics: PipelineMetrics,
    contracts_path: str | Path,
    run_id: str,
) -> dict[str, Any]:
    lineage.emit(
        step="docs_contract",
        event_type="START",
        airflow_run_id=run_id,
        inputs=["silver/documents"],
    )
    try:
        docs_tbl, _ = store.read_table(
            "silver/documents", empty_schema=SILVER_DOCUMENTS_SCHEMA
        )
        results, failed = run_contract_checks(
            contract_path=contracts_path,
            kind="documents",
            tables={"silver_documents": docs_tbl},
        )

        safe_id = safe_run_id(run_id)
        report = {
            "run_id": run_id,
            "checked_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
            "ok": len(failed) == 0,
            "checks": len(results),
            "failed": failed,
            "results": results,
        }
        store.put_json(f"contracts/docs_{safe_id}.json", report)

        if failed:
            store.put_json(f"quarantine/contract/docs_{safe_id}.json", report)
            metrics.contract_failures_total.labels(kind="docs").inc()
            lineage.emit(
                step="docs_contract",
                event_type="FAIL",
                airflow_run_id=run_id,
                inputs=["silver/documents"],
                error_message=f"Documents contract check failed ({len(failed)} check(s))",
            )
            raise ContractViolationError("Documents contract check failed", failed)

        lineage.emit(
            step="docs_contract",
            event_type="COMPLETE",
            airflow_run_id=run_id,
            inputs=["silver/documents"],
            outputs=[("silver/documents", docs_tbl.num_rows)],
        )
        return {"ok": True, "changed": True, "checks": len(results)}
    except ContractViolationError:
        raise
    except Exception as exc:
        lineage.emit(
            step="docs_contract",
            event_type="FAIL",
            airflow_run_id=run_id,
            inputs=["silver/documents"],
            error_message=str(exc),
        )
        raise


def run_docs_embed(
    *,
    store: LakeStore,
    lineage: LineageTracker,
    embedder: Embedder,
    qdrant_sink: QdrantSink,
    run_id: str,
) -> dict[str, Any]:
    lineage.emit(
        step="docs_embed",
        event_type="START",
        airflow_run_id=run_id,
        inputs=["silver/documents"],
    )
    try:
        docs_tbl, _ = store.read_table(
            "silver/documents", empty_schema=SILVER_DOCUMENTS_SCHEMA
        )
        docs = docs_tbl.to_pylist()
        texts = [f"{doc['title']}\n\n{doc['content']}" for doc in docs]
        vectors = embedder.embed_texts(texts)
        deleted_count = qdrant_sink.sync_documents(docs, vectors)

        lineage.emit(
            step="docs_embed",
            event_type="COMPLETE",
            airflow_run_id=run_id,
            inputs=["silver/documents"],
            outputs=[("qdrant.docs", len(docs))],
        )
        return {
            "step": "docs_embed",
            "changed": True,
            "upserted": len(docs),
            "deleted": deleted_count,
        }
    except Exception as exc:
        lineage.emit(
            step="docs_embed",
            event_type="FAIL",
            airflow_run_id=run_id,
            inputs=["silver/documents"],
            error_message=str(exc),
        )
        raise
