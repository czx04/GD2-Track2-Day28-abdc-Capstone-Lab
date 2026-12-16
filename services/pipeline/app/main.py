"""FastAPI application for the Vin Day28 Lakehouse Pipeline."""

from __future__ import annotations

import hmac
import logging
from collections.abc import Callable
from contextlib import asynccontextmanager
from typing import Any

import psycopg
from fastapi import Depends, FastAPI, HTTPException, Query, Response, status
from fastapi.responses import JSONResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel, Field

from .cdc_pipeline import (
    MANIFEST_KEY,
    run_bronze,
    run_contract,
    run_gold,
    run_publish,
    run_silver,
)
from .config import Settings
from .contracts import ContractViolationError
from .docs_pipeline import (
    Embedder,
    LiteLLMEmbedder,
    QdrantDocsSink,
    QdrantSink,
    run_docs_bronze,
    run_docs_contract,
    run_docs_embed,
    run_docs_silver,
)
from .kafka_cdc import ConfluentKafkaReader, KafkaReader
from .lineage import LineageTracker
from .metrics import PipelineMetrics
from .schemas import ALL_TABLES, GOLD_ACCOUNT_FACTS_SCHEMA, GOLD_REGION_SUMMARY_SCHEMA
from .storage import LakeStore

logger = logging.getLogger("pipeline")
_bearer_scheme = HTTPBearer(auto_error=False)

VALID_STEPS = frozenset({
    "bronze",
    "silver",
    "contract",
    "gold",
    "publish",
    "docs_bronze",
    "docs_silver",
    "docs_contract",
    "docs_embed",
})


class StepRequest(BaseModel):
    airflow_run_id: str = Field(..., min_length=1)


def _restore_metrics_from_manifest(store: LakeStore, metrics: PipelineMetrics) -> None:
    try:
        manifest = store.get_json(MANIFEST_KEY)
        if not isinstance(manifest, dict):
            return
        if "gold_version" in manifest:
            metrics.gold_version.set(float(manifest["gold_version"]))
        if "published_seconds" in manifest:
            metrics.published_seconds.set(float(manifest["published_seconds"]))
        if "cdc_delay_seconds" in manifest:
            metrics.cdc_delay_seconds.set(float(manifest["cdc_delay_seconds"]))
    except Exception as exc:
        logger.warning("Could not restore gauges from %s: %s", MANIFEST_KEY, exc)


def create_app(
    settings: Settings | None = None,
    *,
    store: LakeStore | None = None,
    metrics: PipelineMetrics | None = None,
    reader: KafkaReader | None = None,
    embedder: Embedder | None = None,
    qdrant_sink: QdrantSink | None = None,
    pg_connect: Callable[..., Any] | None = None,
) -> FastAPI:
    cfg = settings or Settings.from_env()
    lake_store = store or LakeStore(cfg)
    prom_metrics = metrics or PipelineMetrics()
    lineage = LineageTracker(lake_store)
    kafka_reader = reader or ConfluentKafkaReader(cfg.kafka_bootstrap_servers)
    doc_embedder = embedder or LiteLLMEmbedder(cfg)
    doc_qdrant = qdrant_sink or QdrantDocsSink(cfg.qdrant_url, cfg.qdrant_api_key)
    connect_pg = pg_connect or psycopg.connect

    def require_token(
        credentials: HTTPAuthorizationCredentials | None = Depends(_bearer_scheme),
    ) -> None:
        if not cfg.pipeline_token:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Pipeline token is not configured",
                headers={"WWW-Authenticate": "Bearer"},
            )
        if (
            credentials is None
            or credentials.scheme.lower() != "bearer"
            or not hmac.compare_digest(credentials.credentials, cfg.pipeline_token)
        ):
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Invalid or missing bearer token",
                headers={"WWW-Authenticate": "Bearer"},
            )

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        _restore_metrics_from_manifest(lake_store, prom_metrics)
        yield

    application = FastAPI(title="Vin Day28 Pipeline", version="1.0.0", lifespan=lifespan)

    @application.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    @application.get("/metrics")
    def metrics_endpoint() -> Response:
        payload, media_type = prom_metrics.render()
        return Response(content=payload, media_type=media_type)

    @application.post("/steps/{step}", dependencies=[Depends(require_token)])
    def execute_step(step: str, body: StepRequest) -> Any:
        if step not in VALID_STEPS:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Unknown step")
        run_id = body.airflow_run_id
        try:
            if step == "bronze":
                res = run_bronze(
                    store=lake_store,
                    lineage=lineage,
                    metrics=prom_metrics,
                    reader=kafka_reader,
                    run_id=run_id,
                )
            elif step == "silver":
                res = run_silver(store=lake_store, lineage=lineage, run_id=run_id)
            elif step == "contract":
                res = run_contract(
                    store=lake_store,
                    lineage=lineage,
                    metrics=prom_metrics,
                    contracts_path=cfg.contracts_path,
                    run_id=run_id,
                )
            elif step == "gold":
                res = run_gold(store=lake_store, lineage=lineage, run_id=run_id)
            elif step == "publish":
                res = run_publish(
                    store=lake_store,
                    lineage=lineage,
                    metrics=prom_metrics,
                    postgres_dsn=cfg.postgres_dsn,
                    run_id=run_id,
                    pg_connect=connect_pg,
                )
            elif step == "docs_bronze":
                res = run_docs_bronze(
                    store=lake_store,
                    lineage=lineage,
                    documents_path=cfg.documents_path,
                    run_id=run_id,
                )
            elif step == "docs_silver":
                res = run_docs_silver(
                    store=lake_store,
                    lineage=lineage,
                    documents_path=cfg.documents_path,
                    run_id=run_id,
                )
            elif step == "docs_contract":
                res = run_docs_contract(
                    store=lake_store,
                    lineage=lineage,
                    metrics=prom_metrics,
                    contracts_path=cfg.contracts_path,
                    run_id=run_id,
                )
            else:
                res = run_docs_embed(
                    store=lake_store,
                    lineage=lineage,
                    embedder=doc_embedder,
                    qdrant_sink=doc_qdrant,
                    run_id=run_id,
                )
            prom_metrics.steps_total.labels(step=step, outcome="success").inc()
            return res
        except ContractViolationError as exc:
            prom_metrics.steps_total.labels(step=step, outcome="failed").inc()
            return JSONResponse(
                status_code=422,
                content={
                    "ok": False,
                    "message": exc.message,
                    "failed": exc.failed,
                },
            )
        except Exception:
            prom_metrics.steps_total.labels(step=step, outcome="failed").inc()
            raise

    @application.get("/publication", dependencies=[Depends(require_token)])
    def get_publication() -> dict[str, Any]:
        manifest = lake_store.get_json(MANIFEST_KEY)
        if manifest is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="No Gold publication available",
            )
        return manifest

    def read_published_account_facts() -> tuple[int, list[dict[str, Any]]]:
        manifest = get_publication()
        if "gold_version" not in manifest:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="No Gold publication available",
            )
        gold_version = int(manifest["gold_version"])
        tbl, _ = lake_store.read_table(
            "gold/account_facts",
            empty_schema=GOLD_ACCOUNT_FACTS_SCHEMA,
            version=gold_version,
        )
        return gold_version, tbl.to_pylist()

    @application.get("/gold/account_facts", dependencies=[Depends(require_token)])
    def list_account_facts(limit: int = Query(default=100, ge=1, le=100)) -> dict[str, Any]:
        gold_version, rows = read_published_account_facts()
        return {"gold_version": gold_version, "items": rows[:limit]}

    @application.get("/facts/{account_id}", dependencies=[Depends(require_token)])
    def get_account_fact(account_id: str) -> dict[str, Any]:
        gold_version, rows = read_published_account_facts()
        for row in rows:
            if row["account_id"] == account_id:
                return {**row, "gold_version": gold_version}
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Account {account_id} not found in published Gold version {gold_version}",
        )

    @application.get("/gold/region_summary", dependencies=[Depends(require_token)])
    def get_region_summary() -> dict[str, Any]:
        manifest = lake_store.get_json(MANIFEST_KEY)
        if manifest is None or "region_summary_version" not in manifest:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="No Gold publication available",
            )
        gold_version = int(manifest["gold_version"])
        region_version = int(manifest["region_summary_version"])
        tbl, _ = lake_store.read_table(
            "gold/region_summary",
            empty_schema=GOLD_REGION_SUMMARY_SCHEMA,
            version=region_version,
        )
        return {
            "gold_version": gold_version,
            "region_summary_version": region_version,
            "items": tbl.to_pylist(),
        }

    @application.get("/tables", dependencies=[Depends(require_token)])
    def list_tables() -> dict[str, Any]:
        return {
            "tables": [lake_store.table_info(name) for name, _ in ALL_TABLES],
        }

    @application.get("/lineage/events", dependencies=[Depends(require_token)])
    def get_lineage_events(limit: int = Query(default=50, ge=1, le=500)) -> dict[str, Any]:
        events = lineage.recent_events(limit=limit)
        return {"events": events, "count": len(events)}

    return application


app = create_app()
