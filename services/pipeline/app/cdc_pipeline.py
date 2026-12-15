"""CDC Lakehouse pipeline steps: bronze, silver, contract, gold, publish."""

from __future__ import annotations

import json
import time
from collections.abc import Callable
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb
import psycopg
import pyarrow as pa

from .contracts import ContractViolationError, run_contract_checks
from .kafka_cdc import TOPICS, EnvelopeError, KafkaReader, parse_cdc_message, safe_snippet
from .lineage import LineageTracker
from .metrics import PipelineMetrics
from .schemas import (
    BRONZE_CDC_SCHEMA,
    GOLD_ACCOUNT_FACTS_SCHEMA,
    GOLD_REGION_SUMMARY_SCHEMA,
    SILVER_ACCOUNTS_SCHEMA,
    SILVER_CREDIT_REQUESTS_SCHEMA,
    SILVER_ORDERS_SCHEMA,
    coerce_int,
    coerce_str,
    parse_timestamp,
)
from .storage import LakeStore, safe_run_id

OFFSETS_KEY = "bronze/_offsets.json"
MANIFEST_KEY = "manifests/latest.json"


def _load_offsets(store: LakeStore) -> dict[str, int]:
    offsets: dict[str, int] = {}
    stored = store.get_json(OFFSETS_KEY)
    if isinstance(stored, dict):
        for topic, val in stored.items():
            if isinstance(val, int) and not isinstance(val, bool):
                offsets[str(topic)] = val

    missing_topics = [t for t in TOPICS if t not in offsets]
    if missing_topics:
        bronze_tbl, _ = store.read_table("bronze/cdc", empty_schema=BRONZE_CDC_SCHEMA)
        if bronze_tbl.num_rows > 0:
            conn = duckdb.connect(":memory:")
            try:
                conn.register("bronze_cdc", bronze_tbl)
                rows = conn.execute(
                    "SELECT topic, MAX(offset_id) FROM bronze_cdc GROUP BY topic"
                ).fetchall()
                for topic, max_off in rows:
                    if topic not in offsets and max_off is not None:
                        offsets[str(topic)] = int(max_off)
            finally:
                conn.close()
    return offsets


def run_bronze(
    *,
    store: LakeStore,
    lineage: LineageTracker,
    metrics: PipelineMetrics,
    reader: KafkaReader,
    run_id: str,
) -> dict[str, Any]:
    lineage.emit(
        step="bronze",
        event_type="START",
        airflow_run_id=run_id,
        inputs=list(TOPICS),
    )
    try:
        offsets = _load_offsets(store)
        messages = reader.fetch_since(offsets)

        valid_rows: list[dict[str, Any]] = []
        quarantined: list[dict[str, Any]] = []
        new_offsets = dict(offsets)

        for msg in messages:
            prev = new_offsets.get(msg.topic, -1)
            if msg.offset > prev:
                new_offsets[msg.topic] = int(msg.offset)
            try:
                row = parse_cdc_message(msg, run_id)
                valid_rows.append(row)
            except EnvelopeError as exc:
                quarantined.append(
                    {
                        "topic": msg.topic,
                        "partition": msg.partition,
                        "offset": msg.offset,
                        "error": str(exc),
                        "key_snippet": safe_snippet(msg.key),
                        "value_snippet": safe_snippet(msg.value),
                        "run_id": run_id,
                    }
                )

        if quarantined:
            store.put_json(
                f"quarantine/envelope/{safe_run_id(run_id)}.json",
                {
                    "run_id": run_id,
                    "quarantined_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
                    "count": len(quarantined),
                    "records": quarantined,
                },
            )
            metrics.contract_failures_total.labels(kind="envelope").inc(len(quarantined))

        if valid_rows:
            arrow_rows = pa.Table.from_pylist(valid_rows, schema=BRONZE_CDC_SCHEMA)
            store.write_table("bronze/cdc", arrow_rows, mode="append")

        if new_offsets != offsets:
            store.put_json(OFFSETS_KEY, new_offsets)

        changed = any(r["op"] in ("c", "u", "r", "d") for r in valid_rows)
        metrics.bronze_heartbeat_seconds.set(time.time())
        lineage.emit(
            step="bronze",
            event_type="COMPLETE",
            airflow_run_id=run_id,
            inputs=list(TOPICS),
            outputs=[("bronze/cdc", len(valid_rows))],
        )
        return {
            "step": "bronze",
            "changed": changed,
            "rows": len(valid_rows),
            "quarantined": len(quarantined),
        }
    except Exception as exc:
        lineage.emit(
            step="bronze",
            event_type="FAIL",
            airflow_run_id=run_id,
            inputs=list(TOPICS),
            error_message=str(exc),
        )
        raise


def _parse_account(payload: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": coerce_str(payload.get("id")),
        "display_name": coerce_str(payload.get("display_name")),
        "region": coerce_str(payload.get("region")),
        "segment": coerce_str(payload.get("segment")),
        "status": coerce_str(payload.get("status")),
        "credit_vnd": coerce_int(payload.get("credit_vnd")),
        "updated_at": parse_timestamp(payload.get("updated_at")),
    }


def _parse_order(payload: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": coerce_str(payload.get("id")),
        "account_id": coerce_str(payload.get("account_id")),
        "amount_vnd": coerce_int(payload.get("amount_vnd")),
        "status": coerce_str(payload.get("status")),
        "updated_at": parse_timestamp(payload.get("updated_at")),
    }


def _parse_credit_request(payload: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": coerce_str(payload.get("id")),
        "account_id": coerce_str(payload.get("account_id")),
        "requested_vnd": coerce_int(payload.get("requested_vnd")),
        "reason": coerce_str(payload.get("reason")),
        "status": coerce_str(payload.get("status")),
        "idempotency_key": coerce_str(payload.get("idempotency_key")),
        "updated_at": parse_timestamp(payload.get("updated_at")),
    }


def run_silver(
    *,
    store: LakeStore,
    lineage: LineageTracker,
    run_id: str,
) -> dict[str, Any]:
    lineage.emit(
        step="silver",
        event_type="START",
        airflow_run_id=run_id,
        inputs=["bronze/cdc"],
    )
    try:
        bronze_tbl, _ = store.read_table("bronze/cdc", empty_schema=BRONZE_CDC_SCHEMA)
        accounts: list[dict[str, Any]] = []
        orders: list[dict[str, Any]] = []
        credit_requests: list[dict[str, Any]] = []

        if bronze_tbl.num_rows > 0:
            conn = duckdb.connect(":memory:")
            try:
                conn.register("bronze_cdc", bronze_tbl)
                latest_rows = conn.execute(
                    """
                    WITH ranked AS (
                        SELECT
                            topic,
                            key_id,
                            op,
                            after_json,
                            offset_id,
                            ROW_NUMBER() OVER (
                                PARTITION BY topic, key_id
                                ORDER BY offset_id DESC
                            ) AS rn
                        FROM bronze_cdc
                        WHERE op != 't'
                    )
                    SELECT topic, after_json
                    FROM ranked
                    WHERE rn = 1 AND op != 'd'
                    ORDER BY topic, key_id
                    """
                ).fetchall()
            finally:
                conn.close()

            for topic, after_json in latest_rows:
                if not after_json:
                    continue
                payload = json.loads(after_json)
                if topic == "vin.crm.accounts":
                    accounts.append(_parse_account(payload))
                elif topic == "vin.erp.orders":
                    orders.append(_parse_order(payload))
                elif topic == "vin.erp.credit_requests":
                    credit_requests.append(_parse_credit_request(payload))

        accounts_tbl = pa.Table.from_pylist(accounts, schema=SILVER_ACCOUNTS_SCHEMA)
        orders_tbl = pa.Table.from_pylist(orders, schema=SILVER_ORDERS_SCHEMA)
        reqs_tbl = pa.Table.from_pylist(credit_requests, schema=SILVER_CREDIT_REQUESTS_SCHEMA)

        store.write_table("silver/accounts", accounts_tbl, mode="overwrite")
        store.write_table("silver/orders", orders_tbl, mode="overwrite")
        store.write_table("silver/credit_requests", reqs_tbl, mode="overwrite")

        lineage.emit(
            step="silver",
            event_type="COMPLETE",
            airflow_run_id=run_id,
            inputs=["bronze/cdc"],
            outputs=[
                ("silver/accounts", len(accounts)),
                ("silver/orders", len(orders)),
                ("silver/credit_requests", len(credit_requests)),
            ],
        )
        return {
            "step": "silver",
            "changed": True,
            "rows": {
                "accounts": len(accounts),
                "orders": len(orders),
                "credit_requests": len(credit_requests),
            },
        }
    except Exception as exc:
        lineage.emit(
            step="silver",
            event_type="FAIL",
            airflow_run_id=run_id,
            inputs=["bronze/cdc"],
            error_message=str(exc),
        )
        raise


def run_contract(
    *,
    store: LakeStore,
    lineage: LineageTracker,
    metrics: PipelineMetrics,
    contracts_path: str | Path,
    run_id: str,
) -> dict[str, Any]:
    silver_inputs = ["silver/accounts", "silver/orders", "silver/credit_requests"]
    lineage.emit(
        step="contract",
        event_type="START",
        airflow_run_id=run_id,
        inputs=silver_inputs,
    )
    try:
        accounts_tbl, _ = store.read_table("silver/accounts", empty_schema=SILVER_ACCOUNTS_SCHEMA)
        orders_tbl, _ = store.read_table("silver/orders", empty_schema=SILVER_ORDERS_SCHEMA)
        reqs_tbl, _ = store.read_table(
            "silver/credit_requests", empty_schema=SILVER_CREDIT_REQUESTS_SCHEMA
        )

        results, failed = run_contract_checks(
            contract_path=contracts_path,
            kind="cdc",
            tables={
                "silver_accounts": accounts_tbl,
                "silver_orders": orders_tbl,
                "silver_credit_requests": reqs_tbl,
            },
        )

        report = {
            "run_id": run_id,
            "checked_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
            "ok": len(failed) == 0,
            "checks": len(results),
            "failed": failed,
            "results": results,
        }
        safe_id = safe_run_id(run_id)
        store.put_json(f"contracts/{safe_id}.json", report)

        if failed:
            store.put_json(f"quarantine/contract/{safe_id}.json", report)
            metrics.contract_failures_total.labels(kind="silver").inc()
            err_msg = f"Data contract check failed ({len(failed)} check(s))"
            lineage.emit(
                step="contract",
                event_type="FAIL",
                airflow_run_id=run_id,
                inputs=silver_inputs,
                error_message=err_msg,
            )
            raise ContractViolationError("Data contract check failed", failed)

        lineage.emit(
            step="contract",
            event_type="COMPLETE",
            airflow_run_id=run_id,
            inputs=silver_inputs,
            outputs=[
                ("silver/accounts", accounts_tbl.num_rows),
                ("silver/orders", orders_tbl.num_rows),
                ("silver/credit_requests", reqs_tbl.num_rows),
            ],
        )
        return {"ok": True, "changed": True, "checks": len(results)}
    except ContractViolationError:
        raise
    except Exception as exc:
        lineage.emit(
            step="contract",
            event_type="FAIL",
            airflow_run_id=run_id,
            inputs=silver_inputs,
            error_message=str(exc),
        )
        raise


def _query_arrow(conn: duckdb.DuckDBPyConnection, sql: str) -> pa.Table:
    """Execute SQL and return a PyArrow Table across DuckDB 1.x and 2.x."""
    if hasattr(conn, "sql"):
        rel = conn.sql(sql)
        if hasattr(rel, "to_arrow_table"):
            tbl = rel.to_arrow_table()
            return tbl if isinstance(tbl, pa.Table) else pa.table(tbl)
    return conn.execute(sql).fetch_arrow_table()


def run_gold(
    *,
    store: LakeStore,
    lineage: LineageTracker,
    run_id: str,
) -> dict[str, Any]:
    silver_inputs = ["silver/accounts", "silver/orders", "silver/credit_requests"]
    lineage.emit(
        step="gold",
        event_type="START",
        airflow_run_id=run_id,
        inputs=silver_inputs,
    )
    try:
        accounts_tbl, _ = store.read_table("silver/accounts", empty_schema=SILVER_ACCOUNTS_SCHEMA)
        orders_tbl, _ = store.read_table("silver/orders", empty_schema=SILVER_ORDERS_SCHEMA)
        reqs_tbl, _ = store.read_table(
            "silver/credit_requests", empty_schema=SILVER_CREDIT_REQUESTS_SCHEMA
        )

        conn = duckdb.connect(":memory:")
        try:
            conn.register("silver_accounts", accounts_tbl)
            conn.register("silver_orders", orders_tbl)
            conn.register("silver_credit_requests", reqs_tbl)

            facts_raw = _query_arrow(
                conn,
                """
                WITH order_agg AS (
                    SELECT
                        account_id,
                        CAST(COUNT(*) FILTER (WHERE status IN ('confirmed', 'paid')) AS BIGINT)
                            AS confirmed_order_count,
                        CAST(
                            COALESCE(
                                SUM(amount_vnd) FILTER (WHERE status IN ('confirmed', 'paid')),
                                0
                            ) AS BIGINT
                        ) AS confirmed_total_vnd
                    FROM silver_orders
                    GROUP BY account_id
                ),
                req_agg AS (
                    SELECT
                        account_id,
                        CAST(COUNT(*) FILTER (WHERE status = 'submitted') AS BIGINT)
                            AS open_request_count
                    FROM silver_credit_requests
                    GROUP BY account_id
                )
                SELECT
                    a.id AS account_id,
                    a.display_name,
                    a.region,
                    a.segment,
                    a.status,
                    CAST(a.credit_vnd AS BIGINT) AS credit_vnd,
                    COALESCE(o.confirmed_order_count, 0)::BIGINT AS confirmed_order_count,
                    COALESCE(o.confirmed_total_vnd, 0)::BIGINT AS confirmed_total_vnd,
                    COALESCE(r.open_request_count, 0)::BIGINT AS open_request_count
                FROM silver_accounts a
                LEFT JOIN order_agg o ON a.id = o.account_id
                LEFT JOIN req_agg r ON a.id = r.account_id
                ORDER BY a.id
                """,
            )

            conn.register("gold_account_facts", facts_raw)
            region_raw = _query_arrow(
                conn,
                """
                SELECT
                    region,
                    CAST(COUNT(*) AS BIGINT) AS account_count,
                    CAST(COALESCE(SUM(credit_vnd), 0) AS BIGINT) AS total_credit_vnd,
                    CAST(COALESCE(SUM(confirmed_order_count), 0) AS BIGINT)
                        AS confirmed_order_count,
                    CAST(COALESCE(SUM(confirmed_total_vnd), 0) AS BIGINT)
                        AS confirmed_total_vnd,
                    CAST(COALESCE(SUM(open_request_count), 0) AS BIGINT)
                        AS open_request_count
                FROM gold_account_facts
                GROUP BY region
                ORDER BY region
                """,
            )
        finally:
            conn.close()

        facts_tbl = pa.Table.from_pylist(facts_raw.to_pylist(), schema=GOLD_ACCOUNT_FACTS_SCHEMA)
        region_tbl = pa.Table.from_pylist(region_raw.to_pylist(), schema=GOLD_REGION_SUMMARY_SCHEMA)

        v_facts = store.write_table("gold/account_facts", facts_tbl, mode="overwrite")
        v_region = store.write_table("gold/region_summary", region_tbl, mode="overwrite")

        lineage.emit(
            step="gold",
            event_type="COMPLETE",
            airflow_run_id=run_id,
            inputs=silver_inputs,
            outputs=[
                ("gold/account_facts", facts_tbl.num_rows),
                ("gold/region_summary", region_tbl.num_rows),
            ],
        )
        return {
            "step": "gold",
            "changed": True,
            "gold_version": v_facts,
            "region_summary_version": v_region,
        }
    except Exception as exc:
        lineage.emit(
            step="gold",
            event_type="FAIL",
            airflow_run_id=run_id,
            inputs=silver_inputs,
            error_message=str(exc),
        )
        raise


def _compute_cdc_delay_seconds(store: LakeStore, now_epoch: float) -> float:
    bronze_tbl, _ = store.read_table("bronze/cdc", empty_schema=BRONZE_CDC_SCHEMA)
    if bronze_tbl.num_rows == 0:
        return 0.0
    conn = duckdb.connect(":memory:")
    try:
        conn.register("bronze_cdc", bronze_tbl)
        row = conn.execute(
            "SELECT MAX(source_ms) FROM bronze_cdc WHERE source_ms IS NOT NULL"
        ).fetchone()
    finally:
        conn.close()
    if not row or row[0] is None:
        return 0.0
    max_source_ms = float(row[0])
    return round(max(0.0, now_epoch - max_source_ms / 1000.0), 3)


def run_publish(
    *,
    store: LakeStore,
    lineage: LineageTracker,
    metrics: PipelineMetrics,
    postgres_dsn: str,
    run_id: str,
    pg_connect: Callable[..., Any] = psycopg.connect,
) -> dict[str, Any]:
    gold_inputs = ["gold/account_facts", "gold/region_summary"]
    lineage.emit(
        step="publish",
        event_type="START",
        airflow_run_id=run_id,
        inputs=gold_inputs,
    )
    try:
        facts_tbl, v_facts = store.read_table(
            "gold/account_facts", empty_schema=GOLD_ACCOUNT_FACTS_SCHEMA
        )
        _, v_region = store.read_table(
            "gold/region_summary", empty_schema=GOLD_REGION_SUMMARY_SCHEMA
        )
        if v_facts is None or v_region is None:
            raise RuntimeError("Gold tables must exist before publish")

        fact_rows = facts_tbl.to_pylist()
        account_ids = [r["account_id"] for r in fact_rows]
        upsert_params = [
            (
                r["account_id"],
                int(r["credit_vnd"]),
                int(r["confirmed_order_count"]),
                int(r["confirmed_total_vnd"]),
                int(r["open_request_count"]),
                int(v_facts),
            )
            for r in fact_rows
        ]

        with pg_connect(postgres_dsn) as conn:
            with conn.transaction():
                with conn.cursor() as cur:
                    if account_ids:
                        cur.execute(
                            "DELETE FROM serving.account_features "
                            "WHERE NOT (account_id = ANY(%s))",
                            (account_ids,),
                        )
                    else:
                        cur.execute("DELETE FROM serving.account_features")
                    if upsert_params:
                        cur.executemany(
                            """
                            INSERT INTO serving.account_features (
                                account_id, credit_vnd, confirmed_order_count,
                                confirmed_total_vnd, open_request_count, gold_version
                            ) VALUES (%s, %s, %s, %s, %s, %s)
                            ON CONFLICT (account_id) DO UPDATE SET
                                credit_vnd = EXCLUDED.credit_vnd,
                                confirmed_order_count = EXCLUDED.confirmed_order_count,
                                confirmed_total_vnd = EXCLUDED.confirmed_total_vnd,
                                open_request_count = EXCLUDED.open_request_count,
                                gold_version = EXCLUDED.gold_version
                            """,
                            upsert_params,
                        )

        now_dt = datetime.now(timezone.utc)
        now_epoch = now_dt.timestamp()
        cdc_delay = _compute_cdc_delay_seconds(store, now_epoch)
        manifest = {
            "gold_version": int(v_facts),
            "region_summary_version": int(v_region),
            "published_at": now_dt.isoformat().replace("+00:00", "Z"),
            "published_seconds": now_epoch,
            "cdc_delay_seconds": cdc_delay,
            "run_id": run_id,
        }
        store.put_json(MANIFEST_KEY, manifest)

        metrics.gold_version.set(v_facts)
        metrics.published_seconds.set(now_epoch)
        metrics.cdc_delay_seconds.set(cdc_delay)

        lineage.emit(
            step="publish",
            event_type="COMPLETE",
            airflow_run_id=run_id,
            inputs=gold_inputs,
            outputs=[("serving.account_features", len(fact_rows))],
        )
        return {
            "step": "publish",
            "changed": True,
            "gold_version": int(v_facts),
            "region_summary_version": int(v_region),
            "rows": len(fact_rows),
            "cdc_delay_seconds": cdc_delay,
        }
    except Exception as exc:
        lineage.emit(
            step="publish",
            event_type="FAIL",
            airflow_run_id=run_id,
            inputs=gold_inputs,
            error_message=str(exc),
        )
        raise
