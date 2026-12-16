"""Airflow DAG orchestrating the CDC Lakehouse pipeline (Bronze -> Silver -> Contract -> Gold -> Publish)."""

from __future__ import annotations

import json
import os
from datetime import datetime, timedelta, timezone
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.python import PythonOperator, ShortCircuitOperator


def _call_step(step: str, airflow_run_id: str) -> dict:
    base_url = os.environ.get("PIPELINE_URL", "http://pipeline:8000").rstrip("/")
    token = os.environ["PIPELINE_TOKEN"]
    payload = json.dumps({"airflow_run_id": airflow_run_id}).encode("utf-8")
    req = Request(
        f"{base_url}/steps/{step}",
        data=payload,
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
        },
        method="POST",
    )
    try:
        with urlopen(req, timeout=180) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            return json.loads(raw) if raw else {}
    except HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        if exc.code == 422:
            raise AirflowFailException(f"Step '{step}' rejected by data contract (HTTP 422): {body}") from exc
        raise RuntimeError(f"Step '{step}' failed with HTTP {exc.code}: {body}") from exc


def _run_bronze(**context) -> bool:
    res = _call_step("bronze", str(context.get("run_id") or ""))
    return bool(res["changed"])


def _run_step(step: str, **context) -> dict:
    return _call_step(step, str(context.get("run_id") or ""))


with DAG(
    dag_id="vin_cdc_lakehouse",
    schedule="* * * * *",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(seconds=10),
    },
    tags=["cp3", "lakehouse", "cdc"],
) as dag:
    cdc_to_bronze = ShortCircuitOperator(
        task_id="cdc_to_bronze",
        python_callable=_run_bronze,
    )
    bronze_to_silver = PythonOperator(
        task_id="bronze_to_silver",
        python_callable=_run_step,
        op_kwargs={"step": "silver"},
    )
    contract_check = PythonOperator(
        task_id="contract_check",
        python_callable=_run_step,
        op_kwargs={"step": "contract"},
    )
    silver_to_gold = PythonOperator(
        task_id="silver_to_gold",
        python_callable=_run_step,
        op_kwargs={"step": "gold"},
    )
    publish = PythonOperator(
        task_id="publish",
        python_callable=_run_step,
        op_kwargs={"step": "publish"},
    )

    cdc_to_bronze >> bronze_to_silver >> contract_check >> silver_to_gold >> publish
