#!/usr/bin/env python3
"""Cross-platform CP3 verification script (Lakehouse, Airflow, Contracts, Qdrant, Lineage)."""

from __future__ import annotations

import argparse
import base64
import json
import os
import re
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import quote
from urllib.request import Request, urlopen


COMPOSE = [
    "docker", "compose", "--profile", "core", "--profile", "data",
    "-f", "compose.yaml", "-f", "compose.postgres.yaml",
    "-f", "compose.storage.yaml", "-f", "compose.models.yaml",
    "-f", "compose.cdc.yaml", "-f", "compose.lakehouse.yaml",
]
PIPELINE = "http://127.0.0.1:28116"
AIRFLOW = "http://127.0.0.1:28102/api/v1"
AIRFLOW_HEALTH = "http://127.0.0.1:28102/health"
QDRANT = "http://127.0.0.1:28107"
LITELLM = "http://127.0.0.1:28108"
EVIDENCE = Path("evidence/cp3-lakehouse.txt")

SEGMENT_CAPS = {
    "sme": 400_000_000,
    "mid": 2_000_000_000,
    "enterprise": 10_000_000_000,
}


class VerificationError(Exception):
    """Raised when a CP3 verification assertion fails."""


def check(condition: bool, failure: str) -> None:
    if not condition:
        raise VerificationError(failure)


def secret(name: str, env_file: str = ".env") -> str:
    env_value = os.environ.get(name)
    if env_value:
        return env_value
    path = Path(env_file)
    check(path.is_file(), f"Missing {env_file} for {name}")
    for line in path.read_text(encoding="utf-8").splitlines():
        key, separator, value = line.strip().partition("=")
        if separator and key == name and value.strip():
            return value.strip().strip("\"'")
    raise VerificationError(f"Set {name} in {env_file}")


def command(args: list[str], *, input_text: str | None = None, timeout: int = 90) -> str:
    proc = subprocess.run(
        args,
        input=input_text,
        capture_output=True,
        text=True,
        encoding="utf-8",
        timeout=timeout,
        check=False,
    )
    check(proc.returncode == 0, f"Command failed ({' '.join(args[:4])}) with exit code {proc.returncode}")
    return proc.stdout.strip()


def postgres(sql: str, **variables: object) -> str:
    options = [f"--set={key}={value}" for key, value in variables.items()]
    return command(
        [
            *COMPOSE, "exec", "-T", "postgres", "psql", "-XAtq",
            "-v", "ON_ERROR_STOP=1", "-U", "postgres", "-d", "capstone", *options,
        ],
        input_text=sql,
    )


def request(
    url: str,
    *,
    method: str = "GET",
    headers: dict[str, str] | None = None,
    payload: dict | None = None,
    expected: tuple[int, ...] = (200,),
    timeout: int = 120,
) -> tuple[int, bytes]:
    req_headers = dict(headers or {})
    encoded: bytes | None = None
    if payload is not None:
        req_headers["Content-Type"] = "application/json"
        encoded = json.dumps(payload).encode("utf-8")
    req = Request(url, data=encoded, headers=req_headers, method=method)
    try:
        with urlopen(req, timeout=timeout) as resp:
            status = resp.status
            body = resp.read()
    except HTTPError as err:
        status = err.code
        body = err.read()
    check(status in expected, f"{method} {url} returned HTTP {status}; expected {expected}")
    return status, body


def request_json(
    url: str,
    *,
    method: str = "GET",
    headers: dict[str, str] | None = None,
    payload: dict | None = None,
    expected: tuple[int, ...] = (200,),
    timeout: int = 120,
) -> tuple[int, object]:
    status, body = request(
        url,
        method=method,
        headers=headers,
        payload=payload,
        expected=expected,
        timeout=timeout,
    )
    if not body:
        return status, {}
    return status, json.loads(body.decode("utf-8"))


def airflow_headers() -> dict[str, str]:
    password = secret("AIRFLOW_DB_PASSWORD")
    raw = f"admin:{password}".encode("utf-8")
    token = base64.b64encode(raw).decode("ascii")
    return {"Authorization": f"Basic {token}"}


def pipeline_headers() -> dict[str, str]:
    return {"Authorization": f"Bearer {secret('PIPELINE_TOKEN')}"}


def wait_for_services() -> None:
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        try:
            s_pipe, _ = request(f"{PIPELINE}/health", expected=(200, 502, 503), timeout=5)
            s_af, _ = request(AIRFLOW_HEALTH, expected=(200, 502, 503), timeout=5)
            if s_pipe == 200 and s_af == 200:
                return
        except (URLError, TimeoutError, OSError):
            pass
        time.sleep(3)
    raise VerificationError("Pipeline or Airflow health endpoint did not become ready in time")


def wait_dag_unpaused(dag_id: str, af_hdrs: dict[str, str], timeout: int = 90) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        status, _ = request_json(
            f"{AIRFLOW}/dags/{quote(dag_id)}",
            headers=af_hdrs,
            expected=(200, 404),
        )
        if status == 200:
            request_json(
                f"{AIRFLOW}/dags/{quote(dag_id)}",
                method="PATCH",
                headers=af_hdrs,
                payload={"is_paused": False},
            )
            return
        time.sleep(3)
    raise VerificationError(f"DAG '{dag_id}' was not registered in Airflow within {timeout}s")


def list_dag_runs(dag_id: str, af_hdrs: dict[str, str], limit: int = 10) -> list[dict]:
    _, data = request_json(
        f"{AIRFLOW}/dags/{quote(dag_id)}/dagRuns?order_by=-execution_date&limit={limit}",
        headers=af_hdrs,
    )
    assert isinstance(data, dict)
    return list(data.get("dag_runs", []))


def wait_idle_runs(dag_id: str, af_hdrs: dict[str, str], timeout: int = 150) -> list[dict]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        runs = list_dag_runs(dag_id, af_hdrs, limit=10)
        if not any(r.get("state") in ("queued", "running") for r in runs):
            return runs
        time.sleep(3)
    raise VerificationError(f"Timed out waiting for active '{dag_id}' runs to finish")


def get_task_instances(dag_id: str, run_id: str, af_hdrs: dict[str, str]) -> dict[str, dict]:
    _, data = request_json(
        f"{AIRFLOW}/dags/{quote(dag_id)}/dagRuns/{quote(run_id, safe='')}/taskInstances",
        headers=af_hdrs,
    )
    assert isinstance(data, dict)
    return {ti["task_id"]: ti for ti in data.get("task_instances", [])}


def trigger_and_wait_dag_run(
    dag_id: str,
    af_hdrs: dict[str, str],
    *,
    prefix: str,
    timeout: int = 180,
) -> tuple[dict, dict[str, dict]]:
    wait_idle_runs(dag_id, af_hdrs, timeout=timeout)
    run_id = f"{prefix}_{int(time.time() * 1000)}"
    request_json(
        f"{AIRFLOW}/dags/{quote(dag_id)}/dagRuns",
        method="POST",
        headers=af_hdrs,
        payload={"dag_run_id": run_id},
    )
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        _, run = request_json(
            f"{AIRFLOW}/dags/{quote(dag_id)}/dagRuns/{quote(run_id, safe='')}",
            headers=af_hdrs,
        )
        assert isinstance(run, dict)
        if run.get("state") not in ("queued", "running"):
            tis = get_task_instances(dag_id, run_id, af_hdrs)
            return run, tis
        time.sleep(3)
    raise VerificationError(f"DAG run '{run_id}' for '{dag_id}' did not finish within {timeout}s")


def get_publication(pipe_hdrs: dict[str, str]) -> tuple[int, dict]:
    status, data = request_json(
        f"{PIPELINE}/publication",
        headers=pipe_hdrs,
        expected=(200, 404),
    )
    return status, data if isinstance(data, dict) else {}


def extract_table_rows(tables_payload: object, table_name: str) -> int:
    if isinstance(tables_payload, dict) and "tables" in tables_payload:
        entries = tables_payload["tables"]
    elif isinstance(tables_payload, dict) and "items" in tables_payload:
        entries = tables_payload["items"]
    elif isinstance(tables_payload, dict) and table_name in tables_payload:
        entry = tables_payload[table_name]
        return int(entry.get("rows", entry.get("row_count", entry.get("num_rows"))))
    elif isinstance(tables_payload, list):
        entries = tables_payload
    else:
        raise VerificationError("Unexpected /tables response format")

    for entry in entries:
        name = entry.get("name") or entry.get("table")
        if name == table_name:
            return int(entry.get("rows", entry.get("row_count", entry.get("num_rows"))))
    raise VerificationError(f"Table '{table_name}' missing from GET /tables")


def check_quarantine_exists() -> int:
    script = (
        "import boto3, os; "
        "s3 = boto3.client('s3', endpoint_url=os.environ['MINIO_ENDPOINT'], "
        "aws_access_key_id=os.environ['MINIO_ACCESS_KEY'], "
        "aws_secret_access_key=os.environ['MINIO_SECRET_KEY']); "
        "resp = s3.list_objects_v2(Bucket=os.environ['LAKE_BUCKET'], Prefix='quarantine/contract/'); "
        "print(len(resp.get('Contents', [])))"
    )
    out = command([*COMPOSE, "exec", "-T", "pipeline", "python3", "-c", script], timeout=45)
    return int(out.strip())


def update_account_credit(account_id: str, credit_vnd: int) -> None:
    updated = postgres(
        """
        UPDATE crm.accounts
        SET credit_vnd = :'credit', updated_at = clock_timestamp()
        WHERE id = :'account'
        RETURNING id;
        """,
        account=account_id,
        credit=credit_vnd,
    )
    check(updated == account_id, f"Failed to update credit_vnd for {account_id}")


def verify_cdc_and_contracts(af_hdrs: dict[str, str], pipe_hdrs: dict[str, str], report) -> None:
    pub_status, pub0 = get_publication(pipe_hdrs)
    if pub_status == 404:
        run, _ = trigger_and_wait_dag_run("vin_cdc_lakehouse", af_hdrs, prefix="cp3_init", timeout=180)
        check(run.get("state") == "success", f"Initial vin_cdc_lakehouse run failed: {run.get('state')}")
        pub_status, pub0 = get_publication(pipe_hdrs)
    check(pub_status == 200 and "gold_version" in pub0, "Initial Gold publication missing")
    wait_idle_runs("vin_cdc_lakehouse", af_hdrs, timeout=150)
    _, pub0 = get_publication(pipe_hdrs)
    v0 = int(pub0["gold_version"])
    report(f"Initial publication: gold_version={v0}")

    raw_acct = postgres(
        """
        SELECT json_build_object('id', id, 'credit', credit_vnd, 'segment', segment)
        FROM crm.accounts ORDER BY id LIMIT 1;
        """
    )
    check(bool(raw_acct), "No accounts found in crm.accounts")
    acct = json.loads(raw_acct)
    acct_id = acct["id"]
    old_credit = int(acct["credit"])
    cap = SEGMENT_CAPS[acct["segment"]]
    new_credit = old_credit + 1_000_000 if old_credit + 1_000_000 <= cap else old_credit - 1_000_000
    violating_credit = cap + 100_000_000

    try:
        # 1. Valid source mutation -> Gold version increases & /facts + serving update.
        update_account_credit(acct_id, new_credit)
        time.sleep(3)
        deadline = time.monotonic() + 150
        triggered = False
        pub1: dict = {}
        facts1: dict = {}
        while time.monotonic() < deadline:
            _, candidate_pub = get_publication(pipe_hdrs)
            if int(candidate_pub.get("gold_version", 0)) > v0:
                st, candidate_facts = request_json(
                    f"{PIPELINE}/facts/{quote(acct_id)}",
                    headers=pipe_hdrs,
                    expected=(200, 404),
                )
                if (
                    st == 200
                    and isinstance(candidate_facts, dict)
                    and int(candidate_facts.get("credit_vnd", -1)) == new_credit
                    and int(candidate_facts.get("gold_version", -1)) == int(candidate_pub["gold_version"])
                ):
                    pub1 = candidate_pub
                    facts1 = candidate_facts
                    break
            if not triggered and time.monotonic() + 90 < deadline:
                runs = list_dag_runs("vin_cdc_lakehouse", af_hdrs, limit=5)
                if not any(r.get("state") in ("queued", "running") for r in runs):
                    triggered = True
                    request_json(
                        f"{AIRFLOW}/dags/vin_cdc_lakehouse/dagRuns",
                        method="POST",
                        headers=af_hdrs,
                        payload={"dag_run_id": f"cp3_mutate_{int(time.time() * 1000)}"},
                    )
            time.sleep(3)
        check(bool(pub1), f"Gold did not publish updated credit_vnd for {acct_id} within 150s")
        v1 = int(pub1["gold_version"])
        serving_row = postgres(
            "SELECT credit_vnd || ':' || gold_version FROM serving.account_features WHERE account_id = :'account';",
            account=acct_id,
        )
        check(
            serving_row == f"{new_credit}:{v1}",
            f"serving.account_features mismatch: got {serving_row}, expected {new_credit}:{v1}",
        )
        report(f"Check 1 (CDC->Gold): {acct_id} credit_vnd {old_credit} -> {new_credit}, gold_version {v0} -> {v1}")

        # 2. Contract violation -> contract_check fails (try_number=1), upstream_failed, Gold unchanged, quarantine exists.
        wait_idle_runs("vin_cdc_lakehouse", af_hdrs, timeout=150)
        violated_ts = datetime.now(timezone.utc)
        update_account_credit(acct_id, violating_credit)
        time.sleep(4)

        fail_run_id: str | None = None
        fail_tis: dict[str, dict] = {}
        wait_idle_runs("vin_cdc_lakehouse", af_hdrs, timeout=150)
        for candidate in list_dag_runs("vin_cdc_lakehouse", af_hdrs, limit=5):
            start_raw = candidate.get("start_date")
            if not start_raw:
                continue
            start_dt = datetime.fromisoformat(start_raw.replace("Z", "+00:00"))
            if start_dt >= violated_ts and candidate.get("state") == "failed":
                cand_tis = get_task_instances("vin_cdc_lakehouse", candidate["dag_run_id"], af_hdrs)
                if cand_tis.get("contract_check", {}).get("state") == "failed":
                    fail_run_id = candidate["dag_run_id"]
                    fail_tis = cand_tis
                    break

        if fail_run_id is None:
            fail_run, fail_tis = trigger_and_wait_dag_run(
                "vin_cdc_lakehouse", af_hdrs, prefix="cp3_contract_fail", timeout=180
            )
            fail_run_id = fail_run["dag_run_id"]
            check(fail_run.get("state") == "failed", f"Expected failed DAG run on contract breach, got {fail_run.get('state')}")

        cc_ti = fail_tis.get("contract_check", {})
        gold_ti = fail_tis.get("silver_to_gold", {})
        pub_ti = fail_tis.get("publish", {})
        check(cc_ti.get("state") == "failed", f"contract_check state={cc_ti.get('state')}, expected failed")
        check(int(cc_ti.get("try_number", 0)) == 1, f"contract_check try_number={cc_ti.get('try_number')}, expected 1 (no retry)")
        check(gold_ti.get("state") == "upstream_failed", f"silver_to_gold state={gold_ti.get('state')}, expected upstream_failed")
        check(pub_ti.get("state") == "upstream_failed", f"publish state={pub_ti.get('state')}, expected upstream_failed")

        _, pub_during_fail = get_publication(pipe_hdrs)
        check(int(pub_during_fail["gold_version"]) == v1, "Published gold_version changed despite contract failure")
        _, facts_during_fail = request_json(f"{PIPELINE}/facts/{quote(acct_id)}", headers=pipe_hdrs)
        assert isinstance(facts_during_fail, dict)
        check(int(facts_during_fail["credit_vnd"]) == new_credit, "Published /facts changed despite contract failure")

        q_count = check_quarantine_exists()
        check(q_count > 0, "Expected quarantine object in MinIO s3://lake/quarantine/contract/")
        report(
            f"Check 2a (Contract gate): {fail_run_id} contract_check=failed (try_number=1), "
            f"silver_to_gold=upstream_failed, gold_version={v1} unchanged, quarantine_objects={q_count}"
        )

        # Restore original credit_vnd and verify Gold publishes again.
        update_account_credit(acct_id, old_credit)
        time.sleep(4)
        green_run, _ = trigger_and_wait_dag_run("vin_cdc_lakehouse", af_hdrs, prefix="cp3_recover", timeout=180)
        check(green_run.get("state") == "success", f"Recovery DAG run failed: {green_run.get('state')}")
        _, pub2 = get_publication(pipe_hdrs)
        v2 = int(pub2["gold_version"])
        check(v2 > v1, f"Expected gold_version > {v1} after recovery, got {v2}")
        _, facts2 = request_json(f"{PIPELINE}/facts/{quote(acct_id)}", headers=pipe_hdrs)
        assert isinstance(facts2, dict)
        check(int(facts2["credit_vnd"]) == old_credit, f"Expected restored credit_vnd={old_credit}, got {facts2['credit_vnd']}")
        report(f"Check 2b (Recovery): restored {acct_id} credit_vnd={old_credit}, green run published gold_version={v2}")
    finally:
        current = postgres(
            "SELECT credit_vnd FROM crm.accounts WHERE id = :'account';",
            account=acct_id,
        )
        if current != str(old_credit):
            update_account_credit(acct_id, old_credit)


def verify_delete_propagation(af_hdrs: dict[str, str], pipe_hdrs: dict[str, str], report) -> None:
    temp_id = "C-999999"
    try:
        wait_idle_runs("vin_cdc_lakehouse", af_hdrs, timeout=150)
        postgres(
            """
            INSERT INTO crm.accounts (id, display_name, region, segment, status, credit_vnd)
            VALUES (:'account', 'Công ty TNHH Kiểm thử Xóa', 'Đông Nam Bộ', 'sme', 'active', 100000000)
            ON CONFLICT (id) DO UPDATE
            SET credit_vnd = 100000000, updated_at = clock_timestamp();
            """,
            account=temp_id,
        )
        time.sleep(4)
        ins_run, _ = trigger_and_wait_dag_run("vin_cdc_lakehouse", af_hdrs, prefix="cp3_temp_ins", timeout=180)
        check(ins_run.get("state") == "success", f"Temp insert DAG run failed: {ins_run.get('state')}")
        _, facts_temp = request_json(f"{PIPELINE}/facts/{quote(temp_id)}", headers=pipe_hdrs)
        assert isinstance(facts_temp, dict)
        check(int(facts_temp["credit_vnd"]) == 100_000_000, "Temp account credit mismatch after publish")
        check(
            postgres("SELECT count(*) FROM serving.account_features WHERE account_id = :'account';", account=temp_id) == "1",
            "Temp account missing from serving.account_features",
        )

        postgres("DELETE FROM crm.accounts WHERE id = :'account';", account=temp_id)
        time.sleep(4)
        del_run, _ = trigger_and_wait_dag_run("vin_cdc_lakehouse", af_hdrs, prefix="cp3_temp_del", timeout=180)
        check(del_run.get("state") == "success", f"Temp delete DAG run failed: {del_run.get('state')}")
        request_json(f"{PIPELINE}/facts/{quote(temp_id)}", headers=pipe_hdrs, expected=(404,))
        check(
            postgres("SELECT count(*) FROM serving.account_features WHERE account_id = :'account';", account=temp_id) == "0",
            "Deleted account still present in serving.account_features",
        )
        report(f"Check 3 (Delete propagation): {temp_id} published then vanished from /facts (404) and serving.account_features")
    finally:
        postgres("DELETE FROM crm.accounts WHERE id = :'account';", account=temp_id)


def verify_bronze_idempotency(af_hdrs: dict[str, str], pipe_hdrs: dict[str, str], report) -> None:
    wait_idle_runs("vin_cdc_lakehouse", af_hdrs, timeout=150)
    _, tables0 = request_json(f"{PIPELINE}/tables", headers=pipe_hdrs)
    rows0 = extract_table_rows(tables0, "bronze/cdc")

    for idx in (1, 2):
        _, res = request_json(
            f"{PIPELINE}/steps/bronze",
            method="POST",
            headers=pipe_hdrs,
            payload={"airflow_run_id": f"cp3_idle_{idx}_{int(time.time())}"},
        )
        assert isinstance(res, dict)
        check(res.get("changed") is False, f"Idle POST /steps/bronze #{idx} returned changed={res.get('changed')}")
        _, tables_now = request_json(f"{PIPELINE}/tables", headers=pipe_hdrs)
        rows_now = extract_table_rows(tables_now, "bronze/cdc")
        check(rows_now == rows0, f"bronze/cdc row count changed on idle replay #{idx}: {rows0} -> {rows_now}")

    report(f"Check 4 (Bronze idempotency): 2 idle POST /steps/bronze calls returned changed=False, bronze/cdc rows={rows0}")


def verify_documents_qdrant(af_hdrs: dict[str, str], report) -> None:
    wait_idle_runs("vin_documents_qdrant", af_hdrs, timeout=150)
    runs = list_dag_runs("vin_documents_qdrant", af_hdrs, limit=5)
    q_headers = {"api-key": secret("QDRANT_API_KEY")}
    col_status, col_data = request_json(
        f"{QDRANT}/collections/docs",
        headers=q_headers,
        expected=(200, 404),
    )
    points_count = 0
    if col_status == 200 and isinstance(col_data, dict):
        points_count = int(col_data.get("result", {}).get("points_count", 0))

    if not any(r.get("state") == "success" for r in runs) or points_count == 0:
        doc_run, _ = trigger_and_wait_dag_run("vin_documents_qdrant", af_hdrs, prefix="cp3_docs", timeout=300)
        check(doc_run.get("state") == "success", f"vin_documents_qdrant run failed: {doc_run.get('state')}")
        _, col_data = request_json(f"{QDRANT}/collections/docs", headers=q_headers)
        assert isinstance(col_data, dict)
        points_count = int(col_data.get("result", {}).get("points_count", 0))

    check(points_count >= 40, f"Expected >= 40 points in Qdrant docs collection, got {points_count}")

    master_headers = {"Authorization": f"Bearer {secret('LITELLM_MASTER_KEY')}"}
    _, key_info = request_json(
        f"{LITELLM}/key/generate",
        method="POST",
        headers=master_headers,
        payload={"models": ["embed"], "max_budget": 0.5, "duration": "15m"},
    )
    assert isinstance(key_info, dict)
    temp_key = str(key_info["key"])
    try:
        _, emb_data = request_json(
            f"{LITELLM}/v1/embeddings",
            method="POST",
            headers={"Authorization": f"Bearer {temp_key}"},
            payload={"model": "embed", "input": ["Ai được phê duyệt hạn mức tín dụng?"]},
        )
        assert isinstance(emb_data, dict)
        vector = emb_data["data"][0]["embedding"]
        check(len(vector) == 384, f"Expected 384-dim embedding, got {len(vector)}")

        _, viewer_res = request_json(
            f"{QDRANT}/collections/docs/points/search",
            method="POST",
            headers=q_headers,
            payload={
                "vector": vector,
                "limit": 10,
                "with_payload": True,
                "filter": {"must": [{"key": "min_role", "match": {"any": ["viewer"]}}]},
            },
        )
        assert isinstance(viewer_res, dict)
        hits = viewer_res.get("result", [])
        check(len(hits) > 0, "Viewer semantic search returned 0 hits")
        hit_ids = [h["payload"]["doc_id"] for h in hits]
        check(any(doc_id.startswith("DOC-CREDIT-") for doc_id in hit_ids[:5]), f"Top hits missing credit policy docs: {hit_ids[:5]}")
        check(all(h["payload"].get("min_role") == "viewer" for h in hits), "Viewer search returned non-viewer docs")
        check("DOC-CREDIT-05" not in hit_ids, "Analyst-only DOC-CREDIT-05 leaked into viewer search")

        _, doc05_viewer = request_json(
            f"{QDRANT}/collections/docs/points/search",
            method="POST",
            headers=q_headers,
            payload={
                "vector": vector,
                "limit": 5,
                "with_payload": True,
                "filter": {
                    "must": [
                        {"key": "min_role", "match": {"any": ["viewer"]}},
                        {"key": "doc_id", "match": {"value": "DOC-CREDIT-05"}},
                    ]
                },
            },
        )
        assert isinstance(doc05_viewer, dict)
        check(len(doc05_viewer.get("result", [])) == 0, "DOC-CREDIT-05 was not excluded for viewer filter")

        _, doc05_analyst = request_json(
            f"{QDRANT}/collections/docs/points/search",
            method="POST",
            headers=q_headers,
            payload={
                "vector": vector,
                "limit": 5,
                "with_payload": True,
                "filter": {
                    "must": [
                        {"key": "min_role", "match": {"any": ["viewer", "analyst"]}},
                        {"key": "doc_id", "match": {"value": "DOC-CREDIT-05"}},
                    ]
                },
            },
        )
        assert isinstance(doc05_analyst, dict)
        analyst_hits = doc05_analyst.get("result", [])
        check(
            len(analyst_hits) == 1 and analyst_hits[0]["payload"]["doc_id"] == "DOC-CREDIT-05",
            "DOC-CREDIT-05 was not returned for analyst filter",
        )
        report(
            f"Check 5 (Qdrant docs): {points_count} points; top viewer hits={hit_ids[:3]}; "
            "DOC-CREDIT-05 excluded for viewer and included for analyst"
        )
    finally:
        request_json(
            f"{LITELLM}/key/delete",
            method="POST",
            headers=master_headers,
            payload={"keys": [temp_key]},
        )


def verify_observability(pipe_hdrs: dict[str, str], report) -> None:
    _, lineage_data = request_json(f"{PIPELINE}/lineage/events?limit=50", headers=pipe_hdrs)
    if isinstance(lineage_data, list):
        events = lineage_data
    elif isinstance(lineage_data, dict):
        events = lineage_data.get("events", lineage_data.get("items", []))
    else:
        events = []
    check(len(events) > 0, "GET /lineage/events returned no OpenLineage events")
    event_types = {e.get("eventType") for e in events if isinstance(e, dict)}
    check(bool(event_types & {"START", "COMPLETE", "FAIL"}), f"Unexpected OpenLineage eventTypes: {event_types}")

    _, metrics_raw = request(f"{PIPELINE}/metrics")
    metrics_text = metrics_raw.decode("utf-8", errors="replace")
    check(
        bool(re.search(r"^day28_pipeline_gold_version(?:\{|\s)", metrics_text, re.MULTILINE)),
        "Missing day28_pipeline_gold_version in /metrics",
    )
    check(
        bool(re.search(r"^day28_pipeline_steps_total(?:\{|\s)", metrics_text, re.MULTILINE)),
        "Missing day28_pipeline_steps_total in /metrics",
    )
    report(
        f"Check 6 (Observability): {len(events)} OpenLineage events ({sorted(event_types)}); "
        "Prometheus /metrics exposes day28_pipeline_gold_version and day28_pipeline_steps_total"
    )


def wait_for_first_publication(af_hdrs: dict[str, str], pipe_hdrs: dict[str, str]) -> None:
    if get_publication(pipe_hdrs)[0] != 200:
        run, _ = trigger_and_wait_dag_run("vin_cdc_lakehouse", af_hdrs, prefix="bootstrap", timeout=300)
        check(run.get("state") == "success" and get_publication(pipe_hdrs)[0] == 200,
              "Airflow did not finish the first Gold publication")

    q_headers = {"api-key": secret("QDRANT_API_KEY")}

    def docs_ready() -> bool:
        status, data = request_json(f"{QDRANT}/collections/docs", headers=q_headers, expected=(200, 404))
        return status == 200 and data["result"]["points_count"] > 0

    if not docs_ready():
        run, _ = trigger_and_wait_dag_run("vin_documents_qdrant", af_hdrs, prefix="bootstrap", timeout=300)
        check(run.get("state") == "success" and docs_ready(), "Airflow did not finish the first document index")
    print("Gold and Qdrant policy documents are ready.", flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(description="Verify CP3 Lakehouse, Airflow, Contracts, Qdrant, and Lineage.")
    parser.add_argument("--seed", type=int, default=28)
    parser.add_argument("--ready-only", action="store_true", help="Ensure Gold and Qdrant have initial data")
    args = parser.parse_args()

    lines: list[str] = []

    def report(line: str) -> None:
        print(line, flush=True)
        lines.append(line)

    wait_for_services()

    af_hdrs = airflow_headers()
    pipe_hdrs = pipeline_headers()
    for dag_id in ("vin_cdc_lakehouse", "vin_documents_qdrant"):
        wait_dag_unpaused(dag_id, af_hdrs)
    if args.ready_only:
        wait_for_first_publication(af_hdrs, pipe_hdrs)
        return

    report(f"CP3 · {datetime.now(timezone.utc).isoformat(timespec='seconds')}")
    report("Airflow: DAGs vin_cdc_lakehouse and vin_documents_qdrant registered and unpaused")

    verify_cdc_and_contracts(af_hdrs, pipe_hdrs, report)
    verify_delete_propagation(af_hdrs, pipe_hdrs, report)
    verify_bronze_idempotency(af_hdrs, pipe_hdrs, report)
    verify_documents_qdrant(af_hdrs, report)
    verify_observability(pipe_hdrs, report)

    report("CP3 PASS")
    EVIDENCE.parent.mkdir(parents=True, exist_ok=True)
    tmp_path: str | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            dir=str(EVIDENCE.parent),
            prefix=".cp3.",
            delete=False,
            encoding="utf-8",
            newline="\n",
        ) as handle:
            tmp_path = handle.name
            handle.write("\n".join(lines) + "\n")
        Path(tmp_path).replace(EVIDENCE)
    except Exception:
        if tmp_path and os.path.exists(tmp_path):
            os.unlink(tmp_path)
        raise


if __name__ == "__main__":
    try:
        main()
    except (
        VerificationError,
        URLError,
        TimeoutError,
        FileNotFoundError,
        subprocess.TimeoutExpired,
        ValueError,
        KeyError,
        IndexError,
    ) as error:
        message = str(error) if isinstance(error, VerificationError) else type(error).__name__
        sys.exit(f"CP3 verification failed: {message}")
