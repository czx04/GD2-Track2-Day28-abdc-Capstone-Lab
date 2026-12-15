"""Comprehensive unit tests for the Vin Day28 Lakehouse Pipeline."""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

REPO_OR_APP_ROOT = Path(__file__).resolve().parents[1]
PIPELINE_ROOT = REPO_OR_APP_ROOT / "services" / "pipeline"
CONTRACTS_PATH = REPO_OR_APP_ROOT / "contracts" / "silver-contract.yaml"
for _candidate in (PIPELINE_ROOT, REPO_OR_APP_ROOT):
    if (_candidate / "app").is_dir() and str(_candidate) not in sys.path:
        sys.path.insert(0, str(_candidate))

from app.config import Settings  # noqa: E402
from app.contracts import load_contract  # noqa: E402
from app.docs_pipeline import doc_point_id  # noqa: E402
from app.kafka_cdc import RawKafkaMessage  # noqa: E402
from app.main import create_app  # noqa: E402
from app.metrics import PipelineMetrics  # noqa: E402
from app.storage import LakeStore  # noqa: E402

AUTH_HEADER = {"Authorization": "Bearer test-pipeline-token"}


class FakeKafkaReader:
    """In-memory topic log simulating Kafka offsets + 1 polling."""

    def __init__(self) -> None:
        self.topics: dict[str, list[tuple[bytes | None, bytes | None, int | None]]] = {
            "vin.crm.accounts": [],
            "vin.erp.orders": [],
            "vin.erp.credit_requests": [],
        }

    def push(
        self,
        topic: str,
        key: dict[str, Any] | bytes | None,
        value: dict[str, Any] | bytes | None,
        ts_ms: int = 1765785600000,
    ) -> int:
        raw_key = json.dumps(key).encode("utf-8") if isinstance(key, dict) else key
        raw_val = json.dumps(value).encode("utf-8") if isinstance(value, dict) else value
        idx = len(self.topics[topic])
        self.topics[topic].append((raw_key, raw_val, ts_ms))
        return idx

    def fetch_since(
        self,
        offsets: dict[str, int],
        max_per_topic: int = 10000,
        timeout_seconds: float = 10.0,
    ) -> list[RawKafkaMessage]:
        batch: list[RawKafkaMessage] = []
        for topic, records in self.topics.items():
            start = offsets.get(topic, -1) + 1
            for offset in range(start, min(len(records), start + max_per_topic)):
                k, v, ts_ms = records[offset]
                batch.append(
                    RawKafkaMessage(
                        topic=topic,
                        partition=0,
                        offset=offset,
                        key=k,
                        value=v,
                        timestamp_ms=ts_ms,
                    )
                )
        return batch


class FakePgCursor:
    def __init__(self, store: dict[str, dict[str, Any]]) -> None:
        self._store = store

    def __enter__(self) -> FakePgCursor:
        return self

    def __exit__(self, *args: Any) -> None:
        return None

    def execute(self, sql: str, params: Any = None) -> None:
        if "DELETE FROM serving.account_features WHERE NOT" in sql:
            keep = set(params[0])
            for key in list(self._store.keys()):
                if key not in keep:
                    del self._store[key]
        elif "DELETE FROM serving.account_features" in sql:
            self._store.clear()

    def executemany(self, sql: str, params_seq: list[tuple[Any, ...]]) -> None:
        assert "INSERT INTO serving.account_features" in sql
        for account_id, credit_vnd, order_cnt, total_vnd, req_cnt, gold_ver in params_seq:
            self._store[account_id] = {
                "account_id": account_id,
                "credit_vnd": credit_vnd,
                "confirmed_order_count": order_cnt,
                "confirmed_total_vnd": total_vnd,
                "open_request_count": req_cnt,
                "gold_version": gold_ver,
            }


class FakePgTx:
    def __enter__(self) -> FakePgTx:
        return self

    def __exit__(self, *args: Any) -> None:
        return None


class FakePgConn:
    def __init__(self, store: dict[str, dict[str, Any]]) -> None:
        self._store = store

    def __enter__(self) -> FakePgConn:
        return self

    def __exit__(self, *args: Any) -> None:
        return None

    def transaction(self) -> FakePgTx:
        return FakePgTx()

    def cursor(self) -> FakePgCursor:
        return FakePgCursor(self._store)


class FakeEmbedder:
    def __init__(self) -> None:
        self.calls: list[list[str]] = []

    def embed_texts(self, texts: list[str]) -> list[list[float]]:
        self.calls.append(list(texts))
        return [[0.01 * ((i % 7) + 1)] * 384 for i in range(len(texts))]


class FakeQdrantSink:
    def __init__(self) -> None:
        self.points: dict[str, dict[str, Any]] = {}
        self.deleted_history: list[str] = []

    def sync_documents(
        self, docs: list[dict[str, Any]], vectors: list[list[float]]
    ) -> int:
        active_ids: set[str] = set()
        for doc, vec in zip(docs, vectors, strict=True):
            assert len(vec) == 384
            pid = doc_point_id(doc["id"])
            active_ids.add(pid)
            self.points[pid] = {
                "doc_id": doc["id"],
                "title": doc["title"],
                "category": doc["category"],
                "min_role": doc["min_role"],
                "content": doc["content"],
            }
        stale = [pid for pid in list(self.points.keys()) if pid not in active_ids]
        for pid in stale:
            del self.points[pid]
            self.deleted_history.append(pid)
        return len(stale)


def _make_harness(tmp_path: Path):
    lake_dir = tmp_path / "lake"
    docs_file = tmp_path / "documents.json"
    docs_file.write_text(
        json.dumps(
            [
                {
                    "id": "DOC-CREDIT-01",
                    "title": "Điều kiện nâng hạn mức",
                    "category": "credit",
                    "min_role": "viewer",
                    "content": "Khách hàng active và có ít nhất 3 đơn paid trong 90 ngày.",
                },
                {
                    "id": "DOC-CREDIT-05",
                    "title": "Đối chiếu hồ sơ tín dụng",
                    "category": "credit",
                    "min_role": "analyst",
                    "content": "Đối chiếu theo mã yêu cầu R và mã khách C.",
                },
            ],
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )

    settings = Settings(
        pipeline_token="test-pipeline-token",
        kafka_bootstrap_servers="unused:9092",
        minio_endpoint="http://unused:9000",
        minio_access_key="minioadmin",
        minio_secret_key="minioadmin",
        lake_bucket="lake",
        postgres_dsn="postgresql://unused",
        qdrant_url="http://unused:6333",
        qdrant_api_key="test-qdrant-key",
        litellm_url="http://unused:4000",
        litellm_embed_key_file=str(tmp_path / "missing.key"),
        litellm_embed_key="test-embed-key",
        documents_path=str(docs_file),
        contracts_path=str(CONTRACTS_PATH),
        local_lake_dir=str(lake_dir),
    )

    kafka = FakeKafkaReader()
    pg_rows: dict[str, dict[str, Any]] = {}
    embedder = FakeEmbedder()
    qdrant = FakeQdrantSink()
    store = LakeStore(settings)
    metrics = PipelineMetrics()

    app = create_app(
        settings,
        store=store,
        metrics=metrics,
        reader=kafka,
        embedder=embedder,
        qdrant_sink=qdrant,
        pg_connect=lambda _dsn: FakePgConn(pg_rows),
    )
    return {
        "settings": settings,
        "lake_dir": lake_dir,
        "docs_file": docs_file,
        "kafka": kafka,
        "pg_rows": pg_rows,
        "embedder": embedder,
        "qdrant": qdrant,
        "store": store,
        "app": app,
    }


def _seed_initial_cdc(kafka: FakeKafkaReader) -> None:
    kafka.push(
        "vin.crm.accounts",
        {"id": "C-1001"},
        {
            "op": "r",
            "ts_ms": 1765785600000,
            "after": {
                "id": "C-1001",
                "display_name": "Công ty TNHH An Châu",
                "region": "Đông Nam Bộ",
                "segment": "sme",
                "status": "active",
                "credit_vnd": 200_000_000,
                "updated_at": "2026-12-15T00:00:00Z",
            },
        },
    )
    kafka.push(
        "vin.crm.accounts",
        {"payload": {"id": "C-1002"}},
        {
            "payload": {
                "op": "r",
                "ts_ms": 1765785601000,
                "after": {
                    "id": "C-1002",
                    "display_name": "Công ty Cổ phần Bình Sơn",
                    "region": "Đồng bằng sông Hồng",
                    "segment": "mid",
                    "status": "active",
                    "credit_vnd": 1_000_000_000,
                    "updated_at": 1765785601000000,  # epoch microseconds
                },
            }
        },
    )
    kafka.push(
        "vin.erp.orders",
        {"id": "O-10001"},
        {
            "op": "r",
            "ts_ms": 1765785602000,
            "after": {
                "id": "O-10001",
                "account_id": "C-1001",
                "amount_vnd": 50_000_000,
                "status": "confirmed",
                "updated_at": "2026-12-15T00:00:02Z",
            },
        },
    )
    kafka.push(
        "vin.erp.orders",
        {"id": "O-10002"},
        {
            "op": "r",
            "ts_ms": 1765785603000,
            "after": {
                "id": "O-10002",
                "account_id": "C-1001",
                "amount_vnd": 30_000_000,
                "status": "paid",
                "updated_at": 1765785603000,  # epoch milliseconds
            },
        },
    )
    kafka.push(
        "vin.erp.orders",
        {"id": "O-10003"},
        {
            "op": "r",
            "ts_ms": 1765785604000,
            "after": {
                "id": "O-10003",
                "account_id": "C-1002",
                "amount_vnd": 10_000_000,
                "status": "draft",
                "updated_at": "2026-12-15T00:00:04Z",
            },
        },
    )
    kafka.push(
        "vin.erp.credit_requests",
        {"id": "R-100001"},
        {
            "op": "r",
            "ts_ms": 1765785605000,
            "after": {
                "id": "R-100001",
                "account_id": "C-1001",
                "requested_vnd": 250_000_000,
                "reason": "Tăng nhập hàng mùa Tết.",
                "status": "submitted",
                "idempotency_key": "seed-req-100001",
                "updated_at": "2026-12-15T00:00:05Z",
            },
        },
    )


def _run_cdc_flow(client: TestClient, run_id: str) -> dict[str, Any]:
    r1 = client.post("/steps/bronze", json={"airflow_run_id": run_id}, headers=AUTH_HEADER)
    assert r1.status_code == 200
    r2 = client.post("/steps/silver", json={"airflow_run_id": run_id}, headers=AUTH_HEADER)
    assert r2.status_code == 200
    r3 = client.post("/steps/contract", json={"airflow_run_id": run_id}, headers=AUTH_HEADER)
    assert r3.status_code == 200
    r4 = client.post("/steps/gold", json={"airflow_run_id": run_id}, headers=AUTH_HEADER)
    assert r4.status_code == 200
    r5 = client.post("/steps/publish", json={"airflow_run_id": run_id}, headers=AUTH_HEADER)
    assert r5.status_code == 200
    return r5.json()


def test_odcs_contract_check_counts() -> None:
    contract = load_contract(CONTRACTS_PATH)
    cdc_checks = sum(
        len(ds["checks"]) for ds in contract["datasets"] if ds.get("kind") == "cdc"
    )
    doc_checks = sum(
        len(ds["checks"]) for ds in contract["datasets"] if ds.get("kind") == "documents"
    )
    assert cdc_checks >= 22
    assert doc_checks >= 7


def test_auth_enforcement_and_unauthenticated_health_metrics(tmp_path: Path) -> None:
    h = _make_harness(tmp_path)
    with TestClient(h["app"]) as client:
        assert client.get("/health").json() == {"status": "ok"}
        m_resp = client.get("/metrics")
        assert m_resp.status_code == 200
        assert "day28_pipeline_gold_version" in m_resp.text

        protected = [
            ("POST", "/steps/bronze", {"airflow_run_id": "r1"}),
            ("GET", "/publication", None),
            ("GET", "/facts/C-1001", None),
            ("GET", "/gold/region_summary", None),
            ("GET", "/tables", None),
            ("GET", "/lineage/events", None),
        ]
        for method, path, body in protected:
            r_no_auth = client.request(method, path, json=body)
            assert r_no_auth.status_code == 401
            r_bad_auth = client.request(
                method,
                path,
                json=body,
                headers={"Authorization": "Bearer wrong-token"},
            )
            assert r_bad_auth.status_code == 401


def test_replay_idempotency_and_offset_fallback(tmp_path: Path) -> None:
    h = _make_harness(tmp_path)
    _seed_initial_cdc(h["kafka"])

    with TestClient(h["app"]) as client:
        pub = _run_cdc_flow(client, "run-001")
        assert pub["gold_version"] == 0
        assert pub["rows"] == 2

        fact = client.get("/facts/C-1001", headers=AUTH_HEADER).json()
        assert fact["credit_vnd"] == 200_000_000
        assert fact["confirmed_order_count"] == 2
        assert fact["confirmed_total_vnd"] == 80_000_000
        assert fact["open_request_count"] == 1

        tables_before = {
            t["table"]: t for t in client.get("/tables", headers=AUTH_HEADER).json()["tables"]
        }
        bronze_rows_before = tables_before["bronze/cdc"]["rows"]
        assert bronze_rows_before == 6

        # Idle replay returns changed=False and appends zero rows
        replay = client.post(
            "/steps/bronze", json={"airflow_run_id": "run-002"}, headers=AUTH_HEADER
        ).json()
        assert replay == {"step": "bronze", "changed": False, "rows": 0, "quarantined": 0}

        # Delete _offsets.json to verify fallback to max(offset_id) in bronze/cdc
        (h["lake_dir"] / "bronze" / "_offsets.json").unlink()
        replay2 = client.post(
            "/steps/bronze", json={"airflow_run_id": "run-003"}, headers=AUTH_HEADER
        ).json()
        assert replay2 == {"step": "bronze", "changed": False, "rows": 0, "quarantined": 0}

        tables_after = {
            t["table"]: t for t in client.get("/tables", headers=AUTH_HEADER).json()["tables"]
        }
        assert tables_after["bronze/cdc"]["rows"] == bronze_rows_before


def test_tombstone_delete_propagation_and_envelope_quarantine(tmp_path: Path) -> None:
    h = _make_harness(tmp_path)
    _seed_initial_cdc(h["kafka"])

    with TestClient(h["app"]) as client:
        _run_cdc_flow(client, "run-init")
        assert "C-1002" in h["pg_rows"]

        # 1) Tombstone-only batch -> changed=False, advances offset
        h["kafka"].push("vin.crm.accounts", {"id": "C-1002"}, None)
        r_tomb = client.post(
            "/steps/bronze", json={"airflow_run_id": "run-tomb"}, headers=AUTH_HEADER
        ).json()
        assert r_tomb == {"step": "bronze", "changed": False, "rows": 1, "quarantined": 0}

        # 2) Delete + tombstone batch + poison envelope -> changed=True, quarantine recorded once
        h["kafka"].push(
            "vin.crm.accounts",
            {"id": "C-1002"},
            {"op": "d", "before": {"id": "C-1002"}, "after": None, "ts_ms": 1765785610000},
        )
        h["kafka"].push("vin.crm.accounts", {"id": "C-1002"}, None)
        h["kafka"].push(
            "vin.erp.orders",
            {"id": "O-10003"},
            {"op": "d", "before": {"id": "O-10003"}, "after": None, "ts_ms": 1765785610000},
        )
        h["kafka"].push("vin.crm.accounts", {"id": "BAD-99"}, {"op": "c", "after": {"id": "BAD-99"}})

        r_del = client.post(
            "/steps/bronze", json={"airflow_run_id": "run-del+1"}, headers=AUTH_HEADER
        ).json()
        assert r_del == {"step": "bronze", "changed": True, "rows": 3, "quarantined": 1}
        assert (h["lake_dir"] / "quarantine" / "envelope" / "run-del_1.json").is_file()

        # Re-polling must NOT re-quarantine the poison offset
        r_idle = client.post(
            "/steps/bronze", json={"airflow_run_id": "run-idle"}, headers=AUTH_HEADER
        ).json()
        assert r_idle == {"step": "bronze", "changed": False, "rows": 0, "quarantined": 0}

        # Propagate delete to silver, gold, publish
        assert client.post(
            "/steps/silver", json={"airflow_run_id": "run-del+1"}, headers=AUTH_HEADER
        ).status_code == 200
        assert client.post(
            "/steps/contract", json={"airflow_run_id": "run-del+1"}, headers=AUTH_HEADER
        ).status_code == 200
        assert client.post(
            "/steps/gold", json={"airflow_run_id": "run-del+1"}, headers=AUTH_HEADER
        ).status_code == 200
        pub2 = client.post(
            "/steps/publish", json={"airflow_run_id": "run-del+1"}, headers=AUTH_HEADER
        ).json()
        assert pub2["rows"] == 1
        assert "C-1002" not in h["pg_rows"]
        assert client.get("/facts/C-1002", headers=AUTH_HEADER).status_code == 404


def test_contract_422_blocks_gold_and_isolates_published_version(tmp_path: Path) -> None:
    h = _make_harness(tmp_path)
    _seed_initial_cdc(h["kafka"])

    with TestClient(h["app"]) as client:
        pub_v0 = _run_cdc_flow(client, "run-green")
        assert pub_v0["gold_version"] == 0

        # Mutate C-1001 (SME) to 500M > 400M cap
        h["kafka"].push(
            "vin.crm.accounts",
            {"id": "C-1001"},
            {
                "op": "u",
                "ts_ms": 1765785620000,
                "after": {
                    "id": "C-1001",
                    "display_name": "Công ty TNHH An Châu",
                    "region": "Đông Nam Bộ",
                    "segment": "sme",
                    "status": "active",
                    "credit_vnd": 500_000_000,
                    "updated_at": "2026-12-15T00:05:00Z",
                },
            },
        )
        assert client.post(
            "/steps/bronze", json={"airflow_run_id": "run-bad"}, headers=AUTH_HEADER
        ).status_code == 200
        assert client.post(
            "/steps/silver", json={"airflow_run_id": "run-bad"}, headers=AUTH_HEADER
        ).status_code == 200
        bad_contract = client.post(
            "/steps/contract", json={"airflow_run_id": "run-bad"}, headers=AUTH_HEADER
        )
        assert bad_contract.status_code == 422
        failed_ids = {item["id"] for item in bad_contract.json()["failed"]}
        assert "accounts_segment_credit_cap" in failed_ids
        assert (h["lake_dir"] / "quarantine" / "contract" / "run-bad.json").is_file()

        # Even if gold were computed without publish, /facts/C-1001 stays pinned to published v0
        assert client.post(
            "/steps/gold", json={"airflow_run_id": "run-rogue-gold"}, headers=AUTH_HEADER
        ).status_code == 200
        fact_pinned = client.get("/facts/C-1001", headers=AUTH_HEADER).json()
        assert fact_pinned["gold_version"] == 0
        assert fact_pinned["credit_vnd"] == 200_000_000
        assert h["pg_rows"]["C-1001"]["credit_vnd"] == 200_000_000

        # Restore valid credit and publish new Gold version
        h["kafka"].push(
            "vin.crm.accounts",
            {"id": "C-1001"},
            {
                "op": "u",
                "ts_ms": 1765785630000,
                "after": {
                    "id": "C-1001",
                    "display_name": "Công ty TNHH An Châu",
                    "region": "Đông Nam Bộ",
                    "segment": "sme",
                    "status": "active",
                    "credit_vnd": 300_000_000,
                    "updated_at": "2026-12-15T00:06:00Z",
                },
            },
        )
        pub_next = _run_cdc_flow(client, "run-recovered")
        assert pub_next["gold_version"] > pub_v0["gold_version"]
        fact_updated = client.get("/facts/C-1001", headers=AUTH_HEADER).json()
        assert fact_updated["gold_version"] == pub_next["gold_version"]
        assert fact_updated["credit_vnd"] == 300_000_000

        # Restart app instance -> gauges restore from manifests/latest.json
        restarted_app = create_app(
            h["settings"],
            store=LakeStore(h["settings"]),
            metrics=PipelineMetrics(),
            reader=h["kafka"],
            embedder=h["embedder"],
            qdrant_sink=h["qdrant"],
            pg_connect=lambda _dsn: FakePgConn(h["pg_rows"]),
        )
        with TestClient(restarted_app) as restarted_client:
            metrics_text = restarted_client.get("/metrics").text
            assert f'day28_pipeline_gold_version {float(pub_next["gold_version"])}' in metrics_text

            summary = restarted_client.get("/gold/region_summary", headers=AUTH_HEADER).json()
            assert summary["gold_version"] == pub_next["gold_version"]
            assert len(summary["items"]) == 2

            lineage_resp = restarted_client.get(
                "/lineage/events?limit=20", headers=AUTH_HEADER
            ).json()
            assert lineage_resp["count"] > 0
            assert any(ev["eventType"] == "FAIL" for ev in lineage_resp["events"])


def test_docs_revision_dedup_contract_and_qdrant_stale_delete(tmp_path: Path) -> None:
    h = _make_harness(tmp_path)

    with TestClient(h["app"]) as client:
        r1 = client.post(
            "/steps/docs_bronze", json={"airflow_run_id": "docs-1"}, headers=AUTH_HEADER
        ).json()
        assert r1 == {"step": "docs_bronze", "changed": True, "rows": 2}

        assert client.post(
            "/steps/docs_silver", json={"airflow_run_id": "docs-1"}, headers=AUTH_HEADER
        ).status_code == 200
        assert client.post(
            "/steps/docs_contract", json={"airflow_run_id": "docs-1"}, headers=AUTH_HEADER
        ).status_code == 200
        emb1 = client.post(
            "/steps/docs_embed", json={"airflow_run_id": "docs-1"}, headers=AUTH_HEADER
        ).json()
        assert emb1 == {"step": "docs_embed", "changed": True, "upserted": 2, "deleted": 0}
        assert len(h["qdrant"].points) == 2

        # Unchanged docs_bronze returns changed=False
        r_dup = client.post(
            "/steps/docs_bronze", json={"airflow_run_id": "docs-2"}, headers=AUTH_HEADER
        ).json()
        assert r_dup == {"step": "docs_bronze", "changed": False, "rows": 0}

        # Delete DOC-CREDIT-05 and update DOC-CREDIT-01
        h["docs_file"].write_text(
            json.dumps(
                [
                    {
                        "id": "DOC-CREDIT-01",
                        "title": "Điều kiện nâng hạn mức (cập nhật)",
                        "category": "credit",
                        "min_role": "viewer",
                        "content": "Khách hàng active và có ít nhất 3 đơn paid.",
                    }
                ],
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )
        r_mod = client.post(
            "/steps/docs_bronze", json={"airflow_run_id": "docs-3"}, headers=AUTH_HEADER
        ).json()
        assert r_mod == {"step": "docs_bronze", "changed": True, "rows": 2}
        assert client.post(
            "/steps/docs_silver", json={"airflow_run_id": "docs-3"}, headers=AUTH_HEADER
        ).status_code == 200
        assert client.post(
            "/steps/docs_contract", json={"airflow_run_id": "docs-3"}, headers=AUTH_HEADER
        ).status_code == 200
        emb2 = client.post(
            "/steps/docs_embed", json={"airflow_run_id": "docs-3"}, headers=AUTH_HEADER
        ).json()
        assert emb2 == {"step": "docs_embed", "changed": True, "upserted": 1, "deleted": 1}
        assert list(h["qdrant"].points.keys()) == [doc_point_id("DOC-CREDIT-01")]

        # Invalid min_role triggers docs_contract 422
        h["docs_file"].write_text(
            json.dumps(
                [
                    {
                        "id": "DOC-CREDIT-01",
                        "title": "Invalid role doc",
                        "category": "credit",
                        "min_role": "superadmin",
                        "content": "Invalid role test",
                    }
                ]
            ),
            encoding="utf-8",
        )
        client.post("/steps/docs_bronze", json={"airflow_run_id": "docs-bad"}, headers=AUTH_HEADER)
        client.post("/steps/docs_silver", json={"airflow_run_id": "docs-bad"}, headers=AUTH_HEADER)
        bad_doc_contract = client.post(
            "/steps/docs_contract", json={"airflow_run_id": "docs-bad"}, headers=AUTH_HEADER
        )
        assert bad_doc_contract.status_code == 422
        assert any(
            item["id"] == "documents_valid_min_role"
            for item in bad_doc_contract.json()["failed"]
        )
