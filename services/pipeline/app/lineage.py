"""OpenLineage event emitter and reader."""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Any

from .storage import LakeStore, safe_run_id

PRODUCER = "vin-day28-pipeline"
SCHEMA_URL = "https://openlineage.io/spec/2-0-2/OpenLineage.json"
STATS_SCHEMA_URL = (
    "https://openlineage.io/spec/facets/1-0-0/OutputStatisticsOutputDatasetFacet.json"
)


class LineageTracker:
    """Emits OpenLineage RunEvents to lake/lineage/YYYYMMDD/*.json."""

    def __init__(self, store: LakeStore, namespace: str = "vin-day28") -> None:
        self._store = store
        self._namespace = namespace

    def emit(
        self,
        *,
        step: str,
        event_type: str,
        airflow_run_id: str,
        inputs: list[str] | None = None,
        outputs: list[tuple[str, int]] | None = None,
        error_message: str | None = None,
    ) -> dict[str, Any]:
        now = datetime.now(timezone.utc)
        run_uuid = str(uuid.uuid5(uuid.NAMESPACE_URL, f"{airflow_run_id}:{step}"))
        run_facets: dict[str, Any] = {
            "airflowRun": {"runId": airflow_run_id},
        }
        if error_message:
            run_facets["errorMessage"] = {
                "_producer": PRODUCER,
                "message": error_message,
                "programmingLanguage": "PYTHON",
            }

        event: dict[str, Any] = {
            "eventType": event_type,
            "eventTime": now.isoformat().replace("+00:00", "Z"),
            "run": {
                "runId": run_uuid,
                "facets": run_facets,
            },
            "job": {
                "namespace": self._namespace,
                "name": f"pipeline.{step}",
            },
            "inputs": [
                {"namespace": "s3://lake", "name": name} for name in (inputs or [])
            ],
            "outputs": [
                {
                    "namespace": "s3://lake",
                    "name": name,
                    "facets": {
                        "outputStatistics": {
                            "_producer": PRODUCER,
                            "_schemaURL": STATS_SCHEMA_URL,
                            "rowCount": int(row_count),
                        }
                    },
                }
                for name, row_count in (outputs or [])
            ],
            "producer": PRODUCER,
            "schemaURL": SCHEMA_URL,
        }

        day_dir = now.strftime("%Y%m%d")
        ts_part = now.strftime("%Y%m%dT%H%M%S_%fZ")
        uniq = uuid.uuid4().hex[:8]
        key = (
            f"lineage/{day_dir}/{ts_part}_{safe_run_id(airflow_run_id)}_"
            f"{step}_{event_type.lower()}_{uniq}.json"
        )
        self._store.put_json(key, event)
        return event

    def recent_events(self, limit: int = 50) -> list[dict[str, Any]]:
        clamped = max(1, min(int(limit), 500))
        keys = [k for k in self._store.list_keys("lineage/") if k.endswith(".json")]
        latest_keys = list(reversed(keys[-clamped:]))
        events: list[dict[str, Any]] = []
        for key in latest_keys:
            data = self._store.get_json(key)
            if data is not None:
                events.append(data)
        return events
