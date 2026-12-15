"""ODCS YAML contract loader and DuckDB SQL check executor."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import yaml


class ContractViolationError(Exception):
    """Raised when one or more ODCS contract checks report violations > 0."""

    def __init__(self, message: str, failed: list[dict[str, Any]]) -> None:
        super().__init__(message)
        self.message = message
        self.failed = failed


def load_contract(path: str | Path) -> dict[str, Any]:
    contract_path = Path(path)
    with contract_path.open("r", encoding="utf-8") as fh:
        data = yaml.safe_load(fh)
    if not isinstance(data, dict) or not isinstance(data.get("datasets"), list):
        raise ValueError(f"Invalid ODCS contract YAML at {contract_path}")
    return data


def run_contract_checks(
    *,
    contract_path: str | Path,
    kind: str,
    tables: dict[str, pa.Table],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Execute all SQL checks of the requested kind against registered Arrow views."""
    contract = load_contract(contract_path)
    conn = duckdb.connect(":memory:")
    try:
        for view_name, arrow_table in tables.items():
            conn.register(view_name, arrow_table)

        results: list[dict[str, Any]] = []
        failed: list[dict[str, Any]] = []

        for dataset in contract["datasets"]:
            if dataset.get("kind") != kind:
                continue
            ds_name = str(dataset.get("name", ""))
            for check in dataset.get("checks", []):
                check_id = str(check["id"])
                description = str(check.get("description", ""))
                sql = str(check["sql"])
                row = conn.execute(sql).fetchone()
                violations = int(row[0]) if row and row[0] is not None else 0
                entry = {
                    "dataset": ds_name,
                    "id": check_id,
                    "description": description,
                    "violation_count": violations,
                    "passed": violations == 0,
                }
                results.append(entry)
                if violations > 0:
                    failed.append(entry)

        return results, failed
    finally:
        conn.close()
