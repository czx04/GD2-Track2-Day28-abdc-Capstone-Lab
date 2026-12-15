"""PyArrow schemas and defensive Debezium value parsers."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

import pyarrow as pa

BRONZE_CDC_SCHEMA = pa.schema([
    pa.field("topic", pa.string(), nullable=False),
    pa.field("offset_id", pa.int64(), nullable=False),
    pa.field("key_id", pa.string(), nullable=False),
    pa.field("op", pa.string(), nullable=False),
    pa.field("after_json", pa.string(), nullable=True),
    pa.field("source_ms", pa.int64(), nullable=True),
    pa.field("run_id", pa.string(), nullable=False),
])

SILVER_ACCOUNTS_SCHEMA = pa.schema([
    pa.field("id", pa.string(), nullable=True),
    pa.field("display_name", pa.string(), nullable=True),
    pa.field("region", pa.string(), nullable=True),
    pa.field("segment", pa.string(), nullable=True),
    pa.field("status", pa.string(), nullable=True),
    pa.field("credit_vnd", pa.int64(), nullable=True),
    pa.field("updated_at", pa.timestamp("us", tz="UTC"), nullable=True),
])

SILVER_ORDERS_SCHEMA = pa.schema([
    pa.field("id", pa.string(), nullable=True),
    pa.field("account_id", pa.string(), nullable=True),
    pa.field("amount_vnd", pa.int64(), nullable=True),
    pa.field("status", pa.string(), nullable=True),
    pa.field("updated_at", pa.timestamp("us", tz="UTC"), nullable=True),
])

SILVER_CREDIT_REQUESTS_SCHEMA = pa.schema([
    pa.field("id", pa.string(), nullable=True),
    pa.field("account_id", pa.string(), nullable=True),
    pa.field("requested_vnd", pa.int64(), nullable=True),
    pa.field("reason", pa.string(), nullable=True),
    pa.field("status", pa.string(), nullable=True),
    pa.field("idempotency_key", pa.string(), nullable=True),
    pa.field("updated_at", pa.timestamp("us", tz="UTC"), nullable=True),
])

GOLD_ACCOUNT_FACTS_SCHEMA = pa.schema([
    pa.field("account_id", pa.string(), nullable=False),
    pa.field("display_name", pa.string(), nullable=False),
    pa.field("region", pa.string(), nullable=False),
    pa.field("segment", pa.string(), nullable=False),
    pa.field("status", pa.string(), nullable=False),
    pa.field("credit_vnd", pa.int64(), nullable=False),
    pa.field("confirmed_order_count", pa.int64(), nullable=False),
    pa.field("confirmed_total_vnd", pa.int64(), nullable=False),
    pa.field("open_request_count", pa.int64(), nullable=False),
])

GOLD_REGION_SUMMARY_SCHEMA = pa.schema([
    pa.field("region", pa.string(), nullable=False),
    pa.field("account_count", pa.int64(), nullable=False),
    pa.field("total_credit_vnd", pa.int64(), nullable=False),
    pa.field("confirmed_order_count", pa.int64(), nullable=False),
    pa.field("confirmed_total_vnd", pa.int64(), nullable=False),
    pa.field("open_request_count", pa.int64(), nullable=False),
])

BRONZE_DOCUMENTS_SCHEMA = pa.schema([
    pa.field("doc_id", pa.string(), nullable=False),
    pa.field("revision", pa.string(), nullable=False),
    pa.field("title", pa.string(), nullable=True),
    pa.field("category", pa.string(), nullable=True),
    pa.field("min_role", pa.string(), nullable=True),
    pa.field("content", pa.string(), nullable=True),
    pa.field("deleted", pa.bool_(), nullable=False),
    pa.field("ingested_at", pa.timestamp("us", tz="UTC"), nullable=False),
    pa.field("run_id", pa.string(), nullable=False),
])

SILVER_DOCUMENTS_SCHEMA = pa.schema([
    pa.field("id", pa.string(), nullable=True),
    pa.field("title", pa.string(), nullable=True),
    pa.field("category", pa.string(), nullable=True),
    pa.field("min_role", pa.string(), nullable=True),
    pa.field("content", pa.string(), nullable=True),
    pa.field("revision", pa.string(), nullable=True),
])

ALL_TABLES: tuple[tuple[str, pa.Schema], ...] = (
    ("bronze/cdc", BRONZE_CDC_SCHEMA),
    ("silver/accounts", SILVER_ACCOUNTS_SCHEMA),
    ("silver/orders", SILVER_ORDERS_SCHEMA),
    ("silver/credit_requests", SILVER_CREDIT_REQUESTS_SCHEMA),
    ("gold/account_facts", GOLD_ACCOUNT_FACTS_SCHEMA),
    ("gold/region_summary", GOLD_REGION_SUMMARY_SCHEMA),
    ("bronze/documents", BRONZE_DOCUMENTS_SCHEMA),
    ("silver/documents", SILVER_DOCUMENTS_SCHEMA),
)


def parse_timestamp(value: Any) -> datetime | None:
    """Parse Debezium ISO-8601 strings or epoch s/ms/us/ns into UTC datetime."""
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)
    if isinstance(value, bool):
        raise ValueError(f"Invalid timestamp boolean: {value}")
    if isinstance(value, (int, float)):
        abs_v = abs(value)
        if abs_v >= 10**17:
            seconds = value / 1e9
        elif abs_v >= 10**14:
            seconds = value / 1e6
        elif abs_v >= 10**11:
            seconds = value / 1e3
        else:
            seconds = float(value)
        return datetime.fromtimestamp(seconds, tz=timezone.utc)
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        if text.lstrip("-").isdigit():
            return parse_timestamp(int(text))
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        dt = datetime.fromisoformat(text)
        if dt.tzinfo is None:
            return dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    raise ValueError(f"Unsupported timestamp value: {value!r}")


def coerce_int(value: Any) -> int | None:
    """Coerce numeric field to int while preserving None."""
    if value is None:
        return None
    if isinstance(value, bool):
        raise ValueError(f"Invalid integer boolean: {value}")
    return int(value)


def coerce_str(value: Any) -> str | None:
    """Coerce field to str while preserving None."""
    if value is None:
        return None
    return str(value)
