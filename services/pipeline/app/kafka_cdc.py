"""Kafka CDC consumer and Debezium envelope validation."""

from __future__ import annotations

import json
import re
import time
from dataclasses import dataclass
from typing import Any, Protocol

from confluent_kafka import Consumer, KafkaError, TopicPartition

TOPICS: tuple[str, ...] = (
    "vin.crm.accounts",
    "vin.erp.orders",
    "vin.erp.credit_requests",
)
KEY_ID_RE = re.compile(r"^[COR]-\d+$")
VALID_OPS = frozenset({"c", "u", "r", "d"})


class EnvelopeError(ValueError):
    """Raised when a Kafka CDC record violates the Debezium envelope contract."""


@dataclass(frozen=True)
class RawKafkaMessage:
    topic: str
    partition: int
    offset: int
    key: bytes | None
    value: bytes | None
    timestamp_ms: int | None


class KafkaReader(Protocol):
    """Interface for polling CDC topics from offsets + 1."""

    def fetch_since(
        self,
        offsets: dict[str, int],
        max_per_topic: int = 10000,
        timeout_seconds: float = 10.0,
    ) -> list[RawKafkaMessage]: ...


class ConfluentKafkaReader:
    """Reads bounded batches from Kafka using explicit per-topic watermarks."""

    def __init__(self, bootstrap_servers: str) -> None:
        self._bootstrap_servers = bootstrap_servers

    def fetch_since(
        self,
        offsets: dict[str, int],
        max_per_topic: int = 10000,
        timeout_seconds: float = 10.0,
    ) -> list[RawKafkaMessage]:
        consumer = Consumer(
            {
                "bootstrap.servers": self._bootstrap_servers,
                "group.id": "vin-pipeline-bronze-reader",
                "enable.auto.commit": False,
                "auto.offset.reset": "earliest",
            }
        )
        try:
            meta = consumer.list_topics(timeout=10.0)
            targets: dict[tuple[str, int], tuple[int, int]] = {}
            for topic in TOPICS:
                topic_meta = meta.topics.get(topic)
                if topic_meta is None or topic_meta.error is not None:
                    continue
                last_offset = offsets.get(topic, -1)
                for partition_id in sorted(topic_meta.partitions.keys()):
                    tp = TopicPartition(topic, partition_id)
                    low, high = consumer.get_watermark_offsets(tp, timeout=10.0)
                    start_offset = max(low, last_offset + 1)
                    if start_offset < high:
                        end_offset = min(high, start_offset + max_per_topic)
                        targets[(topic, partition_id)] = (start_offset, end_offset)

            if not targets:
                return []

            consumer.assign(
                [TopicPartition(t, p, start) for (t, p), (start, _) in targets.items()]
            )

            remaining = dict(targets)
            messages: list[RawKafkaMessage] = []
            deadline = time.monotonic() + timeout_seconds
            idle_polls = 0

            while remaining and time.monotonic() < deadline:
                msg = consumer.poll(0.25)
                if msg is None:
                    idle_polls += 1
                    if idle_polls >= 12:
                        break
                    continue

                idle_polls = 0
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        tp_key = (msg.topic(), msg.partition())
                        remaining.pop(tp_key, None)
                        continue
                    raise RuntimeError(f"Kafka consumer error: {msg.error()}")

                tp_key = (msg.topic(), msg.partition())
                bounds = remaining.get(tp_key)
                if bounds is None:
                    continue

                _, end_offset = bounds
                offset = msg.offset()
                if offset < end_offset:
                    ts_type, ts_val = msg.timestamp()
                    ts_ms = int(ts_val) if ts_type > 0 and ts_val is not None else None
                    messages.append(
                        RawKafkaMessage(
                            topic=msg.topic(),
                            partition=msg.partition(),
                            offset=offset,
                            key=msg.key(),
                            value=msg.value(),
                            timestamp_ms=ts_ms,
                        )
                    )
                if offset + 1 >= end_offset:
                    remaining.pop(tp_key, None)

            return messages
        finally:
            consumer.close()


def _unwrap_payload(obj: Any) -> dict[str, Any]:
    if not isinstance(obj, dict):
        raise EnvelopeError("JSON envelope must be an object")
    if "payload" in obj and isinstance(obj["payload"], dict):
        # Support both schemas.enable=false (flat) and schemas.enable=true (wrapped)
        if "op" not in obj and "id" not in obj:
            return obj["payload"]
    return obj


def parse_key_id(raw_key: bytes | None) -> str:
    """Extract and validate Debezium key id matching ^[COR]-\\d+$."""
    if raw_key is None or not raw_key.strip():
        raise EnvelopeError("Missing Kafka message key")
    try:
        decoded = json.loads(raw_key.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise EnvelopeError(f"Invalid key JSON: {exc}") from exc

    key_obj = _unwrap_payload(decoded)
    key_id = key_obj.get("id")
    if not isinstance(key_id, str) or not KEY_ID_RE.match(key_id):
        raise EnvelopeError(f"Invalid key id: {key_id!r}")
    return key_id


def parse_cdc_message(msg: RawKafkaMessage, run_id: str) -> dict[str, Any]:
    """Validate and normalize a Kafka CDC message into a bronze/cdc row."""
    key_id = parse_key_id(msg.key)

    if msg.value is None or msg.value.strip() == b"null":
        return {
            "topic": msg.topic,
            "offset_id": int(msg.offset),
            "key_id": key_id,
            "op": "t",
            "after_json": None,
            "source_ms": int(msg.timestamp_ms) if msg.timestamp_ms is not None else None,
            "run_id": run_id,
        }

    try:
        decoded_val = json.loads(msg.value.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise EnvelopeError(f"Invalid value JSON: {exc}") from exc

    payload = _unwrap_payload(decoded_val)
    op = payload.get("op")
    if not isinstance(op, str) or op not in VALID_OPS:
        raise EnvelopeError(f"Invalid Debezium op: {op!r}")

    after = payload.get("after")
    if op in ("c", "u", "r"):
        if not isinstance(after, dict):
            raise EnvelopeError(f"Missing 'after' object for op={op!r}")
        if "id" in after and str(after["id"]) != key_id:
            raise EnvelopeError(f"Key id {key_id!r} does not match after.id {after['id']!r}")
        after_json = json.dumps(after, ensure_ascii=False)
    else:
        after_json = None

    source_ms = payload.get("ts_ms")
    if source_ms is None and isinstance(payload.get("source"), dict):
        source_ms = payload["source"].get("ts_ms")
    if source_ms is None:
        source_ms = msg.timestamp_ms

    return {
        "topic": msg.topic,
        "offset_id": int(msg.offset),
        "key_id": key_id,
        "op": op,
        "after_json": after_json,
        "source_ms": int(source_ms) if source_ms is not None else None,
        "run_id": run_id,
    }


def safe_snippet(raw: bytes | None, limit: int = 500) -> str | None:
    if raw is None:
        return None
    return raw.decode("utf-8", errors="replace")[:limit]
