"""Metrics and content-free Langfuse traces for agent turns."""

from __future__ import annotations

import logging
import os
import time
import uuid
from contextlib import asynccontextmanager, contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import Any

import httpx
from prometheus_client import Counter, Histogram

logger = logging.getLogger(__name__)

CHAT_TOTAL = Counter("day28_chat_total", "Completed agent chat turns", ["outcome"])
CHAT_SECONDS = Histogram(
    "day28_chat_seconds",
    "Agent chat turn duration",
    buckets=(0.1, 0.25, 0.5, 1, 2, 5, 10, 15, 20, 30, 45, 60, 120),
)
TOOL_TOTAL = Counter("day28_tool_calls_total", "Completed agent tool calls", ["tool", "outcome"])
TOOL_DENIED = Counter("day28_tool_denied_total", "Denied agent tool calls", ["role"])

# Bound labels and keep untrusted tool names out of traces.
TOOLS = {
    "describe_dataset", "read_crm", "read_erp", "query_gold", "get_lineage",
    "search_documents", "get_document", "create_credit_request",
    "ask_research_agent", "run_python",
}
ROLES = {"admin", "analyst", "research", "viewer"}
for outcome in ("success", "error"):
    CHAT_TOTAL.labels(outcome)
for role in sorted(ROLES):
    TOOL_DENIED.labels(role)
for tool in sorted(TOOLS | {"unknown"}):
    TOOL_TOTAL.labels(tool, "success")


@dataclass
class Span:
    name: str
    kind: str = "span"
    id: str = field(default_factory=lambda: uuid.uuid4().hex[:16])
    start_ns: int = field(default_factory=time.time_ns)
    end_ns: int = 0
    outcome: str = "success"

    def fail(self) -> None:
        if self.outcome != "denied":
            self.outcome = "error"

    def deny(self) -> None:
        self.outcome = "denied"

    def to_otlp(
        self, trace_id: str, parent: str = "", attributes: dict[str, str] | None = None
    ) -> dict[str, Any]:
        attrs = {"langfuse.observation.type": self.kind, **(attributes or {})}
        failed = self.outcome != "success"
        if failed:
            attrs["langfuse.observation.level"] = "ERROR"
        result = {
            "traceId": trace_id,
            "spanId": self.id,
            "name": self.name,
            "kind": 1,  # SPAN_KIND_INTERNAL
            "startTimeUnixNano": str(self.start_ns),
            "endTimeUnixNano": str(self.end_ns),
            "attributes": [
                {"key": key, "value": {"stringValue": value}} for key, value in attrs.items()
            ],
            "status": {"code": 2 if failed else 1},
        }
        if parent:
            result["parentSpanId"] = parent
        return result


@dataclass
class Chat:
    root: Span
    children: list[Span] = field(default_factory=list)

    def fail(self) -> None:
        self.root.fail()


_current_chat: ContextVar[Chat | None] = ContextVar("day28_current_chat", default=None)


async def export_spans(service: str, spans: list[dict[str, Any]]) -> None:
    url = os.getenv("LANGFUSE_BASE_URL")
    public_key = os.getenv("LANGFUSE_PUBLIC_KEY")
    secret_key = os.getenv("LANGFUSE_SECRET_KEY")
    if not all((url, public_key, secret_key)):
        return

    body = {
        "resourceSpans": [{
            "resource": {
                "attributes": [{"key": "service.name", "value": {"stringValue": service}}],
            },
            "scopeSpans": [{"scope": {"name": "day28.cp6"}, "spans": spans}],
        }],
    }
    try:
        async with httpx.AsyncClient(timeout=1, trust_env=False) as client:
            response = await client.post(
                f"{url.rstrip('/')}/api/public/otel/v1/traces",
                auth=(public_key, secret_key),
                json=body,
            )
            response.raise_for_status()
    except (httpx.HTTPError, httpx.InvalidURL):
        logger.warning("Langfuse trace export failed for %s", service)


@asynccontextmanager
async def chat_trace(user: str, thread_id: str):
    """Record a turn and export its completed spans together."""
    root = Span("agent-chat")
    chat = Chat(root)
    token = _current_chat.set(chat)
    start = time.monotonic()
    try:
        yield chat
    except BaseException:
        chat.fail()
        raise
    finally:
        _current_chat.reset(token)
        CHAT_TOTAL.labels(root.outcome).inc()
        CHAT_SECONDS.observe(time.monotonic() - start)
        root.end_ns = time.time_ns()
        trace_id = uuid.uuid4().hex
        spans = [root.to_otlp(trace_id, attributes={
            "langfuse.trace.name": "agent-chat",
            "user.id": user,
            "session.id": f"{user}:{thread_id}",
        })]
        spans.extend(child.to_otlp(trace_id, root.id) for child in chat.children)
        await export_spans("agent-api", spans)


@contextmanager
def tool_span(tool_name: str, role: str):
    """Record a tool call, including rejected calls and handled errors."""
    tool = tool_name if tool_name in TOOLS else "unknown"
    span = Span(f"tool:{tool}", "tool")
    chat = _current_chat.get()
    try:
        yield span
    except BaseException as exc:
        if getattr(exc, "status_code", None) in (401, 403):
            span.deny()
        else:
            span.fail()
        raise
    finally:
        TOOL_TOTAL.labels(tool, span.outcome).inc()
        if span.outcome == "denied":
            TOOL_DENIED.labels(role if role in ROLES else "unknown").inc()
        span.end_ns = time.time_ns()
        if chat is not None:
            chat.children.append(span)
