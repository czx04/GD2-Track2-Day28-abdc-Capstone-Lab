"""Write separate, content-free LiteLLM traces to Langfuse."""

import uuid

from litellm.integrations.custom_logger import CustomLogger

from telemetry import Span, export_spans


class LangfuseCallback(CustomLogger):
    async def async_log_success_event(self, kwargs, response_obj, start_time, end_time):
        await self._export(kwargs, start_time, end_time, failed=False)

    async def async_log_failure_event(self, kwargs, response_obj, start_time, end_time):
        await self._export(kwargs, start_time, end_time, failed=True)

    @staticmethod
    async def _export(kwargs, start_time, end_time, *, failed):
        call_type = kwargs.get("call_type")
        if call_type not in ("acompletion", "aembedding"):
            return
        name = f"litellm-{call_type}"
        span = Span(
            name,
            "generation" if call_type == "acompletion" else "embedding",
            start_ns=int(start_time.timestamp() * 1_000_000_000),
            end_ns=int(end_time.timestamp() * 1_000_000_000),
        )
        if failed:
            span.fail()
        await export_spans("litellm", [
            span.to_otlp(uuid.uuid4().hex, attributes={"langfuse.trace.name": name})
        ])


callback = LangfuseCallback()
