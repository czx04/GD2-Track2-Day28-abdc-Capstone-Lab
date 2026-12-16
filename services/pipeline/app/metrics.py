"""Prometheus metrics definitions for the pipeline service."""

from __future__ import annotations

from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, Counter, Gauge, generate_latest


class PipelineMetrics:
    """Isolated Prometheus metrics registry for the pipeline."""

    def __init__(self) -> None:
        self.registry = CollectorRegistry()
        self.steps_total = Counter(
            "day28_pipeline_steps_total",
            "Total number of pipeline step executions by step and outcome",
            labelnames=["step", "outcome"],
            registry=self.registry,
        )
        self.gold_version = Gauge(
            "day28_pipeline_gold_version",
            "Latest published Gold account_facts Delta version",
            registry=self.registry,
        )
        self.published_seconds = Gauge(
            "day28_pipeline_published_seconds",
            "Unix timestamp of the latest Gold publication",
            registry=self.registry,
        )
        self.cdc_delay_seconds = Gauge(
            "day28_pipeline_cdc_delay_seconds",
            "Observed CDC lag in seconds at latest publication",
            registry=self.registry,
        )
        self.bronze_heartbeat_seconds = Gauge(
            "day28_pipeline_bronze_heartbeat_seconds",
            "Unix timestamp of the last completed bronze step check",
            registry=self.registry,
        )
        self.contract_failures_total = Counter(
            "day28_pipeline_contract_failures_total",
            "Total number of data contract or envelope failures by kind",
            labelnames=["kind"],
            registry=self.registry,
        )

    def render(self) -> tuple[bytes, str]:
        return generate_latest(self.registry), CONTENT_TYPE_LATEST
