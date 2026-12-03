"""Export bounded metadata to OTLP and LangSmith, and serve Prometheus metrics."""

import json
from urllib.parse import quote
from uuid import UUID

import httpx
from prometheus_client import (
    CollectorRegistry,
    Counter,
    Gauge,
    Histogram,
    generate_latest,
)

from infrastructure.spec import Health
from infrastructure.state import State

from .models import Telemetry
from .peers import PeerError


class Observability:
    """Track operational metrics and retry durable exports of typed event metadata."""

    def __init__(
        self,
        state: State,
        client: httpx.AsyncClient,
        otlp: str,
        grafana: str,
        lang_api: str = "",
        lang_key: str = "",
        lang_project: str = "ukassa",
        lang_ui: str = "",
    ) -> None:
        """Separate local event storage, OTLP, and optional model/tool export."""
        self.data = state.table("telemetry", Telemetry)
        self.client = client
        self.otlp = otlp.rstrip("/")
        self.grafana = grafana.rstrip("/")
        self.lang_api = lang_api.rstrip("/")
        self.lang_key = lang_key
        self.lang_project = lang_project
        self.lang_ui = lang_ui.rstrip("/")
        self.registry = CollectorRegistry()
        self.healthy = Gauge(
            "ukassa_project_up",
            "Latest HTTPS and runtime probe",
            ["business", "project", "release"],
            registry=self.registry,
        )
        self.latency = Histogram(
            "ukassa_probe_seconds",
            "Observed health probe duration",
            ["business", "project"],
            registry=self.registry,
        )
        self.errors = Counter(
            "ukassa_probe_errors_total",
            "Unhealthy observations",
            registry=self.registry,
        )
        self.events = Counter(
            "ukassa_control_events_total",
            "Persisted control events",
            ["kind", "outcome"],
            registry=self.registry,
        )
        self.release_labels: dict[str, str] = {}

    def observe(self, health: Health, release_id: str) -> None:
        """Update metrics while removing stale release labels."""
        old = self.release_labels.get(health.key)
        scope = (health.business_id, health.project_id)
        if old and old != release_id:
            self.healthy.remove(*scope, old)
        self.release_labels[health.key] = release_id
        self.healthy.labels(*scope, release_id).set(float(health.healthy))
        self.latency.labels(*scope).observe(health.duration_ms / 1000)
        if not health.healthy:
            self.errors.inc()

    async def append(self, item: Telemetry) -> None:
        """Keep one durable record per event identity for retries and diagnostics."""
        if await self.data.create(str(item.id), item):
            self.events.labels(item.type, item.outcome).inc()

    def metrics(self) -> bytes:
        """Return only operational counters and curated service labels."""
        return generate_latest(self.registry)

    def links(self, trace: UUID, run: UUID | None) -> dict[str, str]:
        """Build Grafana trace links and optional scoped LangSmith links."""
        panes = {
            "trace": {
                "datasource": "tempo",
                "queries": [{"refId": "A", "queryType": "traceId", "query": trace.hex}],
            }
        }
        result = {
            "grafana": f"{self.grafana}/explore?panes={quote(json.dumps(panes, separators=(',', ':')))}"
        }
        if self.lang_ui and run:
            result["langsmith"] = f"{self.lang_ui}/r/{run}"
        return result

    @staticmethod
    def _attrs(item: Telemetry) -> list[dict[str, object]]:
        """Export only approved identifiers and enumerated labels, without nested source data."""
        fields = (
            "business_id",
            "project_id",
            "release_id",
            "task_id",
            "incident_id",
            "order_id",
            "call_id",
            "model_run_id",
            "outcome",
        )
        return [
            {"key": f"ukassa.{key}", "value": {"stringValue": str(value)}}
            for key in fields
            if (value := getattr(item, key)) is not None
        ]

    async def _export(self, item: Telemetry) -> None:
        """Send real OTLP JSON spans and log records, plus model/tool activity."""
        time = int(item.occurred_at.timestamp() * 1_000_000_000)
        attrs = self._attrs(item)
        resource = {
            "attributes": [
                {"key": "service.name", "value": {"stringValue": "ukassa-operations"}}
            ]
        }
        span_id = item.id.hex[:16]
        if self.otlp:
            trace = {
                "resourceSpans": [
                    {
                        "resource": resource,
                        "scopeSpans": [
                            {
                                "spans": [
                                    {
                                        "traceId": item.trace_id.hex,
                                        "spanId": span_id,
                                        "name": item.type,
                                        "kind": 1,
                                        "startTimeUnixNano": str(time),
                                        "endTimeUnixNano": str(
                                            time + item.duration_ms * 1_000_000
                                        ),
                                        "attributes": attrs,
                                    }
                                ]
                            }
                        ],
                    }
                ]
            }
            logs = {
                "resourceLogs": [
                    {
                        "resource": resource,
                        "scopeLogs": [
                            {
                                "logRecords": [
                                    {
                                        "traceId": item.trace_id.hex,
                                        "spanId": span_id,
                                        "timeUnixNano": str(time),
                                        "body": {"stringValue": item.type},
                                        "attributes": attrs,
                                    }
                                ]
                            }
                        ],
                    }
                ]
            }
            for suffix, payload in (("traces", trace), ("logs", logs)):
                response = await self.client.post(
                    f"{self.otlp}/v1/{suffix}", json=payload
                )
                response.raise_for_status()
        if self.lang_api and self.lang_key and item.model_run_id:
            response = await self.client.post(
                f"{self.lang_api}/runs",
                headers={"x-api-key": self.lang_key},
                json={
                    "id": str(item.model_run_id),
                    "name": item.type,
                    "session_name": self.lang_project,
                    "run_type": "llm" if item.type == "model_call" else "tool",
                    "inputs": {},
                    "outputs": {"outcome": item.outcome},
                    "start_time": item.occurred_at.isoformat(),
                    "end_time": item.occurred_at.isoformat(),
                    "extra": {"metadata": {"trace_id": str(item.trace_id)}},
                },
            )
            if response.status_code != 409:
                response.raise_for_status()

    async def flush(self) -> None:
        """Retry failed exports without holding up schedules or incident recovery."""
        pending = [item for _, item in await self.data.all() if item.export_pending][
            :30
        ]
        for item in pending:
            try:
                await self._export(item)
            except (httpx.HTTPError, PeerError):
                continue
            item.export_pending = False
            await self.data.save(str(item.id), item)
