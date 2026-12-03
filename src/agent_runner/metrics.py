"""Metrics Prometheus agent-runner (registry sendiri, tidak bercampur dengan metrics worker)."""

from __future__ import annotations

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram, start_http_server

REGISTRY = CollectorRegistry()
JOBS = Counter("agent_runner_jobs_total", "Job runner menurut hasil", ["outcome"], registry=REGISTRY)
ACTIVE = Gauge("agent_runner_active_jobs", "Job yang sedang dijalankan", registry=REGISTRY)
DURATION = Histogram("agent_runner_job_duration_seconds", "Durasi job runner",
                     buckets=(10, 30, 60, 120, 300, 600, 900, 1200), registry=REGISTRY)


def start_metrics_server(port: int) -> None:
    if port:
        start_http_server(port, registry=REGISTRY)
