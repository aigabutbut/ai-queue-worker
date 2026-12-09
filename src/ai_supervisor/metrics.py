"""Metrics Prometheus Supervisor (`ai_supervisor_*`, registry sendiri)."""

from __future__ import annotations

from prometheus_client import CollectorRegistry, Gauge, start_http_server

REGISTRY = CollectorRegistry()
LEADER = Gauge("ai_supervisor_leader", "1 = instance ini leader", registry=REGISTRY)
WORKERS = Gauge("ai_supervisor_workers_live", "Instance worker hidup di registry", registry=REGISTRY)
ROUTE_INSTANCES = Gauge("ai_supervisor_route_instances", "Instance hidup per rute", ["kind"], registry=REGISTRY)
BACKLOG = Gauge("ai_supervisor_backlog", "Job menunggu per consumer", ["consumer"], registry=REGISTRY)
ACK_PENDING = Gauge("ai_supervisor_ack_pending", "Job sedang diproses per consumer", ["consumer"], registry=REGISTRY)
DLQ = Gauge("ai_supervisor_dlq_messages", "Pesan di DLQ", registry=REGISTRY)
SLOTS_HELD = Gauge("ai_supervisor_slots_held", "Slot GPU terpegang per backend", ["backend"], registry=REGISTRY)
BACKEND_UP = Gauge("ai_supervisor_backend_up", "1 = /health backend OK", ["backend"], registry=REGISTRY)
STREAM_FILL = Gauge("ai_supervisor_stream_fill_ratio", "Isi stream terhadap batasnya", ["stream"],
                    registry=REGISTRY)
ALERTS = Gauge("ai_supervisor_alerts", "Alert aktif per aturan", ["rule"], registry=REGISTRY)
LAST_TICK = Gauge("ai_supervisor_last_tick_timestamp", "Waktu siklus terakhir (epoch)", registry=REGISTRY)

RULES = ("source_error", "route_no_instance", "backlog", "dlq_growth", "orphan_slot", "backend_down",
         "stream_fill", "cloud_quota")


def start_metrics_server(port: int) -> None:
    if port:
        start_http_server(port, registry=REGISTRY)
