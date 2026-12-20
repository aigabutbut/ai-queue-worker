"""Prometheus metrics (endpoint aktif jika METRICS_PORT > 0)."""

from __future__ import annotations

from typing import TYPE_CHECKING

from prometheus_client import Counter, Gauge, Histogram, start_http_server

from . import __version__

if TYPE_CHECKING:
    from .config import Settings

VERSION = __version__

JOBS_PROCESSED = Counter(
    "ai_worker_jobs_processed_total",
    "Job selesai diproses per status akhir",
    ["status"],  # completed | duplicate | dead_lettered | retried
)
JOBS_FAILED = Counter("ai_worker_jobs_failed_total", "Kegagalan job per alasan", ["reason"])
LLM_CONTINUATIONS = Counter("ai_worker_llm_continuations_total",
                            "Permintaan lanjutan untuk jawaban terpotong (finish_reason=length)", ["outcome"])
LLM_LATENCY = Histogram(
    "ai_worker_llm_latency_seconds",
    "Durasi panggilan llama.cpp (termasuk retry)",
    buckets=(0.5, 1, 2, 5, 10, 20, 30, 60, 120, 240, 480),
)
QUEUE_WAIT = Histogram(
    "ai_worker_queue_wait_seconds",
    "Waktu menunggu slot inference (LLM semaphore)",
    buckets=(0.01, 0.1, 0.5, 1, 5, 10, 30, 60, 120),
)
FENCED = Counter(
    "ai_worker_fenced_total",
    "Tulis status job yang ditolak karena revisi KV sudah berubah (kepemilikan job hilang)",
    ["stage"],  # renew | completed | retry_wait | failed
)
SLOT_WAIT = Histogram(
    "ai_worker_slot_wait_seconds",
    "Waktu menunggu slot backend dari slot pool (lintas instance)",
    buckets=(0.01, 0.1, 0.5, 1, 2, 5, 10, 30, 60, 120),
)
SLOT_LOST = Counter("ai_worker_slot_lost_total", "Slot backend yang diambil alih instance lain saat masih dipakai")
SLOTS_HELD = Gauge("ai_worker_slots_held", "Slot backend yang sedang dipegang instance ini")
BACKEND_SLOTS = Gauge("ai_worker_backend_slots", "Kapasitas efektif backend (key <backend_id>.cap)", ["backend_id"])
BACKEND_SLOTS_DISCOVERED = Gauge(
    "ai_worker_backend_slots_discovered", "Jumlah slot menurut GET /slots backend (-1 = tidak diketahui)",
    ["backend_id"])
ACTIVE_JOBS = Gauge("ai_worker_active_jobs", "Job yang sedang ditangani worker")
LLM_ACTIVE = Gauge("ai_worker_llm_active_requests", "Request inference yang sedang berjalan")
LLM_UP = Gauge("ai_worker_llm_up", "1 jika health check llama.cpp terakhir sukses")
# Kuota harian cloud (Langkah 13.5): reservasi, bukan hitungan panggilan aktual.
CLOUD_QUOTA_USED = Gauge("ai_cloud_quota_used", "Reservasi kuota cloud hari ini (zona QUOTA_TZ)", ["kind"])
CLOUD_QUOTA_UNCONSUMED = Gauge("ai_cloud_quota_reserved_unconsumed",
                               "Reservasi kuota cloud hari ini yang belum tercatat memanggil backend", ["kind"])
# Eskalasi lokal → cloud (Langkah 13.4).
ESCALATED = Counter("ai_worker_escalated_total", "Job yang dioper worker lokal ke rute cloud", ["from_kind", "to_kind",
                                                                                         "reason"])
ESCALATION_SKIPPED = Counter("ai_worker_escalation_skipped_total",
                             "Eskalasi yang memenuhi syarat tetapi batal (job lanjut perilaku lama)", ["reason"])
CLOUD_QUOTA_EXHAUSTED = Counter("ai_cloud_quota_exhausted_total", "Job ke DLQ karena kuota cloud harian habis",
                                ["kind"])


INFO = Gauge("ai_worker_info", "Identitas instance worker (nilai selalu 1)",
             ["worker_id", "version", "subject", "durable"])


def set_info(settings: Settings) -> None:
    INFO.labels(settings.worker_id, VERSION, settings.nats_subject, settings.nats_durable).set(1)


def start_metrics_server(port: int) -> None:
    if port > 0:
        start_http_server(port)
