"""Hierarki error yang menentukan tindakan ack/nak/term."""

from __future__ import annotations


class WorkerError(Exception):
    """Basis semua error worker."""


class StartupError(WorkerError):
    """Konfigurasi/infrastruktur tidak valid saat start — worker berhenti."""


class InvalidJobError(WorkerError):
    """Payload job tidak valid. Tidak ada gunanya retry → DLQ."""


class PermanentJobError(WorkerError):
    """llama.cpp menolak request (HTTP 4xx non-429). Tidak di-retry → DLQ."""


class TransientLLMError(WorkerError):
    """Kegagalan sementara (timeout, koneksi, 5xx, 429) — boleh di-retry."""

    def __init__(self, message: str, *, retry_after: float | None = None, unavailable: bool = False) -> None:
        super().__init__(message)
        self.retry_after = retry_after
        # True = llama.cpp tidak bisa dihubungi / sedang memuat model (bukan kesalahan job).
        self.unavailable = unavailable


class JobTimeoutError(WorkerError):
    """Total waktu inference melebihi JOB_TIMEOUT."""


class LLMQueueTimeoutError(WorkerError):
    """Slot inference (LLM semaphore) tidak tersedia dalam LLM_QUEUE_TIMEOUT."""


class ClaimConflictError(WorkerError):
    """Revisi KV berubah ketika mencoba klaim job (CAS gagal)."""


class CloudQuotaExhaustedError(WorkerError):
    """Kuota harian rute cloud habis (Langkah 13.5). Tidak di-retry → DLQ `cloud_quota_exhausted`."""
