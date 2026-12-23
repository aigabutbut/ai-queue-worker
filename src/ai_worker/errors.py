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

    def __init__(self, message: str = "", *, status: int | None = None) -> None:
        super().__init__(message)
        self.status = status


class LengthExhaustedError(PermanentJobError):
    """`max_tokens` habis sebelum model menulis jawaban (isi kosong + finish_reason=length).

    Tanpa eskalasi: gagal permanen seperti sebelumnya. Dengan eskalasi `on: length` (13.4): dioper ke rute cloud.
    """


class TransientLLMError(WorkerError):
    """Kegagalan sementara (timeout, koneksi, 5xx, 429) — boleh di-retry."""

    def __init__(self, message: str, *, retry_after: float | None = None, unavailable: bool = False) -> None:
        super().__init__(message)
        self.retry_after = retry_after
        # True = llama.cpp tidak bisa dihubungi / sedang memuat model (bukan kesalahan job).
        self.unavailable = unavailable


class EmptyReplyError(TransientLLMError):
    """Model menjawab kosong tanpa alasan `length`."""


class JobTimeoutError(WorkerError):
    """Total waktu inference melebihi JOB_TIMEOUT."""


class LLMQueueTimeoutError(WorkerError):
    """Slot inference (LLM semaphore) tidak tersedia dalam LLM_QUEUE_TIMEOUT."""


class ClaimConflictError(WorkerError):
    """Revisi KV berubah ketika mencoba klaim job (CAS gagal)."""


class CloudQuotaExhaustedError(WorkerError):
    """Kuota harian rute cloud habis (Langkah 13.5). Tidak di-retry → DLQ `cloud_quota_exhausted`."""


class EscalationDueError(WorkerError):
    """Inference lokal melewati `escalate.after_s` (13.4): sudah dibatalkan, job siap dioper ke rute cloud."""

    def __init__(self, message: str, *, after_s: float) -> None:
        super().__init__(message)
        self.after_s = after_s


class JobCancelledError(WorkerError):
    """Job dibatalkan atas permintaan (KV `cancel_requested`), bukan karena shutdown atau kegagalan."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason
