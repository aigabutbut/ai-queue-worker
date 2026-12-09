"""Permintaan cancel job (V4 8b, ADR 0001 §5) — dipakai gateway, dan nanti Supervisor/ALC.

Pola yang ditiru: Temporal `RequestCancelWorkflowExecution` / Kubernetes graceful termination — permintaan dicatat
dulu di state yang tahan banting (KV, dengan CAS), sinyal (`ai.control.cancel`) hanya mempercepat. Pembatal TIDAK
pernah menimpa `completed`/`failed`, dan tidak pernah merebut job `processing` yang pemiliknya hidup: ia hanya
mengisi `cancel_requested`; worker pemilik yang menulis `cancelled`.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Literal

from .errors import ClaimConflictError
from .models import CancelRequest, JobState, JobStatus, utcnow
from .state import JobStateStore

Outcome = Literal["cancelled", "cancelling", "conflict"]
CAS_ATTEMPTS = 5


@dataclass
class CancelOutcome:
    outcome: Outcome  # cancelled = selesai; cancelling = menunggu worker; conflict = tidak bisa (sudah selesai)
    state: JobState | None
    signal: bool = False  # True = pemilik masih hidup: kirim sinyal cepat


def _cancelled(state: JobState | None, req: CancelRequest) -> JobState:
    base = state or JobState(status=JobStatus.CANCELLED, worker_id="cancel")
    return base.model_copy(update={"status": JobStatus.CANCELLED, "cancel_requested": base.cancel_requested or req,
                                   "error": f"cancelled: {req.reason}"[:1000], "lease_until": 0.0,
                                   "updated_at": utcnow()})


async def request_cancel(store: JobStateStore, job_id: str, *, reason: str, by: str,
                         clock: Callable[[], float] = time.time) -> CancelOutcome:
    req = CancelRequest(reason=reason[:200] or "-", by=by[:64])
    state: JobState | None = None
    for _ in range(CAS_ATTEMPTS):
        state, rev = await store.get(job_id)
        try:
            if state is None:
                # Belum ada (atau belum diterima): tombstone. Job yang datang kemudian langsung di-ack worker.
                new = _cancelled(None, req)
                await store.claim(job_id, new, rev)
                return CancelOutcome("cancelled", new)
            status = state.status
            if status == JobStatus.CANCELLED:
                return CancelOutcome("cancelled", state)
            if status in (JobStatus.QUEUED, JobStatus.RETRY_WAIT) or (
                    status == JobStatus.PROCESSING and not state.lease_active(clock())):
                new = _cancelled(state, req)  # tidak ada pemilik hidup
                await store.update(job_id, new, rev)
                return CancelOutcome("cancelled", new)
            if status == JobStatus.PROCESSING:
                if state.cancel_requested is not None:
                    return CancelOutcome("cancelling", state, signal=True)  # permintaan pertama yang berlaku
                new = state.model_copy(update={"cancel_requested": req})
                await store.update(job_id, new, rev)
                return CancelOutcome("cancelling", new, signal=True)
            return CancelOutcome("conflict", state)  # completed / failed / status versi lain
        except ClaimConflictError:
            continue  # KV berubah di antara baca & tulis: baca ulang
    return CancelOutcome("conflict", state)
