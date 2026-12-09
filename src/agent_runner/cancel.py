"""Permintaan cancel job agent-runner (V4 8b-2) — aturan sama dengan `ai_worker.cancel` untuk KV `AGENT_JOB_STATE`.

Belum ada / `queued` / `retry_wait` / `running` dengan lease kedaluwarsa → langsung `cancelled`; `running` dengan
pemilik hidup → hanya `cancel_requested` (+ sinyal), runner pemilik yang menghentikan sandbox dan menulis
`cancelled`; `completed` / `failed` → conflict. Semua tulis CAS, baca ulang bila kalah.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Literal

from ai_worker.models import CancelRequest

from .models import RunState, RunStatus, utcnow
from .processor import ClaimConflict, RunStateStore

Outcome = Literal["cancelled", "cancelling", "conflict"]
CAS_ATTEMPTS = 5


@dataclass
class RunCancelOutcome:
    outcome: Outcome
    state: RunState | None
    signal: bool = False  # True = pemilik masih hidup: kirim sinyal cepat


def cancelled_state(state: RunState | None, req: CancelRequest) -> RunState:
    base = state or RunState(status=RunStatus.CANCELLED, runner_id="cancel")
    return base.model_copy(update={"status": RunStatus.CANCELLED, "cancel_requested": base.cancel_requested or req,
                                   "error": f"cancelled: {req.reason}"[:1000], "lease_until": 0.0,
                                   "updated_at": utcnow()})


async def request_run_cancel(store: RunStateStore, job_id: str, *, reason: str, by: str,
                             clock: Callable[[], float] = time.time) -> RunCancelOutcome:
    req = CancelRequest(reason=reason[:200] or "-", by=by[:64])
    state: RunState | None = None
    for _ in range(CAS_ATTEMPTS):
        state, rev = await store.get(job_id)
        try:
            if state is None:
                new = cancelled_state(None, req)  # tombstone: run yang datang kemudian langsung di-ack
                await store.claim(job_id, new, None)
                return RunCancelOutcome("cancelled", new)
            if state.status == RunStatus.CANCELLED:
                return RunCancelOutcome("cancelled", state)
            if state.status in (RunStatus.QUEUED, RunStatus.RETRY_WAIT) or (
                    state.status == RunStatus.RUNNING and not state.lease_active(clock())):
                new = cancelled_state(state, req)
                await store.claim(job_id, new, rev)
                return RunCancelOutcome("cancelled", new)
            if state.status == RunStatus.RUNNING:
                if state.cancel_requested is not None:
                    return RunCancelOutcome("cancelling", state, signal=True)
                new = state.model_copy(update={"cancel_requested": req})
                await store.claim(job_id, new, rev)
                return RunCancelOutcome("cancelling", new, signal=True)
            return RunCancelOutcome("conflict", state)
        except ClaimConflict:
            continue
    return RunCancelOutcome("conflict", state)
