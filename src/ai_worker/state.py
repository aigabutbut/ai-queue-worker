"""Status job di JetStream KV — satu-satunya sumber kebenaran untuk idempotency."""

from __future__ import annotations

from typing import Protocol

from nats.js.errors import KeyNotFoundError, KeyWrongLastSequenceError

from .errors import ClaimConflictError
from .models import JobState


class KeyValueLike(Protocol):
    async def get(self, key: str): ...  # -> Entry(value, revision)
    async def create(self, key: str, value: bytes) -> int: ...
    async def update(self, key: str, value: bytes, last: int | None = None) -> int: ...
    async def put(self, key: str, value: bytes) -> int: ...


class JobStateStore:
    def __init__(self, kv: KeyValueLike) -> None:
        self._kv = kv

    async def get(self, job_id: str) -> tuple[JobState | None, int | None]:
        try:
            entry = await self._kv.get(job_id)
        except KeyNotFoundError:
            return None, None
        if not entry.value:
            return None, entry.revision
        return JobState.model_validate_json(entry.value), entry.revision

    async def claim(self, job_id: str, state: JobState, expected_revision: int | None) -> int:
        """Tulis state hanya jika revisi belum berubah (compare-and-set)."""
        data = state.model_dump_json().encode()
        try:
            if expected_revision is None:
                return await self._kv.create(job_id, data)
            return await self._kv.update(job_id, data, last=expected_revision)
        except KeyWrongLastSequenceError as exc:
            raise ClaimConflictError(f"revisi KV untuk {job_id} berubah") from exc

    async def update(self, job_id: str, state: JobState, last: int) -> int:
        """Tulis berpagar: gagal (ClaimConflictError) jika revisi bukan lagi `last` milik penulis."""
        return await self.claim(job_id, state, last)

    async def put(self, job_id: str, state: JobState) -> int:
        """Tulis tanpa CAS. Hanya untuk producer (gateway) / tes, jangan dipakai worker setelah klaim."""
        return await self._kv.put(job_id, state.model_dump_json().encode())
