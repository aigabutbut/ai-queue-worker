"""Aksi Supervisor (V4 9-2): replay DLQ lewat API eksplisit. Dry-run default; aksi nyata butuh
`SUPERVISOR_ACTIONS_ENABLED=true`.

Replay memakai job_id BARU `rp-<n>-<id asli>` + `metadata.replay_of`: worker meng-ack job yang KV-nya `FAILED`,
jadi id lama tidak akan pernah dieksekusi ulang; riwayat gagal asli tetap utuh. `n` dicadangkan lewat CAS di KV
`AI_SUPERVISOR` (`replay.<id asli>`) sehingga id tidak pernah dipakai dua kali.
"""

from __future__ import annotations

import hashlib
import json
import logging
import re
from typing import Any

from nats.js.errors import KeyNotFoundError, KeyWrongLastSequenceError, NotFoundError
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from ai_worker.models import CLIENT_NAME_PATTERN, JOB_ID_PATTERN, DeadLetter, JobRequest

from .config import SupervisorSettings

log = logging.getLogger(__name__)

SCAN_MAX = 10_000  # batas pesan DLQ yang dibaca per permintaan
_JOB_ID = re.compile(JOB_ID_PATTERN)


class ActionError(Exception):
    def __init__(self, status: int, message: str) -> None:
        super().__init__(message)
        self.status = status


class ReplayRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    dry_run: bool = True
    job_ids: list[str] | None = Field(default=None, min_length=1, max_length=100)
    reason: str | None = Field(default=None, max_length=100)
    limit: int = Field(default=20, ge=1, le=100)
    by: str = Field(default="api", pattern=CLIENT_NAME_PATTERN)  # audit: siapa yang meminta
    again: bool = False  # True = replay juga job yang sudah pernah di-replay


def replay_job_id(base: str, n: int) -> str:
    prefix = f"rp-{n}-"
    rid = prefix + base
    if len(rid) <= 128:
        return rid
    # Dipotong agar ≤128 karakter; hash id asli menjaga dua id panjang berawalan sama tetap berbeda.
    return prefix + base[: 128 - len(prefix) - 9] + "-" + hashlib.sha256(base.encode()).hexdigest()[:8]


class Actions:
    def __init__(self, s: SupervisorSettings, js: Any, *, state_kv: Any) -> None:
        self.s = s
        self.js = js
        self.kv = state_kv
        self.routes = s.route_table()

    async def replay(self, req: ReplayRequest) -> dict[str, Any]:
        if not req.dry_run and not self.s.supervisor_actions_enabled:
            raise ActionError(403, "aksi nyata mati (SUPERVISOR_ACTIONS_ENABLED=false); dry_run tetap boleh")
        if self.routes is None:
            raise ActionError(503, "ROUTES_JSON belum diisi: subjek replay tidak bisa divalidasi")
        items: list[dict[str, Any]] = []
        seen: set[str] = set()
        scanned, seq = 0, 1
        while len(items) < req.limit and scanned < SCAN_MAX:
            try:
                msg = await self.js.get_msg(self.s.nats_stream, seq, subject=self.s.nats_dlq_subject, next=True)
            except NotFoundError:
                break
            scanned += 1
            seq = msg.seq + 1
            item = await self._one(msg.seq, msg.data, req, seen)
            if item is not None:
                items.append(item)
        return {"dry_run": req.dry_run, "scanned": scanned, "items": items}

    async def _one(self, dlq_seq: int, raw: bytes, req: ReplayRequest, seen: set[str]) -> dict[str, Any] | None:
        try:
            letter = DeadLetter.model_validate_json(raw)
        except ValidationError:
            return None if (req.job_ids or req.reason) else {"dlq_seq": dlq_seq, "job_id": None, "skip": "dlq_rusak"}
        if req.reason is not None and letter.reason != req.reason:
            return None
        if req.job_ids is not None and letter.job_id not in req.job_ids:
            return None
        item: dict[str, Any] = {"dlq_seq": dlq_seq, "job_id": letter.job_id, "reason": letter.reason,
                                "subject": letter.original_subject, "failed_at": letter.failed_at.isoformat(),
                                "new_job_id": None, "skip": None}
        try:
            payload = json.loads(letter.original_payload)
            assert isinstance(payload, dict) and isinstance(payload.get("job_id"), str)
        except (ValueError, AssertionError):
            return {**item, "skip": "payload_bukan_job"}
        if self.routes.kind_for_subject(letter.original_subject) is None:  # type: ignore[union-attr]
            return {**item, "skip": "subjek_bukan_rute"}
        try:
            JobRequest.model_validate(payload)
        except ValidationError as exc:
            return {**item, "skip": f"payload_tidak_valid: {exc.errors()[0]['msg']}"[:200]}
        meta = payload.get("metadata") if isinstance(payload.get("metadata"), dict) else {}
        base = meta.get("replay_of")
        if not (isinstance(base, str) and _JOB_ID.match(base)):
            base = payload["job_id"]
        if base in seen:
            return {**item, "skip": "duplikat"}
        seen.add(base)
        n_now = await self._current_n(base)
        if n_now and not req.again:
            return {**item, "skip": f"sudah_direplay ({replay_job_id(base, n_now)}); kirim again=true untuk ulang"}
        if req.dry_run:
            return {**item, "new_job_id": replay_job_id(base, n_now + 1)}
        n = await self._reserve_n(base, req.by)
        new_id = replay_job_id(base, n)
        body = {**payload, "job_id": new_id,
                "metadata": {**meta, "replay_of": base, "replay_n": n, "replay_dlq_seq": dlq_seq,
                             "replayed_by": req.by}}
        try:
            await self.js.publish(letter.original_subject, json.dumps(body).encode(), timeout=self.s.nats_timeout,
                                  headers={"Nats-Msg-Id": new_id})
        except Exception as exc:
            log.error("replay DLQ gagal publish", extra={"by": req.by, "job_id": base, "new_job_id": new_id,
                                                         "error": repr(exc)})
            return {**item, "new_job_id": new_id, "published": False, "error": repr(exc)}
        log.warning("replay DLQ", extra={"by": req.by, "job_id": base, "new_job_id": new_id,
                                         "subject": letter.original_subject, "dlq_seq": dlq_seq})
        return {**item, "new_job_id": new_id, "published": True}

    async def _current_n(self, base: str) -> int:
        try:
            return int(json.loads((await self.kv.get(f"replay.{base}")).value)["n"])
        except KeyNotFoundError:
            return 0

    async def _reserve_n(self, base: str, by: str) -> int:
        key = f"replay.{base}"
        for _ in range(10):
            try:
                try:
                    entry = await self.kv.get(key)
                except KeyNotFoundError:
                    await self.kv.create(key, json.dumps({"n": 1, "by": by}).encode())
                    return 1
                n = int(json.loads(entry.value)["n"]) + 1
                await self.kv.update(key, json.dumps({"n": n, "by": by}).encode(), last=entry.revision)
                return n
            except KeyWrongLastSequenceError:
                continue  # replay paralel untuk job yang sama: coba lagi dengan nomor terbaru
        raise ActionError(409, f"nomor replay {base} terus berubah, coba lagi")
