"""Tabel rute V3: jenis job (`kind`) → subject NATS + backend LLM.

Dibaca dari `ROUTES_JSON` (string JSON) atau `ROUTES_FILE` (path). Dipakai gateway untuk merutekan job, dan
opsional oleh worker untuk memvalidasi `WORKER_ROUTE`. Topologi tetap 1 proses worker = 1 rute; rute yang
berbagi GPU memakai `backend_id` yang sama sehingga berbagi slot pool (V2).

Aturan:
* kind: `^[a-z][a-z0-9-]{1,31}$`, bukan nama cadangan (`completed`, `dlq`, `kind`, `events`).
* subject: `jobs.ai.kind.<kind>`, kecuali alias lama `jobs.ai.process` (hanya rute `general`) dan
  `jobs.ai.heavy` (hanya rute `heavy`). Subject cadangan ditolak, subject antar-rute harus unik, dan setiap
  subject harus tercakup subject stream (`NATS_STREAM_SUBJECTS`), sehingga stream tidak perlu diubah.
* kebijakan data (Langkah 13.1b): `provider` = `local` (default) | `cloud`, `data_class` = `sensitive` (default) |
  `normal`. Rute `cloud` wajib `data_class: normal` dan subject `jobs.ai.cloud.<nama>` (prefix sendiri, sehingga ACL
  NATS untuk rute cloud bisa dipisah); rute lokal tidak boleh memakai prefix itu. `data_class` rute adalah label
  kebijakan: job ke rute cloud tetap wajib menyatakan `data_class: normal` sendiri (lihat models.JobRequest).
* eskalasi (Langkah 13.3, dipakai 13.4/13.6): `escalate: {to_kind, after_s, on, on_down_s?}` hanya di rute lokal
  ber-`data_class: normal`; `to_kind` wajib rute cloud dengan task sama dan tanpa `escalate` sendiri (tanpa rantai).
  `on` ⊆ {timeout, length}. `cloud_quota: {per_day}` hanya di rute cloud (dipakai 13.5). Aturan yang bergantung
  pada setting worker (`after_s < JOB_TIMEOUT`, `timeout` butuh `LLM_CANCEL_VERIFIED`) dicek di `Worker.check_route`.
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator

KIND_PATTERN = r"^[a-z][a-z0-9-]{1,31}$"
KIND_PREFIX = "jobs.ai.kind."
CLOUD_PREFIX = "jobs.ai.cloud."
RESERVED_KINDS = frozenset({"completed", "dlq", "kind", "events"})
RESERVED_SUBJECTS = frozenset({"jobs.ai.completed", "jobs.ai.dlq", "jobs.ai.kind"})
ALIAS_SUBJECTS = {"jobs.ai.process": "general", "jobs.ai.heavy": "heavy"}

_KIND_RE = re.compile(KIND_PATTERN)


class RouteError(ValueError):
    """Tabel rute tidak valid."""


class Escalation(BaseModel):
    """Hand-off ke rute cloud saat rute lokal gagal (dieksekusi worker di Langkah 13.4/13.6)."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    to_kind: str = Field(pattern=KIND_PATTERN)
    after_s: float = Field(gt=0)  # batas waktu inference lokal sebelum dieskalasi (alasan `timeout`)
    on: tuple[Literal["timeout", "length"], ...] = Field(min_length=1)
    on_down_s: float | None = Field(default=None, gt=0)  # 13.6: backend lokal mati selama N dtk; belum aktif

    @field_validator("on")
    @classmethod
    def _unique(cls, v: tuple[str, ...]) -> tuple[str, ...]:
        if len(set(v)) != len(v):
            raise ValueError("isi 'on' tidak boleh ganda")
        return v


class CloudQuota(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    per_day: int = Field(ge=1)


class Route(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    subject: str = Field(min_length=1)
    backend_id: str = Field(pattern=r"^[a-z0-9][a-z0-9-]{0,47}$")
    task: Literal["chat", "embedding"] = "chat"
    provider: Literal["local", "cloud"] = "local"
    data_class: Literal["sensitive", "normal"] = "sensitive"
    escalate: Escalation | None = None
    cloud_quota: CloudQuota | None = None

    @property
    def is_cloud(self) -> bool:
        return self.provider == "cloud"


def subject_matches(pattern: str, subject: str) -> bool:
    """Pencocokan subject NATS: `*` = satu token, `>` = satu token atau lebih di akhir."""
    p, s = pattern.split("."), subject.split(".")
    for i, tok in enumerate(p):
        if tok == ">":
            return len(s) > i
        if i >= len(s) or (tok != "*" and tok != s[i]):
            return False
    return len(p) == len(s)


class RouteTable:
    def __init__(self, routes: dict[str, Route]) -> None:
        self.routes = routes

    def __contains__(self, kind: object) -> bool:
        return kind in self.routes

    def get(self, kind: str) -> Route | None:
        return self.routes.get(kind)

    def kind_for_subject(self, subject: str) -> str | None:
        return next((k for k, r in self.routes.items() if r.subject == subject), None)

    @classmethod
    def parse(cls, raw: str | bytes, *, stream_subjects: list[str],
              protected_subjects: tuple[str, ...] = ()) -> RouteTable:
        try:
            data = json.loads(raw)
        except ValueError as exc:
            raise RouteError(f"tabel rute bukan JSON yang valid: {exc}") from None
        if not isinstance(data, dict) or not data:
            raise RouteError("tabel rute harus objek JSON {kind: {subject, backend_id, task}} yang tidak kosong")
        routes: dict[str, Route] = {}
        seen: dict[str, str] = {}
        reserved = RESERVED_SUBJECTS | {s for s in protected_subjects if s}
        for kind, spec in data.items():
            if not isinstance(kind, str) or not _KIND_RE.match(kind):
                raise RouteError(f"kind {kind!r} tidak valid (pola {KIND_PATTERN})")
            if kind in RESERVED_KINDS:
                raise RouteError(f"kind {kind!r} dicadangkan")
            try:
                route = Route.model_validate(spec)
            except ValidationError as exc:
                first = exc.errors()[0]
                where = ".".join(str(p) for p in first["loc"]) or "<rute>"
                raise RouteError(f"rute {kind!r}: {where}: {first['msg']}") from None
            subj = route.subject
            if route.is_cloud and route.data_class != "normal":
                raise RouteError(f"rute {kind!r}: provider cloud wajib data_class 'normal'")
            if route.cloud_quota is not None and not route.is_cloud:
                raise RouteError(f"rute {kind!r}: cloud_quota hanya untuk rute provider cloud")
            if route.escalate is not None:
                if route.is_cloud:
                    raise RouteError(f"rute {kind!r}: rute cloud tidak boleh punya escalate (tanpa rantai)")
                if route.data_class != "normal":
                    raise RouteError(f"rute {kind!r}: rute dengan escalate wajib data_class 'normal' (job "
                                     "sensitif tidak pernah dikirim ke cloud)")
            if subj in reserved:
                raise RouteError(f"rute {kind!r}: subject {subj!r} dicadangkan")
            if route.is_cloud:
                name = subj[len(CLOUD_PREFIX):] if subj.startswith(CLOUD_PREFIX) else ""
                if not _KIND_RE.match(name):
                    raise RouteError(f"rute {kind!r}: rute cloud harus memakai subject {CLOUD_PREFIX}<nama> "
                                     f"(nama sesuai pola {KIND_PATTERN})")
            elif subj in ALIAS_SUBJECTS:
                if ALIAS_SUBJECTS[subj] != kind:
                    raise RouteError(f"rute {kind!r}: subject alias {subj!r} hanya untuk rute "
                                     f"{ALIAS_SUBJECTS[subj]!r}")
            elif subj != KIND_PREFIX + kind:
                raise RouteError(f"rute {kind!r}: subject harus {KIND_PREFIX + kind!r} (atau alias lama)")
            if subj in seen:
                raise RouteError(f"subject {subj!r} dipakai dua rute ({seen[subj]!r} dan {kind!r})")
            if not any(subject_matches(p, subj) for p in stream_subjects):
                raise RouteError(f"rute {kind!r}: subject {subj!r} tidak tercakup subject stream {stream_subjects}")
            seen[subj] = kind
            routes[kind] = route
        for kind, route in routes.items():
            esc = route.escalate
            if esc is None:
                continue
            target = routes.get(esc.to_kind)
            if target is None:
                raise RouteError(f"rute {kind!r}: escalate.to_kind {esc.to_kind!r} tidak ada di tabel")
            if not target.is_cloud:
                raise RouteError(f"rute {kind!r}: escalate.to_kind {esc.to_kind!r} harus rute cloud")
            if target.escalate is not None:
                raise RouteError(f"rute {kind!r}: escalate.to_kind {esc.to_kind!r} punya escalate sendiri (rantai)")
            if target.task != route.task:
                raise RouteError(f"rute {kind!r}: task {route.task!r} tidak sama dengan task rute tujuan eskalasi "
                                 f"{esc.to_kind!r} ({target.task!r})")
        return cls(routes)

    @classmethod
    def load(cls, *, routes_json: str | None, routes_file: str | None, stream_subjects: list[str],
             protected_subjects: tuple[str, ...] = ()) -> RouteTable | None:
        if routes_json and routes_file:
            raise RouteError("isi salah satu: ROUTES_JSON atau ROUTES_FILE, bukan keduanya")
        if routes_file:
            try:
                raw = Path(routes_file).read_text(encoding="utf-8")
            except OSError as exc:
                raise RouteError(f"ROUTES_FILE tidak terbaca: {exc}") from None
        elif routes_json:
            raw = routes_json
        else:
            return None
        return cls.parse(raw, stream_subjects=stream_subjects, protected_subjects=protected_subjects)

    def public_view(self) -> list[dict[str, Any]]:
        """Untuk `GET /v1/routes`: tanpa URL backend (memang tidak disimpan di tabel)."""
        return [{"kind": k, "subject": r.subject, "backend_id": r.backend_id, "task": r.task,
                 "provider": r.provider, "data_class": r.data_class,
                 "escalate": r.escalate.model_dump(mode="json") if r.escalate else None,
                 "cloud_quota": r.cloud_quota.model_dump(mode="json") if r.cloud_quota else None}
                for k, r in sorted(self.routes.items())]
