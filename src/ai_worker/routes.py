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
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError

KIND_PATTERN = r"^[a-z][a-z0-9-]{1,31}$"
KIND_PREFIX = "jobs.ai.kind."
CLOUD_PREFIX = "jobs.ai.cloud."
RESERVED_KINDS = frozenset({"completed", "dlq", "kind", "events"})
RESERVED_SUBJECTS = frozenset({"jobs.ai.completed", "jobs.ai.dlq", "jobs.ai.kind"})
ALIAS_SUBJECTS = {"jobs.ai.process": "general", "jobs.ai.heavy": "heavy"}

_KIND_RE = re.compile(KIND_PATTERN)


class RouteError(ValueError):
    """Tabel rute tidak valid."""


class Route(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    subject: str = Field(min_length=1)
    backend_id: str = Field(pattern=r"^[a-z0-9][a-z0-9-]{0,47}$")
    task: Literal["chat", "embedding"] = "chat"
    provider: Literal["local", "cloud"] = "local"
    data_class: Literal["sensitive", "normal"] = "sensitive"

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

    def public_view(self) -> list[dict[str, str]]:
        """Untuk `GET /v1/routes`: tanpa URL backend (memang tidak disimpan di tabel)."""
        return [{"kind": k, "subject": r.subject, "backend_id": r.backend_id, "task": r.task,
                 "provider": r.provider, "data_class": r.data_class}
                for k, r in sorted(self.routes.items())]
