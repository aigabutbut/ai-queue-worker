"""Schema job, hasil, dan status job (JetStream KV)."""

from __future__ import annotations

import time
from datetime import UTC, datetime
from enum import StrEnum
from typing import Annotated, Any, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    ValidationError,
    ValidationInfo,
    field_validator,
    model_validator,
)

from .errors import InvalidJobError
from .routes import KIND_PATTERN

SCHEMA_VERSION = 1  # versi hasil / DLQ; JobRequest menerima 1, 2, dan 3
# Field yang hanya sah di schema_version 2. Semuanya default None: gateway me-serialize dengan
# exclude_none=True sehingga job tanpa field v2 tetap v1 murni (bisa dibaca worker v1).
V2_FIELDS = ("kind", "task", "input")
# Field schema_version 3 (kebijakan data, Langkah 13.1b). Juga default None, jadi job tanpa field ini tidak berubah.
V3_FIELDS = ("data_class", "source_client")
CLIENT_NAME_PATTERN = r"^[a-z0-9][a-z0-9_-]{0,47}$"
EMBED_MAX_INPUTS = 256
# Dipakai juga sebagai key KV & nama file → dibatasi ke karakter aman.
JOB_ID_PATTERN = r"^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$"


def utcnow() -> datetime:
    return datetime.now(tz=UTC)


class ChatMessage(BaseModel):
    model_config = ConfigDict(extra="forbid")

    role: Literal["system", "user", "assistant"]
    content: str = Field(min_length=1)


class GenerationParams(BaseModel):
    """Parameter sampling yang diizinkan. Field lain ditolak (extra=forbid)."""

    model_config = ConfigDict(extra="forbid")

    temperature: float | None = Field(default=None, ge=0.0, le=2.0)
    top_p: float | None = Field(default=None, gt=0.0, le=1.0)
    top_k: int | None = Field(default=None, ge=0, le=1000)
    max_tokens: int | None = Field(default=None, ge=1)
    stop: list[str] | None = Field(default=None, max_length=8)
    seed: int | None = None
    presence_penalty: float | None = Field(default=None, ge=-2.0, le=2.0)
    frequency_penalty: float | None = Field(default=None, ge=-2.0, le=2.0)

    @field_validator("max_tokens")
    @classmethod
    def _cap_tokens(cls, v: int | None, info: ValidationInfo) -> int | None:
        cap = (info.context or {}).get("max_tokens_cap")
        if v is not None and cap is not None and v > cap:
            raise ValueError(f"max_tokens {v} melebihi batas {cap}")
        return v


class JobRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    schema_version: Literal[1, 2, 3] = SCHEMA_VERSION
    job_id: str = Field(pattern=JOB_ID_PATTERN)
    messages: list[ChatMessage] | None = Field(default=None, min_length=1, max_length=200)
    prompt: str | None = Field(default=None, min_length=1)
    system_prompt: str | None = None
    model: str | None = Field(default=None, max_length=200)
    params: GenerationParams = Field(default_factory=GenerationParams)
    metadata: dict[str, Any] = Field(default_factory=dict)
    # --- schema v2 (V3) ---
    kind: str | None = Field(default=None, pattern=KIND_PATTERN)  # jenis job = nama rute
    task: Literal["chat", "embedding"] | None = None  # None = chat
    input: list[Annotated[str, Field(min_length=1)]] | None = Field(default=None, min_length=1,
                                                                     max_length=EMBED_MAX_INPUTS)
    # --- schema v3 (Langkah 13.1b) ---
    # Kosong = "sensitive": job hanya boleh ke rute cloud bila menyatakan "normal" secara eksplisit.
    data_class: Literal["sensitive", "normal"] | None = None
    # Nama klien gateway yang mengirim job (ditulis gateway; nilai dari klien ditimpa). Untuk audit.
    source_client: str | None = Field(default=None, pattern=CLIENT_NAME_PATTERN)

    @model_validator(mode="after")
    def _one_input(self, info: ValidationInfo) -> JobRequest:
        used_v2 = [f for f in V2_FIELDS if getattr(self, f) is not None]
        if self.schema_version == 1 and used_v2:
            raise ValueError(f"field {', '.join(used_v2)} butuh schema_version 2")
        used_v3 = [f for f in V3_FIELDS if getattr(self, f) is not None]
        if self.schema_version < 3 and used_v3:
            raise ValueError(f"field {', '.join(used_v3)} butuh schema_version 3")
        if self.is_embedding:
            if self.input is None:
                raise ValueError("task 'embedding' butuh 'input' (daftar teks)")
            if self.messages is not None or self.prompt is not None or self.system_prompt is not None:
                raise ValueError("task 'embedding' tidak memakai 'messages', 'prompt', atau 'system_prompt'")
            ctx = info.context or {}
            max_inputs, max_chars = ctx.get("embed_max_inputs"), ctx.get("embed_max_input_chars")
            if max_inputs is not None and len(self.input) > max_inputs:
                raise ValueError(f"'input' berisi {len(self.input)} teks, melebihi EMBED_MAX_INPUTS {max_inputs}")
            if max_chars is not None:
                longest = max(len(t) for t in self.input)
                if longest > max_chars:
                    raise ValueError(f"teks 'input' sepanjang {longest} karakter melebihi EMBED_MAX_INPUT_CHARS "
                                     f"{max_chars}")
            return self
        if self.input is not None:
            raise ValueError("'input' hanya untuk task 'embedding'")
        if (self.messages is None) == (self.prompt is None):
            raise ValueError("isi tepat salah satu dari 'messages' atau 'prompt'")
        return self

    @property
    def is_embedding(self) -> bool:
        return self.task == "embedding"

    @property
    def effective_data_class(self) -> str:
        return self.data_class or "sensitive"

    def chat_messages(self) -> list[dict[str, str]]:
        msgs: list[dict[str, str]] = []
        if self.system_prompt:
            msgs.append({"role": "system", "content": self.system_prompt})
        if self.messages is not None:
            msgs.extend(m.model_dump() for m in self.messages)
        else:
            msgs.append({"role": "user", "content": self.prompt or ""})
        return msgs


def parse_job(data: bytes, *, max_bytes: int, max_tokens_cap: int, embed_max_inputs: int | None = None,
              embed_max_input_chars: int | None = None) -> JobRequest:
    """Validasi ukuran + schema. Selalu melempar InvalidJobError bila gagal."""
    if len(data) > max_bytes:
        raise InvalidJobError(f"payload {len(data)} byte melebihi batas {max_bytes}")
    try:
        return JobRequest.model_validate_json(data, context={
            "max_tokens_cap": max_tokens_cap, "embed_max_inputs": embed_max_inputs,
            "embed_max_input_chars": embed_max_input_chars})
    except ValidationError as exc:
        errors = "; ".join(
            f"{'.'.join(str(p) for p in e['loc']) or '<root>'}: {e['msg']}" for e in exc.errors()[:5]
        )
        raise InvalidJobError(errors) from exc


class JobResult(BaseModel):
    schema_version: Literal[1, 2] = SCHEMA_VERSION  # 2 = hasil embedding
    job_id: str
    status: Literal["completed"] = "completed"
    output: str  # teks jawaban; "" untuk embedding
    output_type: Literal["text", "embedding"] = "text"
    embedding: list[list[float]] | None = None  # satu vektor per teks `input`, urutan sama
    dim: int | None = None
    model: str | None = None
    finish_reason: str | None = None
    usage: dict[str, Any] | None = None
    attempt: int
    llm_attempts: int
    duration_ms: int
    worker_id: str
    completed_at: datetime = Field(default_factory=utcnow)
    metadata: dict[str, Any] = Field(default_factory=dict)
    source_client: str | None = None  # dari job schema 3 (audit)


class ResultRef(BaseModel):
    """Lokasi hasil yang terlalu besar untuk KV (ditulis ke sink SEBELUM status COMPLETED di KV).

    `sha256`/`size` dihitung dari JSON ringkas hasil (`JobResult.model_dump_json()`), sama dengan isi pesan NATS.
    """

    file: str | None = None  # path file hasil (OUTPUT_MODE file/both)
    subject: str | None = None  # subject NATS hasil (OUTPUT_MODE nats/both)
    stream_seq: int | None = None  # sequence pesan hasil di stream (untuk dibaca ulang)
    size: int
    sha256: str


class JobStatus(StrEnum):
    QUEUED = "queued"  # ditulis HTTP gateway saat menerima job (producer)
    PROCESSING = "processing"
    RETRY_WAIT = "retry_wait"
    COMPLETED = "completed"
    FAILED = "failed"


class JobState(BaseModel):
    """Nilai di bucket KV `AI_JOB_STATE`, key = job_id."""

    # Status yang tidak dikenal (ditulis versi lebih baru, mis. `cancelled`) disimpan apa adanya sebagai
    # string, bukan error validasi: worker membiarkannya ("jangan sentuh") dan gateway menampilkannya mentah.
    status: JobStatus | str
    worker_id: str
    attempts: int = 0
    timeouts: int = 0  # berapa kali inference job ini melebihi JOB_TIMEOUT
    lease_until: float = 0.0  # epoch detik; hanya bermakna saat PROCESSING
    updated_at: datetime = Field(default_factory=utcnow)
    error: str | None = None
    result: JobResult | None = None
    result_stored: bool = False
    result_ref: ResultRef | None = None  # hasil besar: dibaca ulang dari sink saat replay

    @field_validator("status", mode="before")
    @classmethod
    def _known_status(cls, v: object) -> object:
        if isinstance(v, str) and not isinstance(v, JobStatus):
            try:
                return JobStatus(v)
            except ValueError:
                return v
        return v

    @property
    def status_known(self) -> bool:
        return isinstance(self.status, JobStatus)

    def lease_active(self, now: float | None = None) -> bool:
        return self.status == JobStatus.PROCESSING and self.lease_until > (time.time() if now is None else now)


class DeadLetter(BaseModel):
    schema_version: Literal[1] = SCHEMA_VERSION
    job_id: str | None
    reason: str
    error: str
    attempts: int
    delivery_count: int
    worker_id: str
    original_subject: str
    stream_sequence: int | None
    original_payload: str
    failed_at: datetime = Field(default_factory=utcnow)
