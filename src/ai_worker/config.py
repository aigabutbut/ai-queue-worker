"""Seluruh konfigurasi worker, dibaca dari environment / file `.env`."""

from __future__ import annotations

import json
import socket
from enum import StrEnum
from functools import cached_property
from typing import Annotated, Literal

from pydantic import Field, PrivateAttr, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict

from .clients import ClientError, ClientTable
from .routes import KIND_PATTERN, RouteError, RouteTable


class OutputMode(StrEnum):
    FILE = "file"
    NATS = "nats"
    BOTH = "both"


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    # --- identitas ---------------------------------------------------------
    worker_id: str = Field(default_factory=socket.gethostname, min_length=1, max_length=64)
    log_level: str = "INFO"

    # --- NATS / JetStream --------------------------------------------------
    nats_url: str = "nats://localhost:4222"
    nats_user: str | None = None
    nats_password: SecretStr | None = None
    nats_token: SecretStr | None = None
    nats_stream: str = "AI_JOBS"
    nats_stream_subjects: Annotated[list[str], NoDecode] = ["jobs.ai.>"]
    nats_subject: str = "jobs.ai.process"
    nats_durable: str = "ai-queue-worker"
    nats_completed_subject: str = "jobs.ai.completed"
    nats_dlq_subject: str = "jobs.ai.dlq"
    nats_kv_bucket: str = "AI_JOB_STATE"
    nats_kv_ttl_seconds: int = Field(default=7 * 24 * 3600, ge=300)
    # Registry instance (keunikan WORKER_ID + observabilitas). Lease = 3 × interval.
    nats_registry_bucket: str = "AI_WORKERS"
    registry_interval: float = Field(default=15.0, ge=0.5, le=300)
    # Cancel job (V4 8b, ADR 0001 §5). Gateway: DELETE /v1/jobs/{id}; worker: dengar sinyal cepat.
    # Tanpa ini worker tetap membaca status `cancelled` dan `cancel_requested` (pembaca dulu).
    cancel_enabled: bool = False
    nats_cancel_subject: str = "ai.control.cancel"
    cancel_slot_grace: float = Field(default=30.0, ge=0, le=600)  # tunggu backend berhenti sebelum slot dilepas
    # Event job `ai.events.job.<status>` (V4 8a-2, ADR 0001 §2). Mati = perilaku V3. Best-effort.
    events_enabled: bool = False
    events_create_stream: bool = False  # buat stream AI_EVENTS saat start bila belum ada
    events_stream: str = "AI_EVENTS"
    # Slot pool: kapasitas backend LLM dibagi lintas instance lewat KV (mati = perilaku v1).
    slot_pool_enabled: bool = False
    backend_id: str | None = Field(default=None, pattern=r"^[a-z0-9][a-z0-9-]{0,47}$")
    nats_slots_bucket: str = "AI_LLM_SLOTS"
    # Kuota harian rute cloud (`cloud_quota` di ROUTES_JSON, Langkah 13.5). Hari dihitung di zona QUOTA_TZ.
    nats_quota_bucket: str = "AI_CLOUD_QUOTA"
    quota_tz: str = "Asia/Jakarta"
    llm_backend_slots: int | None = Field(default=None, ge=1, le=64)  # kosong = GET /slots, lalu 1
    slot_lease_seconds: float | None = Field(default=None, gt=0)  # kosong = max(30, 3 × heartbeat)
    slot_poll_interval: float = Field(default=1.0, gt=0, le=30)
    slot_fetch_timeout: float = Field(default=0.1, gt=0, le=5)
    slot_idle_backoff: float = Field(default=1.0, ge=0, le=30)  # tidur acak [x, 2x] saat antrean kosong
    nats_ensure_stream: bool = False
    nats_create_stream_if_missing: bool = False
    nats_ack_wait: float = Field(default=60.0, ge=5)
    nats_max_deliver: int = Field(default=10, ge=2)
    nats_max_ack_pending: int | None = Field(default=None, ge=1)
    nats_connect_timeout: float = Field(default=60.0, gt=0)
    nats_fetch_timeout: float = Field(default=2.0, gt=0, le=30)
    nats_publish_timeout: float = Field(default=5.0, gt=0)
    nats_nak_delay_base: float = Field(default=5.0, ge=0)
    nats_nak_delay_max: float = Field(default=120.0, ge=0)

    # --- rute V3 (jenis job → subject + backend) ----------------------------
    routes_json: str | None = None  # tabel rute sebagai string JSON, atau:
    routes_file: str | None = None  # path file JSON tabel rute
    default_kind: str = Field(default="general", pattern=KIND_PATTERN)  # gateway: job tanpa `kind`
    worker_route: str | None = Field(default=None, pattern=KIND_PATTERN)  # worker: rute yang dilayani

    # --- kapasitas & batas -------------------------------------------------
    max_processing_attempts: int = Field(default=3, ge=1)
    worker_concurrency: int = Field(default=2, ge=1, le=256)
    llm_max_concurrency: int = Field(default=1, ge=1, le=64)
    max_payload_bytes: int = Field(default=256 * 1024, ge=1024)
    kv_max_result_bytes: int = Field(default=512 * 1024, ge=1024)
    # Job embedding (task=embedding): batas jumlah teks per job dan panjang tiap teks.
    embed_max_inputs: int = Field(default=256, ge=1, le=256)
    embed_max_input_chars: int = Field(default=8192, ge=1)

    # --- llama.cpp ---------------------------------------------------------
    llm_base_url: str = "http://host.docker.internal:8080"
    llm_model: str = "local-model"
    llm_api_key: SecretStr | None = None
    llm_connect_timeout: float = Field(default=10.0, gt=0)
    llm_read_timeout: float = Field(default=240.0, gt=0)
    llm_queue_timeout: float = Field(default=120.0, gt=0)
    job_timeout: float = Field(default=300.0, gt=0)
    # Berapa kali job yang melebihi JOB_TIMEOUT boleh diulang sebelum DLQ (GPU tidak terbuang berulang).
    job_timeout_max_retries: int = Field(default=1, ge=0)
    llm_max_retries: int = Field(default=3, ge=0, le=10)
    llm_backoff_base: float = Field(default=1.0, ge=0)
    llm_backoff_max: float = Field(default=30.0, ge=0)
    llm_max_tokens_cap: int = Field(default=4096, ge=1)
    llm_default_max_tokens: int = Field(default=1024, ge=1)
    llm_health_interval: float = Field(default=30.0, ge=1)
    # Path health backend. llama.cpp: /health. Proxy OpenAI-compatible (mis. 9router: /api/health) bisa berbeda.
    llm_health_path: str = "/health"
    # llama.cpp mengembalikan 503 saat memuat model → job ditunda tanpa menghitung percobaan. Proxy cloud memakai
    # 503 untuk "upstream gagal"; set false agar 503 menjadi error transient biasa (dihitung, backoff, gate tetap).
    llm_503_is_loading: bool = True
    # Panggil /v1/chat/completions dengan stream (SSE) lalu gabungkan di worker. Wajib untuk 9router 0.5.128: klien
    # non-stream membuat combo mencoba semua tingkat (semua ditagih) dan badan JSON berekor `data: [DONE]`.
    # Bonus: koneksi putus (timeout/cancel) langsung menghentikan generate di backend. Embedding tidak terpengaruh.
    llm_stream: bool = False
    # Jawaban terpotong (finish_reason=length, isi tidak kosong) dilanjutkan maks N kali lalu digabung, bukan
    # dikembalikan setengah jadi. 0 = mati (perilaku lama). user: jawaban parsial + pesan user "lanjutkan persis"
    # (teruji di llama.cpp b13171, thinking on/off); prefill: hanya jawaban parsial sebagai pesan assistant terakhir,
    # untuk backend yang benar-benar meneruskan prefill (llama.cpp b13171 lewat chat API justru mulai dari awal).
    llm_continue_max: int = Field(default=0, ge=0, le=8)
    llm_continue_mode: Literal["prefill", "user"] = "user"
    # Jenis backend worker ini. Harus sama dengan `provider` rute WORKER_ROUTE (gagal start bila beda), sehingga
    # worker ke proxy cloud tidak bisa melayani rute lokal (atau sebaliknya) karena salah konfigurasi.
    llm_provider: Literal["local", "cloud"] = "local"
    # Langkah 13.3: pemilik menyatakan backend ini benar-benar berhenti generate saat koneksi klien diputus
    # (fakta F8). Wajib true agar rute dengan `escalate.on` berisi "timeout" boleh dilayani worker ini.
    llm_cancel_verified: bool = False
    llm_health_fail_threshold: int = Field(default=3, ge=1)
    llm_unavailable_nak_delay: float = Field(default=10.0, ge=0)
    llm_down_poll_interval: float = Field(default=2.0, gt=0)

    # --- output ------------------------------------------------------------
    output_mode: OutputMode = OutputMode.BOTH
    output_dir: str = "/data/results"

    # --- alerting ----------------------------------------------------------
    telegram_bot_token: SecretStr | None = None
    telegram_chat_id: str | None = None
    telegram_api_base: str = "https://api.telegram.org"
    alert_failure_threshold: int = Field(default=3, ge=1)
    alert_cooldown_seconds: float = Field(default=600.0, ge=0)
    # Gatus external endpoint: worker melaporkan status job (push) → alert lewat Gatus.
    gatus_url: str | None = None
    gatus_external_key: str = "vm-docker_ai-queue-worker-jobs"
    gatus_token: SecretStr | None = None
    gatus_push_interval: float = Field(default=60.0, ge=5)

    # --- HTTP gateway (untuk n8n / klien tanpa NATS) ------------------------
    gateway_host: str = "0.0.0.0"
    gateway_port: int = Field(default=8088, ge=1, le=65535)
    gateway_api_key: SecretStr | None = None
    # Klien bernama + kind yang boleh dipakai (lihat clients.py). Isinya hash key, bukan key.
    gateway_clients_json: str | None = None
    gateway_max_wait: float = Field(default=600.0, ge=0)

    # --- operasional -------------------------------------------------------
    metrics_port: int = Field(default=9108, ge=0, le=65535)  # 0 = nonaktif
    shutdown_timeout: float = Field(default=60.0, gt=0)
    # Lama lease `processing` di KV; diperpanjang heartbeat. Kosong = max(30, 3 × interval heartbeat).
    job_lease_seconds: float | None = Field(default=None, gt=0)
    alive_file: str = "/tmp/worker.alive"

    _route_table: RouteTable | None = PrivateAttr(default=None)
    _client_table: ClientTable | None = PrivateAttr(default=None)

    @field_validator("nats_stream_subjects", mode="before")
    @classmethod
    def _split_subjects(cls, v: object) -> object:
        if isinstance(v, str):
            v = v.strip()
            if v.startswith("["):
                return json.loads(v)
            return [s.strip() for s in v.split(",") if s.strip()]
        return v

    @field_validator("log_level")
    @classmethod
    def _upper_level(cls, v: str) -> str:
        v = v.upper()
        if v not in {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}:
            raise ValueError(f"LOG_LEVEL tidak valid: {v}")
        return v

    @field_validator("quota_tz")
    @classmethod
    def _valid_tz(cls, v: str) -> str:
        from zoneinfo import ZoneInfo, ZoneInfoNotFoundError
        try:
            ZoneInfo(v)
        except (ZoneInfoNotFoundError, ValueError) as exc:
            raise ValueError(f"QUOTA_TZ tidak dikenal: {v!r}") from exc
        return v

    @field_validator("llm_base_url")
    @classmethod
    def _strip_url(cls, v: str) -> str:
        v = v.rstrip("/")
        if v.endswith("/v1"):
            v = v[: -len("/v1")]
        return v

    @field_validator("llm_health_path")
    @classmethod
    def _health_path(cls, v: str) -> str:
        v = v.strip()
        if not v.startswith("/") or "://" in v or any(c.isspace() for c in v):
            raise ValueError(f"LLM_HEALTH_PATH harus path absolut, mis. /health: {v!r}")
        return v

    @model_validator(mode="after")
    def _cross_field(self) -> Settings:
        if self.max_processing_attempts >= self.nats_max_deliver:
            raise ValueError(
                "MAX_PROCESSING_ATTEMPTS harus < NATS_MAX_DELIVER agar worker sempat "
                "memindahkan pesan ke DLQ sebelum JetStream berhenti redeliver"
            )
        if self.llm_max_concurrency > self.worker_concurrency:
            raise ValueError("LLM_MAX_CONCURRENCY tidak boleh > WORKER_CONCURRENCY")
        if self.nats_max_ack_pending is not None and self.nats_max_ack_pending < self.worker_concurrency:
            raise ValueError("NATS_MAX_ACK_PENDING harus >= WORKER_CONCURRENCY")
        if self.llm_default_max_tokens > self.llm_max_tokens_cap:
            raise ValueError("LLM_DEFAULT_MAX_TOKENS tidak boleh > LLM_MAX_TOKENS_CAP")
        if self.nats_ack_wait < 3 * self.heartbeat_interval:
            raise ValueError("NATS_ACK_WAIT terlalu kecil untuk interval heartbeat")
        if self.lease_seconds < 2 * self.heartbeat_interval:
            raise ValueError("JOB_LEASE_SECONDS harus >= 2 × interval heartbeat (NATS_ACK_WAIT/4) agar renew sempat")
        if self.slot_pool_enabled and not self.backend_id:
            raise ValueError("SLOT_POOL_ENABLED=true butuh BACKEND_ID (mis. vm100-gptoss); tidak ada default agar "
                             "dua backend berbeda tidak berbagi slot")
        if self.slot_lease < 2 * self.heartbeat_interval:
            raise ValueError("SLOT_LEASE_SECONDS harus >= 2 × interval heartbeat (NATS_ACK_WAIT/4) agar renew sempat")
        if bool(self.telegram_bot_token) != bool(self.telegram_chat_id):
            raise ValueError("TELEGRAM_BOT_TOKEN dan TELEGRAM_CHAT_ID harus diisi bersamaan")
        if bool(self.gatus_url) != bool(self.gatus_token):
            raise ValueError("GATUS_URL dan GATUS_TOKEN harus diisi bersamaan")
        try:
            self._route_table = RouteTable.load(
                routes_json=self.routes_json, routes_file=self.routes_file,
                stream_subjects=self.nats_stream_subjects,
                protected_subjects=(self.nats_completed_subject, self.nats_dlq_subject))
        except RouteError as exc:
            raise ValueError(str(exc)) from None
        if self._route_table is not None and self.default_kind not in self._route_table:
            raise ValueError(f"DEFAULT_KIND {self.default_kind!r} tidak ada di tabel rute")
        try:
            self._client_table = ClientTable.parse(
                self.gateway_clients_json,
                legacy_key=self.gateway_api_key.get_secret_value() if self.gateway_api_key else None,
                routes=self._route_table)
        except ClientError as exc:
            raise ValueError(str(exc)) from None
        if "{worker_id}" in self.gatus_external_key and "worker_id" not in self.model_fields_set:
            raise ValueError("GATUS_EXTERNAL_KEY memakai {worker_id}: set WORKER_ID eksplisit (bukan hostname "
                             "otomatis) agar key Gatus per instance stabil")
        return self

    # --- nilai turunan -----------------------------------------------------
    @property
    def route_table(self) -> RouteTable | None:
        """Tabel rute (None = routing tidak dikonfigurasi, gateway berperilaku v1)."""
        return self._route_table

    @property
    def client_table(self) -> ClientTable:
        """Klien gateway (kosong = gateway tanpa autentikasi)."""
        return self._client_table if self._client_table is not None else ClientTable({})

    @property
    def served_kind(self) -> str | None:
        """Rute yang dilayani worker ini: WORKER_ROUTE, atau rute di tabel yang subject-nya = NATS_SUBJECT."""
        if self.worker_route:
            return self.worker_route
        return self._route_table.kind_for_subject(self.nats_subject) if self._route_table else None

    @property
    def heartbeat_interval(self) -> float:
        """`in_progress()` dikirim 4x per ack_wait sehingga selalu ada margin."""
        return max(1.0, self.nats_ack_wait / 4)

    @property
    def effective_max_ack_pending(self) -> int:
        return self.nats_max_ack_pending or self.worker_concurrency

    @property
    def lease_seconds(self) -> float:
        """Lama klaim `processing` di KV dianggap masih dipegang worker.

        Heartbeat memperpanjangnya tiap `heartbeat_interval`, jadi worker yang mati kehilangan lease
        dalam hitungan puluhan detik (bukan `llm_queue_timeout + job_timeout` seperti v1).
        """
        return self.job_lease_seconds or max(30.0, 3 * self.heartbeat_interval)

    @property
    def slot_lease(self) -> float:
        return self.slot_lease_seconds or max(30.0, 3 * self.heartbeat_interval)

    @property
    def slots_per_instance(self) -> int:
        """Slot backend maksimum yang dipegang satu instance sekaligus (mode slot pool)."""
        return min(self.worker_concurrency, self.llm_max_concurrency)

    @property
    def registry_lease_seconds(self) -> float:
        return 3 * self.registry_interval

    @property
    def gatus_key(self) -> str:
        """Key external endpoint Gatus; `{worker_id}` diganti WORKER_ID (satu endpoint per instance)."""
        return self.gatus_external_key.replace("{worker_id}", self.worker_id)

    @property
    def telegram_enabled(self) -> bool:
        return bool(self.telegram_bot_token and self.telegram_chat_id)

    @property
    def gatus_enabled(self) -> bool:
        return bool(self.gatus_url and self.gatus_token)

    @cached_property
    def writes_file(self) -> bool:
        return self.output_mode in (OutputMode.FILE, OutputMode.BOTH)

    @cached_property
    def publishes_nats(self) -> bool:
        return self.output_mode in (OutputMode.NATS, OutputMode.BOTH)

    def nak_delay(self, attempt: int) -> float:
        attempt = max(1, attempt)
        return min(self.nats_nak_delay_max, self.nats_nak_delay_base * (2 ** (attempt - 1)))
