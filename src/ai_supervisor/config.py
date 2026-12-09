"""Konfigurasi Supervisor (env, sama gaya dengan worker). Nama bucket/stream default = milik ai-queue-worker."""

from __future__ import annotations

import json
import socket
from typing import Annotated

from pydantic import BaseModel, Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict

from ai_worker.routes import RouteTable


class BackendCheck(BaseModel):
    url: str = Field(pattern=r"^https?://")
    health_path: str = Field(default="/health", pattern=r"^/")


class SupervisorSettings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore",
                                      case_sensitive=False)

    supervisor_id: str = Field(default_factory=socket.gethostname, min_length=1, max_length=64)
    log_level: str = "INFO"

    # --- NATS (hanya baca, kecuali bucket milik Supervisor) ------------------------------
    nats_url: str = "nats://localhost:4222"
    nats_user: str | None = None
    nats_password: SecretStr | None = None
    nats_token: SecretStr | None = None
    nats_connect_timeout: float = Field(default=60.0, gt=0)
    nats_timeout: float = Field(default=5.0, gt=0)
    nats_stream: str = "AI_JOBS"
    nats_stream_subjects: Annotated[list[str], NoDecode] = Field(default_factory=lambda: ["jobs.ai.>"])
    nats_dlq_subject: str = "jobs.ai.dlq"
    nats_registry_bucket: str = "AI_WORKERS"
    nats_slots_bucket: str = "AI_LLM_SLOTS"
    nats_quota_bucket: str = "AI_CLOUD_QUOTA"
    events_stream: str = "AI_EVENTS"
    supervisor_bucket: str = "AI_SUPERVISOR"  # leader lease
    backends_bucket: str = "AI_BACKENDS"  # status backend untuk gateway (13.6)
    quota_tz: str = "Asia/Jakarta"

    routes_json: str | None = None  # sama dengan ROUTES_JSON worker
    backends_json: str = "{}"  # {backend_id: {"url": "...", "health_path": "/health"}}

    # --- siklus & ambang alert -----------------------------------------------------------
    supervisor_interval: float = Field(default=30.0, ge=5, le=600)
    backlog_threshold: int = Field(default=20, ge=1)
    backlog_minutes: float = Field(default=10.0, ge=0)
    dlq_alert_minutes: float = Field(default=30.0, ge=0)
    orphan_slot_seconds: float = Field(default=120.0, ge=0)
    backend_fail_threshold: int = Field(default=2, ge=1)
    backend_timeout: float = Field(default=5.0, gt=0)
    stream_fill_ratio: float = Field(default=0.8, gt=0, le=1)
    quota_alert_ratio: float = Field(default=0.8, gt=0, le=1)
    write_backends: bool = False  # tulis KV AI_BACKENDS (dipakai eskalasi on_down 13.6)
    supervisor_actions_enabled: bool = False  # 9-2: replay DLQ nyata (dry_run selalu boleh)

    # --- HTTP + metrics + Gatus ----------------------------------------------------------
    supervisor_api_key: SecretStr  # wajib (ADR 0001 §6): /v1/fleet memuat job_id
    http_host: str = "0.0.0.0"
    http_port: int = Field(default=8092, ge=1, le=65535)
    metrics_port: int = Field(default=9120, ge=0, le=65535)
    gatus_url: str | None = None
    gatus_token: SecretStr | None = None
    gatus_external_key: str = "vm-docker_ai-supervisor"

    @field_validator("nats_stream_subjects", mode="before")
    @classmethod
    def _split(cls, v: object) -> object:
        if isinstance(v, str):
            return [s.strip() for s in v.split(",") if s.strip()]
        return v

    @field_validator("log_level")
    @classmethod
    def _upper(cls, v: str) -> str:
        return v.upper()

    @model_validator(mode="after")
    def _check(self) -> SupervisorSettings:
        if not self.supervisor_api_key.get_secret_value().strip():
            raise ValueError("SUPERVISOR_API_KEY wajib diisi")
        if bool(self.gatus_url) != bool(self.gatus_token):
            raise ValueError("GATUS_URL dan GATUS_TOKEN harus diisi bersamaan")
        self.backends()  # validasi saat start
        self.route_table()
        return self

    def backends(self) -> dict[str, BackendCheck]:
        raw = json.loads(self.backends_json or "{}")
        if not isinstance(raw, dict):
            raise ValueError("BACKENDS_JSON harus objek {backend_id: {url, health_path}}")
        return {k: BackendCheck.model_validate(v) for k, v in raw.items()}

    def route_table(self) -> RouteTable | None:
        if not self.routes_json:
            return None
        return RouteTable.parse(self.routes_json, stream_subjects=self.nats_stream_subjects)

    @property
    def lease_seconds(self) -> float:
        return 3 * self.supervisor_interval
