"""Konfigurasi agent-runner (pydantic-settings, `.env`)."""

from __future__ import annotations

import json
import socket
from pathlib import Path
from typing import Annotated, Any

from pydantic import BaseModel, Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict


class RepoSpec(BaseModel):
    """Repo yang boleh dijalankan runner. Job hanya menyebut nama repo; URL & resep dari sini."""

    url: str  # git@github.com:owner/name.git, https://..., atau file:///... (test)
    profile: str = "node-postgres"


class RunnerSettings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    runner_id: str = Field(default_factory=lambda: f"agent-runner-{socket.gethostname()}")

    # --- NATS (stream & KV milik runner sendiri; dibuat bila belum ada) ------------------
    nats_url: str = "nats://localhost:4222"
    nats_user: str | None = None
    nats_password: SecretStr | None = None
    nats_token: SecretStr | None = None
    nats_stream: str = "AGENT_JOBS"
    nats_stream_subjects: Annotated[list[str], NoDecode] = Field(default_factory=lambda: ["jobs.agent.>"])
    nats_subject: str = "jobs.agent.run"
    nats_durable: str = "agent-runner"
    nats_completed_subject: str = "jobs.agent.completed"
    nats_dlq_subject: str = "jobs.agent.dlq"
    nats_kv_bucket: str = "AGENT_JOB_STATE"
    nats_kv_ttl_seconds: int = Field(default=30 * 24 * 3600, ge=0)
    nats_ack_wait: float = Field(default=60.0, ge=10)
    nats_max_deliver: int = Field(default=6, ge=2)
    nats_connect_timeout: float = Field(default=60.0, gt=0)
    nats_publish_timeout: float = Field(default=5.0, gt=0)
    nats_nak_delay: float = Field(default=30.0, ge=0)
    # Event job `ai.events.job.<status>` (V4 8a-2, ADR 0001 §2). Mati = perilaku V3. Best-effort.
    events_enabled: bool = False
    events_create_stream: bool = False  # buat stream AI_EVENTS saat start bila belum ada
    events_stream: str = "AI_EVENTS"
    # Cancel job (V4 8b-2, ADR 0001 §5). Mati = gateway menolak DELETE, runner tidak mendengar sinyal/polling.
    cancel_enabled: bool = False
    nats_cancel_subject: str = "ai.control.cancel"
    cancel_poll_interval: float | None = Field(default=None, gt=0)  # cek KV saat job jalan; None = ack_wait/4

    # --- eksekusi ------------------------------------------------------------------------
    max_attempts: int = Field(default=2, ge=1)  # percobaan untuk kegagalan INFRA (bukan test merah)
    concurrency: int = Field(default=1, ge=1, le=8)
    work_dir: Path = Path("/var/lib/agent-runner/work")
    job_timeout: float = Field(default=1200.0, gt=0)  # total satu job
    step_timeout: float = Field(default=900.0, gt=0)  # satu langkah (npm ci / npm test)
    max_patch_bytes: int = Field(default=512 * 1024, ge=1024)
    log_tail_bytes: int = Field(default=12 * 1024, ge=1024)
    repos: Annotated[dict[str, RepoSpec], NoDecode] = Field(default_factory=dict)
    git_ssh_key: Path | None = None  # deploy key read-only
    git_known_hosts: Path | None = None

    # --- sandbox (container job) -----------------------------------------------------------
    docker_bin: str = "docker"
    sandbox_network_prefix: str = "agentjob"
    sandbox_cpus: float = Field(default=1.5, gt=0)
    sandbox_memory: str = "2g"
    sandbox_pids: int = Field(default=512, ge=64)
    sandbox_user: str = "1000:1000"
    node_image: str = "node:22-alpine"
    postgres_image: str = "postgres:17-alpine"

    # --- HTTP gateway (n8n / klien tanpa NATS) ----------------------------------------------
    gateway_host: str = "0.0.0.0"
    gateway_port: int = Field(default=8089, ge=1, le=65535)
    gateway_api_key: SecretStr | None = None
    gateway_max_wait: float = Field(default=1500.0, ge=0)

    # --- observability -----------------------------------------------------------------------
    metrics_port: int = Field(default=9109, ge=0, le=65535)
    gatus_url: str | None = None
    gatus_external_key: str = "vm-sandbox_agent-runner"
    gatus_token: SecretStr | None = None
    gatus_push_interval: float = Field(default=60.0, gt=0)
    alert_failure_threshold: int = Field(default=2, ge=1)  # kegagalan INFRA beruntun sebelum Gatus merah
    shutdown_timeout: float = Field(default=30.0, ge=0)
    alive_file: Path = Path("/tmp/agent-runner.alive")
    log_level: str = "INFO"

    @field_validator("nats_stream_subjects", mode="before")
    @classmethod
    def _split(cls, v: Any) -> Any:
        return [s.strip() for s in v.split(",") if s.strip()] if isinstance(v, str) else v

    @field_validator("repos", mode="before")
    @classmethod
    def _repos(cls, v: Any) -> Any:
        return json.loads(v) if isinstance(v, str) and v.strip() else (v or {})

    @model_validator(mode="after")
    def _check(self) -> RunnerSettings:
        if self.max_attempts >= self.nats_max_deliver:
            raise ValueError("MAX_ATTEMPTS harus < NATS_MAX_DELIVER agar runner sempat menaruh job ke DLQ")
        if self.step_timeout > self.job_timeout:
            raise ValueError("STEP_TIMEOUT tidak boleh lebih besar dari JOB_TIMEOUT")
        if bool(self.gatus_url) != bool(self.gatus_token):
            raise ValueError("GATUS_URL dan GATUS_TOKEN harus diisi bersamaan")
        return self

    @property
    def gatus_enabled(self) -> bool:
        return bool(self.gatus_url and self.gatus_token)

    @property
    def heartbeat_interval(self) -> float:
        return self.nats_ack_wait / 4

    @property
    def cancel_poll_seconds(self) -> float:
        return self.cancel_poll_interval or self.heartbeat_interval

    @property
    def lease_seconds(self) -> float:
        return self.job_timeout + 120
