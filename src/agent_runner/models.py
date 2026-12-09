"""Kontrak pesan agent-runner: `jobs.agent.run` → `jobs.agent.completed` (+ status di KV `AGENT_JOB_STATE`)."""

from __future__ import annotations

import json
import time
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator

from ai_worker.models import JOB_ID_PATTERN, CancelRequest

SCHEMA_VERSION = 1
REPO_PATTERN = r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$"
# commit SHA atau nama branch/tag yang aman: tidak diawali "-" (opsi git), tanpa spasi; ".." ditolak validator
REF_PATTERN = r"^[A-Za-z0-9_][A-Za-z0-9._/-]{0,199}$"
Task = Literal["check", "test", "audit"]


def utcnow() -> datetime:
    return datetime.now(UTC)


class InvalidRunJob(ValueError):
    pass


class RunJob(BaseModel):
    model_config = ConfigDict(extra="forbid")

    schema_version: Literal[1] = SCHEMA_VERSION
    job_id: str = Field(pattern=JOB_ID_PATTERN)
    repo: str = Field(pattern=REPO_PATTERN)
    ref: str = Field(default="main", pattern=REF_PATTERN)
    task: Task = "test"
    patch: str | None = None  # unified diff dari agent; diterapkan dengan `git apply`
    metadata: dict[str, Any] = Field(default_factory=dict)

    @field_validator("ref")
    @classmethod
    def _no_dotdot(cls, v: str) -> str:
        if ".." in v or v.endswith((".lock", "/")):
            raise ValueError("ref tidak valid")
        return v


def parse_run_job(data: bytes, *, max_patch_bytes: int) -> RunJob:
    if len(data) > max_patch_bytes + 64 * 1024:
        raise InvalidRunJob(f"payload terlalu besar ({len(data)} byte)")
    try:
        job = RunJob.model_validate(json.loads(data))
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise InvalidRunJob(f"bukan JSON yang valid: {exc}") from exc
    except ValidationError as exc:
        raise InvalidRunJob(exc.errors(include_url=False).__repr__()[:1000]) from exc
    if job.patch is not None and len(job.patch.encode()) > max_patch_bytes:
        raise InvalidRunJob(f"patch melebihi {max_patch_bytes} byte")
    return job


class StepResult(BaseModel):
    name: str
    command: str
    exit_code: int
    duration_ms: int
    timed_out: bool = False
    log_tail: str = ""


class RunResult(BaseModel):
    schema_version: Literal[1] = SCHEMA_VERSION
    job_id: str
    repo: str
    ref: str
    commit: str | None
    task: str
    passed: bool
    summary: str
    steps: list[StepResult]
    patch_applied: bool | None = None
    duration_ms: int
    attempt: int
    runner_id: str
    metadata: dict[str, Any] = Field(default_factory=dict)
    completed_at: datetime = Field(default_factory=utcnow)


class RunStatus(StrEnum):
    QUEUED = "queued"  # ditulis gateway saat menerima job
    RUNNING = "running"
    RETRY_WAIT = "retry_wait"
    COMPLETED = "completed"
    FAILED = "failed"  # kegagalan infra/permanen → DLQ (bukan "test merah")
    CANCELLED = "cancelled"  # dibatalkan (V4 8b-2): tanpa DLQ, tidak dijalankan ulang


class RunState(BaseModel):
    status: RunStatus
    runner_id: str
    attempts: int = 0
    lease_until: float = 0.0
    updated_at: datetime = Field(default_factory=utcnow)
    error: str | None = None
    result: RunResult | None = None
    cancel_requested: CancelRequest | None = None  # diisi pembatal saat job `running` (pemilik yang menghentikan)

    def lease_active(self, now: float | None = None) -> bool:
        return self.status == RunStatus.RUNNING and self.lease_until > (now or time.time())
