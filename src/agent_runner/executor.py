"""Satu job: workspace sekali pakai → git checkout → (patch) → langkah resep di sandbox → RunResult.

"Test merah" adalah HASIL yang sah (passed=false), bukan kegagalan job. Hanya kegagalan lingkungan
(Docker, jaringan, git fetch) yang dilempar sebagai InfraError agar diulang lalu ke DLQ.
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import logging
import os
import re
import shutil
import time
from dataclasses import dataclass
from pathlib import Path

from .config import RepoSpec, RunnerSettings
from .models import RunJob, RunResult, StepResult
from .sandbox import DockerSandbox, InfraError, run_process

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class Step:
    name: str
    command: str


# Resep didefinisikan di runner, BUKAN di repo: job hanya memilih nama task.
# `npm ci --ignore-scripts`: skrip lifecycle dependensi tidak dijalankan.
INSTALL = Step("install", "npm ci --ignore-scripts --no-audit --no-fund")
PROFILES: dict[str, dict[str, tuple[list[Step], bool]]] = {
    "node-postgres": {
        "check": ([INSTALL, Step("check", "npm run check --if-present")], False),
        "test": ([INSTALL, Step("check", "npm run check --if-present"), Step("test", "npm test")], True),
        "audit": ([INSTALL, Step("audit", "npm audit --omit=dev --audit-level=high")], False),
    },
}


class UnknownRepo(ValueError):
    pass


def job_key(job_id: str) -> str:
    """Nama aman untuk Docker/direktori: unik per job_id, huruf kecil."""
    slug = re.sub(r"[^a-z0-9-]", "-", job_id.lower())[:40].strip("-") or "job"
    return f"{slug}-{hashlib.sha256(job_id.encode()).hexdigest()[:8]}"


def summarize(steps: list[StepResult], passed: bool) -> str:
    counts: dict[str, int] = {}
    for st in steps:
        for key in ("pass", "fail"):
            m = re.findall(rf"^# {key} (\d+)$", st.log_tail, re.MULTILINE)
            if m:
                counts[key] = int(m[-1])
    tests = f" (test: {counts.get('pass', 0)} lulus, {counts.get('fail', 0)} gagal)" if counts else ""
    if passed:
        return f"semua langkah lulus{tests}"
    bad = next((st for st in steps if st.exit_code != 0), None)
    if bad is None:
        return f"tidak semua langkah dijalankan{tests}"
    why = "timeout" if bad.timed_out else f"exit {bad.exit_code}"
    return f"langkah '{bad.name}' gagal ({why}){tests}"


class Executor:
    def __init__(self, settings: RunnerSettings) -> None:
        self.s = settings

    def repo_spec(self, job: RunJob) -> RepoSpec:
        spec = self.s.repos.get(job.repo)
        if spec is None:
            raise UnknownRepo(f"repo '{job.repo}' tidak ada di daftar REPOS runner")
        if spec.profile not in PROFILES or job.task not in PROFILES[spec.profile]:
            raise UnknownRepo(f"task '{job.task}' tidak tersedia untuk profil '{spec.profile}'")
        return spec

    def _git_env(self) -> dict[str, str]:
        env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "GIT_TERMINAL_PROMPT": "0", "HOME": "/tmp"}
        if self.s.git_ssh_key:
            known = f"-o UserKnownHostsFile={self.s.git_known_hosts} -o StrictHostKeyChecking=yes" \
                if self.s.git_known_hosts else "-o StrictHostKeyChecking=accept-new"
            env["GIT_SSH_COMMAND"] = f"ssh -i {self.s.git_ssh_key} -o IdentitiesOnly=yes -o BatchMode=yes {known}"
        return env

    async def _git(self, ws: Path, *args: str, timeout: float = 180) -> str:
        res = await run_process(["git", "-c", "protocol.file.allow=always", *args], cwd=ws, env=self._git_env(),
                                timeout=timeout, tail_bytes=4096)
        if res.exit_code != 0:
            raise InfraError(f"git {args[0]} gagal: {res.output.strip()[-400:]}")
        return res.output.strip()

    async def checkout(self, ws: Path, spec: RepoSpec, ref: str) -> str:
        os.makedirs(ws)
        await self._git(ws, "init", "-q")
        await self._git(ws, "remote", "add", "origin", spec.url)
        await self._git(ws, "fetch", "-q", "--depth", "1", "origin", ref, timeout=300)
        await self._git(ws, "checkout", "-q", "--detach", "FETCH_HEAD")
        return await self._git(ws, "rev-parse", "HEAD")

    async def apply_patch(self, ws: Path, patch: str) -> StepResult:
        started = time.monotonic()
        patch_file = ws.parent / f"{ws.name}.patch"
        patch_file.write_text(patch if patch.endswith("\n") else patch + "\n")
        try:
            res = await run_process(["git", "apply", "--whitespace=nowarn", str(patch_file)], cwd=ws,
                                    env=self._git_env(), timeout=60, tail_bytes=4096)
        finally:
            patch_file.unlink(missing_ok=True)
        return StepResult(name="apply-patch", command="git apply", exit_code=res.exit_code,
                          duration_ms=int((time.monotonic() - started) * 1000), log_tail=res.output)

    async def run(self, job: RunJob, attempt: int) -> RunResult:
        spec = self.repo_spec(job)
        steps_def, needs_db = PROFILES[spec.profile][job.task]
        started = time.monotonic()
        deadline = started + self.s.job_timeout
        key = job_key(job.job_id)
        ws = self.s.work_dir / key / "repo"
        shutil.rmtree(ws.parent, ignore_errors=True)
        sandbox = DockerSandbox(self.s, key)
        steps: list[StepResult] = []
        commit: str | None = None
        patch_applied: bool | None = None
        try:
            commit = await self.checkout(ws, spec, job.ref)
            if job.patch:
                applied = await self.apply_patch(ws, job.patch)
                steps.append(applied)
                patch_applied = applied.exit_code == 0
            if patch_applied is not False:
                if os.geteuid() == 0:  # container job berjalan sebagai SANDBOX_USER
                    uid, gid = (int(x) for x in self.s.sandbox_user.split(":"))
                    for root, dirs, files in os.walk(ws.parent):
                        for name in [root, *[os.path.join(root, n) for n in dirs + files]]:
                            os.lchown(name, uid, gid)
                await sandbox.setup(with_db=needs_db)
                for step in steps_def:
                    remaining = deadline - time.monotonic()
                    if remaining <= 5:
                        steps.append(StepResult(name=step.name, command=step.command, exit_code=124, duration_ms=0,
                                                timed_out=True, log_tail="JOB_TIMEOUT habis sebelum langkah dimulai"))
                        break
                    res = await sandbox.run_step(step.name, step.command, ws, min(self.s.step_timeout, remaining))
                    steps.append(StepResult(name=step.name, command=step.command, exit_code=res.exit_code,
                                            duration_ms=res.duration_ms, timed_out=res.timed_out, log_tail=res.output))
                    if res.exit_code != 0:
                        break
        finally:
            with contextlib.suppress(Exception):
                await asyncio.shield(sandbox.cleanup())
            shutil.rmtree(ws.parent, ignore_errors=True)

        passed = bool(steps) and all(st.exit_code == 0 for st in steps) and patch_applied is not False \
            and len([s for s in steps if s.name != "apply-patch"]) == len(steps_def)
        return RunResult(
            job_id=job.job_id, repo=job.repo, ref=job.ref, commit=commit, task=job.task, passed=passed,
            summary=summarize(steps, passed), steps=steps, patch_applied=patch_applied,
            duration_ms=int((time.monotonic() - started) * 1000), attempt=attempt, runner_id=self.s.runner_id,
            metadata=job.metadata,
        )
