"""Menjalankan perintah: proses lokal (git) dan container sekali pakai (langkah job) lewat Docker CLI.

Container job:
* hanya me-mount workspace job itu sendiri, berjalan sebagai user non-root, tanpa capability,
  `no-new-privileges`, batas CPU/RAM/PID, dan jaringan khusus per job;
* Postgres sekali pakai (tmpfs) di jaringan yang sama, alias `db`;
* tidak pernah menerima secret runner (deploy key, token, NATS).
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import time
from collections import deque
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

from .config import RunnerSettings

log = logging.getLogger(__name__)

LABEL = "agent-runner.job"
DB_ALIAS = "db"
DB_NAME = "agent_test"
DB_USER = "runner"
DB_PASSWORD = "runner-test-only"
DATABASE_URL = f"postgres://{DB_USER}:{DB_PASSWORD}@{DB_ALIAS}:5432/{DB_NAME}"


class InfraError(RuntimeError):
    """Kegagalan lingkungan (Docker, jaringan, git) — job boleh diulang."""


@dataclass
class ProcResult:
    exit_code: int
    output: str
    duration_ms: int
    timed_out: bool = False


async def run_process(
    argv: Sequence[str],
    *,
    timeout: float,
    cwd: str | os.PathLike[str] | None = None,
    env: Mapping[str, str] | None = None,
    tail_bytes: int = 12 * 1024,
    on_timeout: Sequence[str] | None = None,
) -> ProcResult:
    """Jalankan proses, simpan `tail_bytes` terakhir dari stdout+stderr, bunuh bila melewati `timeout`."""
    started = time.monotonic()
    proc = await asyncio.create_subprocess_exec(
        *argv, cwd=cwd, env=dict(env) if env is not None else None,
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT, stdin=asyncio.subprocess.DEVNULL,
    )
    chunks: deque[bytes] = deque()
    size = 0

    async def pump() -> None:
        nonlocal size
        assert proc.stdout is not None
        while chunk := await proc.stdout.read(4096):
            chunks.append(chunk)
            size += len(chunk)
            while size - len(chunks[0]) >= tail_bytes and len(chunks) > 1:
                size -= len(chunks.popleft())

    timed_out = False
    try:
        await asyncio.wait_for(asyncio.gather(pump(), proc.wait()), timeout)
    except TimeoutError:
        timed_out = True
        if on_timeout:  # mis. `docker rm -f <container>`: membunuh klien docker saja tidak menghentikan container
            with contextlib.suppress(Exception):
                await run_process(on_timeout, timeout=30)
        with contextlib.suppress(ProcessLookupError):
            proc.kill()
        with contextlib.suppress(Exception):
            await asyncio.wait_for(proc.wait(), 10)
    except asyncio.CancelledError:
        if on_timeout:
            with contextlib.suppress(Exception):
                await asyncio.shield(run_process(on_timeout, timeout=30))
        with contextlib.suppress(ProcessLookupError):
            proc.kill()
        raise
    output = b"".join(chunks)[-tail_bytes:].decode("utf-8", errors="replace")
    code = 124 if timed_out else (proc.returncode if proc.returncode is not None else -1)
    return ProcResult(code, output, int((time.monotonic() - started) * 1000), timed_out)


class DockerSandbox:
    """Jaringan + Postgres + container langkah untuk satu job; `cleanup()` menghapus semuanya."""

    def __init__(self, settings: RunnerSettings, job_key: str) -> None:
        self.s = settings
        self.key = job_key  # aman untuk nama docker (huruf kecil, angka, '-')
        self.network = f"{settings.sandbox_network_prefix}-{job_key}"
        self.db_container = f"{self.network}-db"
        self._has_db = False

    async def _docker(self, *args: str, timeout: float = 120) -> ProcResult:
        try:
            return await run_process([self.s.docker_bin, *args], timeout=timeout, tail_bytes=4096)
        except FileNotFoundError as exc:
            raise InfraError(f"docker CLI tidak ditemukan: {exc}") from exc

    async def _must(self, *args: str, timeout: float = 120) -> ProcResult:
        res = await self._docker(*args, timeout=timeout)
        if res.exit_code != 0:
            raise InfraError(f"docker {args[0]} {args[1] if len(args) > 1 else ''} gagal: {res.output.strip()[-500:]}")
        return res

    async def setup(self, *, with_db: bool) -> None:
        await self._must("network", "create", "--label", f"{LABEL}={self.key}", self.network)
        if with_db:
            await self._must(
                "run", "-d", "--name", self.db_container, "--label", f"{LABEL}={self.key}",
                "--network", self.network, "--network-alias", DB_ALIAS,
                "--tmpfs", "/var/lib/postgresql/data", "--memory", "512m", "--pids-limit", "256",
                "-e", f"POSTGRES_DB={DB_NAME}", "-e", f"POSTGRES_USER={DB_USER}",
                "-e", f"POSTGRES_PASSWORD={DB_PASSWORD}",
                self.s.postgres_image, timeout=300,
            )
            self._has_db = True
            deadline = time.monotonic() + 90
            while time.monotonic() < deadline:
                res = await self._docker("exec", self.db_container, "pg_isready", "-U", DB_USER, "-d", DB_NAME,
                                         timeout=15)
                if res.exit_code == 0:
                    return
                await asyncio.sleep(1)
            raise InfraError("Postgres sandbox tidak siap dalam 90 detik")

    async def run_step(self, name: str, command: str, workspace: Path, timeout: float) -> ProcResult:
        container = f"{self.network}-{name}"
        env = ["-e", "CI=true", "-e", "HOME=/tmp", "-e", "npm_config_update_notifier=false"]
        if self._has_db:
            env += ["-e", f"DATABASE_URL={DATABASE_URL}"]
        argv = [
            self.s.docker_bin, "run", "--rm", "--name", container, "--label", f"{LABEL}={self.key}",
            "--network", self.network,
            "--cpus", str(self.s.sandbox_cpus), "--memory", self.s.sandbox_memory,
            "--pids-limit", str(self.s.sandbox_pids),
            "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
            "--user", self.s.sandbox_user,
            "--tmpfs", "/tmp:rw,exec,size=1g",
            "-v", f"{workspace}:/work", "-w", "/work",
            *env, self.s.node_image, "sh", "-c", command,
        ]
        return await run_process(
            argv, timeout=timeout, tail_bytes=self.s.log_tail_bytes,
            on_timeout=[self.s.docker_bin, "rm", "-f", container],
        )

    async def cleanup(self) -> None:
        await cleanup_label(self.s, f"{LABEL}={self.key}")


async def cleanup_label(settings: RunnerSettings, label: str) -> None:
    """Hapus container & jaringan berlabel tertentu (dipakai juga saat start untuk sisa crash)."""
    docker = settings.docker_bin
    with contextlib.suppress(Exception):
        ids = (await run_process([docker, "ps", "-aq", "--filter", f"label={label}"], timeout=30)).output.split()
        if ids:
            await run_process([docker, "rm", "-f", "-v", *ids], timeout=60)
    with contextlib.suppress(Exception):
        listed = await run_process([docker, "network", "ls", "-q", "--filter", f"label={label}"], timeout=30)
        nets = listed.output.split()
        if nets:
            await run_process([docker, "network", "rm", *nets], timeout=60)
