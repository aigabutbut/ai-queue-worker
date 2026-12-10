"""Helper E2E: menjalankan nats-server nyata, fake llama.cpp, dan worker sebagai subprocess."""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
from collections.abc import Callable
from pathlib import Path

HERE = Path(__file__).resolve().parent
PROJECT_SRC = HERE.parents[1] / "src"


def find_nats_server() -> str | None:
    """`NATS_SERVER_BIN` atau `nats-server` di PATH."""
    explicit = os.environ.get("NATS_SERVER_BIN")
    if explicit and Path(explicit).is_file():
        return explicit
    return shutil.which("nats-server")


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_port(port: int, timeout: float = 10) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        with socket.socket() as s:
            if s.connect_ex(("127.0.0.1", port)) == 0:
                return
        time.sleep(0.1)
    raise RuntimeError(f"port {port} tidak terbuka dalam {timeout}s")


async def wait_for(pred: Callable[[], bool], timeout: float, interval: float = 0.2) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if pred():
            return True
        await asyncio.sleep(interval)
    return pred()


class WorkerProc:
    def __init__(self, proc: subprocess.Popen, log_path: Path) -> None:
        self.proc = proc
        self.log_path = log_path

    @property
    def log(self) -> str:
        return self.log_path.read_text() if self.log_path.exists() else ""

    def log_records(self) -> list[dict]:
        return [json.loads(line) for line in self.log.splitlines() if line.strip()]

    async def wait_ready(self, timeout: float = 20, marker: str = "worker siap") -> bool:
        return await wait_for(lambda: marker in self.log or self.proc.poll() is not None, timeout) \
            and self.proc.poll() is None

    def terminate(self) -> None:
        if self.proc.poll() is None:
            self.proc.send_signal(signal.SIGTERM)

    async def wait_exit(self, timeout: float = 30) -> int:
        return await asyncio.to_thread(self.proc.wait, timeout)

    def kill(self) -> None:
        if self.proc.poll() is None:
            self.proc.kill()
            self.proc.wait(5)


COMPOSE_NATS = HERE.parents[1] / "docker-compose.nats.yml"
# Kata sandi uji untuk mode auth (min. 16 karakter, sesuai pemeriksaan start.sh).
NATS_PASSWORDS = {
    "NATS_ADMIN_PASSWORD": "e2e-admin-0123456789",
    "NATS_WORKER_PASSWORD": "e2e-worker-0123456789",
    "NATS_GATEWAY_PASSWORD": "e2e-gateway-0123456789",
    "NATS_RUNNER_PASSWORD": "e2e-runner-0123456789",
    "NATS_RUNNER_GATEWAY_PASSWORD": "e2e-runner-gw-0123456789",
    "NATS_SUPERVISOR_PASSWORD": "e2e-supervisor-0123456789",
    "NATS_ORCHESTRATOR_PASSWORD": "e2e-orchestrator-0123456789",
}


def render_nats_configs(dst: Path, port: int, http_port: int, store_dir: Path) -> Path:
    """Tulis start.sh + nats-open.conf + nats-auth.conf dari `configs.content` docker-compose.nats.yml.

    `$$` → `$` seperti interpolasi compose; port & store_dir diganti agar bisa jalan di mesin uji.
    """
    import yaml  # dependensi dev

    configs = yaml.safe_load(COMPOSE_NATS.read_text())["configs"]
    dst.mkdir(parents=True, exist_ok=True)
    for name, target in (("nats-start", "start.sh"), ("nats-open", "nats-open.conf"), ("nats-auth", "nats-auth.conf")):
        raw = configs[name]["content"]
        if "$" in raw.replace("$$", ""):
            raise ValueError(f"{name}: ada `$` tunggal yang akan diinterpolasi compose")
        text = raw.replace("$$", "$")
        if name != "nats-start":
            text = (text.replace("port: 4222", f"port: {port}").replace("http_port: 8222", f"http_port: {http_port}")
                    .replace('store_dir: "/data"', f'store_dir: "{store_dir}"'))
        (dst / target).write_text(text)
    return dst / "start.sh"


class Stack:
    def __init__(self, workdir: Path, nats_bin: str, llama_slots: int = 1) -> None:
        self.workdir = workdir
        self.llama_slots = llama_slots
        self.nats_bin = nats_bin
        self.nats_port = free_port()
        self.llama_port = free_port()
        self.metrics_port = free_port()
        self.gateway_port = free_port()
        self.nats_url = f"nats://127.0.0.1:{self.nats_port}"
        self._procs: list[subprocess.Popen] = []
        self.workers: list[WorkerProc] = []

    # --- infrastruktur -----------------------------------------------------
    def start(self) -> None:
        self.workdir.mkdir(parents=True, exist_ok=True)
        self._start_nats()
        self._spawn([sys.executable, "-I", str(HERE / "fake_llama.py"), str(self.llama_port),
                     str(self.llama_slots)], "llama.log")
        wait_port(self.nats_port)
        wait_port(self.llama_port)

    def _start_nats(self) -> None:
        self._spawn([self.nats_bin, "-js", "-sd", str(self.workdir / "jsdata"), "-a", "127.0.0.1",
                     "-p", str(self.nats_port)], "nats.log")

    @property
    def nats_log(self) -> str:
        path = self.workdir / "nats.log"
        return path.read_text() if path.exists() else ""


    def _spawn(self, cmd: list[str], log_name: str, env: dict | None = None) -> subprocess.Popen:
        with open(self.workdir / log_name, "w") as log:  # Popen menduplikasi fd-nya
            proc = subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT, env=env, cwd=self.workdir)
        self._procs.append(proc)
        return proc

    def stop(self) -> None:
        for w in self.workers:
            w.terminate()
        for p in reversed(self._procs):
            if p.poll() is None:
                p.send_signal(signal.SIGTERM)
        for p in self._procs:
            try:
                p.wait(15)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait(5)

    # --- worker ------------------------------------------------------------
    def worker_env(self, **overrides: str) -> dict[str, str]:
        env = {k: v for k, v in os.environ.items() if not k.startswith(("NATS_", "LLM_", "TELEGRAM_"))}
        env.update(
            PYTHONPATH=os.pathsep.join(filter(None, [str(PROJECT_SRC), os.environ.get("PYTHONPATH")])),
            WORKER_ID="e2e-worker",
            NATS_URL=self.nats_url,
            NATS_ENSURE_STREAM="true",
            NATS_CREATE_STREAM_IF_MISSING="true",
            NATS_ACK_WAIT="8",
            NATS_MAX_DELIVER="5",
            NATS_NAK_DELAY_BASE="0.5",
            NATS_NAK_DELAY_MAX="2",
            NATS_CONNECT_TIMEOUT="10",
            MAX_PROCESSING_ATTEMPTS="3",
            WORKER_CONCURRENCY="3",
            LLM_MAX_CONCURRENCY="2",
            LLM_BASE_URL=f"http://127.0.0.1:{self.llama_port}",
            LLM_MAX_RETRIES="1",
            LLM_BACKOFF_BASE="0.1",
            LLM_BACKOFF_MAX="0.2",
            LLM_HEALTH_INTERVAL="5",
            LLM_DOWN_POLL_INTERVAL="0.5",
            LLM_UNAVAILABLE_NAK_DELAY="1",
            JOB_TIMEOUT="20",
            OUTPUT_MODE="both",
            OUTPUT_DIR=str(self.results_dir),
            TELEGRAM_BOT_TOKEN="1:fake",
            TELEGRAM_CHAT_ID="42",
            TELEGRAM_API_BASE=f"http://127.0.0.1:{self.llama_port}",
            ALERT_FAILURE_THRESHOLD="3",
            GATUS_URL=f"http://127.0.0.1:{self.llama_port}",
            GATUS_TOKEN="gatus-e2e",
            GATUS_PUSH_INTERVAL="5",
            GATEWAY_PORT=str(self.gateway_port),
            GATEWAY_API_KEY="gw-e2e",
            METRICS_PORT=str(self.metrics_port),
            SHUTDOWN_TIMEOUT="20",
            ALIVE_FILE=str(self.workdir / "alive"),
            LOG_LEVEL="INFO",
        )
        env.update(overrides)
        return env

    def start_worker(self, name: str, **overrides: str) -> WorkerProc:
        log_name = f"{name}.log"
        proc = self._spawn([sys.executable, "-m", "ai_worker"], log_name, env=self.worker_env(**overrides))
        w = WorkerProc(proc, self.workdir / log_name)
        self.workers.append(w)
        return w

    def start_gateway(self, name: str = "gateway", **overrides: str) -> WorkerProc:
        log_name = f"{name}.log"
        proc = self._spawn([sys.executable, "-m", "ai_worker.gateway"], log_name, env=self.worker_env(**overrides))
        g = WorkerProc(proc, self.workdir / log_name)
        self.workers.append(g)
        return g

    def gateway(self, method: str, path: str, body: dict | None = None, key: str | None = "gw-e2e",
                timeout: float = 60) -> tuple[int, dict]:
        req = urllib.request.Request(f"http://127.0.0.1:{self.gateway_port}{path}", method=method,
                                     data=json.dumps(body).encode() if body is not None else None,
                                     headers={"Content-Type": "application/json",
                                              **({"X-API-Key": key} if key else {})})
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.status, json.load(r)
        except urllib.error.HTTPError as e:
            return e.code, json.loads(e.read() or b"{}")

    # --- observasi ---------------------------------------------------------
    @property
    def results_dir(self) -> Path:
        return self.workdir / "results"

    def llama_stats(self) -> dict:
        with urllib.request.urlopen(f"http://127.0.0.1:{self.llama_port}/stats", timeout=5) as r:
            return json.load(r)

    def llama_admin(self, action: str) -> None:
        req = urllib.request.Request(f"http://127.0.0.1:{self.llama_port}/admin/{action}", method="POST", data=b"")
        urllib.request.urlopen(req, timeout=5).close()

    def llama_reset_max(self) -> None:
        self.llama_admin("reset_max")

    def llama_calls(self, prompt: str) -> int:
        return self.llama_stats()["calls"].get(prompt, 0)

    def metrics(self) -> str:
        with urllib.request.urlopen(f"http://127.0.0.1:{self.metrics_port}/metrics", timeout=5) as r:
            return r.read().decode()


class AuthStack(Stack):
    """Stack dengan NATS dari docker-compose.nats.yml (start.sh, mode `auth` atau `open`)."""

    def __init__(self, workdir: Path, nats_bin: str, mode: str = "auth", **kw) -> None:
        super().__init__(workdir, nats_bin, **kw)
        self.mode = mode
        self.monitor_port = free_port()

    def _start_nats(self) -> None:
        conf_dir = self.workdir / "nats-conf"
        start = render_nats_configs(conf_dir, self.nats_port, self.monitor_port, self.workdir / "jsdata")
        env = {**os.environ, **NATS_PASSWORDS, "NATS_AUTH_MODE": self.mode, "NATS_CONF_DIR": str(conf_dir),
               "PATH": os.pathsep.join([str(Path(self.nats_bin).parent), os.environ.get("PATH", "")])}
        self._spawn(["/bin/sh", str(start)], "nats.log", env=env)

    def violations(self) -> list[str]:
        return [line for line in self.nats_log.splitlines() if "Violation" in line]
