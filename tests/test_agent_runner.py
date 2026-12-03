"""Uji agent-runner tanpa Docker: `docker` palsu menjalankan perintah langkah langsung di workspace."""

from __future__ import annotations

import json
import os
import stat
import subprocess
from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError

from agent_runner import executor as executor_mod
from agent_runner.config import RunnerSettings
from agent_runner.executor import Executor, Step, job_key, summarize
from agent_runner.models import InvalidRunJob, RunResult, RunState, RunStatus, StepResult, parse_run_job
from agent_runner.processor import RunProcessor, RunStateStore
from agent_runner.sandbox import InfraError, run_process
from ai_worker.dlq import DeadLetterPublisher
from conftest import FakeJS, FakeKV, FakeMsg

# --------------------------------------------------------------------------- fixtures

FAKE_DOCKER = r"""#!/bin/sh
# docker palsu: mencatat argumen; `run --rm ... -v WS:/work ... IMAGE sh -c CMD` → jalankan CMD di WS.
echo "$*" >> "$FAKE_DOCKER_LOG"
case "$1" in
  run)
    ws=""; prev=""
    for a in "$@"; do
      if [ "$prev" = "-v" ]; then ws="${a%%:/work}"; fi
      prev="$a"
    done
    if [ -n "$ws" ]; then
      eval "cmd=\${$#}"
      cd "$ws" && exec sh -c "$cmd"
    fi
    echo fake-container-id ;;
  exec) exit 0 ;;
  network) [ "$2" = "create" ] && [ -n "$FAKE_DOCKER_FAIL_NETWORK" ] && { echo "daemon down" >&2; exit 1; }; exit 0 ;;
  ps) exit 0 ;;
  *) exit 0 ;;
esac
"""


@pytest.fixture
def fake_docker(tmp_path, monkeypatch) -> Path:
    path = tmp_path / "docker"
    path.write_text(FAKE_DOCKER)
    path.chmod(path.stat().st_mode | stat.S_IEXEC)
    log = tmp_path / "docker.log"
    monkeypatch.setenv("FAKE_DOCKER_LOG", str(log))
    return path


def _git(cwd: Path, *args: str) -> str:
    return subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True, text=True,
                          env={**os.environ, "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@t",
                               "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@t"}).stdout.strip()


@pytest.fixture
def origin(tmp_path) -> Path:
    """Repo sumber berisi README + skrip test yang hasilnya bisa diatur lewat file."""
    src = tmp_path / "origin"
    src.mkdir()
    _git(src, "init", "-q", "-b", "main")
    (src / "README.md").write_text("halo\n")
    (src / "verdict").write_text("pass\n")
    _git(src, "add", ".")
    _git(src, "commit", "-q", "-m", "init")
    return src


@pytest.fixture
def shell_profile(monkeypatch):
    """Profil uji: perintah shell biasa, tanpa npm."""
    profile = {
        "test": ([Step("install", "test -f README.md && echo installed"),
                  Step("test", 'grep -q pass verdict && printf "# pass 3\\n# fail 0\\n" '
                               '|| { echo "# fail 1"; exit 1; }')],
                 True),
        "check": ([Step("check", "sleep 5")], False),
    }
    monkeypatch.setitem(executor_mod.PROFILES, "shell", profile)
    return profile


def make_settings(tmp_path: Path, docker: Path | None = None, **kw: Any) -> RunnerSettings:
    base: dict[str, Any] = {
        "runner_id": "runner-test",
        "work_dir": tmp_path / "work",
        "docker_bin": str(docker) if docker else "docker",
        "repos": {"acme/app": {"url": f"file://{tmp_path / 'origin'}", "profile": "shell"}},
        "metrics_port": 0,
        "nats_nak_delay": 1,
    }
    base.update(kw)
    return RunnerSettings(_env_file=None, **base)


def job(**kw: Any) -> dict[str, Any]:
    return {"job_id": "run-1", "repo": "acme/app", "ref": "main", "task": "test", **kw}


# --------------------------------------------------------------------------- models & config

def test_parse_valid_and_invalid_jobs():
    ok = parse_run_job(json.dumps(job(metadata={"pr": 7})).encode(), max_patch_bytes=1024)
    assert ok.task == "test" and ok.metadata == {"pr": 7}
    for bad in (job(ref="-upload-pack=evil"), job(ref="a..b"), job(repo="no-slash"), job(task="rm -rf /"),
                job(extra=1), job(job_id="bad id")):
        with pytest.raises(InvalidRunJob):
            parse_run_job(json.dumps(bad).encode(), max_patch_bytes=1024)
    with pytest.raises(InvalidRunJob, match="patch melebihi"):
        parse_run_job(json.dumps(job(patch="x" * 2048)).encode(), max_patch_bytes=1024)
    with pytest.raises(InvalidRunJob, match="JSON"):
        parse_run_job(b"{nope", max_patch_bytes=1024)


def test_settings_validation(tmp_path):
    s = RunnerSettings(_env_file=None, repos='{"a/b": {"url": "git@x:a/b.git"}}', nats_stream_subjects="a.>, b.>")
    assert s.repos["a/b"].profile == "node-postgres" and s.nats_stream_subjects == ["a.>", "b.>"]
    with pytest.raises(ValidationError, match="MAX_ATTEMPTS"):
        RunnerSettings(_env_file=None, max_attempts=6, nats_max_deliver=6)
    with pytest.raises(ValidationError, match="STEP_TIMEOUT"):
        RunnerSettings(_env_file=None, step_timeout=100, job_timeout=50)


def test_job_key_is_docker_safe_and_unique():
    a, b = job_key("N8N/Run 1"), job_key("n8n-run-1")
    assert a != b and all(c.isalnum() or c == "-" for c in a) and a == a.lower()


def test_summarize_reads_node_test_counts():
    steps = [StepResult(name="test", command="npm test", exit_code=0, duration_ms=1, log_tail="# pass 13\n# fail 0\n")]
    assert summarize(steps, True) == "semua langkah lulus (test: 13 lulus, 0 gagal)"
    steps[0].exit_code = 1
    assert summarize(steps, False).startswith("langkah 'test' gagal (exit 1)")


async def test_run_process_keeps_tail_and_times_out():
    res = await run_process(["sh", "-c", "seq 1 5000"], timeout=10, tail_bytes=100)
    assert res.exit_code == 0 and res.output.endswith("5000\n") and len(res.output) <= 100
    slow = await run_process(["sleep", "5"], timeout=0.3)
    assert slow.timed_out and slow.exit_code == 124


# --------------------------------------------------------------------------- executor

async def test_executor_passing_run(tmp_path, origin, fake_docker, shell_profile):
    s = make_settings(tmp_path, fake_docker)
    result = await Executor(s).run(parse_run_job(json.dumps(job()).encode(), max_patch_bytes=4096), attempt=1)
    assert result.passed, result
    assert [st.name for st in result.steps] == ["install", "test"]
    assert result.commit == _git(origin, "rev-parse", "HEAD")
    assert result.summary == "semua langkah lulus (test: 3 lulus, 0 gagal)"
    assert not any((tmp_path / "work").iterdir()), "workspace harus dihapus"
    calls = (tmp_path / "docker.log").read_text()
    assert "network create" in calls and "--cap-drop ALL" in calls and "--security-opt no-new-privileges" in calls
    assert "--network-alias db" in calls, "resep test memakai Postgres sandbox"
    assert "ps -aq --filter label=agent-runner.job=" in calls, "cleanup selalu dijalankan"


async def test_executor_failing_tests_is_a_result_not_an_error(tmp_path, origin, fake_docker, shell_profile):
    (origin / "verdict").write_text("fail\n")
    _git(origin, "commit", "-qam", "rusak")
    s = make_settings(tmp_path, fake_docker)
    result = await Executor(s).run(parse_run_job(json.dumps(job()).encode(), max_patch_bytes=4096), attempt=1)
    assert not result.passed and result.steps[-1].exit_code == 1
    assert result.summary.startswith("langkah 'test' gagal (exit 1)")


async def test_executor_applies_patch_from_agent(tmp_path, origin, fake_docker, shell_profile):
    (origin / "verdict").write_text("fail\n")
    _git(origin, "commit", "-qam", "rusak")
    patch = "--- a/verdict\n+++ b/verdict\n@@ -1 +1 @@\n-fail\n+pass\n"
    s = make_settings(tmp_path, fake_docker)
    result = await Executor(s).run(parse_run_job(json.dumps(job(patch=patch)).encode(), max_patch_bytes=4096), 1)
    assert result.passed and result.patch_applied is True
    assert result.steps[0].name == "apply-patch"


async def test_executor_rejected_patch_stops_before_running(tmp_path, origin, fake_docker, shell_profile):
    patch = "--- a/missing\n+++ b/missing\n@@ -1 +1 @@\n-x\n+y\n"
    s = make_settings(tmp_path, fake_docker)
    result = await Executor(s).run(parse_run_job(json.dumps(job(patch=patch)).encode(), max_patch_bytes=4096), 1)
    assert not result.passed and result.patch_applied is False
    assert [st.name for st in result.steps] == ["apply-patch"]
    assert "network create" not in (tmp_path / "docker.log").read_text() if (tmp_path / "docker.log").exists() else True


async def test_executor_step_timeout(tmp_path, origin, fake_docker, shell_profile):
    s = make_settings(tmp_path, fake_docker, step_timeout=0.5, job_timeout=30)
    result = await Executor(s).run(parse_run_job(json.dumps(job(task="check")).encode(), max_patch_bytes=4096), 1)
    assert not result.passed and result.steps[0].timed_out and result.steps[0].exit_code == 124
    assert "rm -f agentjob-" in (tmp_path / "docker.log").read_text(), "container dihentikan saat timeout"


async def test_executor_infra_errors(tmp_path, origin, fake_docker, shell_profile, monkeypatch):
    s = make_settings(tmp_path, fake_docker)
    with pytest.raises(InfraError, match="git fetch"):
        await Executor(s).run(parse_run_job(json.dumps(job(ref="tidak-ada")).encode(), max_patch_bytes=4096), 1)
    monkeypatch.setenv("FAKE_DOCKER_FAIL_NETWORK", "1")
    with pytest.raises(InfraError, match="docker network"):
        await Executor(s).run(parse_run_job(json.dumps(job()).encode(), max_patch_bytes=4096), 1)
    assert not any((tmp_path / "work").iterdir())


# --------------------------------------------------------------------------- processor

class FakeExecutor:
    def __init__(self, s: RunnerSettings, *outcomes: Any) -> None:
        self.real = Executor(s)
        self.outcomes = list(outcomes)
        self.calls = 0

    def repo_spec(self, job):
        return self.real.repo_spec(job)

    async def run(self, job, attempt):
        self.calls += 1
        out = self.outcomes.pop(0)
        if isinstance(out, Exception):
            raise out
        return RunResult(job_id=job.job_id, repo=job.repo, ref=job.ref, commit="abc", task=job.task, passed=out,
                         summary="ok" if out else "merah", steps=[], duration_ms=5, attempt=attempt,
                         runner_id="runner-test", metadata=job.metadata)


class Alerts:
    def __init__(self):
        self.failures, self.successes, self.notes = [], 0, []

    def record_failure(self, job_id, reason):
        self.failures.append(reason)

    def record_success(self):
        self.successes += 1

    def notify(self, key, text, *, bypass_cooldown=False):
        self.notes.append(key)


def make_processor(tmp_path, *outcomes, js=None, **kw):
    kw.setdefault("repos", {"acme/app": {"url": "file:///dev/null", "profile": "node-postgres"}})
    s = make_settings(tmp_path, **kw)
    js = js or FakeJS()
    kv = FakeKV()
    ex = FakeExecutor(s, *outcomes)
    alerts = Alerts()
    p = RunProcessor(s, store=RunStateStore(kv), js=js, executor=ex,
                     dlq=DeadLetterPublisher(js, s.nats_dlq_subject, 1), alerter=alerts)
    return p, js, kv, ex, alerts


async def test_processor_stores_publishes_and_acks(tmp_path):
    p, js, kv, _ex, alerts = make_processor(tmp_path, False)
    msg = FakeMsg(job(metadata={"pr": 3}), subject="jobs.agent.run")
    await p.handle(msg)
    assert msg.actions == [("ack", None)]
    out = js.on("jobs.agent.completed")[0]
    assert out["passed"] is False and out["metadata"] == {"pr": 3}, "test merah tetap hasil yang sah"
    assert js.published[0][2] == {"Nats-Msg-Id": "run-result-run-1"}
    state = RunState.model_validate_json((await kv.get("run-1")).value)
    assert state.status == RunStatus.COMPLETED and state.result.summary == "merah"
    assert alerts.successes == 1 and alerts.failures == []


async def test_processor_duplicate_replays_result_without_running(tmp_path):
    p, js, _kv, ex, _ = make_processor(tmp_path, True)
    await p.handle(FakeMsg(job(), subject="jobs.agent.run"))
    dup = FakeMsg(job(), num_delivered=2, subject="jobs.agent.run")
    await p.handle(dup)
    assert ex.calls == 1 and dup.actions == [("ack", None)]
    assert len(js.on("jobs.agent.completed")) == 2


async def test_processor_infra_error_retries_then_dead_letters(tmp_path):
    p, js, kv, _ex, alerts = make_processor(tmp_path, InfraError("docker down"), InfraError("docker down"))
    first = FakeMsg(job(), subject="jobs.agent.run", num_delivered=1)
    await p.handle(first)
    assert first.actions == [("nak", 1)]
    assert RunState.model_validate_json((await kv.get("run-1")).value).status == RunStatus.RETRY_WAIT
    second = FakeMsg(job(), subject="jobs.agent.run", num_delivered=2, stream_seq=9)
    await p.handle(second)
    assert second.final == "term"
    letter = js.on("jobs.agent.dlq")[0]
    assert letter["reason"] == "infra_error" and letter["attempts"] == 2 and letter["worker_id"] == "runner-test"
    assert RunState.model_validate_json((await kv.get("run-1")).value).status == RunStatus.FAILED
    assert alerts.failures == ["infra_error", "infra_error"]


async def test_processor_invalid_or_unknown_repo_goes_to_dlq(tmp_path):
    p, js, _, ex, _ = make_processor(tmp_path)
    bad = FakeMsg(b"not json", subject="jobs.agent.run")
    await p.handle(bad)
    unknown = FakeMsg(job(job_id="run-2", repo="evil/repo"), subject="jobs.agent.run")
    await p.handle(unknown)
    assert bad.final == "term" and unknown.final == "term" and ex.calls == 0
    reasons = [d["reason"] for d in js.on("jobs.agent.dlq")]
    assert reasons == ["invalid_job", "invalid_job"]
    assert "tidak ada di daftar REPOS" in js.on("jobs.agent.dlq")[1]["error"]


async def test_processor_dlq_publish_failure_naks(tmp_path):
    p, _js, *_ = make_processor(tmp_path, js=FakeJS(fail_subjects={"jobs.agent.dlq"}))
    msg = FakeMsg(b"not json", subject="jobs.agent.run")
    await p.handle(msg)
    assert msg.final == "nak"


# --------------------------------------------------------------------------- gateway

@pytest.fixture
async def rgw(tmp_path):
    from aiohttp.test_utils import TestClient, TestServer

    from agent_runner.gateway import RunnerGateway

    s = make_settings(tmp_path, repos={"acme/app": {"url": "file:///dev/null", "profile": "node-postgres"}},
                      gateway_api_key="kunci", gateway_max_wait=3)
    kv, js = FakeKV(), FakeJS()
    store = RunStateStore(kv)
    client = TestClient(TestServer(RunnerGateway(s, store, js).app()))
    await client.start_server()
    yield client, store, js
    await client.close()


KEY = {"X-API-Key": "kunci"}


async def test_gateway_auth_and_validation(rgw):
    client, _, js = rgw
    assert (await client.post("/v1/runs", json=job())).status == 401
    assert (await client.get("/healthz")).status == 200
    bad = await client.post("/v1/runs", json=job(repo="evil/repo"), headers=KEY)
    assert bad.status == 400 and "tidak ada di daftar REPOS" in (await bad.json())["error"]
    assert (await client.post("/v1/runs", json=job(ref="-x"), headers=KEY)).status == 400
    assert js.published == []


async def test_gateway_submit_queues_publishes_and_dedups(rgw):
    client, store, js = rgw
    resp = await client.post("/v1/runs", json={"repo": "acme/app", "task": "check"}, headers=KEY)
    body = await resp.json()
    assert resp.status == 202 and body["status"] == "queued" and body["job_id"].startswith("run-")
    subject, payload, headers = js.published[0]
    assert subject == "jobs.agent.run" and headers == {"Nats-Msg-Id": f"run-{body['job_id']}"}
    assert json.loads(payload)["task"] == "check"
    # job yang sudah selesai: POST ulang tidak publish lagi dan langsung mengembalikan hasil
    result = RunResult(job_id="run-1", repo="acme/app", ref="main", commit="abc", task="test", passed=True,
                       summary="ok", steps=[], duration_ms=1, attempt=1, runner_id="r")
    await store.put("run-1", RunState(status=RunStatus.COMPLETED, runner_id="r", attempts=1, result=result))
    done = await client.post("/v1/runs?wait=2", json=job(), headers=KEY)
    assert done.status == 200 and (await done.json())["result"]["summary"] == "ok"
    assert len(js.published) == 1


async def test_gateway_get_waits_and_404(rgw):
    import asyncio

    client, store, _ = rgw
    assert (await client.get("/v1/runs/tidak-ada", headers=KEY)).status == 404
    await client.post("/v1/runs", json=job(), headers=KEY)
    pending = await client.get("/v1/runs/run-1?wait=0", headers=KEY)
    assert pending.status == 202 and (await pending.json())["status"] == "queued"

    async def finish():
        await asyncio.sleep(0.5)
        result = RunResult(job_id="run-1", repo="acme/app", ref="main", commit="abc", task="test", passed=False,
                           summary="merah", steps=[], duration_ms=1, attempt=1, runner_id="r")
        await store.put("run-1", RunState(status=RunStatus.COMPLETED, runner_id="r", attempts=1, result=result))

    task = asyncio.create_task(finish())
    waited = await client.get("/v1/runs/run-1?wait=3", headers=KEY)
    await task
    body = await waited.json()
    assert waited.status == 200 and body["result"]["passed"] is False
