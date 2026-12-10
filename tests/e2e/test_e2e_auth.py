"""E2E Langkah 7b: NATS dengan config dari docker-compose.nats.yml (mode auth, satu user per service).

Membuktikan: anonim & kata sandi salah ditolak; worker, gateway, agent-runner, dan gateway-nya jalan dengan user
masing-masing TANPA satu pun pelanggaran izin di log NATS; publish/operasi di luar izin ditolak; admin bebas;
mode open menerima klien yang sudah membawa kredensial (urutan rollout aman). Jalankan: pytest -m e2e
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import subprocess
import sys
import urllib.error
import urllib.request
from collections.abc import AsyncIterator
from pathlib import Path

import nats
import pytest
import pytest_asyncio

from ai_common.events import ensure_events_stream
from e2e_stack import NATS_PASSWORDS, PROJECT_SRC, AuthStack, WorkerProc, find_nats_server, free_port, wait_for

NATS_BIN = find_nats_server()
SCRIPTS = Path(__file__).resolve().parents[2] / "scripts"
ROUTES = {"general": {"subject": "jobs.ai.process", "backend_id": "b1", "data_class": "normal",
                      # Langkah 13.4: inference lokal > 2 dtk → dioper ke cloud-analysis (job ber-routing saja).
                      "escalate": {"to_kind": "cloud-analysis", "after_s": 2, "on": ["timeout", "length"]}},
          "analysis": {"subject": "jobs.ai.kind.analysis", "backend_id": "b1"},
          # Langkah 13.5: rute cloud ber-kuota 1/hari (backend = fake llama yang sama).
          "cloud-analysis": {"subject": "jobs.ai.cloud.analysis", "backend_id": "cloud-b", "provider": "cloud",
                             "data_class": "normal", "cloud_quota": {"per_day": 2}}}
RUNNER_KEY = "runner-e2e"
CLOUD_KEY = "cloud-e2e"

pytestmark = [
    pytest.mark.e2e,
    pytest.mark.asyncio(loop_scope="module"),
    pytest.mark.skipif(NATS_BIN is None, reason="nats-server tidak ditemukan (set NATS_SERVER_BIN)"),
]

CREDS = {
    "admin": ("aiq-admin", NATS_PASSWORDS["NATS_ADMIN_PASSWORD"]),
    "worker": ("aiq-worker", NATS_PASSWORDS["NATS_WORKER_PASSWORD"]),
    "gateway": ("aiq-gateway", NATS_PASSWORDS["NATS_GATEWAY_PASSWORD"]),
    "runner": ("agent-runner", NATS_PASSWORDS["NATS_RUNNER_PASSWORD"]),
    "runner_gw": ("agent-gateway", NATS_PASSWORDS["NATS_RUNNER_GATEWAY_PASSWORD"]),
    "supervisor": ("aiq-supervisor", NATS_PASSWORDS["NATS_SUPERVISOR_PASSWORD"]),
    "orchestrator": ("aiq-orchestrator", NATS_PASSWORDS["NATS_ORCHESTRATOR_PASSWORD"]),
}
SUPERVISOR_KEY = "supervisor-e2e"


def login(role: str) -> dict[str, str]:
    user, pw = CREDS[role]
    return {"NATS_USER": user, "NATS_PASSWORD": pw}


@pytest.fixture(scope="module")
def stack(tmp_path_factory) -> AuthStack:
    s = AuthStack(tmp_path_factory.mktemp("e2e-auth"), NATS_BIN)  # type: ignore[arg-type]
    s.start()
    assert "nats: mode auth" in s.nats_log, s.nats_log
    yield s
    s.stop()


async def connect(stack: AuthStack, role: str | None, errors: list[str] | None = None) -> nats.NATS:
    async def on_error(exc: Exception) -> None:
        if errors is not None:
            errors.append(str(exc))
    opts: dict[str, str] = {}
    if role:
        user, pw = CREDS[role]
        opts = {"user": user, "password": pw}
    return await nats.connect(stack.nats_url, allow_reconnect=False, connect_timeout=3, error_cb=on_error,
                              **opts)


def runner_call(port: int, method: str, path: str, body: dict | None = None) -> tuple[int, dict]:
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(f"http://127.0.0.1:{port}{path}", method=method, data=data,
                                 headers={"Content-Type": "application/json", "X-API-Key": RUNNER_KEY})
    try:
        with urllib.request.urlopen(req, timeout=90) as resp:
            return resp.status, json.load(resp)
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"{}")


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def services(stack: AuthStack) -> AsyncIterator[dict[str, WorkerProc]]:
    """Worker (2 rute, slot pool) + gateway ai-queue-worker, runner + gateway agent-runner, masing-masing user-nya."""
    procs: dict[str, WorkerProc] = {}
    admin = await connect(stack, "admin")  # stream event dibuat admin (worker/runner hanya publish, ADR 0001 §2)
    await ensure_events_stream(admin.jetstream())
    await admin.close()
    common = {"ROUTES_JSON": json.dumps(ROUTES), "BACKEND_ID": "b1", "SLOT_POOL_ENABLED": "true",
              "LLM_CANCEL_VERIFIED": "true", "EVENTS_ENABLED": "true", "CANCEL_ENABLED": "true",
              "KV_MAX_RESULT_BYTES": "1024"}  # hasil besar → stream, dibaca gateway lewat MSG.GET
    procs["worker"] = stack.start_worker("auth-worker", WORKER_ID="auth-general", **common, **login("worker"))
    procs["route"] = stack.start_worker(
        "auth-route", WORKER_ID="auth-analysis", WORKER_ROUTE="analysis", NATS_SUBJECT="jobs.ai.kind.analysis",
        NATS_DURABLE="auth-analysis", METRICS_PORT=str(free_port()), ALIVE_FILE=str(stack.workdir / "route.alive"),
        **common, **login("worker"))
    assert await procs["worker"].wait_ready(), procs["worker"].log
    assert await procs["route"].wait_ready(), procs["route"].log
    procs["cloud"] = stack.start_worker(
        "auth-cloud", **{**common, "BACKEND_ID": "cloud-b", "SLOT_POOL_ENABLED": "false"}, WORKER_ID="auth-cloud",
        WORKER_ROUTE="cloud-analysis", NATS_SUBJECT="jobs.ai.cloud.analysis", NATS_DURABLE="auth-cloud",
        LLM_PROVIDER="cloud", METRICS_PORT=str(free_port()), ALIVE_FILE=str(stack.workdir / "cloud.alive"),
        **login("worker"))
    assert await procs["cloud"].wait_ready(), procs["cloud"].log
    clients = {"e2e-cloud": {"key_sha256": hashlib.sha256(CLOUD_KEY.encode()).hexdigest(),
                             "kinds": ["cloud-analysis"]}}
    procs["gateway"] = stack.start_gateway("auth-gateway", **common, GATEWAY_CLIENTS_JSON=json.dumps(clients),
                                           **login("gateway"))
    assert await procs["gateway"].wait_ready(marker="gateway siap"), procs["gateway"].log

    runner_gw_port = free_port()
    base = {k: v for k, v in os.environ.items() if not k.startswith(("NATS_", "GATEWAY_"))}
    base.update(
        PYTHONPATH=os.pathsep.join(filter(None, [str(PROJECT_SRC), os.environ.get("PYTHONPATH")])),
        NATS_URL=stack.nats_url, RUNNER_ID="auth-runner", WORK_DIR=str(stack.workdir / "runner-work"),
        DOCKER_BIN="/bin/false", REPOS=json.dumps({"demo/repo": {"url": f"file://{stack.workdir}/tidak-ada.git"}}),
        MAX_ATTEMPTS="1", NATS_MAX_DELIVER="3", NATS_ACK_WAIT="10", NATS_NAK_DELAY="1", JOB_TIMEOUT="60",
        STEP_TIMEOUT="30", METRICS_PORT="0", ALIVE_FILE=str(stack.workdir / "runner.alive"), SHUTDOWN_TIMEOUT="5",
        GATEWAY_PORT=str(runner_gw_port), GATEWAY_API_KEY=RUNNER_KEY, NATS_CONNECT_TIMEOUT="10",
        EVENTS_ENABLED="true", CANCEL_ENABLED="true")
    for name, module, marker in (("runner", "agent_runner", "agent-runner siap"),
                                 ("runner_gw", "agent_runner.gateway", "gateway runner siap")):
        proc = stack._spawn([sys.executable, "-m", module], f"auth-{name}.log", env={**base, **login(name)})
        procs[name] = WorkerProc(proc, stack.workdir / f"auth-{name}.log")
        assert await procs[name].wait_ready(marker=marker), procs[name].log
    procs["runner_gw"].port = runner_gw_port  # type: ignore[attr-defined]
    # V4 Langkah 9: Supervisor read-only; rute `kosong` sengaja tanpa worker → alert route_no_instance.
    sup_port = free_port()
    sup_routes = {**ROUTES, "kosong": {"subject": "jobs.ai.kind.kosong", "backend_id": "b1"}}
    sup_env = {**base, "SUPERVISOR_ID": "auth-sup", "ROUTES_JSON": json.dumps(sup_routes),
               "SUPERVISOR_API_KEY": SUPERVISOR_KEY, "HTTP_PORT": str(sup_port), "METRICS_PORT": "0",
               "SUPERVISOR_INTERVAL": "5", "WRITE_BACKENDS": "true", "SUPERVISOR_ACTIONS_ENABLED": "true",
               "BACKENDS_JSON": json.dumps({"b1": {"url": f"http://127.0.0.1:{stack.llama_port}"}}),
               **login("supervisor")}
    proc = stack._spawn([sys.executable, "-m", "ai_supervisor"], "auth-supervisor.log", env=sup_env)
    procs["supervisor"] = WorkerProc(proc, stack.workdir / "auth-supervisor.log")
    assert await procs["supervisor"].wait_ready(marker="supervisor siap"), procs["supervisor"].log
    procs["supervisor"].port = sup_port  # type: ignore[attr-defined]
    yield procs
    for p in procs.values():
        p.terminate()


async def test_anonymous_and_wrong_password_rejected(stack: AuthStack) -> None:
    for kw in ({}, {"user": "aiq-worker", "password": "salah-salah-salah-salah"}):
        with pytest.raises(Exception, match=r"(?i)authorization"):
            await nats.connect(stack.nats_url, allow_reconnect=False, connect_timeout=3, max_reconnect_attempts=0,
                               **kw)


async def test_services_run_with_own_users_without_violations(stack: AuthStack, services) -> None:
    # ai-queue-worker: rute default + analysis, hasil besar lewat stream, job rusak → DLQ.
    status, body = await asyncio.to_thread(stack.gateway, "POST", "/v1/jobs?wait=30",
                                           {"job_id": "auth-chat-1", "prompt": "halo " * 400})
    assert status == 200 and body["status"] == "completed", body
    assert body["result"]["worker_id"] == "auth-general"
    status, body = await asyncio.to_thread(stack.gateway, "POST", "/v1/jobs?wait=30",
                                           {"schema_version": 2, "job_id": "auth-an-1", "prompt": "analisis",
                                            "kind": "analysis"})
    assert status == 200 and body["result"]["worker_id"] == "auth-analysis", body
    status, body = await asyncio.to_thread(stack.gateway, "GET", "/v1/jobs/auth-chat-1")
    assert status == 200 and body["result"]["output"], body

    admin = await connect(stack, "admin")
    dlq: list[dict] = []

    async def on_dlq(msg) -> None:
        dlq.append(json.loads(msg.data))
    await admin.subscribe("jobs.ai.dlq", cb=on_dlq)
    await admin.jetstream().publish("jobs.ai.process", b"{bukan json")
    assert await wait_for(lambda: len(dlq) == 1, 20), services["worker"].log

    # agent-runner: run masuk lewat gateway-nya, runner memprosesnya (repo tidak ada → gagal) sampai status akhir.
    port = services["runner_gw"].port
    status, body = await asyncio.to_thread(runner_call, port, "POST", "/v1/runs",
                                           {"job_id": "auth-run-1", "repo": "demo/repo"})
    assert status in (200, 202), body
    status, body = await asyncio.to_thread(runner_call, port, "GET", "/v1/runs/auth-run-1?wait=60")
    assert body.get("status") in ("completed", "failed"), (body, services["runner"].log)

    # V4 8a-2: event job terbit ke AI_EVENTS dengan user masing-masing (tanpa pelanggaran izin).
    def seen(job_id: str) -> list[str]:
        return [e["status"] for e in events if e["job_id"] == job_id]
    events: list[dict] = []
    sub = await admin.jetstream().subscribe("ai.events.job.>", stream="AI_EVENTS", ordered_consumer=True)

    async def drain() -> bool:
        while True:
            try:
                msg = await sub.next_msg(timeout=0.5)
            except TimeoutError:
                break
            events.append(json.loads(msg.data))
        return "completed" in seen("auth-chat-1") and seen("auth-run-1")[-1:] in (["completed"], ["failed"])
    for _ in range(20):
        if await drain():
            break
    assert seen("auth-chat-1") == ["started", "completed"], events
    assert seen("auth-run-1")[0] == "started", events
    chat = [e for e in events if e["job_id"] == "auth-chat-1"]
    assert {e["source"] for e in chat} == {"ai_worker"} and chat[1]["worker_id"] == "auth-general", chat
    await sub.unsubscribe()
    await admin.close()

    assert stack.violations() == [], "\n".join(stack.violations())


async def test_cloud_quota_and_escalation_with_own_users(stack: AuthStack, services) -> None:
    """13.5 + 13.4: kuota 2/hari. Job cloud langsung (1), hand-off lokal → cloud (2), job ke-3 → DLQ kuota."""
    def cloud_job(job_id: str) -> dict:
        return {"schema_version": 3, "job_id": job_id, "prompt": "ringkas", "kind": "cloud-analysis",
                "data_class": "normal"}
    status, body = await asyncio.to_thread(stack.gateway, "POST", "/v1/jobs?wait=30", cloud_job("auth-cloud-1"),
                                           CLOUD_KEY)
    assert status == 200 and body["status"] == "completed", (body, services["cloud"].log)
    assert body["result"]["worker_id"] == "auth-cloud"

    # 13.4: job lokal (kind general, legacy key) yang lambat dioper worker lokal ke cloud-analysis.
    status, body = await asyncio.to_thread(stack.gateway, "POST", "/v1/jobs?wait=40",
                                           {"schema_version": 3, "job_id": "auth-esc-1", "prompt": "SLOWONCE:6",
                                            "data_class": "normal", "routing": {"escalate_on_fail": True}})
    assert status == 200 and body["status"] == "completed", (body, services["worker"].log, services["cloud"].log)
    result = body["result"]
    assert result["worker_id"] == "auth-cloud" and result["escalated_from"] == "general", result
    assert result["escalate_reason"] == "local_timeout" and result["local_attempts"] == 1, result

    status, body = await asyncio.to_thread(stack.gateway, "POST", "/v1/jobs?wait=30", cloud_job("auth-cloud-2"),
                                           CLOUD_KEY)
    assert body["status"] == "failed" and "cloud_quota_exhausted" in body.get("error", ""), \
        (body, services["cloud"].log)
    status, body = await asyncio.to_thread(stack.gateway, "GET", "/v1/routes")
    quota = {r["kind"]: r for r in body["routes"]}["cloud-analysis"]["quota_today"]
    assert quota is not None and quota["used"] == 2 and quota["remaining"] == 0, (body, services["gateway"].log)
    assert stack.violations() == [], "\n".join(stack.violations())

    # Gateway hanya membaca: menulis KV kuota ditolak.
    errors: list[str] = []
    nc = await connect(stack, "gateway", errors)
    await nc.publish("$KV.AI_CLOUD_QUOTA.cloud-analysis.20991231", b"{}")
    await nc.flush()
    assert await wait_for(lambda: any("permissions violation" in e.lower() for e in errors), 3), errors
    await nc.close()


async def test_cancel_inflight_job_with_own_users(stack: AuthStack, services) -> None:
    """V4 8b: DELETE saat inference lambat → `cancelled` cepat (sinyal), tanpa DLQ/redelivery/pelanggaran izin."""
    before = len(stack.violations())  # tes sebelumnya sengaja memicu pelanggaran (log kumulatif)
    status, body = await asyncio.to_thread(stack.gateway, "POST", "/v1/jobs",
                                           {"job_id": "auth-cancel-1", "prompt": "SLOW:15"})
    assert status == 202, body

    async def processing() -> bool:
        _, b = await asyncio.to_thread(stack.gateway, "GET", "/v1/jobs/auth-cancel-1")
        return b.get("status") == "processing"
    for _ in range(40):
        if await processing():
            break
        await asyncio.sleep(0.25)
    else:
        pytest.fail(f"job tidak pernah processing: {services['worker'].log}")
    loop = asyncio.get_running_loop()
    t0 = loop.time()
    status, body = await asyncio.to_thread(stack.gateway, "DELETE", "/v1/jobs/auth-cancel-1?reason=e2e&wait=10")
    assert status == 200 and body["status"] == "cancelled", (body, services["worker"].log)
    assert loop.time() - t0 < 6, "sinyal cepat harus menghentikan job sebelum inference 15 dtk selesai"
    assert body["cancel_requested"]["reason"] == "e2e"
    await asyncio.sleep(3)  # tidak ada redelivery yang memproses ulang job
    _, body = await asyncio.to_thread(stack.gateway, "GET", "/v1/jobs/auth-cancel-1")
    assert body["status"] == "cancelled" and body["result"] is None, body
    status, body = await asyncio.to_thread(stack.gateway, "DELETE", "/v1/jobs/auth-chat-1")
    assert status == 409 and body["status"] == "completed", body

    # V4 8b-2: gateway runner menulis tombstone & mengirim sinyal; runner mendengar sinyal (izin dari compose).
    port = services["runner_gw"].port
    status, body = await asyncio.to_thread(runner_call, port, "DELETE", "/v1/runs/auth-run-cancel?reason=e2e")
    assert status == 200 and body["status"] == "cancelled", body
    admin = await connect(stack, "admin")
    try:
        kv = await admin.jetstream().key_value("AGENT_JOB_STATE")
        await kv.put("auth-run-live", json.dumps({"status": "running", "runner_id": "runner-lain", "attempts": 1,
                                                  "lease_until": 4102444800}).encode())
    finally:
        await admin.close()
    status, body = await asyncio.to_thread(runner_call, port, "DELETE", "/v1/runs/auth-run-live?reason=e2e")
    assert status == 202 and body["cancel_requested"]["reason"] == "e2e", body
    status, body = await asyncio.to_thread(runner_call, port, "DELETE", "/v1/runs/auth-run-1")
    assert status == 409, body
    assert "mendengarkan sinyal cancel" in services["runner"].log
    assert stack.violations()[before:] == [], "\n".join(stack.violations()[before:])


def supervisor_fleet(port: int, key: str | None = SUPERVISOR_KEY) -> tuple[int, dict]:
    req = urllib.request.Request(f"http://127.0.0.1:{port}/v1/fleet",
                                 headers={"Authorization": f"Bearer {key}"} if key else {})
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, json.load(resp)
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"{}")


async def test_supervisor_reads_fleet_with_own_user(stack: AuthStack, services) -> None:
    """V4 9-1: Supervisor membaca registry/consumer/DLQ/slot/kuota/stream dengan user baca-saja, tanpa pelanggaran."""
    before = len(stack.violations())
    port = services["supervisor"].port
    assert (await asyncio.to_thread(supervisor_fleet, port, None))[0] == 401
    body: dict = {}
    for _ in range(40):
        status, body = await asyncio.to_thread(supervisor_fleet, port)
        if status == 200 and body.get("at") and body.get("workers"):
            break
        await asyncio.sleep(0.5)
    assert body.get("leader") is True and body.get("errors") == [], (body, services["supervisor"].log)
    routes = {r["kind"]: r["instances"] for r in body["routes"]}
    assert routes["general"] == ["auth-general"] and routes["analysis"] == ["auth-analysis"], routes
    assert routes["kosong"] == []
    assert "route_no_instance" in {a["rule"] for a in body["alerts"] if a["key"] == "kosong"}
    assert isinstance(body["dlq_messages"], int) and body["backends"]["b1"]["up"] is True
    assert {c["kind"] for c in body["consumers"]} >= {"general", "analysis", "cloud-analysis"}
    assert any(q["kind"] == "cloud-analysis" and q["per_day"] == 2 for q in body["quotas"])
    assert "AI_EVENTS" in {s["name"] for s in body["streams"]}
    admin = await connect(stack, "admin")
    try:
        rec = json.loads((await (await admin.jetstream().key_value("AI_BACKENDS")).get("b1")).value)
        assert rec["up"] is True
    finally:
        await admin.close()
    assert stack.violations()[before:] == [], "\n".join(stack.violations()[before:])


def supervisor_replay(port: int, body: dict) -> tuple[int, dict]:
    req = urllib.request.Request(f"http://127.0.0.1:{port}/v1/dlq/replay", method="POST",
                                 data=json.dumps(body).encode(),
                                 headers={"Authorization": f"Bearer {SUPERVISOR_KEY}",
                                          "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return resp.status, json.load(resp)
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"{}")


async def test_supervisor_replays_dlq_with_new_job_id(stack: AuthStack, services) -> None:
    """V4 9-2: dry-run tidak mengirim apa pun; replay nyata = job_id baru yang benar-benar diproses worker."""
    before = len(stack.violations())
    letter = {"schema_version": 1, "job_id": "auth-rp-1", "reason": "llm_error", "error": "uji", "attempts": 3,
              "delivery_count": 3, "worker_id": "auth-general", "original_subject": "jobs.ai.process",
              "stream_sequence": None, "original_payload": json.dumps({"job_id": "auth-rp-1", "prompt": "ulang"})}
    admin = await connect(stack, "admin")
    try:
        await admin.jetstream().publish("jobs.ai.dlq", json.dumps(letter).encode())
    finally:
        await admin.close()
    port = services["supervisor"].port
    status, body = await asyncio.to_thread(supervisor_replay, port, {"job_ids": ["auth-rp-1"]})
    assert status == 200 and body["dry_run"] is True, body
    assert [(i["new_job_id"], i["skip"]) for i in body["items"]] == [("rp-1-auth-rp-1", None)]
    assert (await asyncio.to_thread(stack.gateway, "GET", "/v1/jobs/rp-1-auth-rp-1"))[0] == 404
    status, body = await asyncio.to_thread(supervisor_replay, port,
                                           {"job_ids": ["auth-rp-1"], "dry_run": False, "by": "e2e"})
    assert status == 200 and body["items"][0]["published"] is True, body
    result: dict = {}
    for _ in range(60):
        _, result = await asyncio.to_thread(stack.gateway, "GET", "/v1/jobs/rp-1-auth-rp-1")
        if result.get("status") == "completed":
            break
        await asyncio.sleep(0.5)
    assert result.get("status") == "completed" and result["result"]["output"], result
    assert stack.violations()[before:] == [], "\n".join(stack.violations()[before:])


async def test_forbidden_publishes_are_rejected(stack: AuthStack, services) -> None:
    cases = [  # (user, subject yang tidak boleh di-publish)
        ("gateway", "jobs.ai.completed"), ("gateway", "jobs.ai.dlq"), ("gateway", "jobs.agent.run"),
        ("worker", "jobs.ai.process"), ("worker", "jobs.ai.kind.analysis"),
        ("worker", "jobs.agent.run"), ("worker", "$KV.AGENT_JOB_STATE.x"),
        ("runner", "jobs.ai.process"), ("runner", "$KV.AI_JOB_STATE.x"), ("runner_gw", "jobs.ai.process"),
        ("runner_gw", "jobs.agent.completed"),
        ("gateway", "ai.events.job.completed"), ("runner_gw", "ai.events.job.completed"),
        ("worker", "ai.events.other"), ("worker", "ai.control.cancel"), ("runner", "ai.control.cancel"),
        ("supervisor", "jobs.ai.dlq"), ("supervisor", "jobs.ai.completed"), ("supervisor", "$KV.AI_JOB_STATE.x"),
        ("supervisor", "$KV.AI_WORKERS.x"),
        ("supervisor", "ai.control.cancel"),
        ("orchestrator", "jobs.ai.kind.general"), ("orchestrator", "jobs.agent.run"),
        ("orchestrator", "$KV.AI_JOB_STATE.x"), ("orchestrator", "$KV.AGENT_JOB_STATE.x"),
        ("orchestrator", "ai.control.cancel"),
    ]
    for role, subject in cases:
        errors: list[str] = []
        nc = await connect(stack, role, errors)
        await nc.publish(subject, b"x")
        await nc.flush()
        assert await wait_for(lambda errs=errors: any("permissions violation" in e.lower() for e in errs), 3), \
            (role, subject, errors)
        await nc.close()


async def test_orchestrator_uses_only_its_own_kv(stack: AuthStack, services) -> None:
    """V5 ai-orchestrator (CONTRACTS §7): bucket ORCH_* dibuat admin lewat skrip; user-nya hanya pakai KV itu."""
    nc = await connect(stack, "orchestrator", [])
    with pytest.raises(Exception):  # noqa: B017 — tidak boleh membuat bucket sendiri
        await nc.jetstream(timeout=2).create_key_value(bucket="ORCH_RUNS", history=1)
    await nc.close()

    cmd = [sys.executable, str(SCRIPTS / "ensure_orchestrator_kv.py"), "--url", stack.nats_url]
    env = {k: v for k, v in os.environ.items() if not k.startswith("NATS_")}
    for expect in ("DIBUAT", "sudah ada"):  # idempoten
        proc = await asyncio.to_thread(subprocess.run, cmd, capture_output=True, text=True, timeout=60,
                                       env={**env, **login("admin")})
        assert proc.returncode == 0 and proc.stdout.count(expect) == 2, (proc.stdout, proc.stderr)
    admin = await connect(stack, "admin")
    assert (await admin.jetstream().stream_info("KV_ORCH_LEADER")).config.max_age == 45
    await admin.close()

    before = len(stack.violations())
    errors: list[str] = []
    nc = await connect(stack, "orchestrator", errors)
    js = nc.jetstream(timeout=5)
    runs, leader = await js.key_value("ORCH_RUNS"), await js.key_value("ORCH_LEADER")
    rev = await runs.create("run-1", b"{}")  # pola RunStore: create / CAS update / get / keys / delete
    rev = await runs.update("run-1", b'{"v":2}', last=rev)
    assert (await runs.get("run-1")).value == b'{"v":2}'
    assert await runs.keys() == ["run-1"]
    await runs.delete("run-1", last=rev)
    lrev = await leader.create("leader", b"orch-1")  # pola KvLease
    await leader.update("leader", b"orch-1", last=lrev)
    await nc.flush()
    for bucket in ("AI_JOB_STATE", "AGENT_JOB_STATE"):  # bucket pelaksana tidak bisa dibuka
        with pytest.raises(Exception):  # noqa: B017
            await nc.jetstream(timeout=2).key_value(bucket)
    await nc.close()
    assert not [e for e in errors if "orch_" in e.lower()], errors
    assert [v for v in stack.violations()[before:] if "ORCH_" in v] == [], "\n".join(stack.violations()[before:])


async def test_destructive_jetstream_ops_are_admin_only(stack: AuthStack, services) -> None:
    for role, stream in (("worker", "AI_JOBS"), ("gateway", "AI_JOBS"), ("runner", "AGENT_JOBS"),
                         ("worker", "KV_AI_JOB_STATE"), ("runner_gw", "KV_AGENT_JOB_STATE")):
        nc = await connect(stack, role, [])
        js = nc.jetstream(timeout=2)
        for op in (js.delete_stream, js.purge_stream):
            with pytest.raises(Exception):  # noqa: B017 — izin ditolak terlihat sebagai timeout di klien
                await op(stream)
        await nc.close()
    # Bucket milik sistem lain tidak bisa dibuka.
    for role, bucket in (("worker", "AGENT_JOB_STATE"), ("runner", "AI_JOB_STATE")):
        nc = await connect(stack, role, [])
        with pytest.raises(Exception):  # noqa: B017
            await nc.jetstream(timeout=2).key_value(bucket)
        await nc.close()

    admin = await connect(stack, "admin")
    js = admin.jetstream()
    for stream in ("AI_JOBS", "AGENT_JOBS", "KV_AI_JOB_STATE", "KV_AGENT_JOB_STATE"):
        assert (await js.stream_info(stream)).config.name == stream
    await admin.close()


async def test_drain_script_logs_in_from_env(stack: AuthStack, services) -> None:
    """Skrip operasional membaca NATS_USER/NATS_PASSWORD dari env (dry-run, tidak mengubah apa pun)."""
    services["route"].terminate()
    assert await services["route"].wait_exit(30) == 0, services["route"].log
    cmd = [sys.executable, str(SCRIPTS / "drain_v2_to_v1.py"), "--url", stack.nats_url, "--kind", "analysis",
           "--durable", "auth-analysis"]
    env = {k: v for k, v in os.environ.items() if not k.startswith("NATS_")}
    proc = await asyncio.to_thread(subprocess.run, cmd, capture_output=True, text=True, timeout=60,
                                   env={**env, **login("admin")})
    assert proc.returncode == 0, proc.stderr
    assert json.loads(proc.stdout.splitlines()[-1])["event"] == "summary"
    proc = await asyncio.to_thread(subprocess.run, cmd, capture_output=True, text=True, timeout=60, env=env)
    assert proc.returncode != 0 and "authorization" in proc.stderr.lower(), proc.stderr


async def test_open_mode_accepts_clients_with_credentials(tmp_path) -> None:
    """Urutan rollout: klien sudah membawa kredensial sementara NATS masih `open` → tetap jalan."""
    s = AuthStack(tmp_path, NATS_BIN, mode="open")  # type: ignore[arg-type]
    s.start()
    try:
        assert "nats: mode open" in s.nats_log
        w = s.start_worker("open-worker", **login("worker"))
        assert await w.wait_ready(), w.log
        g = s.start_gateway("open-gateway", **login("gateway"))
        assert await g.wait_ready(marker="gateway siap"), g.log
        status, body = await asyncio.to_thread(s.gateway, "POST", "/v1/jobs?wait=30",
                                               {"job_id": "open-1", "prompt": "halo"})
        assert status == 200 and body["status"] == "completed", body
        anon = await nats.connect(s.nats_url, allow_reconnect=False, connect_timeout=3)
        await anon.close()
    finally:
        s.stop()
