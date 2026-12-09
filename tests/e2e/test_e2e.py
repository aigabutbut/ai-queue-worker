"""Uji end-to-end: nats-server nyata + fake llama.cpp/Telegram + worker sebagai subprocess.

Butuh binary `nats-server` (env `NATS_SERVER_BIN` atau di PATH); dilewati jika tidak ada.
Tidak ikut `pytest` biasa — jalankan dengan:  pytest -m e2e

Test di modul ini berjalan berurutan dan berbagi satu stack (NATS + worker utama).
"""

from __future__ import annotations

import asyncio
import json
import time
from collections.abc import AsyncIterator
from dataclasses import dataclass, field

import nats
import pytest
import pytest_asyncio
from nats.js import JetStreamContext

from e2e_stack import Stack, WorkerProc, find_nats_server, wait_for

NATS_BIN = find_nats_server()

pytestmark = [
    pytest.mark.e2e,
    pytest.mark.asyncio(loop_scope="module"),
    pytest.mark.skipif(NATS_BIN is None, reason="nats-server tidak ditemukan (set NATS_SERVER_BIN)"),
]


@dataclass
class Bus:
    js: JetStreamContext
    completed: list[dict] = field(default_factory=list)
    dlq: list[dict] = field(default_factory=list)

    async def publish(self, payload: dict | bytes, msg_id: str | None = None) -> None:
        data = payload if isinstance(payload, bytes) else json.dumps(payload).encode()
        await self.js.publish("jobs.ai.process", data, headers={"Nats-Msg-Id": msg_id} if msg_id else None)

    def completed_for(self, job_id: str) -> list[dict]:
        return [c for c in self.completed if c["job_id"] == job_id]

    def dlq_for(self, job_id: str | None) -> list[dict]:
        return [d for d in self.dlq if d["job_id"] == job_id]

    async def kv_state(self, job_id: str) -> dict:
        kv = await self.js.key_value("AI_JOB_STATE")
        return json.loads((await kv.get(job_id)).value)


@pytest.fixture(scope="module")
def stack(tmp_path_factory) -> Stack:
    s = Stack(tmp_path_factory.mktemp("e2e"), NATS_BIN)  # type: ignore[arg-type]
    s.start()
    yield s
    s.stop()


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def worker(stack: Stack) -> AsyncIterator[WorkerProc]:
    w = stack.start_worker("worker-main")
    assert await w.wait_ready(), f"worker gagal start:\n{w.log}"
    yield w
    w.terminate()


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def bus(stack: Stack, worker: WorkerProc) -> AsyncIterator[Bus]:
    nc = await nats.connect(stack.nats_url)
    b = Bus(js=nc.jetstream())

    async def on_completed(msg) -> None:
        b.completed.append(json.loads(msg.data))

    async def on_dlq(msg) -> None:
        b.dlq.append(json.loads(msg.data))

    await nc.subscribe("jobs.ai.completed", cb=on_completed)
    await nc.subscribe("jobs.ai.dlq", cb=on_dlq)
    yield b
    await nc.drain()


async def test_job_success_publishes_writes_file_and_marks_kv(stack: Stack, bus: Bus) -> None:
    await bus.publish({"job_id": "e2e-ok", "prompt": "halo", "metadata": {"agent": "architect"}})

    assert await wait_for(lambda: bus.completed_for("e2e-ok"), 10)
    result = bus.completed_for("e2e-ok")[0]
    assert result["output"] == "echo:halo"
    assert result["metadata"] == {"agent": "architect"}
    saved = json.loads((stack.results_dir / "e2e-ok.json").read_text())
    assert saved["output"] == "echo:halo"
    state = await bus.kv_state("e2e-ok")
    assert state["status"] == "completed" and state["result_stored"] is True


async def test_duplicate_job_id_is_not_reprocessed(stack: Stack, bus: Bus) -> None:
    await bus.publish({"job_id": "e2e-ok", "prompt": "halo"}, msg_id="dup-1")
    await asyncio.sleep(2)  # beri waktu worker memproses duplikat
    assert stack.llama_calls("halo") == 1


async def test_invalid_payload_goes_to_dlq(bus: Bus) -> None:
    await bus.publish(b"{not json", msg_id="bad-1")
    assert await wait_for(lambda: bus.dlq_for(None), 10)
    assert bus.dlq_for(None)[0]["reason"] == "invalid_job"



async def test_invalid_job_with_gateway_queued_state_becomes_failed(bus: Bus) -> None:
    # Gateway menulis "queued" lalu publish; worker menolak payload → status KV harus "failed", bukan tetap "queued".
    kv = await bus.js.key_value("AI_JOB_STATE")
    await kv.create("e2e-bad-q", json.dumps({"status": "queued", "worker_id": "gateway"}).encode())
    await bus.publish({"job_id": "e2e-bad-q", "prompt": 123}, msg_id="bad-q-1")
    assert await wait_for(lambda: bus.dlq_for("e2e-bad-q"), 10)
    assert bus.dlq_for("e2e-bad-q")[0]["reason"] == "invalid_job"
    for _ in range(25):  # tulis KV terjadi setelah DLQ terbit
        if (await bus.kv_state("e2e-bad-q"))["status"] == "failed":
            break
        await asyncio.sleep(0.2)
    state = await bus.kv_state("e2e-bad-q")
    assert state["status"] == "failed" and state["error"].startswith("invalid_job:")


async def test_empty_answer_from_token_budget_goes_to_dlq(stack: Stack, bus: Bus) -> None:
    await bus.publish({"job_id": "e2e-emptylen", "prompt": "EMPTYLEN", "params": {"max_tokens": 32}})
    assert await wait_for(lambda: bus.dlq_for("e2e-emptylen"), 15)
    letter = bus.dlq_for("e2e-emptylen")[0]
    assert letter["reason"] == "permanent_failure" and "max_tokens (32)" in letter["error"]
    assert stack.llama_calls("EMPTYLEN") == 1
    assert not bus.completed_for("e2e-emptylen")


async def test_persistent_failure_dead_letters_after_max_attempts(stack: Stack, bus: Bus) -> None:
    await bus.publish({"job_id": "e2e-fail", "prompt": "FAIL500"})

    assert await wait_for(lambda: bus.dlq_for("e2e-fail"), 30)
    letter = bus.dlq_for("e2e-fail")[0]
    assert letter["reason"] == "retries_exhausted:llm_unavailable"
    assert letter["attempts"] == 3
    # 3 percobaan pemrosesan × (1 call + 1 retry HTTP)
    assert stack.llama_calls("FAIL500") == 6
    assert (await bus.kv_state("e2e-fail"))["status"] == "failed"
    assert await wait_for(
        lambda: any("kegagalan job beruntun" in t for t in stack.llama_stats()["telegram"]), 5
    )
    # Laporan yang sama ke Gatus external endpoint (alerting terpusat).
    assert await wait_for(lambda: any(
        p["query"].get("success") == "false" and "kegagalan job beruntun" in p["query"].get("error", "")
        for p in stack.llama_stats()["gatus"]), 5)
    push = stack.llama_stats()["gatus"][-1]
    assert push["path"] == "/api/v1/endpoints/vm-docker_ai-queue-worker-jobs/external"
    assert push["auth"] == "Bearer gatus-e2e"


async def test_job_timeout_is_retried_once_then_dead_lettered(stack: Stack, bus: Bus) -> None:
    # 25 detik > JOB_TIMEOUT 20 detik, sementara llama.cpp sehat: timeout nyata, bukan llama down.
    await bus.publish({"job_id": "e2e-timeout", "prompt": "SLOW:25"})

    assert await wait_for(lambda: bus.dlq_for("e2e-timeout"), 60)
    letter = bus.dlq_for("e2e-timeout")[0]
    assert letter["reason"] == "retries_exhausted:timeout" and letter["attempts"] == 2
    assert "timeout ke-2" in letter["error"]
    assert stack.llama_calls("SLOW:25") == 2  # 1 percobaan + 1 retry, bukan MAX_PROCESSING_ATTEMPTS
    state = await bus.kv_state("e2e-timeout")
    assert state["status"] == "failed"
    assert not bus.completed_for("e2e-timeout")


async def test_long_job_kept_alive_by_heartbeat(stack: Stack, bus: Bus) -> None:
    # 12 detik > NATS_ACK_WAIT 8 detik: tanpa heartbeat JetStream akan redeliver.
    await bus.publish({"job_id": "e2e-slow", "prompt": "SLOW:12"})

    assert await wait_for(lambda: bus.completed_for("e2e-slow"), 25)
    assert stack.llama_calls("SLOW:12") == 1
    # Sukses setelah rangkaian kegagalan → alert pemulihan.
    assert await wait_for(lambda: any("pulih" in t for t in stack.llama_stats()["telegram"]), 5)
    assert await wait_for(lambda: stack.llama_stats()["gatus"][-1]["query"] == {"success": "true"}, 10)


async def test_prometheus_metrics(stack: Stack, bus: Bus) -> None:
    body = stack.metrics()
    assert 'ai_worker_jobs_processed_total{status="completed"}' in body
    assert 'ai_worker_jobs_processed_total{status="dead_lettered"}' in body
    assert "ai_worker_llm_up 1.0" in body


async def test_llm_outage_jobs_wait_instead_of_dead_lettering(stack: Stack, bus: Bus) -> None:
    # llama.cpp "mati" lebih lama dari total retry: dulu job masuk DLQ, sekarang ditunda.
    stack.llama_admin("down")
    try:
        await bus.publish({"job_id": "e2e-outage", "prompt": "saat llama mati"})
        await asyncio.sleep(15)
        state = await bus.kv_state("e2e-outage")
        assert state["status"] in ("retry_wait", "processing") and state["attempts"] <= 1, state
        assert not bus.dlq_for("e2e-outage")
    finally:
        stack.llama_admin("up")
    assert await wait_for(lambda: bus.completed_for("e2e-outage"), 20)
    final = await bus.kv_state("e2e-outage")
    assert final["status"] == "completed" and final["result"]["attempt"] == 1
    assert stack.llama_calls("saat llama mati") == 1  # tidak pernah terkirim ke llama saat 503


async def test_logs_are_structured_json(worker: WorkerProc) -> None:
    records = worker.log_records()  # melempar ValueError jika ada baris non-JSON
    assert records
    assert any(r.get("job_id") == "e2e-ok" and "attempt" in r for r in records)
    assert all(r.get("worker_id") == "e2e-worker" for r in records)


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def gateway(stack: Stack, worker: WorkerProc) -> AsyncIterator[WorkerProc]:
    g = stack.start_gateway()
    assert await g.wait_ready(marker="gateway siap"), f"gateway gagal start:\n{g.log}"
    yield g
    g.terminate()


async def test_gateway_requires_api_key(stack: Stack, gateway: WorkerProc) -> None:
    status, _ = await asyncio.to_thread(stack.gateway, "POST", "/v1/jobs", {"prompt": "x"}, None)
    assert status == 401


async def test_gateway_submit_and_wait_for_result(stack: Stack, gateway: WorkerProc) -> None:
    body = {"job_id": "gw-1", "prompt": "lewat gateway", "metadata": {"agent": "n8n"}}
    status, resp = await asyncio.to_thread(stack.gateway, "POST", "/v1/jobs?wait=20", body)
    assert status == 200, resp
    assert resp["status"] == "completed" and resp["result"]["output"] == "echo:lewat gateway"
    assert resp["result"]["metadata"] == {"agent": "n8n"}

    # Kirim ulang job_id yang sama → hasil tersimpan, tanpa inference ulang.
    status, again = await asyncio.to_thread(stack.gateway, "POST", "/v1/jobs?wait=5", body)
    assert status == 200 and again["result"]["output"] == "echo:lewat gateway"
    assert stack.llama_calls("lewat gateway") == 1

    status, got = await asyncio.to_thread(stack.gateway, "GET", "/v1/jobs/gw-1")
    assert status == 200 and got["status"] == "completed"
    status, _ = await asyncio.to_thread(stack.gateway, "GET", "/v1/jobs/tidak-ada")
    assert status == 404


async def test_gateway_async_then_poll(stack: Stack, gateway: WorkerProc) -> None:
    status, resp = await asyncio.to_thread(stack.gateway, "POST", "/v1/jobs", {"prompt": "SLOW:2"})
    assert status == 202 and resp["status"] in ("queued", "processing")
    job_id = resp["job_id"]
    status, done = await asyncio.to_thread(stack.gateway, "GET", f"/v1/jobs/{job_id}?wait=20")
    assert status == 200 and done["result"]["output"] == "echo:SLOW:2"


async def test_sigterm_finishes_running_job_before_exit(stack: Stack, bus: Bus, worker: WorkerProc) -> None:
    await bus.publish({"job_id": "e2e-drain", "prompt": "SLOW:3"})
    assert await wait_for(lambda: stack.llama_calls("SLOW:3") == 1, 5)

    started = time.monotonic()
    worker.terminate()
    rc = await worker.wait_exit(30)

    assert rc == 0
    assert bus.completed_for("e2e-drain")
    assert time.monotonic() - started < 10, "shutdown terlalu lama (drain NATS menggantung?)"


async def test_shutdown_timeout_requeues_job_for_next_worker(stack: Stack, bus: Bus) -> None:
    impatient = stack.start_worker("worker-impatient", SHUTDOWN_TIMEOUT="1")
    assert await impatient.wait_ready(), impatient.log
    await bus.publish({"job_id": "e2e-cancel", "prompt": "SLOWONCE:30"})
    assert await wait_for(lambda: stack.llama_calls("SLOWONCE:30") == 1, 5)

    impatient.terminate()
    assert await impatient.wait_exit(30) == 0
    assert "dibatalkan (shutdown)" in impatient.log
    state = await bus.kv_state("e2e-cancel")
    assert state["status"] == "retry_wait" and state["attempts"] == 0  # attempt tidak dihitung

    successor = stack.start_worker("worker-successor")
    assert await successor.wait_ready(), successor.log
    assert await wait_for(lambda: bus.completed_for("e2e-cancel"), 10)


async def test_no_messages_left_pending(bus: Bus) -> None:
    await asyncio.sleep(1)
    info = await bus.js.consumer_info("AI_JOBS", "ai-queue-worker")
    assert info.num_ack_pending == 0
    assert info.num_pending == 0
    assert info.config.max_ack_pending == 3
