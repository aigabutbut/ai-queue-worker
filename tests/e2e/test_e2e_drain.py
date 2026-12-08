"""E2E Langkah 7 (rollback V3): `scripts/drain_v2_to_v1.py` memindahkan job v2 yang tertahan di subject rute.

Stack sendiri agar tidak berebut pesan dengan modul E2E lain. Jalankan: pytest -m e2e
"""

from __future__ import annotations

import asyncio
import json
import subprocess
import sys
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from pathlib import Path

import nats
import pytest
import pytest_asyncio

from e2e_stack import Stack, find_nats_server, free_port, wait_for

NATS_BIN = find_nats_server()
SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "drain_v2_to_v1.py"
ROUTES = {"general": {"subject": "jobs.ai.process", "backend_id": "b1"},
          "analysis": {"subject": "jobs.ai.kind.analysis", "backend_id": "b1"}}
DURABLE = "drain-analysis"

pytestmark = [
    pytest.mark.e2e,
    pytest.mark.asyncio(loop_scope="module"),
    pytest.mark.skipif(NATS_BIN is None, reason="nats-server tidak ditemukan (set NATS_SERVER_BIN)"),
]


@dataclass
class Bus:
    nc: nats.NATS
    completed: list[dict] = field(default_factory=list)
    dlq: list[dict] = field(default_factory=list)
    process: list[dict] = field(default_factory=list)


@pytest.fixture(scope="module")
def stack(tmp_path_factory) -> Stack:
    s = Stack(tmp_path_factory.mktemp("e2e-drain"), NATS_BIN)  # type: ignore[arg-type]
    s.start()
    yield s
    s.stop()


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def bus(stack: Stack) -> AsyncIterator[Bus]:
    nc = await nats.connect(stack.nats_url)
    b = Bus(nc=nc)

    def collect(target: list[dict]):
        async def cb(msg) -> None:
            target.append(json.loads(msg.data))
        return cb

    await nc.subscribe("jobs.ai.completed", cb=collect(b.completed))
    await nc.subscribe("jobs.ai.dlq", cb=collect(b.dlq))
    await nc.subscribe("jobs.ai.process", cb=collect(b.process))
    yield b
    await nc.drain()


async def run_script(stack: Stack, *args: str) -> tuple[int, list[dict], str]:
    proc = await asyncio.to_thread(
        subprocess.run, [sys.executable, str(SCRIPT), "--url", stack.nats_url, "--kind", "analysis",
                         "--durable", DURABLE, *args], capture_output=True, text=True, timeout=60)
    lines = [json.loads(line) for line in proc.stdout.splitlines() if line.startswith("{")]
    return proc.returncode, lines, proc.stderr


async def test_drain_moves_v2_chat_jobs_to_v1_and_skips_embedding(stack: Stack, bus: Bus) -> None:
    js = bus.nc.jetstream()
    # 1. Worker rute `analysis` membuat durable-nya. Selama ia masih menarik pesan, skrip menolak (exit 2).
    w = stack.start_worker("drain-analysis", WORKER_ID="drain-analysis", METRICS_PORT=str(free_port()),
                           ALIVE_FILE=str(stack.workdir / "drain-analysis.alive"), ROUTES_JSON=json.dumps(ROUTES),
                           NATS_SUBJECT="jobs.ai.kind.analysis", NATS_DURABLE=DURABLE, WORKER_ROUTE="analysis")
    assert await w.wait_ready(), w.log
    assert await wait_for(lambda: True, 1.0)
    rc, _, err = await run_script(stack, "--apply")
    assert rc == 2 and "Hentikan worker rute" in err, err
    w.terminate()
    assert await w.wait_exit(30) == 0, w.log

    jobs = [
        {"schema_version": 2, "job_id": "dr-chat-1", "prompt": "drain satu", "kind": "analysis"},
        {"schema_version": 2, "job_id": "dr-emb", "task": "embedding", "input": ["a"], "kind": "analysis"},
        {"schema_version": 2, "job_id": "dr-done", "prompt": "sudah selesai", "kind": "analysis"},
        {"schema_version": 2, "job_id": "dr-chat-2", "prompt": "drain dua", "kind": "analysis", "task": "chat"},
    ]
    for j in jobs:
        await js.publish("jobs.ai.kind.analysis", json.dumps(j).encode(), headers={"Nats-Msg-Id": j["job_id"]})
    kv = await js.key_value("AI_JOB_STATE")
    await kv.put("dr-done", json.dumps({"status": "completed", "worker_id": "lain"}).encode())
    # Worker yang berhenti rapi me-nak job yang sedang jalan: pesan itu tetap ack-pending di durable.
    held = await js.pull_subscribe("jobs.ai.kind.analysis", durable=DURABLE, stream="AI_JOBS")
    [msg] = await held.fetch(1, timeout=5)
    assert json.loads(msg.data)["job_id"] == "dr-chat-1"
    await msg.nak()
    await held.unsubscribe()
    before = await js.consumer_info("AI_JOBS", DURABLE)
    assert before.num_ack_pending == 1

    # 2. Dry-run: laporan saja, durable dan subject v1 tidak berubah.
    rc, out, err = await run_script(stack)
    assert rc == 1, err  # ada yang dilewati (embedding)
    summary = out[-1]
    assert (summary["would_move"], summary["skipped"], summary["already_done"], summary["moved"]) == (2, 1, 1, 0), out
    assert next(o for o in out if o["event"] == "skipped")["reason"].startswith("embedding")
    after = await js.consumer_info("AI_JOBS", DURABLE)
    assert (after.num_pending, after.num_ack_pending, after.delivered.stream_seq) == (
        before.num_pending, before.num_ack_pending, before.delivered.stream_seq)
    assert bus.process == []

    # 3. Apply: job chat (termasuk yang di-nak) pindah ke jobs.ai.process sebagai schema 1 dan dihapus dari
    # subject rute; embedding dan job yang sudah selesai tidak dipindah.
    rc, out, err = await run_script(stack, "--apply")
    assert rc == 1, err
    summary = out[-1]
    assert (summary["moved"], summary["skipped"], summary["already_done"]) == (2, 1, 1), out
    assert await wait_for(lambda: len(bus.process) == 2, 10)
    assert {p["job_id"] for p in bus.process} == {"dr-chat-1", "dr-chat-2"}
    for p in bus.process:
        assert p["schema_version"] == 1 and not {"kind", "task", "input"} & p.keys()

    # 4. Diulang: tidak ada yang dipindah dua kali.
    rc, out, _ = await run_script(stack, "--apply")
    assert out[-1]["moved"] == 0 and out[-1]["skipped"] == 1
    assert await wait_for(lambda: False, 1.0) is False and len(bus.process) == 2

    # 5. Worker tanpa rute (seperti v2.0.0 di jobs.ai.process) menyelesaikan keduanya; embedding tidak ke DLQ.
    g = stack.start_worker("drain-general", WORKER_ID="drain-general", METRICS_PORT=str(free_port()),
                           ALIVE_FILE=str(stack.workdir / "drain-general.alive"), NATS_DURABLE="drain-general")
    assert await g.wait_ready(), g.log
    assert await wait_for(lambda: {c["job_id"] for c in bus.completed} >= {"dr-chat-1", "dr-chat-2"}, 20), g.log
    assert not any(d["job_id"] in ("dr-emb", "dr-done") for d in bus.dlq)
    g.terminate()
    assert await g.wait_exit(30) == 0, g.log
