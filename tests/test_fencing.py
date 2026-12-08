"""Pagar status job (Langkah 1a): setiap tulis setelah klaim memakai CAS terhadap revisi milik worker ini."""

import asyncio
import time

import pytest

from ai_worker import metrics
from ai_worker.errors import PermanentJobError, TransientLLMError
from ai_worker.models import JobState, JobStatus
from conftest import FakeMsg, job, make_settings, ok_response


def fenced(stage: str) -> float:
    return metrics.FENCED.labels(stage)._value.get()


async def state_of(h, job_id="job-1") -> JobState:
    st, _ = await h.store.get(job_id)
    return st


def steal_then(h, outcome, job_id="job-1"):
    """Perilaku LLM: worker lain mengambil alih job (CAS) saat inference berjalan, lalu `outcome`."""

    async def run():
        _, rev = await h.store.get(job_id)
        await h.store.claim(job_id, JobState(status=JobStatus.PROCESSING, worker_id="thief", attempts=2,
                                             lease_until=time.time() + 60), rev)
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome

    return run


async def test_lost_ownership_at_commit_discards_result(make_harness, settings, tmp_path):
    h = make_harness()
    h.llm.behaviours = [steal_then(h, ok_response("basi"))]
    before = fenced("completed")
    msg = FakeMsg(job())
    await h.processor.handle(msg)

    assert msg.actions == [("nak", None)]  # tanpa delay: pemilik baru yang menyelesaikan
    st = await state_of(h)
    assert st.status == JobStatus.PROCESSING and st.worker_id == "thief"
    assert h.js.on(settings.nats_completed_subject) == []  # sink tidak dipanggil
    assert not (tmp_path / "results" / "job-1.json").exists()
    assert fenced("completed") == before + 1


async def test_lost_ownership_at_retry_does_not_overwrite(make_harness):
    h = make_harness()
    h.llm.behaviours = [steal_then(h, TransientLLMError("503"))]
    before = fenced("retry_wait")
    msg = FakeMsg(job())
    await h.processor.handle(msg)

    assert msg.actions == [("nak", None)]
    assert (await state_of(h)).worker_id == "thief"
    assert fenced("retry_wait") == before + 1


async def test_lost_ownership_after_dlq_still_terms(make_harness, settings):
    h = make_harness()
    h.llm.behaviours = [steal_then(h, PermanentJobError("HTTP 400"))]
    before = fenced("failed")
    msg = FakeMsg(job())
    await h.processor.handle(msg)

    assert msg.final == "term"  # DLQ sudah terbit → aman di-term, seperti v1
    assert h.js.on(settings.nats_dlq_subject)[0]["job_id"] == "job-1"
    assert (await state_of(h)).worker_id == "thief"
    assert fenced("failed") == before + 1


async def test_lost_ownership_on_cancel_does_not_overwrite(make_harness):
    h = make_harness()
    started = asyncio.Event()

    async def steal_and_hang():
        _, rev = await h.store.get("job-1")
        await h.store.claim("job-1", JobState(status=JobStatus.PROCESSING, worker_id="thief", attempts=2,
                                              lease_until=time.time() + 60), rev)
        started.set()
        await asyncio.sleep(60)

    h.llm.behaviours = [steal_and_hang]
    msg = FakeMsg(job())
    task = asyncio.create_task(h.processor.handle(msg))
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert msg.actions == [("nak", None)]
    assert (await state_of(h)).worker_id == "thief"


async def test_renew_extends_lease_and_commit_still_passes(make_harness, tmp_path):
    s = make_settings(output_dir=str(tmp_path), nats_ack_wait=5, job_timeout=5)  # heartbeat tiap 1.25s
    h = make_harness(settings_obj=s)
    seen: list[tuple[float, int]] = []

    async def slow():
        st, rev = await h.store.get("job-1")
        seen.append((st.lease_until, rev))
        await asyncio.sleep(1.5)
        st, rev = await h.store.get("job-1")
        seen.append((st.lease_until, rev))
        return ok_response("segar")

    h.llm.behaviours = [slow]
    msg = FakeMsg(job())
    await h.processor.handle(msg)

    assert msg.final == "ack"
    (lease0, rev0), (lease1, rev1) = seen
    assert rev1 > rev0 and lease1 > lease0  # renew memajukan revisi & lease
    st = await state_of(h)
    assert st.status == JobStatus.COMPLETED and st.result.output == "segar"


async def test_renew_losing_cas_fences_job_once(make_harness, tmp_path):
    s = make_settings(output_dir=str(tmp_path), nats_ack_wait=5, job_timeout=5)
    h = make_harness(settings_obj=s)
    before_renew, before_commit = fenced("renew"), fenced("completed")

    async def stolen_while_slow():
        _, rev = await h.store.get("job-1")
        await h.store.claim("job-1", JobState(status=JobStatus.PROCESSING, worker_id="thief", attempts=2,
                                              lease_until=time.time() + 60), rev)
        await asyncio.sleep(1.5)  # heartbeat mencoba renew → CAS kalah
        return ok_response("basi")

    h.llm.behaviours = [stolen_while_slow]
    msg = FakeMsg(job())
    await h.processor.handle(msg)

    assert msg.actions == [("nak", None)]
    assert (await state_of(h)).worker_id == "thief"
    assert fenced("renew") == before_renew + 1
    assert fenced("completed") == before_commit  # dihitung sekali per job, saat kepemilikan hilang


async def test_unknown_status_is_left_alone(make_harness, settings):
    h = make_harness()
    await h.kv.create("job-1", b'{"status": "cancelled", "worker_id": "future"}')
    msg = FakeMsg(job())
    await h.processor.handle(msg)

    assert msg.actions == [("nak", settings.nats_nak_delay_max)]
    assert h.llm.calls == 0
    assert (await h.kv.get("job-1")).value == b'{"status": "cancelled", "worker_id": "future"}'


async def test_active_lease_delay_follows_remaining_lease(make_harness, tmp_path):
    now = 1_000_000.0
    s = make_settings(output_dir=str(tmp_path), nats_nak_delay_max=120)
    h = make_harness(settings_obj=s, clock=lambda: now)
    await h.store.claim("job-1", JobState(status=JobStatus.PROCESSING, worker_id="other", attempts=1,
                                          lease_until=now + 20), None)
    msg = FakeMsg(job())
    await h.processor.handle(msg)

    (action, delay), = msg.actions
    assert action == "nak" and 20 <= delay <= 21 and h.llm.calls == 0


async def test_active_lease_delay_is_capped(make_harness, tmp_path):
    now = 1_000_000.0
    s = make_settings(output_dir=str(tmp_path), nats_nak_delay_max=10)
    h = make_harness(settings_obj=s, clock=lambda: now)
    await h.store.claim("job-1", JobState(status=JobStatus.PROCESSING, worker_id="other", attempts=1,
                                          lease_until=now + 450), None)  # lease panjang gaya v1
    msg = FakeMsg(job())
    await h.processor.handle(msg)
    assert msg.actions == [("nak", 10)]


async def test_claim_uses_short_lease_from_clock(make_harness, tmp_path):
    now = 2_000_000.0
    s = make_settings(output_dir=str(tmp_path), job_lease_seconds=12)
    h = make_harness(settings_obj=s, clock=lambda: now)
    lease_seen: list[float] = []

    async def peek():
        lease_seen.append((await state_of(h)).lease_until)
        return ok_response()

    h.llm.behaviours = [peek]
    await h.processor.handle(FakeMsg(job()))
    assert lease_seen == [now + 12]


def test_default_lease_is_three_heartbeats_min_30():
    assert make_settings(nats_ack_wait=60).lease_seconds == 45  # heartbeat 15 s
    assert make_settings(nats_ack_wait=20).lease_seconds == 30  # heartbeat 5 s → batas bawah 30
    assert make_settings(job_lease_seconds=7, nats_ack_wait=8).lease_seconds == 7


def test_lease_shorter_than_two_heartbeats_is_rejected():
    with pytest.raises(ValueError, match="JOB_LEASE_SECONDS"):
        make_settings(nats_ack_wait=20, job_lease_seconds=9)  # heartbeat 5 s


def test_unknown_status_parses_as_raw_string():
    st = JobState.model_validate_json(b'{"status": "cancelled", "worker_id": "x"}')
    assert st.status == "cancelled" and not st.status_known
    assert JobState.model_validate_json(b'{"status": "completed", "worker_id": "x"}').status is JobStatus.COMPLETED
    assert JobState(status=JobStatus.PROCESSING, worker_id="x").status_known
