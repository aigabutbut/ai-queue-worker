import asyncio
import json

import pytest

from ai_worker.errors import PermanentJobError, TransientLLMError
from ai_worker.models import JobState, JobStatus
from conftest import FakeJS, FakeMsg, job, make_settings, ok_response


async def state_of(h, job_id="job-1") -> JobState:
    st, _ = await h.store.get(job_id)
    return st


async def test_success_stores_result_then_acks(make_harness, settings, tmp_path):
    h = make_harness(ok_response("jawaban"))
    msg = FakeMsg(job(metadata={"agent": "architect"}))
    await h.processor.handle(msg)

    assert msg.actions == [("ack", None)]
    st = await state_of(h)
    assert st.status == JobStatus.COMPLETED and st.result.output == "jawaban" and st.result_stored
    published = h.js.on(settings.nats_completed_subject)
    assert published[0]["job_id"] == "job-1" and published[0]["metadata"] == {"agent": "architect"}
    assert h.js.published[0][2] == {"Nats-Msg-Id": "result-job-1"}
    saved = json.loads((tmp_path / "results" / "job-1.json").read_text())
    assert saved["output"] == "jawaban" and saved["attempt"] == 1


async def test_completed_job_is_not_reprocessed(make_harness, settings):
    h = make_harness(ok_response("pertama"))
    await h.processor.handle(FakeMsg(job()))
    dup = FakeMsg(job(), num_delivered=2)
    await h.processor.handle(dup)

    assert h.llm.calls == 1  # inference hanya sekali
    assert dup.actions == [("ack", None)]
    # Hasil tersimpan dipublish ulang (dedup oleh Nats-Msg-Id yang sama).
    assert [p["output"] for p in h.js.on(settings.nats_completed_subject)] == ["pertama", "pertama"]


async def test_invalid_job_goes_to_dlq_then_term(make_harness, settings):
    h = make_harness()
    msg = FakeMsg(b'{"job_id": 1}', stream_seq=42)
    await h.processor.handle(msg)

    assert msg.actions == [("term", None)]
    letter = h.js.on(settings.nats_dlq_subject)[0]
    assert letter["reason"] == "invalid_job" and letter["stream_sequence"] == 42
    assert h.js.published[0][2] == {"Nats-Msg-Id": "dlq-42"}
    assert h.llm.calls == 0


async def test_dlq_publish_failure_naks_instead_of_term(make_harness, settings):
    h = make_harness(js=FakeJS(fail_subjects={settings.nats_dlq_subject}))
    msg = FakeMsg(b"garbage")
    await h.processor.handle(msg)
    assert [a for a, _ in msg.actions] == ["nak"]


async def test_permanent_llm_error_dead_letters(make_harness, settings):
    h = make_harness(PermanentJobError("HTTP 400"))
    msg = FakeMsg(job())
    await h.processor.handle(msg)

    assert msg.final == "term"
    assert h.js.on(settings.nats_dlq_subject)[0]["reason"] == "permanent_failure"
    assert (await state_of(h)).status == JobStatus.FAILED
    # Redelivery job yang sudah failed → ack tanpa inference.
    again = FakeMsg(job(), num_delivered=2)
    await h.processor.handle(again)
    assert again.actions == [("ack", None)] and h.llm.calls == 1


async def test_transient_failure_naks_with_backoff_and_releases_lease(make_harness):
    h = make_harness(TransientLLMError("503"))
    msg = FakeMsg(job())
    await h.processor.handle(msg)

    assert msg.actions == [("nak", 1.0)]
    st = await state_of(h)
    assert st.status == JobStatus.RETRY_WAIT and st.attempts == 1


async def test_attempts_exhausted_go_to_dlq(make_harness, settings):
    h = make_harness(TransientLLMError("down"), TransientLLMError("down"), TransientLLMError("down"))
    for n in (1, 2, 3):
        msg = FakeMsg(job(), num_delivered=n)
        await h.processor.handle(msg)
    assert msg.final == "term"
    letter = h.js.on(settings.nats_dlq_subject)[0]
    assert letter["reason"] == "retries_exhausted:llm_unavailable" and letter["attempts"] == 3
    assert h.alerter.consecutive_failures == 3


async def test_last_jetstream_delivery_goes_to_dlq(make_harness, settings):
    h = make_harness(TransientLLMError("down"))
    msg = FakeMsg(job(), num_delivered=settings.nats_max_deliver)
    await h.processor.handle(msg)
    assert msg.final == "term"


async def test_job_timeout_naks(make_harness, tmp_path):
    s = make_settings(output_dir=str(tmp_path), job_timeout=0.05)

    async def slow():
        await asyncio.sleep(5)

    h = make_harness(slow, settings_obj=s)
    msg = FakeMsg(job())
    await h.processor.handle(msg)
    assert msg.final == "nak"
    assert (await state_of(h)).error.startswith("inference melebihi JOB_TIMEOUT")


async def test_llm_queue_timeout_does_not_count_attempt(make_harness, tmp_path):
    s = make_settings(output_dir=str(tmp_path), llm_queue_timeout=0.05)
    sem = asyncio.Semaphore(1)
    await sem.acquire()  # GPU "penuh"
    h = make_harness(settings_obj=s, semaphore=sem)
    msg = FakeMsg(job())
    await h.processor.handle(msg)
    assert msg.final == "nak" and h.llm.calls == 0
    assert (await state_of(h)).attempts == 0


async def test_job_claimed_by_other_worker_is_delayed(make_harness):
    import time
    h = make_harness()
    await h.store.claim("job-1", JobState(status=JobStatus.PROCESSING, worker_id="other",
                                          attempts=1, lease_until=time.time() + 60), None)
    msg = FakeMsg(job())
    await h.processor.handle(msg)
    assert msg.final == "nak" and h.llm.calls == 0


async def test_expired_lease_is_reclaimed(make_harness):
    h = make_harness(ok_response())
    await h.store.claim("job-1", JobState(status=JobStatus.PROCESSING, worker_id="crashed",
                                          attempts=1, lease_until=0), None)
    msg = FakeMsg(job(), num_delivered=2)
    await h.processor.handle(msg)
    assert msg.final == "ack"
    assert (await state_of(h)).result.attempt == 2


async def test_sink_failure_naks_and_redelivery_replays_without_inference(make_harness, settings):
    js = FakeJS(fail_subjects={settings.nats_completed_subject})
    h = make_harness(ok_response("hasil"), js=js)
    first = FakeMsg(job())
    await h.processor.handle(first)
    assert first.final == "nak"
    assert (await state_of(h)).status == JobStatus.COMPLETED  # hasil sudah durabel di KV

    js.fail_subjects.clear()
    second = FakeMsg(job(), num_delivered=2)
    await h.processor.handle(second)
    assert second.final == "ack" and h.llm.calls == 1
    assert h.js.on(settings.nats_completed_subject)[0]["output"] == "hasil"


async def test_heartbeat_runs_while_waiting(make_harness, tmp_path):
    s = make_settings(output_dir=str(tmp_path), nats_ack_wait=5, job_timeout=5)  # heartbeat tiap 1.25s

    async def slow():
        await asyncio.sleep(1.4)
        return ok_response()

    h = make_harness(slow, settings_obj=s)
    msg = FakeMsg(job())
    await h.processor.handle(msg)
    assert msg.in_progress_count >= 1 and msg.final == "ack"


async def test_cancel_releases_lease_and_naks(make_harness):
    started = asyncio.Event()

    async def hang():
        started.set()
        await asyncio.sleep(60)

    h = make_harness(hang)
    msg = FakeMsg(job())
    task = asyncio.create_task(h.processor.handle(msg))
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert msg.actions == [("nak", None)]
    st = await state_of(h)
    assert st.status == JobStatus.RETRY_WAIT and st.attempts == 0


async def test_same_job_id_concurrently_is_deferred(make_harness):
    gate = asyncio.Event()

    async def wait_gate():
        await gate.wait()
        return ok_response()

    h = make_harness(wait_gate)
    m1, m2 = FakeMsg(job(), stream_seq=1), FakeMsg(job(), stream_seq=2)
    t1 = asyncio.create_task(h.processor.handle(m1))
    await asyncio.sleep(0.01)
    await h.processor.handle(m2)
    gate.set()
    await t1
    assert m1.final == "ack" and m2.final == "nak" and h.llm.calls == 1


async def test_queued_state_from_gateway_is_claimed(make_harness):
    h = make_harness(ok_response("dari gateway"))
    await h.store.claim("job-1", JobState(status=JobStatus.QUEUED, worker_id="gateway"), None)
    msg = FakeMsg(job())
    await h.processor.handle(msg)
    assert msg.final == "ack"
    st = await state_of(h)
    assert st.status == JobStatus.COMPLETED and st.attempts == 1


async def test_llm_unavailable_defers_without_counting_attempt(make_harness, settings):
    h = make_harness(TransientLLMError("refused", unavailable=True))
    msg = FakeMsg(job())
    await h.processor.handle(msg)
    assert msg.actions == [("nak", settings.llm_unavailable_nak_delay)]
    st = await state_of(h)
    assert st.status == JobStatus.RETRY_WAIT and st.attempts == 0
    assert not h.processor.gate.available
    assert h.alerter.consecutive_failures == 0  # pemadaman llama bukan kegagalan job
    assert not h.js.on(settings.nats_dlq_subject)


async def test_many_outage_deliveries_never_dead_letter_early(make_harness, settings):
    outages = [TransientLLMError("503 loading", unavailable=True)] * 6
    h = make_harness(*outages, ok_response("pulih"))
    for n in range(1, 8):
        h.processor.gate.mark_up()  # health check di worker yang membuka gerbang
        msg = FakeMsg(job(), num_delivered=n)
        await h.processor.handle(msg)
    assert msg.final == "ack"
    assert (await state_of(h)).result.attempt == 1


async def test_unavailable_on_last_delivery_still_dead_letters(make_harness, settings):
    h = make_harness(TransientLLMError("refused", unavailable=True))
    msg = FakeMsg(job(), num_delivered=settings.nats_max_deliver)
    await h.processor.handle(msg)
    assert msg.final == "term"


async def test_job_waits_for_gate_then_runs(make_harness):
    h = make_harness(ok_response("setelah gerbang"))
    h.processor.gate.mark_down("tes")
    msg = FakeMsg(job())
    task = asyncio.create_task(h.processor.handle(msg))
    await asyncio.sleep(0.3)
    assert h.llm.calls == 0 and not msg.actions
    h.processor.gate.mark_up()
    await task
    assert msg.final == "ack" and h.llm.calls == 1


async def test_gate_closed_past_queue_timeout_naks_without_attempt(make_harness, tmp_path):
    s = make_settings(output_dir=str(tmp_path), llm_queue_timeout=0.1)
    h = make_harness(settings_obj=s)
    h.processor.gate.mark_down("tes")
    msg = FakeMsg(job())
    await h.processor.handle(msg)
    assert msg.final == "nak" and h.llm.calls == 0
    assert (await state_of(h)).attempts == 0


def _slow_settings(tmp_path, **kw):
    return make_settings(output_dir=str(tmp_path), job_timeout=0.05, **kw)


async def _slow():
    await asyncio.sleep(5)


async def test_job_timeout_is_retried_only_once(make_harness, settings, tmp_path):
    h = make_harness(_slow, _slow, settings_obj=_slow_settings(tmp_path))
    first = FakeMsg(job(), num_delivered=1)
    await h.processor.handle(first)
    assert first.final == "nak"
    st = await state_of(h)
    assert st.status == JobStatus.RETRY_WAIT and st.attempts == 1 and st.timeouts == 1

    second = FakeMsg(job(), num_delivered=2)
    await h.processor.handle(second)
    assert second.final == "term" and h.llm.calls == 2  # bukan 3: GPU tidak dibakar lagi
    letter = h.js.on(settings.nats_dlq_subject)[0]
    assert letter["reason"] == "retries_exhausted:timeout" and letter["attempts"] == 2
    assert "timeout ke-2" in letter["error"] and "max_tokens" in letter["error"]
    assert (await state_of(h)).status == JobStatus.FAILED


async def test_job_timeout_without_retry_goes_straight_to_dlq(make_harness, settings, tmp_path):
    h = make_harness(_slow, settings_obj=_slow_settings(tmp_path, job_timeout_max_retries=0))
    msg = FakeMsg(job())
    await h.processor.handle(msg)
    assert msg.final == "term"
    assert h.js.on(settings.nats_dlq_subject)[0]["reason"] == "retries_exhausted:timeout"


async def test_job_timeout_while_llama_down_is_deferred_not_counted(make_harness, settings, tmp_path):
    h = make_harness(_slow, _slow, settings_obj=_slow_settings(tmp_path))
    h.llm.healthy = False  # llama.cpp restart / memuat model saat job berjalan
    for n in (1, 2):
        msg = FakeMsg(job(), num_delivered=n)
        await h.processor.handle(msg)
        assert msg.actions == [("nak", h.processor._s.llm_unavailable_nak_delay)]
        h.processor.gate.mark_up()
    st = await state_of(h)
    assert st.attempts == 0 and st.timeouts == 0
    assert h.js.on(settings.nats_dlq_subject) == []


async def test_transient_failures_do_not_consume_timeout_budget(make_harness, settings, tmp_path):
    h = make_harness(TransientLLMError("500"), _slow, settings_obj=_slow_settings(tmp_path))
    for n in (1, 2):
        msg = FakeMsg(job(), num_delivered=n)
        await h.processor.handle(msg)
        assert msg.final == "nak"
    st = await state_of(h)
    assert st.attempts == 2 and st.timeouts == 1


# --- Job yang ditolak sebelum diklaim (invalid/wrong_route/policy) tidak boleh tetap "queued" di KV ---------------
async def test_invalid_job_marks_gateway_queued_state_failed(make_harness, settings):
    h = make_harness()
    await h.store.claim("job-1", JobState(status=JobStatus.QUEUED, worker_id="gateway"), None)
    msg = FakeMsg(json.dumps({"job_id": "job-1", "prompt": 123}).encode())
    await h.processor.handle(msg)

    assert msg.actions == [("term", None)]
    letter = h.js.on(settings.nats_dlq_subject)[0]
    assert letter["reason"] == "invalid_job" and letter["job_id"] == "job-1"
    st = await state_of(h)
    assert st.status == JobStatus.FAILED and st.error.startswith("invalid_job:")


async def test_invalid_job_without_kv_state_creates_nothing(make_harness):
    h = make_harness()
    await h.processor.handle(FakeMsg(json.dumps({"job_id": "job-1", "prompt": 123}).encode()))
    assert await state_of(h) is None


@pytest.mark.parametrize("raw", [b"garbage", b'{"job_id": 1}', b'{"job_id": "../x"}', b"[1, 2]"])
async def test_invalid_job_unusable_job_id_is_ignored(make_harness, settings, raw):
    h = make_harness()
    msg = FakeMsg(raw)
    await h.processor.handle(msg)
    assert msg.actions == [("term", None)]
    assert h.js.on(settings.nats_dlq_subject)[0]["job_id"] is None


async def test_dlq_without_lease_never_overwrites_non_queued_state(make_harness):
    h = make_harness()
    running = JobState(status=JobStatus.PROCESSING, worker_id="worker-lain", attempts=1)
    await h.store.claim("job-1", running, None)
    await h.processor.handle(FakeMsg(json.dumps({"job_id": "job-1", "prompt": 123}).encode()))
    st = await state_of(h)
    assert st.status == JobStatus.PROCESSING and st.worker_id == "worker-lain"


async def test_dlq_state_write_failure_still_terms(make_harness, settings):
    h = make_harness()
    await h.store.claim("job-1", JobState(status=JobStatus.QUEUED, worker_id="gateway"), None)

    async def boom(*a, **k):
        raise RuntimeError("NATS putus")
    h.store.get = boom
    msg = FakeMsg(json.dumps({"job_id": "job-1", "prompt": 123}).encode())
    await h.processor.handle(msg)
    assert msg.actions == [("term", None)]


def _writes(h, text):
    async def run():
        h.llm.progress.new += text
        await asyncio.sleep(1)
    return run


async def test_partial_answer_is_kept_across_attempts_and_in_failed_state(make_harness, tmp_path):
    h = make_harness(settings_obj=_slow_settings(tmp_path))
    h.llm.behaviours = [_writes(h, "satu "), _writes(h, "dua ")]
    await h.processor.handle(FakeMsg(job()))
    assert (await state_of(h)).partial == "satu "
    await h.processor.handle(FakeMsg(job(), num_delivered=2))
    st = await state_of(h)
    assert st.status == JobStatus.FAILED and st.partial == "satu dua "


async def test_resume_text_seeds_progress_and_is_kept_when_job_fails(make_harness):
    h = make_harness(PermanentJobError("403"))
    await h.processor.handle(FakeMsg(job(schema_version=3, resume_text="dari model lama ")))
    assert (await state_of(h)).partial == "dari model lama "


async def test_heartbeat_saves_partial_so_a_dead_worker_loses_nothing(make_harness, tmp_path):
    h = make_harness(settings_obj=make_settings(output_dir=str(tmp_path)))
    seen = []

    async def run():
        h.llm.progress.new += "x" * 50_000
        await h.processor._renew(h.processor._running["job-1"])
        seen.append((await state_of(h)).partial)
        return ok_response("selesai")
    h.llm.behaviours = [run]
    await h.processor.handle(FakeMsg(job()))
    assert len(seen[0]) == 40_000 and (await state_of(h)).partial is None
