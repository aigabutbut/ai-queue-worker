"""Langkah 5 (V3): job embedding, hasil besar sink-dulu + `result_ref`, replay dari sink."""

import asyncio
import hashlib
import json
from pathlib import Path

import httpx
import pytest

from ai_worker.errors import PermanentJobError, TransientLLMError
from ai_worker.llm_client import LlamaClient
from ai_worker.models import JobState, JobStatus, parse_job
from conftest import FakeMsg, embed_response, job, make_settings, ok_response


def ejob(job_id: str = "emb-1", n: int = 2, **extra) -> dict:
    return {"job_id": job_id, "schema_version": 2, "task": "embedding", "input": [f"teks {i}" for i in range(n)],
            **extra}


# ----------------------------------------------------------------- llm_client
def _client(handler) -> LlamaClient:
    s = make_settings(llm_max_retries=1)
    return LlamaClient(s, client=httpx.AsyncClient(base_url="http://llm", transport=httpx.MockTransport(handler)))


async def test_embeddings_calls_endpoint_and_orders_by_index():
    seen = {}

    def handler(request):
        seen["path"], seen["body"] = request.url.path, json.loads(request.content)
        return httpx.Response(200, json={"model": "e5", "usage": {"prompt_tokens": 4}, "data": [
            {"index": 1, "embedding": [0.3, 0.4]}, {"index": 0, "embedding": [0.1, 0.2]}]})

    llm = _client(handler)
    resp = await llm.embeddings(parse_job(json.dumps(ejob()).encode(), max_bytes=1 << 20, max_tokens_cap=10))
    assert seen["path"] == "/v1/embeddings" and seen["body"]["input"] == ["teks 0", "teks 1"]
    assert resp.vectors == [[0.1, 0.2], [0.3, 0.4]] and resp.dim == 2 and resp.model == "e5"
    await llm.aclose()


@pytest.mark.parametrize("body,exc", [
    ({"data": [{"index": 0, "embedding": [[0.1], [0.2]]}, {"index": 1, "embedding": [[0.3]]}]}, PermanentJobError),
    ({"data": [{"index": 0, "embedding": [0.1, 0.2]}, {"index": 1, "embedding": [0.3]}]}, PermanentJobError),
    ({"data": [{"index": 0, "embedding": [0.1]}]}, TransientLLMError),  # jumlah vektor ≠ jumlah input
    ({"nope": 1}, PermanentJobError),
], ids=["pooling-none", "dim-tidak-seragam", "jumlah-kurang", "format-asing"])
async def test_embeddings_invalid_response(body, exc):
    llm = _client(lambda r: httpx.Response(200, json=body))
    with pytest.raises(exc):
        await llm.embeddings(parse_job(json.dumps(ejob()).encode(), max_bytes=1 << 20, max_tokens_cap=10))
    await llm.aclose()


async def test_embeddings_retry_on_500_like_chat():
    calls = []

    def handler(request):
        calls.append(1)
        if len(calls) == 1:
            return httpx.Response(500, text="boom")
        return httpx.Response(200, json={"data": [{"index": 0, "embedding": [1.0]}, {"index": 1, "embedding": [2.0]}]})

    llm = _client(handler)
    resp = await llm.embeddings(parse_job(json.dumps(ejob()).encode(), max_bytes=1 << 20, max_tokens_cap=10))
    assert resp.attempts == 2 and len(calls) == 2
    await llm.aclose()


# ---------------------------------------------------------------------- batas
@pytest.mark.parametrize("extra,data", [
    ({"embed_max_inputs": 2}, ejob(n=3)),
    ({"embed_max_input_chars": 5}, ejob(n=1)),
], ids=["terlalu-banyak", "terlalu-panjang"])
async def test_embed_limits_go_to_dlq(make_harness, tmp_path, extra, data):
    s = make_settings(output_dir=str(tmp_path), **extra)
    h = make_harness(settings_obj=s)
    msg = FakeMsg(data)
    await h.processor.handle(msg)
    assert msg.actions == [("term", None)] and h.llm.calls == 0
    assert h.js.on(s.nats_dlq_subject)[0]["reason"] == "invalid_job"


# ------------------------------------------------------------ hasil kecil (KV)
async def test_small_embedding_result_stored_in_kv(make_harness, tmp_path):
    s = make_settings(output_dir=str(tmp_path))
    h = make_harness(embed_response(2, 4), settings_obj=s)
    msg = FakeMsg(ejob())
    await h.processor.handle(msg)
    assert msg.actions == [("ack", None)]
    st, _ = await h.store.get("emb-1")
    r = st.result
    assert st.status == JobStatus.COMPLETED and st.result_stored and st.result_ref is None
    assert (r.output_type, r.dim, r.schema_version, len(r.embedding), r.output) == ("embedding", 4, 2, 2, "")
    published = h.js.on(s.nats_completed_subject)[0]
    assert published["embedding"] == r.embedding and published["output_type"] == "embedding"
    assert json.loads((tmp_path / "emb-1.json").read_text())["dim"] == 4


# ------------------------------------------------------- hasil besar (sink dulu)
class OrderSpy:
    """Mencatat status KV job saat sink menerima hasil (membuktikan urutan sink → KV)."""

    def __init__(self, h, job_id):
        self.h, self.job_id, self.status_at_deliver = h, job_id, []
        inner = h.processor._sink
        spy = self

        class Wrapped:
            async def deliver(self, result):
                st, _ = await spy.h.store.get(spy.job_id)
                spy.status_at_deliver.append(st.status if st else None)
                return await inner.deliver(result)

            async def load(self, ref):
                return await inner.load(ref)

        h.processor._sink = Wrapped()


async def big_harness(make_harness, tmp_path, *behaviours):
    s = make_settings(output_dir=str(tmp_path), kv_max_result_bytes=1024)
    return make_harness(*behaviours, settings_obj=s), s


async def test_big_embedding_written_to_sink_before_kv_with_ref(make_harness, tmp_path):
    h, s = await big_harness(make_harness, tmp_path, embed_response(64, 16))
    spy = OrderSpy(h, "emb-big")
    msg = FakeMsg(ejob("emb-big", n=64))
    await h.processor.handle(msg)
    assert msg.actions == [("ack", None)]
    assert spy.status_at_deliver == [JobStatus.PROCESSING]  # sink sebelum KV COMPLETED
    st, _ = await h.store.get("emb-big")
    ref = st.result_ref
    assert st.status == JobStatus.COMPLETED and st.result is None and not st.result_stored
    data = json.loads((tmp_path / "emb-big.json").read_text())
    published = h.js.published[ref.stream_seq - 1][1]
    assert ref.file == str(tmp_path / "emb-big.json") and ref.subject == s.nats_completed_subject
    assert ref.size == len(published) and ref.sha256 == hashlib.sha256(published).hexdigest()
    assert len(st.model_dump_json()) < s.kv_max_result_bytes  # KV tidak menyimpan vektor
    assert data["dim"] == 16 and len(data["embedding"]) == 64


async def test_big_text_result_also_uses_sink_first(make_harness, tmp_path):
    h, _ = await big_harness(make_harness, tmp_path, ok_response("x" * 5000))
    msg = FakeMsg(job("txt-big"))
    await h.processor.handle(msg)
    st, _ = await h.store.get("txt-big")
    assert msg.actions == [("ack", None)] and st.result_ref is not None and st.result_ref.file


async def test_redelivery_replays_big_result_from_file_without_inference(make_harness, tmp_path):
    h, s = await big_harness(make_harness, tmp_path, embed_response(64, 16))
    await h.processor.handle(FakeMsg(ejob("emb-r", n=64)))
    first = h.js.on(s.nats_completed_subject)
    again = FakeMsg(ejob("emb-r", n=64), num_delivered=2)
    await h.processor.handle(again)
    assert again.actions == [("ack", None)] and h.llm.calls == 1
    replayed = h.js.on(s.nats_completed_subject)
    assert len(replayed) == 2 and replayed[1] == first[0]


async def test_replay_falls_back_to_stream_when_file_gone(make_harness, tmp_path):
    h, s = await big_harness(make_harness, tmp_path, embed_response(64, 16))
    await h.processor.handle(FakeMsg(ejob("emb-s", n=64)))
    await asyncio.to_thread(Path(tmp_path / "emb-s.json").unlink)
    again = FakeMsg(ejob("emb-s", n=64), num_delivered=2)
    await h.processor.handle(again)
    assert again.actions == [("ack", None)] and h.llm.calls == 1
    assert (tmp_path / "emb-s.json").exists()  # ditulis ulang dari salinan di stream
    assert len(h.js.on(s.nats_completed_subject)) == 2


async def test_replay_with_tampered_file_and_no_stream_copy_acks_without_sending(make_harness, tmp_path):
    s = make_settings(output_dir=str(tmp_path), kv_max_result_bytes=1024, output_mode="file")
    h = make_harness(embed_response(64, 16), settings_obj=s)
    h.processor._sink = h.processor._sink.__class__(h.processor._sink._sinks[:1])  # hanya FileSink
    await h.processor.handle(FakeMsg(ejob("emb-t", n=64)))
    f = tmp_path / "emb-t.json"
    f.write_text(f.read_text().replace('"dim": 16', '"dim": 17'))
    again = FakeMsg(ejob("emb-t", n=64), num_delivered=2)
    await h.processor.handle(again)
    assert again.actions == [("ack", None)] and h.llm.calls == 1
    assert '"dim": 17' in f.read_text()  # tidak ditimpa dengan hasil yang tidak terverifikasi


async def test_fenced_after_sink_first_naks_and_keeps_new_owner(make_harness, tmp_path):
    h, _ = await big_harness(make_harness, tmp_path)

    async def stolen():
        # Worker lain mengambil alih job selama inference berjalan.
        _, rev = await h.store.get("emb-f")
        await h.store.update("emb-f", JobState(status=JobStatus.PROCESSING, worker_id="other", attempts=2,
                                               lease_until=9e12), rev)
        return embed_response(64, 16)

    h.llm.behaviours.append(stolen)
    msg = FakeMsg(ejob("emb-f", n=64))
    await h.processor.handle(msg)
    assert msg.actions == [("nak", None)]
    st, _ = await h.store.get("emb-f")
    assert st.worker_id == "other" and st.status == JobStatus.PROCESSING  # commit lama ditolak pagar


# --------------------------------------------------------------------- gateway
async def test_gateway_returns_big_result_from_stream(make_harness, tmp_path):
    from aiohttp.test_utils import TestClient, TestServer

    from ai_worker.gateway import Gateway

    h, _ = await big_harness(make_harness, tmp_path, embed_response(64, 16))
    await h.processor.handle(FakeMsg(ejob("emb-g", n=64)))
    gs = make_settings(gateway_api_key="k", kv_max_result_bytes=1024)
    client = TestClient(TestServer(Gateway(gs, h.store, h.js).app()))
    await client.start_server()
    try:
        body = await (await client.get("/v1/jobs/emb-g", headers={"X-API-Key": "k"})).json()
        assert body["status"] == "completed" and body["result_stored"] is False
        assert body["result"]["dim"] == 16 and len(body["result"]["embedding"]) == 64
        assert body["result_ref"]["stream_seq"] is not None
        # Pesan hasil di stream berubah / hilang → result null, tidak error.
        seq = body["result_ref"]["stream_seq"]
        subject, _, headers = h.js.published[seq - 1]
        h.js.published[seq - 1] = (subject, b'{"tampered": true}', headers)
        body = await (await client.get("/v1/jobs/emb-g", headers={"X-API-Key": "k"})).json()
        assert body["status"] == "completed" and body["result"] is None
    finally:
        await client.close()
