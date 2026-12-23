import json

import httpx
import pytest

from ai_worker.errors import InvalidJobError, PermanentJobError, TransientLLMError
from ai_worker.llm_client import LlamaClient, Progress
from ai_worker.models import parse_job
from conftest import make_settings

OK_BODY = {"model": "qwen", "choices": [{"message": {"role": "assistant", "content": "jawaban"},
                                         "finish_reason": "stop"}], "usage": {"total_tokens": 9}}


def client_with(handler, **settings_kw) -> tuple[LlamaClient, list[httpx.Request]]:
    seen: list[httpx.Request] = []

    def wrapped(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return handler(request, len(seen))

    s = make_settings(llm_base_url="http://llama:8080", **settings_kw)
    http = httpx.AsyncClient(base_url=s.llm_base_url, transport=httpx.MockTransport(wrapped))
    return LlamaClient(s, client=http), seen


def a_job(**params):
    raw = json.dumps({"job_id": "j1", "prompt": "hai", "params": params}).encode()
    return parse_job(raw, max_bytes=10_000, max_tokens_cap=4096)


async def test_success_and_payload():
    llm, seen = client_with(lambda r, n: httpx.Response(200, json=OK_BODY))
    resp = await llm.chat(a_job(temperature=0.2))
    assert resp.content == "jawaban" and resp.attempts == 1 and resp.usage == {"total_tokens": 9}
    body = json.loads(seen[0].content)
    assert seen[0].url.path == "/v1/chat/completions"
    assert body["temperature"] == 0.2 and body["max_tokens"] == 1024 and body["stream"] is False
    assert body["messages"] == [{"role": "user", "content": "hai"}]


async def test_reasoning_effort_is_forwarded_only_when_set():
    llm, seen = client_with(lambda r, n: httpx.Response(200, json=OK_BODY))
    await llm.chat(a_job(reasoning_effort="high"))
    await llm.chat(a_job())
    assert json.loads(seen[0].content)["reasoning_effort"] == "high"
    assert "reasoning_effort" not in json.loads(seen[1].content)
    with pytest.raises(InvalidJobError):
        a_job(reasoning_effort="gila")


async def test_503_then_success():
    llm, seen = client_with(lambda r, n: httpx.Response(503) if n < 3 else httpx.Response(200, json=OK_BODY))
    resp = await llm.chat(a_job())
    assert resp.attempts == 3 and len(seen) == 3


async def test_timeout_exhausts_retries():
    def handler(r, n):
        raise httpx.ReadTimeout("slow", request=r)

    llm, seen = client_with(handler, llm_max_retries=3)
    with pytest.raises(TransientLLMError, match="timeout"):
        await llm.chat(a_job())
    assert len(seen) == 4


@pytest.mark.parametrize("status", [400, 404, 422])
async def test_4xx_is_permanent_without_retry(status):
    llm, seen = client_with(lambda r, n: httpx.Response(status, text="bad"))
    with pytest.raises(PermanentJobError):
        await llm.chat(a_job())
    assert len(seen) == 1


async def test_malformed_body_is_transient():
    llm, seen = client_with(lambda r, n: httpx.Response(200, json={"choices": []}), llm_max_retries=1)
    with pytest.raises(TransientLLMError):
        await llm.chat(a_job())
    assert len(seen) == 2


async def test_health_check():
    llm, _ = client_with(lambda r, n: httpx.Response(200 if n == 1 else 503))
    assert await llm.health_check() is True
    assert await llm.health_check() is False


@pytest.mark.parametrize("handler,unavailable", [
    (lambda r, n: (_ for _ in ()).throw(httpx.ConnectError("refused", request=r)), True),
    (lambda r, n: httpx.Response(503, json={"error": "Loading model"}), True),
    (lambda r, n: httpx.Response(500), False),
    (lambda r, n: (_ for _ in ()).throw(httpx.ReadTimeout("slow", request=r)), False),
])
async def test_unavailable_classification(handler, unavailable):
    llm, _ = client_with(handler, llm_max_retries=0)
    with pytest.raises(TransientLLMError) as ei:
        await llm.chat(a_job())
    assert ei.value.unavailable is unavailable


def _body(content, finish):
    return {"model": "m", "choices": [{"message": {"role": "assistant", "content": content},
                                       "finish_reason": finish}], "usage": {"completion_tokens": 64}}


@pytest.mark.parametrize("content", ["", "   \n", None])
async def test_empty_answer_when_tokens_exhausted_is_permanent(content):
    llm, seen = client_with(lambda r, n: httpx.Response(200, json=_body(content, "length")))
    with pytest.raises(PermanentJobError, match="max_tokens"):
        await llm.chat(a_job(max_tokens=64))
    assert len(seen) == 1  # tidak di-retry


async def test_empty_answer_with_stop_is_retried_then_succeeds():
    llm, seen = client_with(lambda r, n: httpx.Response(200, json=_body("" if n == 1 else "ok", "stop")))
    resp = await llm.chat(a_job())
    assert resp.content == "ok" and len(seen) == 2


async def test_truncated_but_nonempty_answer_is_kept():
    llm, _ = client_with(lambda r, n: httpx.Response(200, json=_body("jawaban terpotong", "length")))
    resp = await llm.chat(a_job(max_tokens=8))
    assert resp.content == "jawaban terpotong" and resp.finish_reason == "length"


async def test_health_check_custom_path():
    llm, seen = client_with(lambda r, n: httpx.Response(200 if r.url.path == "/api/health" else 404),
                            llm_health_path="/api/health")
    assert await llm.health_check() is True
    assert seen[0].url.path == "/api/health"


async def test_health_check_default_path_is_llama():
    llm, seen = client_with(lambda r, n: httpx.Response(200))
    await llm.health_check()
    assert seen[0].url.path == "/health"


async def test_503_is_plain_transient_when_not_loading():
    # Proxy cloud (9router): 503 = upstream gagal → bukan "llama memuat model", job dihitung & di-backoff.
    llm, seen = client_with(lambda r, n: httpx.Response(503, json={"error": "all providers failed"}),
                            llm_max_retries=1, llm_503_is_loading=False)
    with pytest.raises(TransientLLMError) as ei:
        await llm.chat(a_job())
    assert ei.value.unavailable is False and len(seen) == 2


# ----------------------------------------------------------------- LLM_STREAM (proxy cloud, 9router)
def sse(*events: str) -> bytes:
    return "".join(f"{e}\n\n" for e in events).encode()


def chunk(content=None, finish=None, **extra) -> str:
    delta = {"content": content} if content is not None else {}
    body = {"model": "deepseek/v4-flash", "choices": [{"index": 0, "delta": delta, "finish_reason": finish}], **extra}
    return "data: " + json.dumps(body)


USAGE = {"prompt_tokens": 20, "completion_tokens": 3, "total_tokens": 23, "cost": 0.00001}


async def test_stream_aggregates_chunks_and_usage():
    events = sse(": OPENROUTER PROCESSING", chunk("Bi", provider="Cohere"), chunk("ru"), chunk(finish="stop"),
                 'data: {"choices": [], "usage": ' + json.dumps(USAGE) + "}", "data: [DONE]")
    llm, seen = client_with(lambda r, n: httpx.Response(200, content=events,
                                                        headers={"content-type": "text/event-stream"}),
                            llm_stream=True)
    resp = await llm.chat(a_job())
    assert resp.content == "Biru" and resp.finish_reason == "stop" and resp.model == "deepseek/v4-flash"
    assert resp.usage == USAGE and resp.raw["provider"] == "Cohere"
    body = json.loads(seen[0].content)
    assert body["stream"] is True and body["stream_options"] == {"include_usage": True}


async def test_stream_off_by_default_payload():
    llm, seen = client_with(lambda r, n: httpx.Response(200, json=OK_BODY))
    await llm.chat(a_job())
    body = json.loads(seen[0].content)
    assert body["stream"] is False and "stream_options" not in body


async def test_stream_finish_without_done_marker_is_ok():
    llm, _ = client_with(lambda r, n: httpx.Response(200, content=sse(chunk("ok", finish="stop"))), llm_stream=True)
    assert (await llm.chat(a_job())).content == "ok"


async def test_stream_503_is_retried():
    ok = sse(chunk("ok", finish="stop"), "data: [DONE]")
    llm, seen = client_with(
        lambda r, n: httpx.Response(503, text="busy") if n == 1 else httpx.Response(200, content=ok), llm_stream=True)
    resp = await llm.chat(a_job())
    assert resp.attempts == 2 and len(seen) == 2


async def test_stream_4xx_is_permanent():
    llm, seen = client_with(lambda r, n: httpx.Response(400, text="bad request"), llm_stream=True)
    with pytest.raises(PermanentJobError, match="400"):
        await llm.chat(a_job())
    assert len(seen) == 1


@pytest.mark.parametrize("events,msg", [
    (sse(chunk("setengah")), "terputus"),
    (sse(chunk("x"), 'data: {"error": {"message": "upstream rusak"}}'), "upstream rusak"),
    (sse("data: {bukan json"), "tidak valid"),
])
async def test_stream_broken_is_transient(events, msg):
    llm, seen = client_with(lambda r, n: httpx.Response(200, content=events), llm_stream=True, llm_max_retries=1)
    with pytest.raises(TransientLLMError, match=msg):
        await llm.chat(a_job())
    assert len(seen) == 2


async def test_stream_empty_answer_with_length_is_permanent():
    llm, _ = client_with(lambda r, n: httpx.Response(200, content=sse(chunk(finish="length"), "data: [DONE]")),
                         llm_stream=True)
    with pytest.raises(PermanentJobError, match="max_tokens"):
        await llm.chat(a_job())


class _TimeoutMidStream(httpx.AsyncByteStream):
    async def __aiter__(self):
        yield (chunk("awal") + "\n\n").encode()
        raise httpx.ReadTimeout("lambat")


async def test_stream_read_timeout_mid_stream_is_transient():
    llm, _ = client_with(lambda r, n: httpx.Response(200, stream=_TimeoutMidStream()), llm_stream=True,
                         llm_max_retries=0)
    with pytest.raises(TransientLLMError, match="timeout"):
        await llm.chat(a_job())


def _len_body(content, finish="length", tokens=10):
    return {"model": "qwen", "choices": [{"message": {"role": "assistant", "content": content},
                                          "finish_reason": finish}], "usage": {"completion_tokens": tokens}}


async def test_continue_off_by_default_keeps_truncated():
    llm, seen = client_with(lambda r, n: httpx.Response(200, json=_len_body("setengah")))
    resp = await llm.chat(a_job())
    assert resp.content == "setengah" and resp.finish_reason == "length" and len(seen) == 1


async def test_continue_prefill_joins_parts():
    parts = [_len_body('{"a": 1, '), _len_body('"b": 2'), _len_body("}", finish="stop", tokens=1)]
    llm, seen = client_with(lambda r, n: httpx.Response(200, json=parts[n - 1]), llm_continue_max=3,
                            llm_continue_mode="prefill")
    resp = await llm.chat(a_job())
    assert resp.content == '{"a": 1, "b": 2}' and resp.finish_reason == "stop"
    assert resp.usage == {"completion_tokens": 21}
    last = json.loads(seen[2].content)["messages"]
    assert last[-1] == {"role": "assistant", "content": '{"a": 1, "b": 2'}  # prefill: jawaban parsial terakhir
    assert last[0] == {"role": "user", "content": "hai"}


async def test_continue_user_mode_and_max_rounds():
    llm, seen = client_with(lambda r, n: httpx.Response(200, json=_len_body(f"p{n} ")), llm_continue_max=2)
    resp = await llm.chat(a_job())
    assert resp.content == "p1 p2 p3 " and resp.finish_reason == "length" and len(seen) == 3
    msgs = json.loads(seen[1].content)["messages"]
    assert msgs[-2] == {"role": "assistant", "content": "p1 "} and msgs[-1]["role"] == "user"


async def test_continue_failure_returns_partial():
    def handler(r, n):
        return httpx.Response(200, json=_len_body("awal")) if n == 1 else httpx.Response(400, text="context full")
    llm, seen = client_with(handler, llm_continue_max=3)
    resp = await llm.chat(a_job())
    assert resp.content == "awal" and resp.finish_reason == "length" and len(seen) == 2


OLD = "Baris pertama sudah selesai ditulis.\nBaris kedua juga selesai.\n"


async def test_broken_stream_is_resumed_from_last_whole_line():
    def handler(r, n):
        return httpx.Response(200, content=sse(chunk(OLD), chunk("Baris ke")) if n == 1 else
                              sse(chunk("Baris ketiga."), chunk(finish="stop"), "data: [DONE]"))
    llm, seen = client_with(handler, llm_stream=True, llm_max_retries=1)
    assert (await llm.chat(a_job())).content == OLD + "Baris ketiga."
    msgs = json.loads(seen[1].content)["messages"]
    assert msgs[1] == {"role": "assistant", "content": OLD} and "Baris kedua juga selesai." in msgs[2]["content"]


async def test_progress_survives_failure_and_is_resumed_by_next_call():
    llm, _ = client_with(lambda r, n: httpx.Response(200, stream=_TimeoutMidStream()), llm_stream=True,
                         llm_max_retries=0)
    progress = Progress(OLD)
    with pytest.raises(TransientLLMError):
        await llm.chat(a_job(), progress)
    assert progress.text == OLD + "awal"
    llm2, _ = client_with(lambda r, n: httpx.Response(200, json=_len_body("akhir", "stop")))
    assert (await llm2.chat(a_job(), progress)).content == OLD + "akhir"


async def test_model_that_rewrites_from_the_top_replaces_old_text():
    whole = OLD + "Baris ketiga."
    llm, _ = client_with(lambda r, n: httpx.Response(200, json=_len_body(whole, "stop")))
    assert (await llm.chat(a_job(), Progress(OLD))).content == whole
    assert Progress(OLD, OLD[:20]).text == OLD  # terputus lagi sebelum menyusul teks lama
    assert Progress(OLD, whole).text == whole


@pytest.mark.parametrize("bad", [httpx.Response(400, text="context full"),
                                 httpx.Response(200, json=_len_body("", "stop"))])
async def test_unresumable_text_restarts_from_scratch(bad):
    llm, seen = client_with(lambda r, n: bad if n == 1 else httpx.Response(200, json=_len_body("utuh", "stop")))
    assert (await llm.chat(a_job(), Progress(OLD))).content == "utuh"
    assert json.loads(seen[1].content)["messages"] == [{"role": "user", "content": "hai"}]


async def test_failed_restart_and_rejected_model_keep_old_text():
    for code, calls in ((400, 2), (403, 1)):  # 403 = model ditolak: jangan buang teks, jangan coba dari awal
        llm, seen = client_with(lambda r, n, c=code: httpx.Response(c, text="x"))
        progress = Progress(OLD)
        with pytest.raises(PermanentJobError):
            await llm.chat(a_job(), progress)
        assert progress.text == OLD and len(seen) == calls


def test_reopened_code_fence_is_dropped_only_while_fence_is_open():
    for old, new, want in (("```json\n[\n", "```json\n1]\n```", "```json\n[\n1]\n```"),
                           ("```json\n[]\n", "```\nselesai", "```json\n[]\n```\nselesai"),
                           ("Contoh:\n", "```json\n[]\n```", "Contoh:\n```json\n[]\n```")):
        progress = Progress(old)
        progress.finish(new)
        assert progress.text == want
