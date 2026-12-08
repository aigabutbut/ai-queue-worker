import json

import httpx
import pytest

from ai_worker.errors import PermanentJobError, TransientLLMError
from ai_worker.llm_client import LlamaClient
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
