import json

import httpx

from ai_worker.alerter import TelegramAlerter
from conftest import make_settings


class Clock:
    def __init__(self):
        self.t = 0.0

    def __call__(self):
        return self.t


def alerter(**kw):
    sent = []

    def handler(req: httpx.Request):
        sent.append(json.loads(req.content)["text"])
        return httpx.Response(200, json={"ok": True})

    s = make_settings(telegram_bot_token="1:abc", telegram_chat_id="99", alert_failure_threshold=3,
                      alert_cooldown_seconds=600, llm_health_fail_threshold=2, **kw)
    clock = Clock()
    a = TelegramAlerter(s, client=httpx.AsyncClient(transport=httpx.MockTransport(handler)), clock=clock)
    return a, sent, clock


async def test_failure_threshold_cooldown_and_recovery():
    a, sent, clock = alerter()
    a.record_failure("j1", "timeout")
    a.record_failure("j2", "timeout")
    await a.flush()
    assert sent == []
    a.record_failure("j3", "timeout")
    a.record_failure("j4", "timeout")  # masih dalam cooldown
    await a.flush()
    assert len(sent) == 1 and "3 kegagalan" in sent[0] and "j3" in sent[0]
    clock.t = 601
    a.record_failure("j5", "timeout")
    await a.flush()
    assert len(sent) == 2
    a.record_success()
    await a.flush()
    assert "pulih" in sent[-1] and a.consecutive_failures == 0


async def test_llm_down_and_recovered():
    a, sent, _ = alerter()
    a.record_llm_health(False)
    a.record_llm_health(False)
    a.record_llm_health(True)
    await a.flush()
    assert len(sent) == 2 and "tidak merespons" in sent[0] and "kembali" in sent[1]


async def test_disabled_and_network_errors_never_raise():
    s = make_settings()
    a = TelegramAlerter(s)
    assert await a.send("k", "x") is False
    await a.aclose()

    def boom(req):
        raise httpx.ConnectError("down", request=req)

    s2 = make_settings(telegram_bot_token="1:abc", telegram_chat_id="99")
    b = TelegramAlerter(s2, client=httpx.AsyncClient(transport=httpx.MockTransport(boom)))
    assert await b.send("k", "x") is False
