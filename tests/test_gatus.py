import httpx

from ai_worker.alerter import GatusReporter, MultiAlerter, TelegramAlerter, build_alerter
from conftest import make_settings


def reporter(**kw):
    pushes = []

    def handler(req: httpx.Request):
        pushes.append({"path": req.url.path, "params": dict(req.url.params), "auth": req.headers.get("authorization")})
        return httpx.Response(200)

    s = make_settings(gatus_url="http://gatus:8080/", gatus_token="tok", alert_failure_threshold=2, **kw)
    r = GatusReporter(s, client=httpx.AsyncClient(transport=httpx.MockTransport(handler)))
    return r, pushes


async def test_push_url_auth_and_success():
    r, pushes = reporter()
    assert await r.push() is True
    assert pushes == [{"path": "/api/v1/endpoints/vm-docker_ai-queue-worker-jobs/external",
                       "params": {"success": "true"}, "auth": "Bearer tok"}]


async def test_failure_threshold_pushes_once_then_recovers():
    r, pushes = reporter()
    r.record_failure("j1", "timeout")
    await r.flush()
    assert pushes == []
    r.record_failure("j2", "timeout")
    r.record_failure("j3", "timeout")  # sudah failing → tidak push ulang
    await r.flush()
    assert len(pushes) == 1
    assert pushes[0]["params"]["success"] == "false"
    assert "kegagalan job beruntun" in pushes[0]["params"]["error"]
    # Heartbeat berikutnya tetap melaporkan gagal (alasan terbaru).
    await r.push()
    assert pushes[-1]["params"]["success"] == "false" and "j3" in pushes[-1]["params"]["error"]
    r.record_success()
    await r.flush()
    assert pushes[-1]["params"] == {"success": "true"}


async def test_incident_reported_once():
    r, pushes = reporter()
    r.notify("dlq_publish_failed", "Publish DLQ gagal")
    await r.flush()
    assert pushes[-1]["params"] == {"success": "false", "error": "Publish DLQ gagal"}
    await r.push()
    assert pushes[-1]["params"] == {"success": "true"}
    r.notify("job_failures", "diabaikan, tercakup record_failure")
    await r.flush()
    assert len(pushes) == 2


async def test_push_errors_never_raise():
    def boom(req):
        raise httpx.ConnectError("down", request=req)

    s = make_settings(gatus_url="http://gatus:8080", gatus_token="tok")
    r = GatusReporter(s, client=httpx.AsyncClient(transport=httpx.MockTransport(boom)))
    assert await r.push() is False


def test_build_alerter_selection():
    only_log = build_alerter(make_settings())
    assert [type(a) for a in only_log.alerters] == [TelegramAlerter]
    gatus = build_alerter(make_settings(gatus_url="http://g", gatus_token="t"))
    assert [type(a) for a in gatus.alerters] == [GatusReporter]
    both = build_alerter(make_settings(gatus_url="http://g", gatus_token="t",
                                       telegram_bot_token="1:a", telegram_chat_id="2"))
    assert isinstance(both, MultiAlerter) and len(both.alerters) == 2
