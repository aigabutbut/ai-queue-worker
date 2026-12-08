import pytest
from pydantic import ValidationError

from conftest import make_settings


def test_defaults_valid():
    s = make_settings()
    assert s.effective_max_ack_pending == s.worker_concurrency
    assert s.heartbeat_interval == pytest.approx(5)
    assert s.writes_file and s.publishes_nats


def test_env_file_loading(tmp_path, monkeypatch):
    env = tmp_path / ".env"
    env.write_text(
        "NATS_URL=nats://nats:4222\nLLM_BASE_URL=http://llama:8080/v1/\nLLM_MAX_RETRIES=2\n"
        "NATS_STREAM_SUBJECTS=jobs.ai.>,other.>\nOUTPUT_MODE=file\n"
    )
    from ai_worker.config import Settings
    s = Settings(_env_file=str(env))
    assert s.nats_url == "nats://nats:4222"
    assert s.llm_base_url == "http://llama:8080"  # '/v1' dan '/' dibuang
    assert s.llm_max_retries == 2
    assert s.nats_stream_subjects == ["jobs.ai.>", "other.>"]
    assert s.writes_file and not s.publishes_nats


@pytest.mark.parametrize("kwargs", [
    {"max_processing_attempts": 5, "nats_max_deliver": 5},
    {"llm_max_concurrency": 4, "worker_concurrency": 2},
    {"nats_max_ack_pending": 1, "worker_concurrency": 2},
    {"telegram_bot_token": "x"},
    {"llm_default_max_tokens": 9000},
    {"log_level": "verbose"},
    {"llm_health_path": "health"},
    {"llm_health_path": "http://x/health"},
])
def test_invalid_combinations(kwargs):
    with pytest.raises(ValidationError):
        make_settings(**kwargs)


def test_nak_delay_is_capped():
    s = make_settings(nats_nak_delay_base=5, nats_nak_delay_max=30)
    assert [s.nak_delay(n) for n in (1, 2, 3, 4, 5)] == [5, 10, 20, 30, 30]


def test_secret_not_in_repr():
    s = make_settings(telegram_bot_token="123:SECRET", telegram_chat_id="42")
    assert "SECRET" not in repr(s)
    assert s.telegram_enabled


def test_backend_health_defaults_and_override():
    s = make_settings()
    assert s.llm_health_path == "/health" and s.llm_503_is_loading is True
    s = make_settings(llm_health_path=" /api/health ", llm_503_is_loading=False)
    assert s.llm_health_path == "/api/health" and s.llm_503_is_loading is False
