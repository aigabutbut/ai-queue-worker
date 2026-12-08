"""Opsi login NATS: user/password hanya dikirim bila password terisi (mode open tetap jalan tanpa password)."""

from __future__ import annotations

from pydantic import SecretStr

from agent_runner.config import RunnerSettings
from ai_worker.config import Settings
from ai_worker.natsauth import auth_options


def test_user_without_password_sends_nothing() -> None:
    assert auth_options("aiq-worker", None) == {}
    assert auth_options("aiq-worker", "") == {}
    assert auth_options("aiq-worker", SecretStr("")) == {}


def test_user_and_password() -> None:
    assert auth_options("aiq-worker", SecretStr("rahasia")) == {"user": "aiq-worker", "password": "rahasia"}
    assert auth_options("aiq-worker", "rahasia") == {"user": "aiq-worker", "password": "rahasia"}


def test_password_without_user_is_ignored() -> None:
    assert auth_options(None, SecretStr("rahasia")) == {}
    assert auth_options("", "rahasia") == {}


def test_token() -> None:
    assert auth_options(None, None, SecretStr("tok")) == {"token": "tok"}
    assert auth_options("u", "p", "tok") == {"user": "u", "password": "p", "token": "tok"}
    assert auth_options(None, None, SecretStr("")) == {}


def test_settings_read_credentials_from_env(monkeypatch) -> None:
    monkeypatch.setenv("NATS_USER", "aiq-worker")
    monkeypatch.setenv("NATS_PASSWORD", "")
    s = Settings(_env_file=None)
    assert auth_options(s.nats_user, s.nats_password, s.nats_token) == {}
    monkeypatch.setenv("NATS_PASSWORD", "rahasia-panjang")
    s = Settings(_env_file=None)
    assert auth_options(s.nats_user, s.nats_password, s.nats_token) == {"user": "aiq-worker",
                                                                         "password": "rahasia-panjang"}
    monkeypatch.setenv("NATS_USER", "agent-runner")
    r = RunnerSettings(_env_file=None)
    assert auth_options(r.nats_user, r.nats_password, r.nats_token) == {"user": "agent-runner",
                                                                        "password": "rahasia-panjang"}
    assert "rahasia" not in repr(r)
