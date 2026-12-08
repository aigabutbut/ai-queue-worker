"""Opsi login NATS yang sama untuk worker, gateway, dan agent-runner (skrip di scripts/ punya salinan kecil sendiri).

Aturan: user + password hanya dikirim bila password tidak kosong. Compose mengisi `NATS_USER` per service
(mis. `aiq-worker`) dengan password dari stack.env yang boleh kosong selama NATS masih mode `open`; tanpa aturan
ini klien akan mencoba login dengan password kosong. Token (`NATS_TOKEN`) dikirim bila tidak kosong.
"""

from __future__ import annotations

from typing import Any

from pydantic import SecretStr


def _secret(value: SecretStr | str | None) -> str:
    if value is None:
        return ""
    return value.get_secret_value() if isinstance(value, SecretStr) else value


def auth_options(user: str | None, password: SecretStr | str | None,
                 token: SecretStr | str | None = None) -> dict[str, Any]:
    """Argumen login untuk `nats.connect(**opts)`; kosong bila tidak ada kredensial yang lengkap."""
    opts: dict[str, Any] = {}
    pw = _secret(password)
    if user and pw:
        opts["user"] = user
        opts["password"] = pw
    tok = _secret(token)
    if tok:
        opts["token"] = tok
    return opts

