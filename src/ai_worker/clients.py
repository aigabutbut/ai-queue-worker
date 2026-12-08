"""Klien HTTP gateway dan kind yang boleh mereka pakai (Langkah 13.1b).

`GATEWAY_CLIENTS_JSON` = `{"<nama>": {"key_sha256": "<hex sha256 dari API key>", "kinds": ["*", "cloud-analysis"]}}`.

* Yang disimpan hanya hash sha256 key, bukan key-nya.
* `kinds`: daftar kind yang boleh dipakai klien. `"*"` = semua kind **lokal** (`provider: local`). Kind cloud
  harus disebut namanya satu per satu, sehingga klien lama tidak pernah bisa mengirim ke cloud tanpa sengaja.
* `GATEWAY_API_KEY` lama tetap jalan sebagai klien `default` dengan `kinds: ["*"]` (lokal saja).
"""

from __future__ import annotations

import hashlib
import hmac
import json
import re

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from .models import CLIENT_NAME_PATTERN
from .routes import KIND_PATTERN, RouteTable

DEFAULT_CLIENT = "default"
ANONYMOUS_CLIENT = "anonymous"  # gateway tanpa key sama sekali (tidak disarankan)
ALL_LOCAL = "*"


class ClientError(ValueError):
    """`GATEWAY_CLIENTS_JSON` tidak valid."""


class GatewayClient(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    key_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    kinds: tuple[str, ...] = (ALL_LOCAL,)


def key_hash(key: str) -> str:
    return hashlib.sha256(key.encode()).hexdigest()


class ClientTable:
    def __init__(self, clients: dict[str, GatewayClient]) -> None:
        self.clients = clients

    @classmethod
    def parse(cls, raw: str | None, *, legacy_key: str | None, routes: RouteTable | None) -> ClientTable:
        clients: dict[str, GatewayClient] = {}
        if raw:
            try:
                data = json.loads(raw)
            except ValueError as exc:
                raise ClientError(f"GATEWAY_CLIENTS_JSON bukan JSON yang valid: {exc}") from None
            if not isinstance(data, dict) or not data:
                raise ClientError("GATEWAY_CLIENTS_JSON harus objek {nama: {key_sha256, kinds}} yang tidak kosong")
            for name, spec in data.items():
                if not isinstance(name, str) or not re.match(CLIENT_NAME_PATTERN, name):
                    raise ClientError(f"nama klien {name!r} tidak valid (pola {CLIENT_NAME_PATTERN})")
                try:
                    client = GatewayClient.model_validate(spec)
                except ValidationError as exc:
                    first = exc.errors()[0]
                    where = ".".join(str(p) for p in first["loc"]) or "<klien>"
                    raise ClientError(f"klien {name!r}: {where}: {first['msg']}") from None
                for kind in client.kinds:
                    if kind == ALL_LOCAL:
                        continue
                    if not re.match(KIND_PATTERN, kind):
                        raise ClientError(f"klien {name!r}: kind {kind!r} tidak valid")
                    if routes is not None and kind not in routes:
                        raise ClientError(f"klien {name!r}: kind {kind!r} tidak ada di tabel rute")
                clients[name] = client
        if legacy_key:
            if DEFAULT_CLIENT in clients:
                raise ClientError(f"nama klien {DEFAULT_CLIENT!r} dicadangkan untuk GATEWAY_API_KEY")
            clients[DEFAULT_CLIENT] = GatewayClient(key_sha256=key_hash(legacy_key))
        hashes = [c.key_sha256 for c in clients.values()]
        if len(set(hashes)) != len(hashes):
            raise ClientError("dua klien gateway memakai API key yang sama")
        return cls(clients)

    @property
    def auth_required(self) -> bool:
        return bool(self.clients)

    def identify(self, supplied: str) -> str | None:
        """Nama klien pemilik key, atau None. Semua hash dibandingkan (tanpa berhenti di kecocokan pertama)."""
        digest = key_hash(supplied)
        found = None
        for name, client in self.clients.items():
            if hmac.compare_digest(digest, client.key_sha256):
                found = name
        return found

    def allows(self, client: str, kind: str, routes: RouteTable | None) -> bool:
        """Boleh klien ini mengirim job ke `kind`? Tanpa tabel rute (gateway v1) selalu boleh."""
        if routes is None:
            return True
        route = routes.get(kind)
        if route is None:
            return False
        kinds = self.clients[client].kinds if client in self.clients else (ALL_LOCAL,)
        if kind in kinds:
            return True
        return ALL_LOCAL in kinds and not route.is_cloud
