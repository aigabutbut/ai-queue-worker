"""E2E `ai_common.lease` terhadap nats-server asli: release setelah diambil alih / key hilang harus diam.

nats-py melempar BadRequestError err_code 10071 (bukan KeyWrongLastSequenceError) untuk `delete(last=)` basi;
FakeKV unit meniru perilaku ini, tes ini membuktikannya di server asli. Jalankan: pytest -m e2e
"""

from __future__ import annotations

import json
import subprocess

import nats
import pytest
from nats.js.api import KeyValueConfig

from ai_common.lease import KvLease
from e2e_stack import find_nats_server, free_port, wait_port

NATS_BIN = find_nats_server()

pytestmark = [
    pytest.mark.e2e,
    pytest.mark.skipif(NATS_BIN is None, reason="nats-server tidak ditemukan (set NATS_SERVER_BIN)"),
]


class Clock:
    def __init__(self) -> None:
        self.now = 1_000.0

    def __call__(self) -> float:
        return self.now


def make_lease(kv, clock: Clock, holder: str) -> KvLease:
    def make_value(until: float) -> bytes:
        return json.dumps({"holder": holder, "lease_until": until}).encode()

    def read_expiry(raw: bytes) -> float | None:
        try:
            return float(json.loads(raw)["lease_until"])
        except (ValueError, KeyError, TypeError):
            return None

    return KvLease(kv, "leader", ttl=10, make_value=make_value, read_expiry=read_expiry, clock=clock)


@pytest.fixture
def nats_url(tmp_path):
    port = free_port()
    with open(tmp_path / "nats.log", "w") as log:
        proc = subprocess.Popen([NATS_BIN, "-js", "-a", "127.0.0.1", "-p", str(port), "-sd", str(tmp_path / "js")],
                                stdout=log, stderr=subprocess.STDOUT)
        try:
            wait_port(port)
            yield f"nats://127.0.0.1:{port}"
        finally:
            proc.terminate()
            proc.wait(10)


@pytest.fixture
async def kv(nats_url):
    nc = await nats.connect(nats_url)
    try:
        yield await nc.jetstream().create_key_value(KeyValueConfig(bucket="LEASE_E2E", history=1))
    finally:
        await nc.close()


async def test_release_after_takeover_is_quiet_and_keeps_new_holder(kv):
    clock = Clock()
    a, b = make_lease(kv, clock, "a"), make_lease(kv, clock, "b")
    assert await a.acquire() == "created"
    clock.now += 11
    assert await b.acquire() == "taken_over"
    await a.release()  # revisi a basi: tidak boleh melempar, tidak boleh menghapus milik b
    assert a.revision is None
    assert json.loads((await kv.get("leader")).value)["holder"] == "b"


async def test_release_when_key_already_gone_is_quiet(kv):
    a = make_lease(kv, Clock(), "a")
    await a.acquire()
    await kv.delete("leader")
    await a.release()
    assert a.revision is None
