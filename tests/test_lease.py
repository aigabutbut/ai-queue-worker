"""Langkah 8a: helper lease bersama `ai_common.lease` (klaim, renew, ambil alih kedaluwarsa, release)."""

import json

import pytest

from ai_common.lease import KvLease, LeaseConflict
from conftest import FakeKV


class Clock:
    def __init__(self, now: float = 1_000.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now


def lease(kv, clock, *, holder="a", ttl=30.0, sleep=None):
    async def no_sleep(_):
        return None

    def make_value(until: float) -> bytes:
        return json.dumps({"holder": holder, "lease_until": until}).encode()

    def read_expiry(raw: bytes) -> float | None:
        try:
            return float(json.loads(raw)["lease_until"])
        except (ValueError, KeyError, TypeError):
            return None

    return KvLease(kv, "k", ttl=ttl, make_value=make_value, read_expiry=read_expiry, clock=clock,
                   sleep=sleep or no_sleep)


def holder(kv) -> str:
    return json.loads(kv.data["k"].value)["holder"]


async def test_acquire_free_key_creates():
    kv, clock = FakeKV(), Clock()
    a = lease(kv, clock)
    assert await a.acquire() == "created"
    assert holder(kv) == "a" and json.loads(kv.data["k"].value)["lease_until"] == 1_030.0
    assert a.revision == kv.data["k"].revision and not a.lost


async def test_expired_lease_is_taken_over_without_waiting():
    kv, clock = FakeKV(), Clock()
    await lease(kv, clock, holder="a").acquire()
    clock.now += 31
    slept: list[float] = []

    async def sleep(s):
        slept.append(s)

    b = lease(kv, clock, holder="b", sleep=sleep)
    assert await b.acquire(settle=10) == "taken_over"
    assert holder(kv) == "b" and slept == []


async def test_unreadable_value_counts_as_expired():
    kv, clock = FakeKV(), Clock()
    await kv.create("k", b"bukan json")
    assert await lease(kv, clock, holder="b").acquire() == "taken_over"


async def test_live_lease_without_settle_conflicts():
    kv, clock = FakeKV(), Clock()
    await lease(kv, clock, holder="a").acquire()
    with pytest.raises(LeaseConflict) as exc:
        await lease(kv, clock, holder="b").acquire()
    assert exc.value.reason == "live" and holder(kv) == "a"


async def test_live_but_abandoned_lease_taken_over_after_settle():
    kv, clock = FakeKV(), Clock()
    await lease(kv, clock, holder="a").acquire()  # tidak diperbarui lagi (crash)
    slept: list[float] = []

    async def sleep(s):
        slept.append(s)
        clock.now += s

    b = lease(kv, clock, holder="b", sleep=sleep)
    assert await b.acquire(settle=10) == "taken_over"
    assert slept == [10] and holder(kv) == "b"


async def test_live_lease_renewed_during_settle_conflicts():
    kv, clock = FakeKV(), Clock()
    a = lease(kv, clock, holder="a")
    await a.acquire()

    async def sleep(s):
        clock.now += s
        await a.renew()

    with pytest.raises(LeaseConflict) as exc:
        await lease(kv, clock, holder="b", sleep=sleep).acquire(settle=10)
    assert exc.value.reason == "live" and holder(kv) == "a"


async def test_takeover_race_conflicts():
    kv, clock = FakeKV(), Clock()
    await lease(kv, clock, holder="a").acquire()
    clock.now += 31
    b = lease(kv, clock, holder="b")
    real_get = kv.get

    async def racing_get(key):
        entry = await real_get(key)
        await kv.update(key, b'{"holder": "c", "lease_until": 0}', last=entry.revision)  # instance lain duluan
        kv.get = real_get
        return entry

    kv.get = racing_get
    with pytest.raises(LeaseConflict) as exc:
        await b.acquire()
    assert exc.value.reason == "changed" and holder(kv) == "c"


async def test_renew_extends_lease():
    kv, clock = FakeKV(), Clock()
    a = lease(kv, clock)
    await a.acquire()
    clock.now += 20
    assert await a.renew() is True
    assert json.loads(kv.data["k"].value)["lease_until"] == clock.now + 30


async def test_renew_after_takeover_marks_lost_and_never_writes():
    kv, clock = FakeKV(), Clock()
    a = lease(kv, clock, holder="a")
    await a.acquire()
    clock.now += 31
    await lease(kv, clock, holder="b").acquire()
    assert await a.renew() is False and a.lost
    assert await a.renew() is False
    await a.release()
    assert holder(kv) == "b"


async def test_release_deletes_only_own_record():
    kv, clock = FakeKV(), Clock()
    a = lease(kv, clock)
    await a.acquire()
    await a.release()
    assert "k" not in kv.data and a.revision is None
    await a.release()  # idempoten
    assert await lease(kv, clock, holder="b").acquire() == "created"


async def test_release_when_key_already_gone_is_quiet():
    kv, clock = FakeKV(), Clock()
    a = lease(kv, clock)
    await a.acquire()
    del kv.data["k"]
    await a.release()
    assert a.revision is None


async def test_renew_before_acquire_is_noop():
    kv, clock = FakeKV(), Clock()
    assert await lease(kv, clock).renew() is False and kv.data == {}


async def test_release_after_takeover_is_quiet_and_keeps_new_holder():
    kv, clock = FakeKV(), Clock()
    a = lease(kv, clock, holder="a")
    await a.acquire()
    clock.now += 31
    await lease(kv, clock, holder="b").acquire()
    await a.release()  # revisi a basi → BadRequestError 10071 di NATS asli, harus diam
    assert a.revision is None and holder(kv) == "b"


async def test_release_propagates_other_bad_request():
    from nats.js.errors import BadRequestError

    kv, clock = FakeKV(), Clock()
    a = lease(kv, clock)
    await a.acquire()

    async def broken_delete(key, last=None):
        raise BadRequestError(code=400, err_code=10999, description="lain")

    kv.delete = broken_delete
    with pytest.raises(BadRequestError):
        await a.release()
    assert a.revision is None


class TimeoutAfterWriteKV(FakeKV):
    """Update ke-n ditulis server tapi klien menerima TimeoutError (balasan NATS hilang)."""

    def __init__(self) -> None:
        super().__init__()
        self.lose_reply = 0  # berapa update berikutnya yang balasannya hilang

    async def update(self, key, value, last=None):
        rev = await super().update(key, value, last)
        if self.lose_reply:
            self.lose_reply -= 1
            raise TimeoutError("nats: timeout")
        return rev


async def test_renew_after_timeout_that_landed_adopts_own_write():
    # Kejadian 2026-12-15: update renew sampai di server, balasan timeout -> revisi lokal basi. Dulu renew
    # berikutnya menandai lost dan worker berhenti heartbeat selamanya.
    kv, clock = TimeoutAfterWriteKV(), Clock()
    a = lease(kv, clock)
    await a.acquire()
    kv.lose_reply = 1
    clock.now += 10
    with pytest.raises(TimeoutError):
        await a.renew()
    clock.now += 10
    assert await a.renew() is True and not a.lost
    assert a.revision == kv.data["k"].revision
    assert json.loads(kv.data["k"].value)["lease_until"] == clock.now + 30


async def test_renew_after_several_timeouts_adopts_latest_own_write():
    kv, clock = TimeoutAfterWriteKV(), Clock()
    a = lease(kv, clock)
    await a.acquire()
    kv.lose_reply = 1
    clock.now += 10
    with pytest.raises(TimeoutError):
        await a.renew()  # tertulis
    clock.now += 10
    with pytest.raises(TimeoutError):  # revisi basi -> adopsi -> ulang; balasan ulangan juga hilang
        kv.lose_reply = 1
        await a.renew()
    clock.now += 10
    assert await a.renew() is True and not a.lost


async def test_renew_after_timeout_that_never_landed_keeps_lease():
    # Timeout sebelum sampai server: revisi lokal masih benar, renew berikutnya biasa saja.
    kv, clock = FakeKV(), Clock()
    a = lease(kv, clock)
    await a.acquire()
    real_update = kv.update

    async def drop(*_a, **_k):
        raise TimeoutError("nats: timeout")

    kv.update = drop
    with pytest.raises(TimeoutError):
        await a.renew()
    kv.update = real_update
    assert await a.renew() is True and not a.lost


async def test_renew_after_timeout_then_real_takeover_still_lost():
    # Ada tulisan kita yang belum pasti, tapi catatan sekarang milik instance lain -> tetap lost, tidak ditimpa.
    kv, clock = TimeoutAfterWriteKV(), Clock()
    a = lease(kv, clock, holder="a")
    await a.acquire()
    kv.lose_reply = 1
    clock.now += 10
    with pytest.raises(TimeoutError):
        await a.renew()
    clock.now += 41
    await lease(kv, clock, holder="b").acquire()
    assert await a.renew() is False and a.lost
    assert holder(kv) == "b"


async def test_renew_after_timeout_when_key_deleted_is_lost():
    kv, clock = TimeoutAfterWriteKV(), Clock()
    a = lease(kv, clock)
    await a.acquire()
    kv.lose_reply = 1
    with pytest.raises(TimeoutError):
        await a.renew()
    del kv.data["k"]
    assert await a.renew() is False and a.lost
