import pytest

from ai_worker.errors import ClaimConflictError
from ai_worker.models import JobState, JobStatus
from ai_worker.state import JobStateStore
from conftest import FakeKV


async def test_claim_cas():
    store = JobStateStore(FakeKV())
    assert await store.get("j") == (None, None)
    st = JobState(status=JobStatus.PROCESSING, worker_id="a", attempts=1)
    rev = await store.claim("j", st, None)
    with pytest.raises(ClaimConflictError):
        await store.claim("j", st, None)            # sudah ada
    with pytest.raises(ClaimConflictError):
        await store.claim("j", st, rev + 99)        # revisi basi
    rev2 = await store.claim("j", st.model_copy(update={"attempts": 2}), rev)
    got, got_rev = await store.get("j")
    assert got.attempts == 2 and got_rev == rev2
