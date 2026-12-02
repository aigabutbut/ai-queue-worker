import pytest

from ai_worker.errors import PermanentJobError, TransientLLMError
from ai_worker.retry import backoff_delay, retry_async


class Sleeps(list):
    async def __call__(self, d):
        self.append(d)


def test_backoff_exponential_and_capped():
    assert [backoff_delay(n, 1, 5, rng=lambda: 1.0) for n in (1, 2, 3, 4)] == [1, 2, 4, 5]
    assert backoff_delay(3, 1, 100, rng=lambda: 0.0) == 2  # jitter minimum 50%


async def test_succeeds_after_transient_errors():
    sleeps, calls = Sleeps(), []

    async def fn(n):
        calls.append(n)
        if n < 3:
            raise TransientLLMError("503")
        return "ok"

    assert await retry_async(fn, max_retries=3, base=1, max_delay=10, sleep=sleeps, rng=lambda: 1.0) == "ok"
    assert calls == [1, 2, 3]
    assert sleeps == [1, 2]


async def test_gives_up_after_max_retries():
    sleeps, calls = Sleeps(), []

    async def fn(n):
        calls.append(n)
        raise TransientLLMError("down")

    with pytest.raises(TransientLLMError):
        await retry_async(fn, max_retries=3, base=1, max_delay=10, sleep=sleeps)
    assert calls == [1, 2, 3, 4]  # 1 percobaan + 3 retry
    assert len(sleeps) == 3


async def test_permanent_error_not_retried():
    calls = []

    async def fn(n):
        calls.append(n)
        raise PermanentJobError("400")

    with pytest.raises(PermanentJobError):
        await retry_async(fn, max_retries=3, base=1, max_delay=10, sleep=Sleeps())
    assert calls == [1]


async def test_retry_after_respected():
    sleeps = Sleeps()

    async def fn(n):
        if n == 1:
            raise TransientLLMError("429", retry_after=7)
        return 1

    await retry_async(fn, max_retries=1, base=1, max_delay=10, sleep=sleeps, rng=lambda: 1.0)
    assert sleeps == [7]
