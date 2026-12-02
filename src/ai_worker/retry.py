"""Retry asinkron dengan exponential backoff + jitter (hanya untuk error transien)."""

from __future__ import annotations

import asyncio
import random
from collections.abc import Awaitable, Callable
from typing import TypeVar

from .errors import TransientLLMError

T = TypeVar("T")


def backoff_delay(retry_number: int, base: float, max_delay: float, rng: Callable[[], float] = random.random) -> float:
    """Delay sebelum retry ke-`retry_number` (mulai 1): base*2^(n-1), dibatasi max, jitter 50–100%."""
    raw = min(max_delay, base * (2 ** (retry_number - 1)))
    return raw * (0.5 + rng() / 2)


async def retry_async(
    fn: Callable[[int], Awaitable[T]],
    *,
    max_retries: int,
    base: float,
    max_delay: float,
    retry_on: tuple[type[BaseException], ...] = (TransientLLMError,),
    on_retry: Callable[[int, BaseException, float], None] | None = None,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    rng: Callable[[], float] = random.random,
) -> T:
    """Panggil `fn(attempt)`; attempt dimulai dari 1. Total percobaan = max_retries + 1.

    Error di luar `retry_on` langsung diteruskan (mis. PermanentJobError). Jika error membawa
    `retry_after` (HTTP 429), delay minimal sebesar itu (tetap dibatasi max_delay).
    """
    attempt = 1
    while True:
        try:
            return await fn(attempt)
        except retry_on as exc:
            if attempt > max_retries:
                raise
            delay = backoff_delay(attempt, base, max_delay, rng)
            retry_after = getattr(exc, "retry_after", None)
            if retry_after:
                delay = min(max_delay, max(delay, retry_after))
            if on_retry:
                on_retry(attempt, exc, delay)
            await sleep(delay)
            attempt += 1
