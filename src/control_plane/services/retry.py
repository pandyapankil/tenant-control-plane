"""Retry policy with injected timer and retryable-only backoff."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from typing import Protocol, TypeVar

from control_plane.domain.errors import RetryableError, RetryLimitExceededError

T = TypeVar("T")


class AsyncSleeper(Protocol):
    async def sleep(self, seconds: float) -> None: ...


class SystemAsyncSleeper:
    async def sleep(self, seconds: float) -> None:
        await asyncio.sleep(seconds)


class FakeAsyncSleeper:
    """Records requested backoff delays deterministically without waiting."""

    def __init__(self) -> None:
        self.delays_ms: list[int] = []

    async def sleep(self, seconds: float) -> None:
        self.delays_ms.append(round(seconds * 1000))


class ExponentialBackoffPolicy:
    """Bounded exponential backoff retry policy executing only on RetryableError."""

    def __init__(
        self,
        *,
        max_attempts: int = 3,
        base_delay_ms: int = 200,
        max_delay_ms: int = 5000,
        sleeper: AsyncSleeper | None = None,
    ) -> None:
        if max_attempts < 1:
            raise ValueError("max_attempts must be >= 1")
        self.max_attempts = max_attempts
        self.base_delay_ms = base_delay_ms
        self.max_delay_ms = max_delay_ms
        self._sleeper: AsyncSleeper = sleeper or SystemAsyncSleeper()

    def delay_ms_for_attempt(self, attempt: int) -> int:
        raw = self.base_delay_ms * (2 ** (attempt - 1))
        return min(self.max_delay_ms, raw)

    async def run(self, operation: Callable[[], Awaitable[T]]) -> T:
        for attempt in range(1, self.max_attempts + 1):
            try:
                return await operation()
            except RetryableError as exc:
                if attempt >= self.max_attempts:
                    raise RetryLimitExceededError(
                        f"Exhausted {self.max_attempts} retry attempts: {exc}"
                    ) from exc
                await self._sleeper.sleep(self.delay_ms_for_attempt(attempt) / 1000.0)
        raise AssertionError("Unreachable retry state")
