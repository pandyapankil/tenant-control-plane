"""After-commit Transactional Outbox relay delivering task events to the broker."""

from __future__ import annotations

import asyncio
import logging

from control_plane.domain.errors import RetryableError
from control_plane.services.ports import ControlPlaneRepository, MessagePublisher
from control_plane.services.retry import AsyncSleeper, SystemAsyncSleeper

logger = logging.getLogger(__name__)


class OutboxRelay:
    """Polls and publishes committed outbox events with exponential backoff on broker failures."""

    def __init__(
        self,
        *,
        repo: ControlPlaneRepository,
        publisher: MessagePublisher,
        poll_interval_ms: int = 250,
        batch_size: int = 50,
        retry_base_delay_ms: int = 100,
        retry_max_delay_ms: int = 5000,
        sleeper: AsyncSleeper | None = None,
    ) -> None:
        self._repo = repo
        self._publisher = publisher
        self._poll_interval_s = poll_interval_ms / 1000.0
        self._batch_size = batch_size
        self._retry_base_delay_ms = retry_base_delay_ms
        self._retry_max_delay_ms = retry_max_delay_ms
        self._sleeper: AsyncSleeper = sleeper or SystemAsyncSleeper()
        self._wakeup = asyncio.Event()
        self._stop = asyncio.Event()
        self._consecutive_failures = 0

    def notify(self) -> None:
        """Called strictly after DB commit to wake the relay immediately."""
        self._wakeup.set()

    def stop(self) -> None:
        self._stop.set()
        self._wakeup.set()

    async def flush_once(self) -> int:
        """Process available pending outbox rows once; returns count published."""
        total = 0
        while True:
            count = await self._repo.process_outbox_batch(
                limit=self._batch_size,
                publish_fn=self._publisher.publish_outbox_event,
            )
            total += count
            if count < self._batch_size:
                break
        return total

    async def run_forever(self) -> None:
        while not self._stop.is_set():
            try:
                await self.flush_once()
                self._consecutive_failures = 0
                self._wakeup.clear()
                if self._stop.is_set():
                    break
                try:
                    await asyncio.wait_for(self._wakeup.wait(), timeout=self._poll_interval_s)
                except TimeoutError:
                    pass
            except RetryableError as exc:
                self._consecutive_failures += 1
                delay_ms = min(
                    self._retry_max_delay_ms,
                    self._retry_base_delay_ms * (2 ** (self._consecutive_failures - 1)),
                )
                logger.warning(
                    "Outbox publish transient failure (attempt=%s, retry_in_ms=%s): %s",
                    self._consecutive_failures,
                    delay_ms,
                    exc,
                )
                await self._sleeper.sleep(delay_ms / 1000.0)
            except Exception as exc:
                self._consecutive_failures += 1
                logger.exception("Unexpected error in outbox relay", exc_info=exc)
                await self._sleeper.sleep(self._poll_interval_s)
