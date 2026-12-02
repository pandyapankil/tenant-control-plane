"""Configurable worker simulator executing provisioning tasks and emitting progress events."""

from __future__ import annotations

import json
import logging
import random
from collections.abc import Callable
from typing import Protocol
from uuid import UUID, uuid4

from control_plane.domain.clock import Clock, format_iso_utc_ms
from control_plane.domain.models import TaskStatus, TaskType
from control_plane.services.retry import AsyncSleeper, SystemAsyncSleeper
from worker.config import WorkerConfig

logger = logging.getLogger(__name__)


class ProgressEmitter(Protocol):
    async def publish_progress(self, *, routing_key: str, payload: bytes) -> None: ...


class TaskSimulator:
    """Simulates async tenant task execution with configurable failures and chaos modes."""

    def __init__(
        self,
        *,
        config: WorkerConfig,
        emitter: ProgressEmitter,
        clock: Clock,
        sleeper: AsyncSleeper | None = None,
        id_factory: Callable[[], UUID] = uuid4,
    ) -> None:
        self._config = config
        self._emitter = emitter
        self._clock = clock
        self._sleeper: AsyncSleeper = sleeper or SystemAsyncSleeper()
        self._id_factory = id_factory
        self._rng = random.Random(config.seed)  # nosec B311 - simulation jitter only

    async def handle_task_message(self, raw_body: bytes) -> None:
        try:
            task = json.loads(raw_body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValueError(f"Malformed task payload: {exc}") from exc

        if not isinstance(task, dict):
            raise ValueError("Task payload must be a JSON object")

        raw_id = task.get("id")
        raw_type = task.get("type")
        if not isinstance(raw_id, str) or not isinstance(raw_type, str):
            raise ValueError("Task payload requires string 'id' and 'type'")

        task_id = str(UUID(raw_id))
        task_type = str(TaskType(raw_type))

        work_delay_ms = self._rng.randint(self._config.min_delay_ms, self._config.max_delay_ms)
        failed = self._rng.random() < self._config.fail_rate
        terminal_status = TaskStatus.FAILED if failed else TaskStatus.DONE
        out_of_order = self._rng.random() < self._config.out_of_order_rate
        duplicate_in_progress = self._rng.random() < self._config.duplicate_rate
        duplicate_terminal = self._rng.random() < self._config.duplicate_rate

        in_progress_event_id = str(self._id_factory())
        terminal_event_id = str(self._id_factory())

        if out_of_order:
            await self._sleeper.sleep(work_delay_ms / 1000.0)
            await self._emit(
                event_id=terminal_event_id,
                task_id=task_id,
                status=terminal_status,
                duplicate=duplicate_terminal,
                error_message=(
                    f"Simulated {task_type} failure (fail_rate={self._config.fail_rate})"
                    if failed
                    else None
                ),
            )
            await self._sleeper.sleep(0.05)
            await self._emit(
                event_id=in_progress_event_id,
                task_id=task_id,
                status=TaskStatus.IN_PROGRESS,
                duplicate=duplicate_in_progress,
                error_message=None,
            )
            return

        await self._emit(
            event_id=in_progress_event_id,
            task_id=task_id,
            status=TaskStatus.IN_PROGRESS,
            duplicate=duplicate_in_progress,
            error_message=None,
        )
        await self._sleeper.sleep(work_delay_ms / 1000.0)
        await self._emit(
            event_id=terminal_event_id,
            task_id=task_id,
            status=terminal_status,
            duplicate=duplicate_terminal,
            error_message=(
                f"Simulated {task_type} failure (fail_rate={self._config.fail_rate})"
                if failed
                else None
            ),
        )

    async def _emit(
        self,
        *,
        event_id: str,
        task_id: str,
        status: TaskStatus,
        duplicate: bool,
        error_message: str | None,
    ) -> None:
        body: dict[str, str] = {
            "event_id": event_id,
            "task_id": task_id,
            "status": str(status),
            "occurred_at": format_iso_utc_ms(self._clock.now()),
        }
        if error_message is not None:
            body["error_message"] = error_message
        payload = json.dumps(body).encode("utf-8")
        routing_key = f"progress.{status}"
        await self._emitter.publish_progress(routing_key=routing_key, payload=payload)
        if duplicate:
            logger.info("Injecting duplicate progress event_id=%s status=%s", event_id, status)
            await self._emitter.publish_progress(routing_key=routing_key, payload=payload)
