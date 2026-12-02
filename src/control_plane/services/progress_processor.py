"""Idempotent, order-tolerant, DLQ-backed worker progress event processor."""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from enum import StrEnum
from typing import Any, Protocol
from uuid import UUID

from control_plane.domain.clock import Clock, format_iso_utc_ms, parse_iso_utc
from control_plane.domain.errors import PoisonMessageError, RetryLimitExceededError
from control_plane.domain.models import ProgressEvent, TaskStatus
from control_plane.domain.state_machine import (
    ProgressDecisionKind,
    apply_task_progress,
)
from control_plane.services.ports import ControlPlaneRepository
from control_plane.services.retry import ExponentialBackoffPolicy

logger = logging.getLogger(__name__)


class DeadLetterSink(Protocol):
    async def send_to_dlq(self, *, raw_body: bytes, reason: str, failed_at: str) -> None: ...


class ConsumeOutcome(StrEnum):
    ACK_APPLIED = "ack_applied"
    ACK_IGNORED = "ack_ignored"
    DLQ_POISON = "dlq_poison"
    DLQ_RETRIES_EXHAUSTED = "dlq_retries_exhausted"
    NACK_REQUEUE = "nack_requeue"


@dataclass(frozen=True, slots=True)
class ConsumeResult:
    outcome: ConsumeOutcome
    reason: str


def parse_progress_message(raw_body: bytes, clock: Clock) -> ProgressEvent:
    """Decode and validate a worker progress payload; raises PoisonMessageError on bad data."""
    try:
        data: Any = json.loads(raw_body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise PoisonMessageError(f"Malformed JSON payload: {exc}") from exc

    if not isinstance(data, dict):
        raise PoisonMessageError("Progress payload must be a JSON object")

    raw_event_id = data.get("event_id")
    raw_task_id = data.get("task_id")
    raw_status = data.get("status")
    if not raw_event_id or not raw_task_id or not raw_status:
        raise PoisonMessageError("Missing required field: event_id, task_id, or status")

    try:
        event_id = UUID(str(raw_event_id))
        task_id = UUID(str(raw_task_id))
    except ValueError as exc:
        raise PoisonMessageError(f"Invalid UUID in progress payload: {exc}") from exc

    try:
        status = TaskStatus(str(raw_status))
    except ValueError as exc:
        raise PoisonMessageError(f"Unsupported task status '{raw_status}'") from exc

    raw_occurred_at = data.get("occurred_at")
    if raw_occurred_at is not None:
        try:
            occurred_at = parse_iso_utc(str(raw_occurred_at))
        except ValueError as exc:
            raise PoisonMessageError(f"Invalid occurred_at timestamp: {exc}") from exc
    else:
        occurred_at = clock.now()

    error_message = data.get("error_message")
    if error_message is not None and not isinstance(error_message, str):
        raise PoisonMessageError("error_message must be a string when provided")

    return ProgressEvent(
        event_id=event_id,
        task_id=task_id,
        status=status,
        occurred_at=occurred_at,
        error_message=error_message,
    )


class ProgressProcessor:
    """Validates, retries transient DB issues, applies state idempotently, or routes to DLQ."""

    def __init__(
        self,
        *,
        repo: ControlPlaneRepository,
        clock: Clock,
        retry_policy: ExponentialBackoffPolicy,
        dlq_sink: DeadLetterSink,
    ) -> None:
        self._repo = repo
        self._clock = clock
        self._retry_policy = retry_policy
        self._dlq_sink = dlq_sink

    async def process_raw_message(self, raw_body: bytes) -> ConsumeResult:
        try:
            event = parse_progress_message(raw_body, self._clock)

            async def _apply() -> Any:
                return await self._repo.apply_progress_atomically(
                    event=event,
                    applier=lambda task, tenant: apply_task_progress(
                        task=task,
                        tenant=tenant,
                        event=event,
                        now=self._clock.now(),
                    ),
                )

            decision = await self._retry_policy.run(_apply)
            if decision.kind == ProgressDecisionKind.APPLIED:
                return ConsumeResult(outcome=ConsumeOutcome.ACK_APPLIED, reason=decision.reason)
            return ConsumeResult(outcome=ConsumeOutcome.ACK_IGNORED, reason=decision.reason)

        except PoisonMessageError as exc:
            reason = str(exc)
            logger.warning("Poison progress message routed to DLQ: %s", reason)
            if not await self._safe_dlq(raw_body=raw_body, reason=reason):
                return ConsumeResult(
                    outcome=ConsumeOutcome.NACK_REQUEUE,
                    reason=f"DLQ handoff failed for poison message: {reason}",
                )
            return ConsumeResult(outcome=ConsumeOutcome.DLQ_POISON, reason=reason)

        except RetryLimitExceededError as exc:
            reason = str(exc)
            logger.error("Retries exhausted for progress message; routed to DLQ: %s", reason)
            if not await self._safe_dlq(raw_body=raw_body, reason=reason):
                return ConsumeResult(
                    outcome=ConsumeOutcome.NACK_REQUEUE,
                    reason=f"DLQ handoff failed after retries: {reason}",
                )
            return ConsumeResult(outcome=ConsumeOutcome.DLQ_RETRIES_EXHAUSTED, reason=reason)

    async def _safe_dlq(self, *, raw_body: bytes, reason: str) -> bool:
        failed_at = format_iso_utc_ms(self._clock.now())
        try:
            await self._dlq_sink.send_to_dlq(raw_body=raw_body, reason=reason, failed_at=failed_at)
        except Exception as dlq_exc:
            # Never kill the consumer if DLQ sink fails; caller will nack/requeue instead of ack.
            logger.exception("Failed writing message to DLQ sink", exc_info=dlq_exc)
            return False
        return True
