"""Unit tests for Transactional Outbox ordering, idempotency, retries, and DLQ routing."""

from __future__ import annotations

import json
from uuid import uuid4

import pytest

from control_plane.adapters.rabbitmq.consumer import RabbitMQProgressConsumer
from control_plane.domain.clock import FakeClock
from control_plane.domain.errors import RetryableError
from control_plane.domain.models import OutboxEvent, TaskStatus, TenantStatus
from control_plane.services.outbox_relay import OutboxRelay
from control_plane.services.progress_processor import ConsumeOutcome, ProgressProcessor
from control_plane.services.retry import ExponentialBackoffPolicy, FakeAsyncSleeper
from control_plane.services.tenant_service import TenantService
from tests.unit.fakes import InMemoryControlPlaneRepository


class FakePublisher:
    def __init__(self, *, fail_times: int = 0) -> None:
        self.fail_times = fail_times
        self.published: list[OutboxEvent] = []

    async def publish_outbox_event(self, event: OutboxEvent) -> None:
        if self.fail_times > 0:
            self.fail_times -= 1
            raise RetryableError("Broker temporarily unreachable")
        self.published.append(event)


class RecordingDLQSink:
    def __init__(self) -> None:
        self.entries: list[dict[str, str]] = []

    async def send_to_dlq(self, *, raw_body: bytes, reason: str, failed_at: str) -> None:
        self.entries.append(
            {
                "raw": raw_body.decode("utf-8", errors="replace"),
                "reason": reason,
                "failed_at": failed_at,
            }
        )


async def test_outbox_never_publishes_on_db_rollback_and_retries_broker_failure() -> None:
    clock = FakeClock()
    repo = InMemoryControlPlaneRepository(clock)
    publisher = FakePublisher(fail_times=1)
    relay = OutboxRelay(repo=repo, publisher=publisher)
    service = TenantService(repo=repo, clock=clock, outbox_signal=relay)

    # Simulate DB commit failure -> no outbox entry, nothing published
    repo.fail_on_persist = True
    with pytest.raises(RuntimeError):
        await service.create_tenant(slug="fail-db", name="Fail DB")
    assert await relay.flush_once() == 0
    assert publisher.published == []

    # Succeeding commit creates outbox row; first publish fails -> not marked published yet
    repo.fail_on_persist = False
    plan = await service.create_tenant(slug="acme-good", name="Acme Good")
    with pytest.raises(RetryableError):
        await relay.flush_once()
    assert publisher.published == []
    assert repo.outbox[plan.outbox_event.id].published_at is None

    # Next attempt succeeds -> published exactly once and stamped
    clock.advance(seconds=1)
    assert await relay.flush_once() == 1
    assert len(publisher.published) == 1
    assert publisher.published[0].payload["id"] == str(plan.task.id)
    assert repo.outbox[plan.outbox_event.id].published_at is not None

    # Subsequent flush does not re-publish
    assert await relay.flush_once() == 0
    assert len(publisher.published) == 1


async def test_consumer_is_idempotent_on_duplicate_event_id_and_order_tolerant() -> None:
    clock = FakeClock()
    repo = InMemoryControlPlaneRepository(clock)
    service = TenantService(repo=repo, clock=clock)
    dlq = RecordingDLQSink()
    sleeper = FakeAsyncSleeper()
    processor = ProgressProcessor(
        repo=repo,
        clock=clock,
        retry_policy=ExponentialBackoffPolicy(max_attempts=3, base_delay_ms=100, sleeper=sleeper),
        dlq_sink=dlq,
    )

    plan = await service.create_tenant(slug="idem-co", name="Idem Co")
    task_id = plan.task.id

    in_progress_event_id = uuid4()
    in_progress_body = json.dumps(
        {
            "event_id": str(in_progress_event_id),
            "task_id": str(task_id),
            "status": "in_progress",
            "occurred_at": "2026-12-02T10:00:01.000Z",
        }
    ).encode("utf-8")

    res1 = await processor.process_raw_message(in_progress_body)
    assert res1.outcome == ConsumeOutcome.ACK_APPLIED
    assert (await repo.get_task(task_id)).status == TaskStatus.IN_PROGRESS

    # Exact duplicate delivery -> ACK_IGNORED, zero failure, unchanged state
    res_dup = await processor.process_raw_message(in_progress_body)
    assert res_dup.outcome == ConsumeOutcome.ACK_IGNORED
    assert (await repo.get_task(task_id)).status == TaskStatus.IN_PROGRESS

    # Done arrives -> task done, tenant active (version=2)
    done_body = json.dumps(
        {
            "event_id": str(uuid4()),
            "task_id": str(task_id),
            "status": "done",
            "occurred_at": "2026-12-02T10:00:05.000Z",
        }
    ).encode("utf-8")
    res_done = await processor.process_raw_message(done_body)
    assert res_done.outcome == ConsumeOutcome.ACK_APPLIED
    assert (await repo.get_task(task_id)).status == TaskStatus.DONE
    tenant = await repo.get_tenant(plan.tenant.id)
    assert tenant.status == TenantStatus.ACTIVE
    assert tenant.version == 2

    # Late stale in_progress with a DIFFERENT event_id -> ignored without regression
    late_in_progress = json.dumps(
        {
            "event_id": str(uuid4()),
            "task_id": str(task_id),
            "status": "in_progress",
        }
    ).encode("utf-8")
    res_late = await processor.process_raw_message(late_in_progress)
    assert res_late.outcome == ConsumeOutcome.ACK_IGNORED
    assert (await repo.get_task(task_id)).status == TaskStatus.DONE
    assert (await repo.get_tenant(plan.tenant.id)).status == TenantStatus.ACTIVE
    assert dlq.entries == []


async def test_poison_messages_go_to_dlq_without_retrying() -> None:
    clock = FakeClock()
    repo = InMemoryControlPlaneRepository(clock)
    dlq = RecordingDLQSink()
    sleeper = FakeAsyncSleeper()
    processor = ProgressProcessor(
        repo=repo,
        clock=clock,
        retry_policy=ExponentialBackoffPolicy(max_attempts=3, base_delay_ms=100, sleeper=sleeper),
        dlq_sink=dlq,
    )

    bad_json = await processor.process_raw_message(b"{not-valid-json")
    assert bad_json.outcome == ConsumeOutcome.DLQ_POISON
    assert sleeper.delays_ms == []  # Poison error must not trigger retries

    unknown_task = await processor.process_raw_message(
        json.dumps({"event_id": str(uuid4()), "task_id": str(uuid4()), "status": "done"}).encode(
            "utf-8"
        )
    )
    assert unknown_task.outcome == ConsumeOutcome.DLQ_POISON
    assert len(dlq.entries) == 2
    assert sleeper.delays_ms == []


async def test_transient_db_errors_retry_with_exponential_backoff_then_dlq() -> None:
    clock = FakeClock()
    sleeper = FakeAsyncSleeper()
    dlq = RecordingDLQSink()

    class FlakyRepo(InMemoryControlPlaneRepository):
        async def apply_progress_atomically(self, *, event, applier):
            raise RetryableError("Temporary DB pool timeout")

    flaky_repo = FlakyRepo(clock)
    processor = ProgressProcessor(
        repo=flaky_repo,
        clock=clock,
        retry_policy=ExponentialBackoffPolicy(
            max_attempts=4, base_delay_ms=100, max_delay_ms=300, sleeper=sleeper
        ),
        dlq_sink=dlq,
    )
    payload = json.dumps(
        {"event_id": str(uuid4()), "task_id": str(uuid4()), "status": "in_progress"}
    ).encode("utf-8")

    res = await processor.process_raw_message(payload)
    assert res.outcome == ConsumeOutcome.DLQ_RETRIES_EXHAUSTED
    # Attempt delays: 1->100ms, 2->200ms, 3->min(300,400)=300ms
    assert sleeper.delays_ms == [100, 200, 300]
    assert len(dlq.entries) == 1


async def test_failed_dlq_handoff_nacks_with_requeue_and_never_acks() -> None:
    clock = FakeClock()
    sleeper = FakeAsyncSleeper()
    db_attempts = 0
    dlq_attempts = 0

    class FailingRepo(InMemoryControlPlaneRepository):
        async def apply_progress_atomically(self, *, event, applier):
            nonlocal db_attempts
            db_attempts += 1
            raise RetryableError("DB connection dropped")

    class FailingDLQSink:
        async def send_to_dlq(self, *, raw_body: bytes, reason: str, failed_at: str) -> None:
            nonlocal dlq_attempts
            dlq_attempts += 1
            raise RuntimeError("RabbitMQ DLQ publish failed")

    class RecordingIncomingMessage:
        def __init__(self, body: bytes) -> None:
            self.body = body
            self.acked = False
            self.nacked_requeue: bool | None = None

        async def ack(self) -> None:
            self.acked = True

        async def nack(self, *, requeue: bool = False) -> None:
            self.nacked_requeue = requeue

    processor = ProgressProcessor(
        repo=FailingRepo(clock),
        clock=clock,
        retry_policy=ExponentialBackoffPolicy(max_attempts=2, base_delay_ms=10, sleeper=sleeper),
        dlq_sink=FailingDLQSink(),
    )
    consumer = RabbitMQProgressConsumer(
        rabbitmq_url="amqp://unused/",
        processor=processor,
        requeue_delay_ms=0,
    )

    payload = json.dumps(
        {"event_id": str(uuid4()), "task_id": str(uuid4()), "status": "done"}
    ).encode("utf-8")
    msg = RecordingIncomingMessage(payload)

    await consumer._on_message(msg)  # type: ignore[arg-type]

    assert db_attempts == 2
    assert dlq_attempts == 1
    assert msg.acked is False
    assert msg.nacked_requeue is True

    poison_res = await processor.process_raw_message(b"{malformed")
    assert poison_res.outcome == ConsumeOutcome.NACK_REQUEUE


async def test_outbox_replays_when_db_stamp_fails_after_broker_publish_confirm() -> None:
    clock = FakeClock()

    class FailStampAfterPublishRepo(InMemoryControlPlaneRepository):
        def __init__(self, clock: FakeClock) -> None:
            super().__init__(clock)
            self.fail_stamp_once = True

        async def process_outbox_batch(self, *, limit: int, publish_fn) -> int:
            pending = [e for e in self.outbox.values() if e.published_at is None]
            pending.sort(key=lambda e: (e.created_at, str(e.id)))
            batch = pending[:limit]
            for event in batch:
                res = publish_fn(event)
                if hasattr(res, "__await__"):
                    await res
            if self.fail_stamp_once and batch:
                self.fail_stamp_once = False
                raise RetryableError("Relay crashed before stamping published_at")
            return await super().process_outbox_batch(limit=limit, publish_fn=lambda _e: None)

    repo = FailStampAfterPublishRepo(clock)
    publisher = FakePublisher()
    relay = OutboxRelay(repo=repo, publisher=publisher)
    service = TenantService(repo=repo, clock=clock, outbox_signal=relay)

    plan = await service.create_tenant(slug="replay-co", name="Replay Co")

    # 1. Broker receives publish #1, then DB stamp fails -> outbox row remains pending
    with pytest.raises(RetryableError):
        await relay.flush_once()
    assert len(publisher.published) == 1
    assert repo.outbox[plan.outbox_event.id].published_at is None

    # 2. Restart/retry replays the pending outbox row and stamps published_at
    clock.advance(seconds=1)
    assert await relay.flush_once() == 1
    assert len(publisher.published) == 2
    assert publisher.published[0].task_id == publisher.published[1].task_id
    assert repo.outbox[plan.outbox_event.id].published_at is not None

    # 3. Even if replay causes two terminal updates, tenant advances version only once
    processor = ProgressProcessor(
        repo=repo,
        clock=clock,
        retry_policy=ExponentialBackoffPolicy(max_attempts=2, sleeper=FakeAsyncSleeper()),
        dlq_sink=RecordingDLQSink(),
    )
    first = await processor.process_raw_message(
        json.dumps(
            {"event_id": str(uuid4()), "task_id": str(plan.task.id), "status": "done"}
        ).encode("utf-8")
    )
    second = await processor.process_raw_message(
        json.dumps(
            {"event_id": str(uuid4()), "task_id": str(plan.task.id), "status": "done"}
        ).encode("utf-8")
    )
    assert first.outcome == ConsumeOutcome.ACK_APPLIED
    assert second.outcome == ConsumeOutcome.ACK_IGNORED
    tenant = await repo.get_tenant(plan.tenant.id)
    assert tenant.status == TenantStatus.ACTIVE
    assert tenant.version == 2
