"""Unit tests for worker simulator configuration, delays, failures, and chaos modes."""

from __future__ import annotations

import json
from uuid import uuid4

import pytest

from control_plane.domain.clock import FakeClock
from control_plane.services.retry import FakeAsyncSleeper
from worker.config import WorkerConfig, parse_worker_config
from worker.simulator import TaskSimulator


class RecordingEmitter:
    def __init__(self) -> None:
        self.messages: list[tuple[str, dict]] = []

    async def publish_progress(self, *, routing_key: str, payload: bytes) -> None:
        self.messages.append((routing_key, json.loads(payload.decode("utf-8"))))


def test_parse_worker_config_validates_bounds() -> None:
    cfg = parse_worker_config(
        ["--fail-rate", "1.0", "--min-delay-ms", "10", "--max-delay-ms", "20", "--seed", "7"]
    )
    assert cfg.fail_rate == 1.0
    assert cfg.min_delay_ms == 10
    assert cfg.max_delay_ms == 20
    assert cfg.seed == 7

    with pytest.raises(ValueError):
        WorkerConfig(rabbitmq_url="amqp://localhost/", fail_rate=1.5)


async def test_simulator_happy_path_emits_in_progress_then_done() -> None:
    clock = FakeClock()
    sleeper = FakeAsyncSleeper()
    emitter = RecordingEmitter()
    cfg = WorkerConfig(
        rabbitmq_url="amqp://localhost/",
        fail_rate=0.0,
        min_delay_ms=150,
        max_delay_ms=150,
        seed=42,
    )
    sim = TaskSimulator(config=cfg, emitter=emitter, clock=clock, sleeper=sleeper)
    task_id = str(uuid4())
    await sim.handle_task_message(
        json.dumps({"id": task_id, "type": "deploy", "tenant_id": str(uuid4())}).encode("utf-8")
    )

    assert sleeper.delays_ms == [150]
    assert [m[1]["status"] for m in emitter.messages] == ["in_progress", "done"]
    assert all(m[1]["task_id"] == task_id for m in emitter.messages)
    assert emitter.messages[0][1]["event_id"] != emitter.messages[1][1]["event_id"]


async def test_simulator_fail_rate_1_emits_failed_outcome() -> None:
    clock = FakeClock()
    sleeper = FakeAsyncSleeper()
    emitter = RecordingEmitter()
    cfg = WorkerConfig(
        rabbitmq_url="amqp://localhost/",
        fail_rate=1.0,
        min_delay_ms=50,
        max_delay_ms=50,
        seed=1,
    )
    sim = TaskSimulator(config=cfg, emitter=emitter, clock=clock, sleeper=sleeper)
    await sim.handle_task_message(
        json.dumps({"id": str(uuid4()), "type": "deploy", "tenant_id": str(uuid4())}).encode(
            "utf-8"
        )
    )
    assert [m[1]["status"] for m in emitter.messages] == ["in_progress", "failed"]
    assert "Simulated deploy failure" in emitter.messages[1][1]["error_message"]


async def test_simulator_duplicates_and_out_of_order_preserve_event_ids() -> None:
    clock = FakeClock()
    sleeper = FakeAsyncSleeper()
    emitter = RecordingEmitter()
    cfg = WorkerConfig(
        rabbitmq_url="amqp://localhost/",
        fail_rate=0.0,
        min_delay_ms=20,
        max_delay_ms=20,
        duplicate_rate=1.0,
        out_of_order_rate=1.0,
        seed=3,
    )
    sim = TaskSimulator(config=cfg, emitter=emitter, clock=clock, sleeper=sleeper)
    await sim.handle_task_message(
        json.dumps({"id": str(uuid4()), "type": "update", "tenant_id": str(uuid4())}).encode(
            "utf-8"
        )
    )
    statuses = [m[1]["status"] for m in emitter.messages]
    assert statuses == ["done", "done", "in_progress", "in_progress"]
    # Duplicates reuse the exact same idempotency event_id
    assert emitter.messages[0][1]["event_id"] == emitter.messages[1][1]["event_id"]
    assert emitter.messages[2][1]["event_id"] == emitter.messages[3][1]["event_id"]


@pytest.mark.parametrize(
    "raw_body",
    [
        b"[1, 2, 3]",
        b"null",
        b'"just-a-string"',
        b"\xff\xfe",
        b"{bad-json",
        b'{"id": 123, "type": "deploy"}',
        b'{"id": "not-a-uuid", "type": "deploy"}',
        json.dumps({"id": str(uuid4()), "type": "invalid_type"}).encode("utf-8"),
    ],
)
async def test_simulator_rejects_malformed_or_non_dict_payloads_with_value_error(
    raw_body: bytes,
) -> None:
    cfg = WorkerConfig(rabbitmq_url="amqp://localhost/")
    sim = TaskSimulator(
        config=cfg,
        emitter=RecordingEmitter(),
        clock=FakeClock(),
        sleeper=FakeAsyncSleeper(),
    )
    with pytest.raises(ValueError):
        await sim.handle_task_message(raw_body)
