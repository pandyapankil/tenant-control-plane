"""Shared RabbitMQ exchange, queue, and dead-letter topology declarations."""

from __future__ import annotations

from dataclasses import dataclass

import aio_pika
from aio_pika.abc import AbstractChannel

MAIN_EXCHANGE = "control_plane.events"
DLX_EXCHANGE = "control_plane.dlx"

OUTBOUND_TASKS_QUEUE = "control_plane.tasks.outbound"
OUTBOUND_ROUTING_PATTERN = "tasks.*"

PROGRESS_QUEUE = "control_plane.tasks.progress"
PROGRESS_ROUTING_PATTERN = "progress.*"

PROGRESS_DLQ = "control_plane.tasks.progress.dlq"
PROGRESS_DLQ_ROUTING_KEY = "tasks.progress.dlq"


@dataclass(frozen=True, slots=True)
class TopologyHandles:
    main_exchange: aio_pika.abc.AbstractExchange
    dlx_exchange: aio_pika.abc.AbstractExchange
    outbound_queue: aio_pika.abc.AbstractQueue
    progress_queue: aio_pika.abc.AbstractQueue
    progress_dlq: aio_pika.abc.AbstractQueue


async def declare_topology(channel: AbstractChannel) -> TopologyHandles:
    main_exchange = await channel.declare_exchange(
        MAIN_EXCHANGE, aio_pika.ExchangeType.TOPIC, durable=True
    )
    dlx_exchange = await channel.declare_exchange(
        DLX_EXCHANGE, aio_pika.ExchangeType.DIRECT, durable=True
    )

    progress_dlq = await channel.declare_queue(PROGRESS_DLQ, durable=True)
    await progress_dlq.bind(dlx_exchange, routing_key=PROGRESS_DLQ_ROUTING_KEY)

    outbound_queue = await channel.declare_queue(OUTBOUND_TASKS_QUEUE, durable=True)
    await outbound_queue.bind(main_exchange, routing_key=OUTBOUND_ROUTING_PATTERN)

    progress_queue = await channel.declare_queue(
        PROGRESS_QUEUE,
        durable=True,
        arguments={
            "x-dead-letter-exchange": DLX_EXCHANGE,
            "x-dead-letter-routing-key": PROGRESS_DLQ_ROUTING_KEY,
        },
    )
    await progress_queue.bind(main_exchange, routing_key=PROGRESS_ROUTING_PATTERN)

    return TopologyHandles(
        main_exchange=main_exchange,
        dlx_exchange=dlx_exchange,
        outbound_queue=outbound_queue,
        progress_queue=progress_queue,
        progress_dlq=progress_dlq,
    )
