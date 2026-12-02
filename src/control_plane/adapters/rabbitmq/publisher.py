"""RabbitMQ publisher with publisher confirms and DLQ sink."""

from __future__ import annotations

import base64
import json

import aio_pika
from aio_pika.exceptions import AMQPError

from control_plane.adapters.rabbitmq.topology import (
    PROGRESS_DLQ_ROUTING_KEY,
    TopologyHandles,
    connect_robust_with_retry,
    declare_topology,
)
from control_plane.domain.errors import RetryableError
from control_plane.domain.models import OutboxEvent


class RabbitMQPublisher:
    """Publishes outbound task events and failure envelopes via RabbitMQ publisher confirms."""

    def __init__(self, rabbitmq_url: str) -> None:
        self._url = rabbitmq_url
        self._connection: aio_pika.abc.AbstractRobustConnection | None = None
        self._channel: aio_pika.abc.AbstractChannel | None = None
        self._topology: TopologyHandles | None = None

    def is_connected(self) -> bool:
        return (
            self._connection is not None
            and not self._connection.is_closed
            and self._channel is not None
            and not self._channel.is_closed
        )

    async def connect(self) -> None:
        self._connection = await connect_robust_with_retry(self._url)
        self._channel = await self._connection.channel(
            publisher_confirms=True, on_return_raises=True
        )
        self._topology = await declare_topology(self._channel)

    async def close(self) -> None:
        if self._channel is not None and not self._channel.is_closed:
            await self._channel.close()
        if self._connection is not None and not self._connection.is_closed:
            await self._connection.close()

    async def publish_outbox_event(self, event: OutboxEvent) -> None:
        if self._topology is None or self._channel is None or self._channel.is_closed:
            raise RetryableError("RabbitMQ publisher channel is unavailable")
        try:
            body = json.dumps(event.payload).encode("utf-8")
            message = aio_pika.Message(
                body=body,
                content_type="application/json",
                delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                message_id=str(event.task_id),
                correlation_id=str(event.id),
                type=event.event_type,
            )
            await self._topology.main_exchange.publish(
                message,
                routing_key=event.routing_key,
                mandatory=True,
            )
        except (AMQPError, OSError, TimeoutError) as exc:
            raise RetryableError(f"Failed publishing event {event.id}: {exc}") from exc

    async def send_to_dlq(self, *, raw_body: bytes, reason: str, failed_at: str) -> None:
        if self._topology is None or self._channel is None or self._channel.is_closed:
            raise RuntimeError("RabbitMQ DLQ channel unavailable")
        try:
            decoded_body: object = json.loads(raw_body.decode("utf-8"))
        except Exception:
            decoded_body = {"raw_base64": base64.b64encode(raw_body).decode("ascii")}

        envelope = json.dumps(
            {
                "reason": reason,
                "failed_at": failed_at,
                "original_body": decoded_body,
            }
        ).encode("utf-8")
        message = aio_pika.Message(
            body=envelope,
            content_type="application/json",
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
        )
        await self._topology.dlx_exchange.publish(
            message,
            routing_key=PROGRESS_DLQ_ROUTING_KEY,
            mandatory=True,
        )
