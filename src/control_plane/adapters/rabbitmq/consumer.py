"""Inbound RabbitMQ consumer for worker task progress events."""

from __future__ import annotations

import asyncio
import logging

import aio_pika

from control_plane.adapters.rabbitmq.topology import connect_robust_with_retry, declare_topology
from control_plane.services.progress_processor import ConsumeOutcome, ProgressProcessor

logger = logging.getLogger(__name__)


class RabbitMQProgressConsumer:
    """Consumes worker progress messages with bounded prefetch and explicit ACK/DLQ handling."""

    def __init__(
        self,
        *,
        rabbitmq_url: str,
        processor: ProgressProcessor,
        prefetch: int = 10,
        requeue_delay_ms: int = 250,
    ) -> None:
        self._url = rabbitmq_url
        self._processor = processor
        self._prefetch = prefetch
        self._requeue_delay_s = requeue_delay_ms / 1000.0
        self._connection: aio_pika.abc.AbstractRobustConnection | None = None
        self._channel: aio_pika.abc.AbstractChannel | None = None
        self._consumer_tag: str | None = None
        self._queue: aio_pika.abc.AbstractQueue | None = None
        self._stop = asyncio.Event()

    async def start(self) -> None:
        self._connection = await connect_robust_with_retry(self._url)
        self._channel = await self._connection.channel()
        await self._channel.set_qos(prefetch_count=self._prefetch)
        topology = await declare_topology(self._channel)
        self._queue = topology.progress_queue
        self._consumer_tag = await self._queue.consume(self._on_message, no_ack=False)

    async def _on_message(self, message: aio_pika.abc.AbstractIncomingMessage) -> None:
        try:
            result = await self._processor.process_raw_message(message.body)
            logger.info(
                "Processed progress event: outcome=%s reason=%s", result.outcome, result.reason
            )
            if result.outcome == ConsumeOutcome.NACK_REQUEUE:
                if self._requeue_delay_s > 0:
                    await asyncio.sleep(self._requeue_delay_s)
                await message.nack(requeue=True)
            else:
                await message.ack()
        except Exception as exc:
            logger.exception("Unexpected error handling incoming RabbitMQ message", exc_info=exc)
            await message.nack(requeue=False)

    async def stop(self) -> None:
        self._stop.set()
        if self._queue is not None and self._consumer_tag is not None:
            try:
                await self._queue.cancel(self._consumer_tag)
            except Exception as exc:
                logger.debug("Ignored consumer cancel error during shutdown: %s", exc)
        if self._channel is not None and not self._channel.is_closed:
            await self._channel.close()
        if self._connection is not None and not self._connection.is_closed:
            await self._connection.close()
