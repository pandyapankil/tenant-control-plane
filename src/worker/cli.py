"""CLI entrypoint for running the independent provisioning worker simulator."""

from __future__ import annotations

import asyncio
import logging
import signal

import aio_pika

from control_plane.adapters.rabbitmq.topology import (
    TopologyHandles,
    connect_robust_with_retry,
    declare_topology,
)
from control_plane.domain.clock import SystemClock
from worker.config import WorkerConfig, parse_worker_config
from worker.simulator import TaskSimulator

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
logger = logging.getLogger(__name__)


class RabbitMQProgressEmitter:
    def __init__(self, topology: TopologyHandles) -> None:
        self._topology = topology

    async def publish_progress(self, *, routing_key: str, payload: bytes) -> None:
        message = aio_pika.Message(
            body=payload,
            content_type="application/json",
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
        )
        await self._topology.main_exchange.publish(message, routing_key=routing_key, mandatory=True)


async def run_worker(config: WorkerConfig) -> None:
    logger.info(
        "Starting worker simulator (fail_rate=%s, delay=%s-%sms, dup=%s, out_of_order=%s)",
        config.fail_rate,
        config.min_delay_ms,
        config.max_delay_ms,
        config.duplicate_rate,
        config.out_of_order_rate,
    )
    connection = await connect_robust_with_retry(config.rabbitmq_url)
    channel = await connection.channel(publisher_confirms=True, on_return_raises=True)
    await channel.set_qos(prefetch_count=config.prefetch)
    topology = await declare_topology(channel)

    emitter = RabbitMQProgressEmitter(topology)
    simulator = TaskSimulator(config=config, emitter=emitter, clock=SystemClock())

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop_event.set)

    async def _on_message(message: aio_pika.abc.AbstractIncomingMessage) -> None:
        try:
            await simulator.handle_task_message(message.body)
            await message.ack()
        except (ValueError, KeyError, TypeError) as exc:
            logger.warning("Dropping malformed outbound task message: %s", exc)
            await message.nack(requeue=False)
        except Exception as exc:
            logger.exception(
                "Transient error running task simulator; backing off before requeue",
                exc_info=exc,
            )
            await asyncio.sleep(0.25)
            await message.nack(requeue=True)

    consumer_tag = await topology.outbound_queue.consume(_on_message, no_ack=False)
    try:
        await stop_event.wait()
    finally:
        await topology.outbound_queue.cancel(consumer_tag)
        await channel.close()
        await connection.close()


def main(argv: list[str] | None = None) -> None:
    config = parse_worker_config(argv)
    asyncio.run(run_worker(config))


if __name__ == "__main__":
    main()
