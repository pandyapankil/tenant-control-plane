"""Composition root wiring FastAPI, PostgreSQL pool, OutboxRelay, and ProgressConsumer."""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from psycopg_pool import AsyncConnectionPool

from control_plane.adapters.postgres.migrations import apply_migrations
from control_plane.adapters.postgres.repositories import PostgresControlPlaneRepository
from control_plane.adapters.rabbitmq.consumer import RabbitMQProgressConsumer
from control_plane.adapters.rabbitmq.publisher import RabbitMQPublisher
from control_plane.api.app import create_app
from control_plane.config import Settings
from control_plane.domain.clock import SystemClock
from control_plane.services.outbox_relay import OutboxRelay
from control_plane.services.progress_processor import ProgressProcessor
from control_plane.services.retry import ExponentialBackoffPolicy
from control_plane.services.task_service import TaskService
from control_plane.services.tenant_service import TenantService

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)


def build_application(settings: Settings | None = None) -> FastAPI:
    cfg = settings or Settings()
    clock = SystemClock()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        pool = AsyncConnectionPool(
            conninfo=cfg.database_url,
            min_size=cfg.db_pool_min_size,
            max_size=cfg.db_pool_max_size,
            open=False,
        )
        await pool.open(wait=True)
        async with pool.connection() as conn:
            await apply_migrations(conn, cfg.migrations_dir)

        repo = PostgresControlPlaneRepository(pool=pool, clock=clock)

        publisher = RabbitMQPublisher(cfg.rabbitmq_url)
        await publisher.connect()

        relay = OutboxRelay(
            repo=repo,
            publisher=publisher,
            poll_interval_ms=cfg.outbox_poll_interval_ms,
            batch_size=cfg.outbox_batch_size,
            retry_base_delay_ms=cfg.outbox_retry_base_delay_ms,
            retry_max_delay_ms=cfg.outbox_retry_max_delay_ms,
        )
        relay_task = asyncio.create_task(relay.run_forever(), name="outbox-relay")

        retry_policy = ExponentialBackoffPolicy(
            max_attempts=cfg.consumer_max_retries,
            base_delay_ms=cfg.consumer_retry_base_delay_ms,
            max_delay_ms=cfg.consumer_retry_max_delay_ms,
        )
        processor = ProgressProcessor(
            repo=repo,
            clock=clock,
            retry_policy=retry_policy,
            dlq_sink=publisher,
        )
        consumer = RabbitMQProgressConsumer(
            rabbitmq_url=cfg.rabbitmq_url,
            processor=processor,
        )
        await consumer.start()

        app.state.repo = repo
        app.state.broker_health_fn = publisher.is_connected
        app.state.tenant_service = TenantService(
            repo=repo,
            clock=clock,
            outbox_signal=relay,
        )
        app.state.task_service = TaskService(repo=repo)

        try:
            yield
        finally:
            await consumer.stop()
            relay.stop()
            relay_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await relay_task
            await publisher.close()
            await pool.close()

    return create_app(lifespan=lifespan)


app = build_application()
