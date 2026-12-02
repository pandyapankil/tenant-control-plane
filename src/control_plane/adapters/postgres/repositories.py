"""PostgreSQL persistence adapter: all SQL, locking, and transactional outbox storage."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any
from uuid import UUID

from psycopg import errors as pg_errors
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool, PoolTimeout

from control_plane.domain.clock import Clock
from control_plane.domain.errors import (
    PoisonMessageError,
    RetryableError,
    TaskNotFoundError,
    TenantAlreadyExistsError,
    TenantNotFoundError,
)
from control_plane.domain.models import (
    OutboxEvent,
    ProgressEvent,
    Task,
    TaskStatus,
    TaskType,
    Tenant,
    TenantStatus,
)
from control_plane.domain.state_machine import (
    ProgressApplicationResult,
    ProgressDecisionKind,
    TenantMutationPlan,
)


def _row_to_tenant(row: dict[str, Any]) -> Tenant:
    return Tenant(
        id=row["id"],
        slug=row["slug"],
        name=row["name"],
        status=TenantStatus(row["status"]),
        version=row["version"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


def _row_to_task(row: dict[str, Any]) -> Task:
    return Task(
        id=row["id"],
        type=TaskType(row["type"]),
        tenant_id=row["tenant_id"],
        status=TaskStatus(row["status"]),
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


def _row_to_outbox(row: dict[str, Any]) -> OutboxEvent:
    return OutboxEvent(
        id=row["id"],
        task_id=row["task_id"],
        event_type=row["event_type"],
        routing_key=row["routing_key"],
        payload=row["payload"],
        created_at=row["created_at"],
        published_at=row["published_at"],
    )


class PostgresControlPlaneRepository:
    """Transactional Postgres repository keeping SQL isolated from service/domain rules."""

    def __init__(self, pool: AsyncConnectionPool[Any], clock: Clock) -> None:
        self._pool = pool
        self._clock = clock

    async def ping(self) -> None:
        async with self._pool.connection() as conn:
            await conn.execute("SELECT 1")

    async def persist_new_tenant(self, plan: TenantMutationPlan) -> TenantMutationPlan:
        try:
            async with self._pool.connection() as conn, conn.transaction():
                await conn.execute(
                    """
                    INSERT INTO tenants (id, slug, name, status, version, created_at, updated_at)
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                    """,
                    (
                        plan.tenant.id,
                        plan.tenant.slug,
                        plan.tenant.name,
                        str(plan.tenant.status),
                        plan.tenant.version,
                        plan.tenant.created_at,
                        plan.tenant.updated_at,
                    ),
                )
                await self._insert_task_and_outbox(conn, plan)
        except pg_errors.UniqueViolation as exc:
            raise TenantAlreadyExistsError(plan.tenant.slug) from exc
        return plan

    async def get_tenant(self, tenant_id: UUID) -> Tenant:
        async with self._pool.connection() as conn, conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT id, slug, name, status, version, created_at, updated_at
                FROM tenants
                WHERE id = %s
                """,
                (tenant_id,),
            )
            row = await cur.fetchone()
        if row is None:
            raise TenantNotFoundError(str(tenant_id))
        return _row_to_tenant(row)

    async def list_tenants(
        self,
        *,
        status: TenantStatus | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[list[Tenant], int]:
        params: dict[str, Any] = {
            "status": str(status) if status is not None else None,
            "limit": limit,
            "offset": offset,
        }
        async with self._pool.connection() as conn, conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT COUNT(*) AS cnt
                FROM tenants
                WHERE (%(status)s::text IS NULL OR status = %(status)s)
                """,
                params,
            )
            total_row = await cur.fetchone()
            total = int(total_row["cnt"]) if total_row else 0

            await cur.execute(
                """
                SELECT id, slug, name, status, version, created_at, updated_at
                FROM tenants
                WHERE (%(status)s::text IS NULL OR status = %(status)s)
                ORDER BY created_at DESC, id DESC
                LIMIT %(limit)s OFFSET %(offset)s
                """,
                params,
            )
            rows = await cur.fetchall()
        return [_row_to_tenant(r) for r in rows], total

    async def mutate_tenant_atomically(
        self,
        *,
        tenant_id: UUID,
        planner: Callable[[Tenant], TenantMutationPlan],
    ) -> TenantMutationPlan:
        """Lock tenant row, apply domain transition planner, and persist tenant+task+outbox."""
        async with (
            self._pool.connection() as conn,
            conn.transaction(),
            conn.cursor(row_factory=dict_row) as cur,
        ):
            await cur.execute(
                """
                SELECT id, slug, name, status, version, created_at, updated_at
                FROM tenants
                WHERE id = %s
                FOR UPDATE
                """,
                (tenant_id,),
            )
            row = await cur.fetchone()
            if row is None:
                raise TenantNotFoundError(str(tenant_id))

            current = _row_to_tenant(row)
            plan = planner(current)

            await conn.execute(
                """
                UPDATE tenants
                SET name = %s,
                    status = %s,
                    version = %s,
                    updated_at = %s
                WHERE id = %s AND version = %s
                """,
                (
                    plan.tenant.name,
                    str(plan.tenant.status),
                    plan.tenant.version,
                    plan.tenant.updated_at,
                    tenant_id,
                    current.version,
                ),
            )
            await self._insert_task_and_outbox(conn, plan)
            return plan

    async def get_task(self, task_id: UUID) -> Task:
        async with self._pool.connection() as conn, conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT id, type, tenant_id, status, created_at, updated_at
                FROM tasks
                WHERE id = %s
                """,
                (task_id,),
            )
            row = await cur.fetchone()
        if row is None:
            raise TaskNotFoundError(str(task_id))
        return _row_to_task(row)

    async def list_tasks(
        self,
        *,
        tenant_id: UUID | None = None,
        status: TaskStatus | None = None,
        task_type: TaskType | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[list[Task], int]:
        params: dict[str, Any] = {
            "tenant_id": tenant_id,
            "status": str(status) if status is not None else None,
            "task_type": str(task_type) if task_type is not None else None,
            "limit": limit,
            "offset": offset,
        }
        async with self._pool.connection() as conn, conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT COUNT(*) AS cnt
                FROM tasks
                WHERE (%(tenant_id)s::uuid IS NULL OR tenant_id = %(tenant_id)s)
                  AND (%(status)s::text IS NULL OR status = %(status)s)
                  AND (%(task_type)s::text IS NULL OR type = %(task_type)s)
                """,
                params,
            )
            total_row = await cur.fetchone()
            total = int(total_row["cnt"]) if total_row else 0

            await cur.execute(
                """
                SELECT id, type, tenant_id, status, created_at, updated_at
                FROM tasks
                WHERE (%(tenant_id)s::uuid IS NULL OR tenant_id = %(tenant_id)s)
                  AND (%(status)s::text IS NULL OR status = %(status)s)
                  AND (%(task_type)s::text IS NULL OR type = %(task_type)s)
                ORDER BY created_at DESC, id DESC
                LIMIT %(limit)s OFFSET %(offset)s
                """,
                params,
            )
            rows = await cur.fetchall()
        return [_row_to_task(r) for r in rows], total

    async def process_outbox_batch(
        self,
        *,
        limit: int,
        publish_fn: Any,
    ) -> int:
        """Lock pending outbox rows, publish them after durable commit, then mark published."""
        published_count = 0
        try:
            async with (
                self._pool.connection() as conn,
                conn.transaction(),
                conn.cursor(row_factory=dict_row) as cur,
            ):
                await cur.execute(
                    """
                    SELECT id, task_id, event_type, routing_key, payload, created_at, published_at
                    FROM outbox_events
                    WHERE published_at IS NULL
                    ORDER BY created_at ASC, id ASC
                    LIMIT %s
                    FOR UPDATE SKIP LOCKED
                    """,
                    (limit,),
                )
                rows = await cur.fetchall()
                if not rows:
                    return 0

                events = [_row_to_outbox(r) for r in rows]
                for event in events:
                    await publish_fn(event)
                    published_count += 1

                now = self._clock.now()
                ids = [e.id for e in events]
                await conn.execute(
                    "UPDATE outbox_events SET published_at = %s WHERE id = ANY(%s)",
                    (now, ids),
                )
        except (pg_errors.OperationalError, PoolTimeout) as exc:
            raise RetryableError(f"Database error processing outbox batch: {exc}") from exc
        return published_count

    async def apply_progress_atomically(
        self,
        *,
        event: ProgressEvent,
        applier: Callable[[Task, Tenant], ProgressApplicationResult],
    ) -> ProgressApplicationResult:
        """Record idempotency key and apply task/tenant progress atomically."""
        now = self._clock.now()
        try:
            async with (
                self._pool.connection() as conn,
                conn.transaction(),
                conn.cursor(row_factory=dict_row) as cur,
            ):
                await cur.execute(
                    "SELECT event_id FROM processed_events WHERE event_id = %s",
                    (event.event_id,),
                )
                seen_row = await cur.fetchone()
                if seen_row is not None:
                    return ProgressApplicationResult(
                        kind=ProgressDecisionKind.IGNORED_DUPLICATE_STATE,
                        task=None,
                        tenant=None,
                        reason=f"duplicate event_id {event.event_id}",
                    )

                await cur.execute(
                    "SELECT tenant_id FROM tasks WHERE id = %s",
                    (event.task_id,),
                )
                task_ref = await cur.fetchone()
                if task_ref is None:
                    raise PoisonMessageError(f"Unknown task_id {event.task_id}")

                # Acquire row locks in consistent order (tenants -> tasks) to prevent deadlocks.
                await cur.execute(
                    """
                    SELECT id, slug, name, status, version, created_at, updated_at
                    FROM tenants
                    WHERE id = %s
                    FOR UPDATE
                    """,
                    (task_ref["tenant_id"],),
                )
                tenant_row = await cur.fetchone()
                if tenant_row is None:
                    raise PoisonMessageError(
                        f"Missing tenant {task_ref['tenant_id']} for task {event.task_id}"
                    )

                await cur.execute(
                    """
                    SELECT id, type, tenant_id, status, created_at, updated_at
                    FROM tasks
                    WHERE id = %s
                    FOR UPDATE
                    """,
                    (event.task_id,),
                )
                task_row = await cur.fetchone()
                if task_row is None:
                    raise PoisonMessageError(f"Unknown task_id {event.task_id}")

                task = _row_to_task(task_row)
                tenant = _row_to_tenant(tenant_row)

                await cur.execute(
                    """
                    INSERT INTO processed_events (event_id, task_id, status, processed_at)
                    VALUES (%s, %s, %s, %s)
                    ON CONFLICT (event_id) DO NOTHING
                    RETURNING event_id
                    """,
                    (event.event_id, event.task_id, str(event.status), now),
                )
                inserted = await cur.fetchone()
                if inserted is None:
                    return ProgressApplicationResult(
                        kind=ProgressDecisionKind.IGNORED_DUPLICATE_STATE,
                        task=None,
                        tenant=None,
                        reason=f"concurrent duplicate event_id {event.event_id}",
                    )

                decision = applier(task, tenant)
                if decision.kind == ProgressDecisionKind.APPLIED and decision.task is not None:
                    await conn.execute(
                        "UPDATE tasks SET status = %s, updated_at = %s WHERE id = %s",
                        (
                            str(decision.task.status),
                            decision.task.updated_at,
                            decision.task.id,
                        ),
                    )
                    if decision.tenant is not None:
                        await conn.execute(
                            """
                            UPDATE tenants
                            SET status = %s, version = %s, updated_at = %s
                            WHERE id = %s
                            """,
                            (
                                str(decision.tenant.status),
                                decision.tenant.version,
                                decision.tenant.updated_at,
                                decision.tenant.id,
                            ),
                        )
                return decision
        except (pg_errors.OperationalError, PoolTimeout) as exc:
            raise RetryableError(f"Database error applying progress event: {exc}") from exc

    async def _insert_task_and_outbox(self, conn: Any, plan: TenantMutationPlan) -> None:
        await conn.execute(
            """
            INSERT INTO tasks (id, type, tenant_id, status, created_at, updated_at)
            VALUES (%s, %s, %s, %s, %s, %s)
            """,
            (
                plan.task.id,
                str(plan.task.type),
                plan.task.tenant_id,
                str(plan.task.status),
                plan.task.created_at,
                plan.task.updated_at,
            ),
        )
        await conn.execute(
            """
            INSERT INTO outbox_events (id, task_id, event_type, routing_key, payload, created_at)
            VALUES (%s, %s, %s, %s, %s, %s)
            """,
            (
                plan.outbox_event.id,
                plan.outbox_event.task_id,
                plan.outbox_event.event_type,
                plan.outbox_event.routing_key,
                Jsonb(plan.outbox_event.payload),
                plan.outbox_event.created_at,
            ),
        )
