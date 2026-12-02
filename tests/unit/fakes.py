"""In-memory test doubles satisfying ControlPlaneRepository and OutboxSignal."""

from __future__ import annotations

from collections.abc import Callable
from uuid import UUID

from control_plane.domain.clock import Clock
from control_plane.domain.errors import (
    PoisonMessageError,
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


class RecordingOutboxSignal:
    def __init__(self) -> None:
        self.notify_count = 0

    def notify(self) -> None:
        self.notify_count += 1


class InMemoryControlPlaneRepository:
    """Thread/async-safe single-process in-memory repository for deterministic unit tests."""

    def __init__(self, clock: Clock) -> None:
        self._clock = clock
        self.tenants: dict[UUID, Tenant] = {}
        self.slugs: dict[str, UUID] = {}
        self.tasks: dict[UUID, Task] = {}
        self.outbox: dict[UUID, OutboxEvent] = {}
        self.processed_events: set[UUID] = set()
        self.fail_on_persist = False

    async def ping(self) -> None:
        return None

    async def persist_new_tenant(self, plan: TenantMutationPlan) -> TenantMutationPlan:
        if self.fail_on_persist:
            raise RuntimeError("Simulated DB commit failure")
        if plan.tenant.slug in self.slugs:
            raise TenantAlreadyExistsError(plan.tenant.slug)
        self.tenants[plan.tenant.id] = plan.tenant
        self.slugs[plan.tenant.slug] = plan.tenant.id
        self.tasks[plan.task.id] = plan.task
        self.outbox[plan.outbox_event.id] = plan.outbox_event
        return plan

    async def get_tenant(self, tenant_id: UUID) -> Tenant:
        if tenant_id not in self.tenants:
            raise TenantNotFoundError(str(tenant_id))
        return self.tenants[tenant_id]

    async def list_tenants(
        self,
        *,
        status: TenantStatus | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[list[Tenant], int]:
        rows = [t for t in self.tenants.values() if status is None or t.status == status]
        rows.sort(key=lambda t: (t.created_at, str(t.id)), reverse=True)
        return rows[offset : offset + limit], len(rows)

    async def mutate_tenant_atomically(
        self,
        *,
        tenant_id: UUID,
        planner: Callable[[Tenant], TenantMutationPlan],
    ) -> TenantMutationPlan:
        if self.fail_on_persist:
            raise RuntimeError("Simulated DB failure")
        if tenant_id not in self.tenants:
            raise TenantNotFoundError(str(tenant_id))
        plan = planner(self.tenants[tenant_id])
        self.tenants[tenant_id] = plan.tenant
        self.tasks[plan.task.id] = plan.task
        self.outbox[plan.outbox_event.id] = plan.outbox_event
        return plan

    async def get_task(self, task_id: UUID) -> Task:
        if task_id not in self.tasks:
            raise TaskNotFoundError(str(task_id))
        return self.tasks[task_id]

    async def list_tasks(
        self,
        *,
        tenant_id: UUID | None = None,
        status: TaskStatus | None = None,
        task_type: TaskType | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[list[Task], int]:
        rows = [
            t
            for t in self.tasks.values()
            if (tenant_id is None or t.tenant_id == tenant_id)
            and (status is None or t.status == status)
            and (task_type is None or t.type == task_type)
        ]
        rows.sort(key=lambda t: (t.created_at, str(t.id)), reverse=True)
        return rows[offset : offset + limit], len(rows)

    async def process_outbox_batch(
        self,
        *,
        limit: int,
        publish_fn: Callable[[OutboxEvent], object],
    ) -> int:
        pending = [e for e in self.outbox.values() if e.published_at is None]
        pending.sort(key=lambda e: (e.created_at, str(e.id)))
        batch = pending[:limit]
        for event in batch:
            res = publish_fn(event)
            if hasattr(res, "__await__"):
                await res
        now = self._clock.now()
        for event in batch:
            self.outbox[event.id] = OutboxEvent(
                id=event.id,
                task_id=event.task_id,
                event_type=event.event_type,
                routing_key=event.routing_key,
                payload=event.payload,
                created_at=event.created_at,
                published_at=now,
            )
        return len(batch)

    async def apply_progress_atomically(
        self,
        *,
        event: ProgressEvent,
        applier: Callable[[Task, Tenant], ProgressApplicationResult],
    ) -> ProgressApplicationResult:
        if event.event_id in self.processed_events:
            return ProgressApplicationResult(
                kind=ProgressDecisionKind.IGNORED_DUPLICATE_STATE,
                task=None,
                tenant=None,
                reason=f"duplicate event_id {event.event_id}",
            )
        if event.task_id not in self.tasks:
            raise PoisonMessageError(f"Unknown task_id {event.task_id}")
        task = self.tasks[event.task_id]
        tenant = self.tenants[task.tenant_id]
        self.processed_events.add(event.event_id)
        decision = applier(task, tenant)
        if decision.kind == ProgressDecisionKind.APPLIED and decision.task is not None:
            self.tasks[task.id] = decision.task
            if decision.tenant is not None:
                self.tenants[tenant.id] = decision.tenant
        return decision
