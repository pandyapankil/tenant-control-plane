"""Narrow dependency-inversion ports owned by the application service layer."""

from __future__ import annotations

from collections.abc import Callable
from typing import Protocol
from uuid import UUID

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
    TenantMutationPlan,
)


class OutboxSignal(Protocol):
    """Non-blocking post-commit wakeup signal for the outbox relay."""

    def notify(self) -> None: ...


class NoOpOutboxSignal:
    def notify(self) -> None:
        return None


class ControlPlaneRepository(Protocol):
    async def ping(self) -> None: ...

    async def persist_new_tenant(self, plan: TenantMutationPlan) -> TenantMutationPlan: ...

    async def get_tenant(self, tenant_id: UUID) -> Tenant: ...

    async def list_tenants(
        self,
        *,
        status: TenantStatus | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[list[Tenant], int]: ...

    async def mutate_tenant_atomically(
        self,
        *,
        tenant_id: UUID,
        planner: Callable[[Tenant], TenantMutationPlan],
    ) -> TenantMutationPlan: ...

    async def get_task(self, task_id: UUID) -> Task: ...

    async def list_tasks(
        self,
        *,
        tenant_id: UUID | None = None,
        status: TaskStatus | None = None,
        task_type: TaskType | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[list[Task], int]: ...

    async def process_outbox_batch(
        self,
        *,
        limit: int,
        publish_fn: Callable[[OutboxEvent], object],
    ) -> int: ...

    async def apply_progress_atomically(
        self,
        *,
        event: ProgressEvent,
        applier: Callable[[Task, Tenant], ProgressApplicationResult],
    ) -> ProgressApplicationResult: ...


class MessagePublisher(Protocol):
    async def publish_outbox_event(self, event: OutboxEvent) -> None: ...
