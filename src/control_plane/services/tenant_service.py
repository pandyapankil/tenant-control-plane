"""Application service orchestrating tenant lifecycle mutations and reads."""

from __future__ import annotations

from collections.abc import Callable
from uuid import UUID, uuid4

from control_plane.domain.clock import Clock
from control_plane.domain.models import Tenant, TenantStatus
from control_plane.domain.state_machine import (
    TenantMutationPlan,
    plan_create_tenant,
    plan_delete_tenant,
    plan_update_tenant,
)
from control_plane.services.ports import (
    ControlPlaneRepository,
    NoOpOutboxSignal,
    OutboxSignal,
)


class TenantService:
    """Coordinates domain transitions, atomic persistence, and post-commit outbox wakeup."""

    def __init__(
        self,
        *,
        repo: ControlPlaneRepository,
        clock: Clock,
        outbox_signal: OutboxSignal | None = None,
        id_factory: Callable[[], UUID] = uuid4,
    ) -> None:
        self._repo = repo
        self._clock = clock
        self._outbox_signal: OutboxSignal = outbox_signal or NoOpOutboxSignal()
        self._id_factory = id_factory

    async def create_tenant(self, *, slug: str, name: str) -> TenantMutationPlan:
        now = self._clock.now()
        plan = plan_create_tenant(
            tenant_id=self._id_factory(),
            task_id=self._id_factory(),
            outbox_id=self._id_factory(),
            slug=slug,
            name=name,
            now=now,
        )
        saved = await self._repo.persist_new_tenant(plan)
        # Wake the outbox relay strictly AFTER durable transaction commit.
        self._outbox_signal.notify()
        return saved

    async def get_tenant(self, tenant_id: UUID) -> Tenant:
        return await self._repo.get_tenant(tenant_id)

    async def list_tenants(
        self,
        *,
        status: TenantStatus | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[list[Tenant], int]:
        return await self._repo.list_tenants(status=status, limit=limit, offset=offset)

    async def update_tenant(
        self,
        *,
        tenant_id: UUID,
        expected_version: int,
        name: str,
    ) -> TenantMutationPlan:
        now = self._clock.now()
        task_id = self._id_factory()
        outbox_id = self._id_factory()

        def _planner(current: Tenant) -> TenantMutationPlan:
            return plan_update_tenant(
                current=current,
                expected_version=expected_version,
                name=name,
                task_id=task_id,
                outbox_id=outbox_id,
                now=now,
            )

        saved = await self._repo.mutate_tenant_atomically(tenant_id=tenant_id, planner=_planner)
        self._outbox_signal.notify()
        return saved

    async def delete_tenant(
        self,
        *,
        tenant_id: UUID,
        expected_version: int | None = None,
    ) -> TenantMutationPlan:
        now = self._clock.now()
        task_id = self._id_factory()
        outbox_id = self._id_factory()

        def _planner(current: Tenant) -> TenantMutationPlan:
            return plan_delete_tenant(
                current=current,
                task_id=task_id,
                outbox_id=outbox_id,
                now=now,
                expected_version=expected_version,
            )

        saved = await self._repo.mutate_tenant_atomically(tenant_id=tenant_id, planner=_planner)
        self._outbox_signal.notify()
        return saved
