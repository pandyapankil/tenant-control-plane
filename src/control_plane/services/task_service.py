"""Read-only application service for tenant tasks."""

from __future__ import annotations

from uuid import UUID

from control_plane.domain.models import Task, TaskStatus, TaskType
from control_plane.services.ports import ControlPlaneRepository


class TaskService:
    """Read-only queries over persisted provisioning/update/destroy tasks."""

    def __init__(self, *, repo: ControlPlaneRepository) -> None:
        self._repo = repo

    async def get_task(self, task_id: UUID) -> Task:
        return await self._repo.get_task(task_id)

    async def list_tasks(
        self,
        *,
        tenant_id: UUID | None = None,
        status: TaskStatus | None = None,
        task_type: TaskType | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[list[Task], int]:
        return await self._repo.list_tasks(
            tenant_id=tenant_id,
            status=status,
            task_type=task_type,
            limit=limit,
            offset=offset,
        )
