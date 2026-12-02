"""Read-only REST endpoints for observing asynchronous tenant tasks."""

from __future__ import annotations

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Query, Request

from control_plane.api.schemas import TaskListResponse, TaskResponse
from control_plane.domain.models import TaskStatus, TaskType
from control_plane.services.task_service import TaskService

router = APIRouter(prefix="/api/v1/tasks", tags=["tasks"])


def _get_service(request: Request) -> TaskService:
    return request.app.state.task_service


@router.get("", response_model=TaskListResponse)
async def list_tasks(
    request: Request,
    tenant_id: Annotated[UUID | None, Query()] = None,
    status: Annotated[TaskStatus | None, Query()] = None,
    type: Annotated[TaskType | None, Query()] = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> TaskListResponse:
    items, total = await _get_service(request).list_tasks(
        tenant_id=tenant_id,
        status=status,
        task_type=type,
        limit=limit,
        offset=offset,
    )
    return TaskListResponse(
        items=[TaskResponse.from_domain(t) for t in items],
        total=total,
        limit=limit,
        offset=offset,
    )


@router.get("/{task_id}", response_model=TaskResponse)
async def get_task(task_id: UUID, request: Request) -> TaskResponse:
    task = await _get_service(request).get_task(task_id)
    return TaskResponse.from_domain(task)
