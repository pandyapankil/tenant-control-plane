"""Authoritative Tenant and Task state machines."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from uuid import UUID

from control_plane.domain.clock import format_iso_utc_ms
from control_plane.domain.errors import (
    PoisonMessageError,
    TenantUpdateNotAllowedError,
    TenantVersionConflictError,
)
from control_plane.domain.models import (
    OutboxEvent,
    ProgressEvent,
    Task,
    TaskStatus,
    TaskType,
    Tenant,
    TenantStatus,
    validate_name,
    validate_slug,
)

LEGAL_UPDATE_FROM: frozenset[TenantStatus] = frozenset({TenantStatus.ACTIVE})
LEGAL_DELETE_FROM: frozenset[TenantStatus] = frozenset({TenantStatus.ACTIVE, TenantStatus.FAILED})

TERMINAL_TENANT_OUTCOMES: dict[tuple[TaskType, TaskStatus], TenantStatus] = {
    (TaskType.DEPLOY, TaskStatus.DONE): TenantStatus.ACTIVE,
    (TaskType.DEPLOY, TaskStatus.FAILED): TenantStatus.FAILED,
    (TaskType.UPDATE, TaskStatus.DONE): TenantStatus.ACTIVE,
    (TaskType.UPDATE, TaskStatus.FAILED): TenantStatus.FAILED,
    (TaskType.DESTROY, TaskStatus.DONE): TenantStatus.DESTROYED,
    (TaskType.DESTROY, TaskStatus.FAILED): TenantStatus.FAILED,
}


@dataclass(frozen=True, slots=True)
class TenantMutationPlan:
    tenant: Tenant
    task: Task
    outbox_event: OutboxEvent


class ProgressDecisionKind(StrEnum):
    APPLIED = "applied"
    IGNORED_STALE = "ignored_stale"
    IGNORED_DUPLICATE_STATE = "ignored_duplicate_state"


@dataclass(frozen=True, slots=True)
class ProgressApplicationResult:
    kind: ProgressDecisionKind
    task: Task | None
    tenant: Tenant | None
    reason: str


def _build_task_outbox_event(
    *,
    outbox_id: UUID,
    task: Task,
    tenant: Tenant,
    now: datetime,
) -> OutboxEvent:
    """Build the outbound task event carrying the task identity and attributes."""
    payload = {
        "id": str(task.id),
        "type": str(task.type),
        "tenant_id": str(task.tenant_id),
        "tenant_slug": tenant.slug,
        "tenant_name": tenant.name,
        "status": str(task.status),
        "created_at": format_iso_utc_ms(task.created_at),
        "updated_at": format_iso_utc_ms(task.updated_at),
    }
    return OutboxEvent(
        id=outbox_id,
        task_id=task.id,
        event_type=f"task.{task.type}",
        routing_key=f"tasks.{task.type}",
        payload=payload,
        created_at=now,
    )


def plan_create_tenant(
    *,
    tenant_id: UUID,
    task_id: UUID,
    outbox_id: UUID,
    slug: str,
    name: str,
    now: datetime,
) -> TenantMutationPlan:
    """Create a new tenant in 'provisioning' with an initial accepted 'deploy' task."""
    valid_slug = validate_slug(slug)
    valid_name = validate_name(name)
    tenant = Tenant(
        id=tenant_id,
        slug=valid_slug,
        name=valid_name,
        status=TenantStatus.PROVISIONING,
        version=1,
        created_at=now,
        updated_at=now,
    )
    task = Task(
        id=task_id,
        type=TaskType.DEPLOY,
        tenant_id=tenant_id,
        status=TaskStatus.ACCEPTED,
        created_at=now,
        updated_at=now,
    )
    outbox_event = _build_task_outbox_event(
        outbox_id=outbox_id,
        task=task,
        tenant=tenant,
        now=now,
    )
    return TenantMutationPlan(tenant=tenant, task=task, outbox_event=outbox_event)


def plan_update_tenant(
    *,
    current: Tenant,
    expected_version: int,
    name: str,
    task_id: UUID,
    outbox_id: UUID,
    now: datetime,
) -> TenantMutationPlan:
    """Validate version + 'active' status guard and produce 'updating' + 'update' task."""
    valid_name = validate_name(name)
    if current.version != expected_version:
        raise TenantVersionConflictError(
            tenant_id=str(current.id),
            expected_version=expected_version,
            current_version=current.version,
        )
    if current.status not in LEGAL_UPDATE_FROM:
        raise TenantUpdateNotAllowedError(
            tenant_id=str(current.id),
            current_status=str(current.status),
            operation="update",
        )

    updated_tenant = Tenant(
        id=current.id,
        slug=current.slug,
        name=valid_name,
        status=TenantStatus.UPDATING,
        version=current.version + 1,
        created_at=current.created_at,
        updated_at=now,
    )
    task = Task(
        id=task_id,
        type=TaskType.UPDATE,
        tenant_id=current.id,
        status=TaskStatus.ACCEPTED,
        created_at=now,
        updated_at=now,
    )
    outbox_event = _build_task_outbox_event(
        outbox_id=outbox_id,
        task=task,
        tenant=updated_tenant,
        now=now,
    )
    return TenantMutationPlan(tenant=updated_tenant, task=task, outbox_event=outbox_event)


def plan_delete_tenant(
    *,
    current: Tenant,
    task_id: UUID,
    outbox_id: UUID,
    now: datetime,
    expected_version: int | None = None,
) -> TenantMutationPlan:
    """Validate delete guard ('active' or 'failed') and produce 'destroying' + 'destroy' task."""
    if expected_version is not None and current.version != expected_version:
        raise TenantVersionConflictError(
            tenant_id=str(current.id),
            expected_version=expected_version,
            current_version=current.version,
        )
    if current.status not in LEGAL_DELETE_FROM:
        raise TenantUpdateNotAllowedError(
            tenant_id=str(current.id),
            current_status=str(current.status),
            operation="delete",
        )

    updated_tenant = Tenant(
        id=current.id,
        slug=current.slug,
        name=current.name,
        status=TenantStatus.DESTROYING,
        version=current.version + 1,
        created_at=current.created_at,
        updated_at=now,
    )
    task = Task(
        id=task_id,
        type=TaskType.DESTROY,
        tenant_id=current.id,
        status=TaskStatus.ACCEPTED,
        created_at=now,
        updated_at=now,
    )
    outbox_event = _build_task_outbox_event(
        outbox_id=outbox_id,
        task=task,
        tenant=updated_tenant,
        now=now,
    )
    return TenantMutationPlan(tenant=updated_tenant, task=task, outbox_event=outbox_event)


def apply_task_progress(
    *,
    task: Task,
    tenant: Tenant,
    event: ProgressEvent,
    now: datetime,
) -> ProgressApplicationResult:
    """Apply an inbound worker progress event with order-tolerance and no state regression."""
    if event.task_id != task.id:
        raise PoisonMessageError(f"Event task_id {event.task_id} does not match task {task.id}")
    if task.tenant_id != tenant.id:
        raise PoisonMessageError(f"Task {task.id} belongs to {task.tenant_id}, got {tenant.id}")
    if event.status == TaskStatus.ACCEPTED:
        raise PoisonMessageError("Worker progress events cannot transition a task to 'accepted'")

    if task.status.is_terminal:
        return ProgressApplicationResult(
            kind=ProgressDecisionKind.IGNORED_STALE,
            task=None,
            tenant=None,
            reason=f"task is already terminal ({task.status})",
        )

    if event.status == TaskStatus.IN_PROGRESS:
        if task.status == TaskStatus.IN_PROGRESS:
            return ProgressApplicationResult(
                kind=ProgressDecisionKind.IGNORED_DUPLICATE_STATE,
                task=None,
                tenant=None,
                reason="task is already in_progress",
            )
        updated_task = Task(
            id=task.id,
            type=task.type,
            tenant_id=task.tenant_id,
            status=TaskStatus.IN_PROGRESS,
            created_at=task.created_at,
            updated_at=now,
        )
        return ProgressApplicationResult(
            kind=ProgressDecisionKind.APPLIED,
            task=updated_task,
            tenant=None,
            reason="task moved accepted -> in_progress",
        )

    # Terminal outcome (done | failed): accepted/in_progress -> terminal, plus coupled tenant update
    next_tenant_status = TERMINAL_TENANT_OUTCOMES[(task.type, event.status)]
    updated_task = Task(
        id=task.id,
        type=task.type,
        tenant_id=task.tenant_id,
        status=event.status,
        created_at=task.created_at,
        updated_at=now,
    )
    updated_tenant = Tenant(
        id=tenant.id,
        slug=tenant.slug,
        name=tenant.name,
        status=next_tenant_status,
        version=tenant.version + 1,
        created_at=tenant.created_at,
        updated_at=now,
    )
    return ProgressApplicationResult(
        kind=ProgressDecisionKind.APPLIED,
        task=updated_task,
        tenant=updated_tenant,
        reason=f"task moved {task.status} -> {event.status}; tenant -> {next_tenant_status}",
    )
