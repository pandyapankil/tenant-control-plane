"""Deterministic unit tests for pure domain state machines, validation, and injected clock."""

from __future__ import annotations

from datetime import UTC, datetime
from uuid import uuid4

import pytest

from control_plane.domain.clock import FakeClock, format_iso_utc_ms, parse_iso_utc
from control_plane.domain.errors import (
    ErrorCode,
    PoisonMessageError,
    TenantUpdateNotAllowedError,
    TenantVersionConflictError,
    ValidationDomainError,
)
from control_plane.domain.models import (
    ProgressEvent,
    Task,
    TaskStatus,
    TaskType,
    Tenant,
    TenantStatus,
    validate_name,
    validate_slug,
)
from control_plane.domain.state_machine import (
    ProgressDecisionKind,
    apply_task_progress,
    plan_create_tenant,
    plan_delete_tenant,
    plan_update_tenant,
)


def _make_tenant(status: TenantStatus = TenantStatus.ACTIVE, version: int = 1) -> Tenant:
    now = datetime(2026, 12, 2, 10, 0, 0, tzinfo=UTC)
    return Tenant(
        id=uuid4(),
        slug="acme-prod",
        name="Acme Prod",
        status=status,
        version=version,
        created_at=now,
        updated_at=now,
    )


def _make_task(
    tenant_id,
    task_type: TaskType = TaskType.DEPLOY,
    status: TaskStatus = TaskStatus.ACCEPTED,
) -> Task:
    now = datetime(2026, 12, 2, 10, 0, 0, tzinfo=UTC)
    return Task(
        id=uuid4(),
        type=task_type,
        tenant_id=tenant_id,
        status=status,
        created_at=now,
        updated_at=now,
    )


def test_clock_formats_iso_utc_with_milliseconds_and_z() -> None:
    dt = datetime(2026, 12, 2, 8, 15, 30, 123999, tzinfo=UTC)
    formatted = format_iso_utc_ms(dt)
    assert formatted == "2026-12-02T08:15:30.123Z"
    assert parse_iso_utc(formatted).year == 2026


@pytest.mark.parametrize(
    "slug",
    ["abc", "acme-prod-01", "a" + "b" * 26 + "9"],
)
def test_valid_slugs_accepted(slug: str) -> None:
    assert validate_slug(slug) == slug


@pytest.mark.parametrize(
    "slug",
    [
        "ab",  # too short (<3)
        "a" * 29,  # too long (>28)
        "1acme",  # must start with [a-z]
        "-acme",  # cannot start with hyphen
        "acme-",  # cannot end with hyphen
        "Acme-prod",  # uppercase disallowed
        "acme_prod",  # underscore disallowed
    ],
)
def test_invalid_slugs_rejected(slug: str) -> None:
    with pytest.raises(ValidationDomainError) as exc:
        validate_slug(slug)
    assert exc.value.code == ErrorCode.VALIDATION_ERROR


@pytest.mark.parametrize("bad_name", ["", "   ", "\t\n"])
def test_empty_name_rejected(bad_name: str) -> None:
    with pytest.raises(ValidationDomainError):
        validate_name(bad_name)


def test_create_tenant_starts_provisioning_version_1_with_deploy_task() -> None:
    clock = FakeClock()
    plan = plan_create_tenant(
        tenant_id=uuid4(),
        task_id=uuid4(),
        outbox_id=uuid4(),
        slug="acme-core",
        name="  Acme Core  ",
        now=clock.now(),
    )
    assert plan.tenant.status == TenantStatus.PROVISIONING
    assert plan.tenant.version == 1
    assert plan.tenant.name == "Acme Core"
    assert plan.task.type == TaskType.DEPLOY
    assert plan.task.status == TaskStatus.ACCEPTED
    assert plan.task.tenant_id == plan.tenant.id
    assert plan.outbox_event.task_id == plan.task.id
    assert plan.outbox_event.payload["id"] == str(plan.task.id)
    assert plan.outbox_event.payload["type"] == "deploy"
    assert plan.outbox_event.payload["status"] == "accepted"


@pytest.mark.parametrize(
    "status",
    [
        TenantStatus.PROVISIONING,
        TenantStatus.UPDATING,
        TenantStatus.DESTROYING,
        TenantStatus.DESTROYED,
        TenantStatus.FAILED,
    ],
)
def test_update_only_allowed_from_active(status: TenantStatus) -> None:
    clock = FakeClock()
    tenant = _make_tenant(status=status, version=2)
    with pytest.raises(TenantUpdateNotAllowedError) as exc:
        plan_update_tenant(
            current=tenant,
            expected_version=2,
            name="Renamed",
            task_id=uuid4(),
            outbox_id=uuid4(),
            now=clock.now(),
        )
    assert exc.value.code == ErrorCode.TENANT_UPDATE_NOT_ALLOWED


def test_update_version_conflict_detected_even_before_status_guard() -> None:
    clock = FakeClock()
    tenant = _make_tenant(status=TenantStatus.UPDATING, version=3)
    with pytest.raises(TenantVersionConflictError) as exc:
        plan_update_tenant(
            current=tenant,
            expected_version=2,
            name="Renamed",
            task_id=uuid4(),
            outbox_id=uuid4(),
            now=clock.now(),
        )
    assert exc.value.code == ErrorCode.TENANT_VERSION_CONFLICT


@pytest.mark.parametrize("allowed_status", [TenantStatus.ACTIVE, TenantStatus.FAILED])
def test_delete_allowed_from_active_and_failed(allowed_status: TenantStatus) -> None:
    clock = FakeClock()
    tenant = _make_tenant(status=allowed_status, version=2)
    plan = plan_delete_tenant(
        current=tenant,
        task_id=uuid4(),
        outbox_id=uuid4(),
        now=clock.now(),
    )
    assert plan.tenant.status == TenantStatus.DESTROYING
    assert plan.tenant.version == 3
    assert plan.task.type == TaskType.DESTROY
    assert plan.task.status == TaskStatus.ACCEPTED


@pytest.mark.parametrize(
    "blocked_status",
    [
        TenantStatus.PROVISIONING,
        TenantStatus.UPDATING,
        TenantStatus.DESTROYING,
        TenantStatus.DESTROYED,
    ],
)
def test_delete_rejected_from_transitional_or_destroyed(blocked_status: TenantStatus) -> None:
    clock = FakeClock()
    tenant = _make_tenant(status=blocked_status, version=2)
    with pytest.raises(TenantUpdateNotAllowedError) as exc:
        plan_delete_tenant(
            current=tenant,
            task_id=uuid4(),
            outbox_id=uuid4(),
            now=clock.now(),
        )
    assert exc.value.code == ErrorCode.TENANT_UPDATE_NOT_ALLOWED


@pytest.mark.parametrize(
    ("initial_tenant_status", "task_type", "outcome", "expected_tenant_status"),
    [
        (TenantStatus.PROVISIONING, TaskType.DEPLOY, TaskStatus.DONE, TenantStatus.ACTIVE),
        (TenantStatus.PROVISIONING, TaskType.DEPLOY, TaskStatus.FAILED, TenantStatus.FAILED),
        (TenantStatus.UPDATING, TaskType.UPDATE, TaskStatus.DONE, TenantStatus.ACTIVE),
        (TenantStatus.UPDATING, TaskType.UPDATE, TaskStatus.FAILED, TenantStatus.FAILED),
        (TenantStatus.DESTROYING, TaskType.DESTROY, TaskStatus.DONE, TenantStatus.DESTROYED),
        (TenantStatus.DESTROYING, TaskType.DESTROY, TaskStatus.FAILED, TenantStatus.FAILED),
    ],
)
def test_terminal_task_outcomes_drive_tenant_status_and_bump_version(
    initial_tenant_status: TenantStatus,
    task_type: TaskType,
    outcome: TaskStatus,
    expected_tenant_status: TenantStatus,
) -> None:
    clock = FakeClock()
    tenant = _make_tenant(status=initial_tenant_status, version=4)
    task = _make_task(tenant.id, task_type=task_type, status=TaskStatus.IN_PROGRESS)
    clock.advance(seconds=5)
    result = apply_task_progress(
        task=task,
        tenant=tenant,
        event=ProgressEvent(
            event_id=uuid4(),
            task_id=task.id,
            status=outcome,
            occurred_at=clock.now(),
        ),
        now=clock.now(),
    )
    assert result.kind == ProgressDecisionKind.APPLIED
    assert result.task is not None and result.task.status == outcome
    assert result.tenant is not None
    assert result.tenant.status == expected_tenant_status
    assert result.tenant.version == 5


def test_stale_in_progress_after_done_never_regresses_state() -> None:
    clock = FakeClock()
    tenant = _make_tenant(status=TenantStatus.ACTIVE, version=2)
    task = _make_task(tenant.id, task_type=TaskType.DEPLOY, status=TaskStatus.DONE)
    result = apply_task_progress(
        task=task,
        tenant=tenant,
        event=ProgressEvent(
            event_id=uuid4(),
            task_id=task.id,
            status=TaskStatus.IN_PROGRESS,
            occurred_at=clock.now(),
        ),
        now=clock.now(),
    )
    assert result.kind == ProgressDecisionKind.IGNORED_STALE
    assert result.task is None
    assert result.tenant is None


def test_out_of_order_done_before_in_progress_converges_cleanly() -> None:
    clock = FakeClock()
    tenant = _make_tenant(status=TenantStatus.PROVISIONING, version=1)
    task = _make_task(tenant.id, task_type=TaskType.DEPLOY, status=TaskStatus.ACCEPTED)
    done_res = apply_task_progress(
        task=task,
        tenant=tenant,
        event=ProgressEvent(
            event_id=uuid4(),
            task_id=task.id,
            status=TaskStatus.DONE,
            occurred_at=clock.now(),
        ),
        now=clock.now(),
    )
    assert done_res.kind == ProgressDecisionKind.APPLIED
    assert done_res.task is not None and done_res.task.status == TaskStatus.DONE
    assert done_res.tenant is not None and done_res.tenant.status == TenantStatus.ACTIVE

    clock.advance(seconds=1)
    late_in_progress = apply_task_progress(
        task=done_res.task,
        tenant=done_res.tenant,
        event=ProgressEvent(
            event_id=uuid4(),
            task_id=task.id,
            status=TaskStatus.IN_PROGRESS,
            occurred_at=clock.now(),
        ),
        now=clock.now(),
    )
    assert late_in_progress.kind == ProgressDecisionKind.IGNORED_STALE


def test_accepted_status_in_progress_event_is_poison() -> None:
    clock = FakeClock()
    tenant = _make_tenant(status=TenantStatus.PROVISIONING, version=1)
    task = _make_task(tenant.id, task_type=TaskType.DEPLOY, status=TaskStatus.ACCEPTED)
    with pytest.raises(PoisonMessageError):
        apply_task_progress(
            task=task,
            tenant=tenant,
            event=ProgressEvent(
                event_id=uuid4(),
                task_id=task.id,
                status=TaskStatus.ACCEPTED,
                occurred_at=clock.now(),
            ),
            now=clock.now(),
        )
