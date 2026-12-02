"""Core domain entities, value validators, and immutable state snapshots."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Any
from uuid import UUID

from control_plane.domain.errors import ValidationDomainError

SLUG_PATTERN = re.compile(r"^[a-z][-a-z0-9]{1,26}[a-z0-9]$")


class TenantStatus(StrEnum):
    PROVISIONING = "provisioning"
    ACTIVE = "active"
    UPDATING = "updating"
    DESTROYING = "destroying"
    DESTROYED = "destroyed"
    FAILED = "failed"

    @property
    def is_transitional(self) -> bool:
        return self in {
            TenantStatus.PROVISIONING,
            TenantStatus.UPDATING,
            TenantStatus.DESTROYING,
        }


class TaskType(StrEnum):
    DEPLOY = "deploy"
    UPDATE = "update"
    DESTROY = "destroy"


class TaskStatus(StrEnum):
    ACCEPTED = "accepted"
    IN_PROGRESS = "in_progress"
    DONE = "done"
    FAILED = "failed"

    @property
    def is_open(self) -> bool:
        return self in {TaskStatus.ACCEPTED, TaskStatus.IN_PROGRESS}

    @property
    def is_terminal(self) -> bool:
        return self in {TaskStatus.DONE, TaskStatus.FAILED}


def validate_slug(raw_slug: str) -> str:
    """Validate Kubernetes-namespace-compatible tenant slug (3-28 chars)."""
    if not isinstance(raw_slug, str) or not SLUG_PATTERN.fullmatch(raw_slug):
        raise ValidationDomainError(
            "Invalid tenant slug: must be 3-28 chars matching ^[a-z][-a-z0-9]{1,26}[a-z0-9]$.",
            {"field": "slug"},
        )
    return raw_slug


def validate_name(raw_name: str) -> str:
    """Validate non-empty tenant display name."""
    if not isinstance(raw_name, str) or not raw_name.strip():
        raise ValidationDomainError(
            "Invalid tenant name: must be a non-empty string.",
            {"field": "name"},
        )
    return raw_name.strip()


@dataclass(frozen=True, slots=True)
class Tenant:
    id: UUID
    slug: str
    name: str
    status: TenantStatus
    version: int
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True, slots=True)
class Task:
    id: UUID
    type: TaskType
    tenant_id: UUID
    status: TaskStatus
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True, slots=True)
class OutboxEvent:
    id: UUID
    task_id: UUID
    event_type: str
    routing_key: str
    payload: dict[str, Any]
    created_at: datetime
    published_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class ProgressEvent:
    event_id: UUID
    task_id: UUID
    status: TaskStatus
    occurred_at: datetime
    error_message: str | None = None
