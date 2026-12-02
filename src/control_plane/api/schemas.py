"""Wire request/response Pydantic DTOs kept strictly separate from domain models."""

from __future__ import annotations

from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from control_plane.domain.clock import format_iso_utc_ms
from control_plane.domain.models import Task, TaskStatus, TaskType, Tenant, TenantStatus


class TenantCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    slug: str = Field(..., min_length=1, max_length=64)
    name: str = Field(..., min_length=1, max_length=255)


class TenantUpdateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str = Field(..., min_length=1, max_length=255)
    version: int = Field(..., ge=1)


class TaskResponse(BaseModel):
    id: UUID
    type: TaskType
    tenant_id: UUID
    status: TaskStatus
    created_at: str
    updated_at: str

    @classmethod
    def from_domain(cls, task: Task) -> TaskResponse:
        return cls(
            id=task.id,
            type=task.type,
            tenant_id=task.tenant_id,
            status=task.status,
            created_at=format_iso_utc_ms(task.created_at),
            updated_at=format_iso_utc_ms(task.updated_at),
        )


class TenantResponse(BaseModel):
    id: UUID
    slug: str
    name: str
    status: TenantStatus
    version: int
    created_at: str
    updated_at: str

    @classmethod
    def from_domain(cls, tenant: Tenant) -> TenantResponse:
        return cls(
            id=tenant.id,
            slug=tenant.slug,
            name=tenant.name,
            status=tenant.status,
            version=tenant.version,
            created_at=format_iso_utc_ms(tenant.created_at),
            updated_at=format_iso_utc_ms(tenant.updated_at),
        )


class TenantMutationResponse(TenantResponse):
    task: TaskResponse

    @classmethod
    def from_parts(cls, tenant: Tenant, task: Task) -> TenantMutationResponse:
        return cls(
            id=tenant.id,
            slug=tenant.slug,
            name=tenant.name,
            status=tenant.status,
            version=tenant.version,
            created_at=format_iso_utc_ms(tenant.created_at),
            updated_at=format_iso_utc_ms(tenant.updated_at),
            task=TaskResponse.from_domain(task),
        )


class TenantListResponse(BaseModel):
    items: list[TenantResponse]
    total: int
    limit: int
    offset: int


class TaskListResponse(BaseModel):
    items: list[TaskResponse]
    total: int
    limit: int
    offset: int


class ErrorDetailResponse(BaseModel):
    code: str
    message: str
    details: dict[str, Any] = Field(default_factory=dict)


class ErrorEnvelopeResponse(BaseModel):
    error: ErrorDetailResponse
