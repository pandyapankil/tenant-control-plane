"""REST endpoints for tenant lifecycle management."""

from __future__ import annotations

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Query, Request, Response

from control_plane.api.schemas import (
    TenantCreateRequest,
    TenantListResponse,
    TenantMutationResponse,
    TenantResponse,
    TenantUpdateRequest,
)
from control_plane.domain.models import TenantStatus
from control_plane.services.tenant_service import TenantService

router = APIRouter(prefix="/api/v1/tenants", tags=["tenants"])


def _get_service(request: Request) -> TenantService:
    return request.app.state.tenant_service


@router.post("", status_code=201, response_model=TenantMutationResponse)
async def create_tenant(
    body: TenantCreateRequest,
    request: Request,
    response: Response,
) -> TenantMutationResponse:
    plan = await _get_service(request).create_tenant(slug=body.slug, name=body.name)
    response.headers["Location"] = f"/api/v1/tenants/{plan.tenant.id}"
    return TenantMutationResponse.from_parts(plan.tenant, plan.task)


@router.get("", response_model=TenantListResponse)
async def list_tenants(
    request: Request,
    status: Annotated[TenantStatus | None, Query()] = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> TenantListResponse:
    items, total = await _get_service(request).list_tenants(
        status=status, limit=limit, offset=offset
    )
    return TenantListResponse(
        items=[TenantResponse.from_domain(t) for t in items],
        total=total,
        limit=limit,
        offset=offset,
    )


@router.get("/{tenant_id}", response_model=TenantResponse)
async def get_tenant(tenant_id: UUID, request: Request) -> TenantResponse:
    tenant = await _get_service(request).get_tenant(tenant_id)
    return TenantResponse.from_domain(tenant)


@router.patch("/{tenant_id}", status_code=202, response_model=TenantMutationResponse)
async def update_tenant(
    tenant_id: UUID,
    body: TenantUpdateRequest,
    request: Request,
) -> TenantMutationResponse:
    plan = await _get_service(request).update_tenant(
        tenant_id=tenant_id,
        expected_version=body.version,
        name=body.name,
    )
    return TenantMutationResponse.from_parts(plan.tenant, plan.task)


@router.delete("/{tenant_id}", status_code=202, response_model=TenantMutationResponse)
async def delete_tenant(
    tenant_id: UUID,
    request: Request,
    version: Annotated[int | None, Query(ge=1)] = None,
) -> TenantMutationResponse:
    plan = await _get_service(request).delete_tenant(
        tenant_id=tenant_id,
        expected_version=version,
    )
    return TenantMutationResponse.from_parts(plan.tenant, plan.task)
