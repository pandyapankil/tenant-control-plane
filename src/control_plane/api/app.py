"""FastAPI application factory decoupled from lifespan wiring for unit/integration reuse."""

from __future__ import annotations

from contextlib import AbstractAsyncContextManager
from typing import Any

from fastapi import FastAPI

from control_plane.api.error_handlers import register_error_handlers
from control_plane.api.routes import health, tasks, tenants
from control_plane.domain.clock import Clock
from control_plane.services.ports import ControlPlaneRepository, OutboxSignal
from control_plane.services.task_service import TaskService
from control_plane.services.tenant_service import TenantService


def create_app(
    *,
    repo: ControlPlaneRepository | None = None,
    clock: Clock | None = None,
    outbox_signal: OutboxSignal | None = None,
    lifespan: Any | None = None,
) -> FastAPI:
    """Create FastAPI app; dependencies can be injected directly or via lifespan."""
    app = FastAPI(
        title="Tenant Provisioning Control Plane",
        version="0.1.0",
        lifespan=lifespan,
    )
    register_error_handlers(app)
    app.include_router(health.router)
    app.include_router(tenants.router)
    app.include_router(tasks.router)

    if repo is not None and clock is not None:
        app.state.repo = repo
        app.state.tenant_service = TenantService(
            repo=repo,
            clock=clock,
            outbox_signal=outbox_signal,
        )
        app.state.task_service = TaskService(repo=repo)

    return app


def _lifespan_type_hint() -> AbstractAsyncContextManager[None] | None:
    return None
