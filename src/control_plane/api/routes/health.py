"""Healthcheck endpoint checking database and optional broker readiness."""

from __future__ import annotations

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

router = APIRouter(tags=["health"])


@router.get("/health")
async def healthcheck(request: Request) -> JSONResponse:
    checks: dict[str, str] = {}
    status_code = 200

    repo = getattr(request.app.state, "repo", None)
    if repo is not None:
        try:
            await repo.ping()
            checks["database"] = "ok"
        except Exception:
            checks["database"] = "unavailable"
            status_code = 503
    else:
        checks["database"] = "not_configured"

    broker_health = getattr(request.app.state, "broker_health_fn", None)
    if broker_health is not None:
        checks["broker"] = "ok" if broker_health() else "unavailable"
        if checks["broker"] != "ok":
            status_code = 503

    overall = "ok" if status_code == 200 else "degraded"
    return JSONResponse(status_code=status_code, content={"status": overall, "checks": checks})
