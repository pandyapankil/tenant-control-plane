"""Unit tests for HTTP API contracts, optimistic locking, state guards, and error shapes."""

from __future__ import annotations

from uuid import UUID, uuid4

from fastapi.testclient import TestClient

from control_plane.api.app import create_app
from control_plane.domain.clock import FakeClock
from control_plane.domain.models import ProgressEvent, TaskStatus
from control_plane.domain.state_machine import apply_task_progress
from tests.unit.fakes import InMemoryControlPlaneRepository, RecordingOutboxSignal


def _make_client() -> tuple[
    TestClient, InMemoryControlPlaneRepository, FakeClock, RecordingOutboxSignal
]:
    clock = FakeClock()
    repo = InMemoryControlPlaneRepository(clock)
    signal = RecordingOutboxSignal()
    app = create_app(repo=repo, clock=clock, outbox_signal=signal)
    return TestClient(app, raise_server_exceptions=False), repo, clock, signal


def test_create_get_list_and_read_only_tasks_contract() -> None:
    client, _repo, clock, signal = _make_client()

    create_resp = client.post(
        "/api/v1/tenants",
        json={"slug": "acme-prod", "name": "Acme Production"},
    )
    assert create_resp.status_code == 201
    body = create_resp.json()
    assert body["slug"] == "acme-prod"
    assert body["status"] == "provisioning"
    assert body["version"] == 1
    assert body["created_at"].endswith("Z")
    assert "." in body["created_at"]
    assert body["task"]["type"] == "deploy"
    assert body["task"]["status"] == "accepted"
    assert create_resp.headers["location"] == f"/api/v1/tenants/{body['id']}"
    assert signal.notify_count == 1

    # Duplicate slug rejected with tenant_already_exists
    dup_resp = client.post(
        "/api/v1/tenants",
        json={"slug": "acme-prod", "name": "Duplicate"},
    )
    assert dup_resp.status_code == 409
    assert dup_resp.json()["error"]["code"] == "tenant_already_exists"

    # Tasks are read-only over HTTP
    post_task_resp = client.post("/api/v1/tasks", json={"type": "deploy"})
    assert post_task_resp.status_code == 405
    assert post_task_resp.json()["error"]["code"] == "method_not_allowed"
    assert "GET" in post_task_resp.headers["allow"]

    # Task list and get
    tasks_resp = client.get(f"/api/v1/tasks?tenant_id={body['id']}")
    assert tasks_resp.status_code == 200
    assert tasks_resp.json()["total"] == 1
    task_id = tasks_resp.json()["items"][0]["id"]

    task_detail = client.get(f"/api/v1/tasks/{task_id}")
    assert task_detail.status_code == 200
    assert task_detail.json()["id"] == task_id

    clock.advance(seconds=1)
    assert client.get(f"/api/v1/tenants/{body['id']}").status_code == 200


async def test_patch_requires_active_and_matching_version() -> None:
    client, repo, clock, signal = _make_client()
    created = client.post("/api/v1/tenants", json={"slug": "beta-app", "name": "Beta"}).json()
    tenant_id = created["id"]
    task_id = created["task"]["id"]

    # While provisioning -> tenant_update_not_allowed
    early_patch = client.patch(
        f"/api/v1/tenants/{tenant_id}",
        json={"name": "Beta v2", "version": 1},
    )
    assert early_patch.status_code == 409
    assert early_patch.json()["error"]["code"] == "tenant_update_not_allowed"

    # Simulate deploy done -> tenant becomes active, version=2
    clock.advance(seconds=2)
    await repo.apply_progress_atomically(
        event=ProgressEvent(
            event_id=uuid4(),
            task_id=UUID(task_id),
            status=TaskStatus.DONE,
            occurred_at=clock.now(),
        ),
        applier=lambda t, ten: apply_task_progress(
            task=t,
            tenant=ten,
            event=ProgressEvent(
                event_id=uuid4(),
                task_id=t.id,
                status=TaskStatus.DONE,
                occurred_at=clock.now(),
            ),
            now=clock.now(),
        ),
    )

    # Stale version -> tenant_version_conflict
    stale_patch = client.patch(
        f"/api/v1/tenants/{tenant_id}",
        json={"name": "Beta v2", "version": 1},
    )
    assert stale_patch.status_code == 409
    assert stale_patch.json()["error"]["code"] == "tenant_version_conflict"

    # Matching version=2 succeeds -> updating, version=3
    ok_patch = client.patch(
        f"/api/v1/tenants/{tenant_id}",
        json={"name": "Beta Renamed", "version": 2},
    )
    assert ok_patch.status_code == 202
    assert ok_patch.json()["status"] == "updating"
    assert ok_patch.json()["version"] == 3
    assert ok_patch.json()["task"]["type"] == "update"
    assert signal.notify_count == 2


def test_structured_error_envelopes_for_not_found_and_validation() -> None:
    client, _repo, _clock, _signal = _make_client()

    missing_tenant = client.get(f"/api/v1/tenants/{uuid4()}")
    assert missing_tenant.status_code == 404
    assert missing_tenant.json()["error"]["code"] == "tenant_not_found"

    missing_task = client.get(f"/api/v1/tasks/{uuid4()}")
    assert missing_task.status_code == 404
    assert missing_task.json()["error"]["code"] == "task_not_found"

    bad_slug = client.post("/api/v1/tenants", json={"slug": "INVALID_SLUG", "name": "Bad"})
    assert bad_slug.status_code == 422
    assert bad_slug.json()["error"]["code"] == "validation_error"

    long_name = "N" * 300
    long_resp = client.post("/api/v1/tenants", json={"slug": "long-name-co", "name": long_name})
    assert long_resp.status_code == 201
    assert long_resp.json()["name"] == long_name


async def test_delete_allowed_from_active_or_failed_and_blocked_when_destroyed() -> None:
    client, repo, clock, signal = _make_client()
    created = client.post("/api/v1/tenants", json={"slug": "gamma-app", "name": "Gamma"}).json()
    tenant_id = created["id"]
    deploy_task_id = UUID(created["task"]["id"])

    # Delete while provisioning -> rejected
    bad_del = client.delete(f"/api/v1/tenants/{tenant_id}")
    assert bad_del.status_code == 409
    assert bad_del.json()["error"]["code"] == "tenant_update_not_allowed"

    # Deploy fails -> tenant becomes failed (version 2)
    clock.advance(seconds=2)
    await repo.apply_progress_atomically(
        event=ProgressEvent(
            event_id=uuid4(),
            task_id=deploy_task_id,
            status=TaskStatus.FAILED,
            occurred_at=clock.now(),
        ),
        applier=lambda t, ten: apply_task_progress(
            task=t,
            tenant=ten,
            event=ProgressEvent(
                event_id=uuid4(),
                task_id=t.id,
                status=TaskStatus.FAILED,
                occurred_at=clock.now(),
            ),
            now=clock.now(),
        ),
    )

    # Delete from failed succeeds -> destroying (version 3)
    ok_del = client.delete(f"/api/v1/tenants/{tenant_id}")
    assert ok_del.status_code == 202
    assert ok_del.json()["status"] == "destroying"
    assert ok_del.json()["version"] == 3
    destroy_task_id = UUID(ok_del.json()["task"]["id"])
    assert signal.notify_count == 2

    # Destroy done -> destroyed (version 4)
    clock.advance(seconds=2)
    await repo.apply_progress_atomically(
        event=ProgressEvent(
            event_id=uuid4(),
            task_id=destroy_task_id,
            status=TaskStatus.DONE,
            occurred_at=clock.now(),
        ),
        applier=lambda t, ten: apply_task_progress(
            task=t,
            tenant=ten,
            event=ProgressEvent(
                event_id=uuid4(),
                task_id=t.id,
                status=TaskStatus.DONE,
                occurred_at=clock.now(),
            ),
            now=clock.now(),
        ),
    )

    # Delete from destroyed -> rejected, and slug remains permanently reserved
    after_del = client.delete(f"/api/v1/tenants/{tenant_id}")
    assert after_del.status_code == 409
    assert after_del.json()["error"]["code"] == "tenant_update_not_allowed"

    reuse_slug = client.post("/api/v1/tenants", json={"slug": "gamma-app", "name": "Reuse"})
    assert reuse_slug.status_code == 409
    assert reuse_slug.json()["error"]["code"] == "tenant_already_exists"
