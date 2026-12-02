"""Live container integration tests: full lifecycle, concurrent races, and RabbitMQ chaos."""

from __future__ import annotations

import asyncio
import base64
import json
import os
from datetime import UTC, datetime
from uuid import uuid4

import aio_pika
import httpx
import psycopg
import pytest

from control_plane.adapters.rabbitmq.publisher import RabbitMQPublisher
from control_plane.domain.errors import RetryableError
from control_plane.domain.models import OutboxEvent

API_BASE_URL = os.getenv("API_BASE_URL", "http://127.0.0.1:8000")
DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://controlplane:controlplane_dev_only@127.0.0.1:5432/controlplane",
)
RABBITMQ_URL = os.getenv(
    "RABBITMQ_URL",
    "amqp://controlplane:controlplane_dev_only@127.0.0.1:5672/",
)

pytestmark = pytest.mark.skipif(
    os.getenv("RUN_INTEGRATION") != "1",
    reason="Set RUN_INTEGRATION=1 (or run via `make check`) to execute live container tests.",
)


async def _wait_for_tenant_status(
    client: httpx.AsyncClient,
    tenant_id: str,
    target_status: str,
    *,
    timeout_s: float = 15.0,
) -> dict:
    deadline = asyncio.get_running_loop().time() + timeout_s
    while asyncio.get_running_loop().time() < deadline:
        resp = await client.get(f"/api/v1/tenants/{tenant_id}")
        resp.raise_for_status()
        data = resp.json()
        if data["status"] == target_status:
            return data
        await asyncio.sleep(0.15)
    raise AssertionError(f"Tenant {tenant_id} did not reach '{target_status}' within {timeout_s}s")


async def test_full_tenant_lifecycle_end_to_end() -> None:
    slug = f"e2e-{uuid4().hex[:10]}"
    async with httpx.AsyncClient(base_url=API_BASE_URL, timeout=10.0) as client:
        # 1. Create -> provisioning -> worker drives active (version 1 -> 2)
        create_resp = await client.post(
            "/api/v1/tenants", json={"slug": slug, "name": "E2E Initial"}
        )
        assert create_resp.status_code == 201
        created = create_resp.json()
        tenant_id = created["id"]
        deploy_task_id = created["task"]["id"]
        assert created["status"] == "provisioning"
        assert created["version"] == 1
        assert created["task"]["type"] == "deploy"

        active_tenant = await _wait_for_tenant_status(client, tenant_id, "active")
        assert active_tenant["version"] == 2

        listed_active = await client.get(
            "/api/v1/tenants", params={"status": "active", "limit": 50}
        )
        assert listed_active.status_code == 200
        assert any(item["id"] == tenant_id for item in listed_active.json()["items"])

        task_detail = await client.get(f"/api/v1/tasks/{deploy_task_id}")
        assert task_detail.status_code == 200
        assert task_detail.json()["status"] == "done"

        read_only_resp = await client.post("/api/v1/tasks", json={"type": "deploy"})
        assert read_only_resp.status_code == 405
        assert read_only_resp.json()["error"]["code"] == "method_not_allowed"

        tasks_after_deploy = (await client.get(f"/api/v1/tasks?tenant_id={tenant_id}")).json()
        assert tasks_after_deploy["total"] == 1
        assert tasks_after_deploy["items"][0]["status"] == "done"

        # 2. Update -> updating (v3) -> worker drives active (v4)
        patch_resp = await client.patch(
            f"/api/v1/tenants/{tenant_id}",
            json={"name": "E2E Updated", "version": 2},
        )
        assert patch_resp.status_code == 202
        assert patch_resp.json()["version"] == 3
        assert patch_resp.json()["status"] == "updating"

        updated_active = await _wait_for_tenant_status(client, tenant_id, "active")
        assert updated_active["version"] == 4
        assert updated_active["name"] == "E2E Updated"

        # 3. Delete -> destroying (v5) -> worker drives destroyed (v6)
        del_resp = await client.delete(f"/api/v1/tenants/{tenant_id}")
        assert del_resp.status_code == 202
        assert del_resp.json()["version"] == 5

        destroyed = await _wait_for_tenant_status(client, tenant_id, "destroyed")
        assert destroyed["version"] == 6

        # 4. Slug stays permanently reserved even after destruction
        reuse_resp = await client.post("/api/v1/tenants", json={"slug": slug, "name": "Reuse"})
        assert reuse_resp.status_code == 409
        assert reuse_resp.json()["error"]["code"] == "tenant_already_exists"


async def test_concurrent_creates_with_same_slug_produce_exact_one_winner() -> None:
    slug = f"race-post-{uuid4().hex[:8]}"
    async with httpx.AsyncClient(base_url=API_BASE_URL, timeout=10.0) as client:
        responses = await asyncio.gather(
            *[
                client.post("/api/v1/tenants", json={"slug": slug, "name": f"Race {i}"})
                for i in range(15)
            ]
        )

    statuses = [r.status_code for r in responses]
    assert statuses.count(201) == 1
    assert statuses.count(409) == 14
    for r in responses:
        if r.status_code == 409:
            assert r.json()["error"]["code"] == "tenant_already_exists"


async def test_concurrent_patches_with_same_version_produce_exact_one_winner() -> None:
    slug = f"race-patch-{uuid4().hex[:8]}"
    async with httpx.AsyncClient(base_url=API_BASE_URL, timeout=10.0) as client:
        created = (
            await client.post("/api/v1/tenants", json={"slug": slug, "name": "Patch Target"})
        ).json()
        tenant_id = created["id"]
        active = await _wait_for_tenant_status(client, tenant_id, "active")
        current_version = active["version"]

        responses = await asyncio.gather(
            *[
                client.patch(
                    f"/api/v1/tenants/{tenant_id}",
                    json={"name": f"Winner {i}", "version": current_version},
                )
                for i in range(15)
            ]
        )

    statuses = [r.status_code for r in responses]
    assert statuses.count(202) == 1
    assert statuses.count(409) == 14
    for r in responses:
        if r.status_code == 409:
            assert r.json()["error"]["code"] == "tenant_version_conflict"


async def test_direct_broker_duplicate_out_of_order_and_poison_dlq_behavior() -> None:
    slug = f"broker-chaos-{uuid4().hex[:6]}"
    async with httpx.AsyncClient(base_url=API_BASE_URL, timeout=10.0) as client:
        created = (
            await client.post("/api/v1/tenants", json={"slug": slug, "name": "Chaos"})
        ).json()
        tenant_id = created["id"]
        task_id = created["task"]["id"]
        await _wait_for_tenant_status(client, tenant_id, "active")

    # Inject duplicate, out-of-order, and poison messages straight onto RabbitMQ
    conn = await aio_pika.connect_robust(RABBITMQ_URL)
    async with conn:
        channel = await conn.channel(publisher_confirms=True)
        exchange = await channel.get_exchange("control_plane.events")
        dlq = await channel.declare_queue("control_plane.tasks.progress.dlq", passive=True)

        # Drain pre-existing DLQ messages if any from earlier manual runs
        while await dlq.get(fail=False) is not None:
            pass

        stale_payload = json.dumps(
            {
                "event_id": str(uuid4()),
                "task_id": task_id,
                "status": "in_progress",
            }
        ).encode()
        await exchange.publish(
            aio_pika.Message(body=stale_payload), routing_key="progress.in_progress"
        )
        await exchange.publish(
            aio_pika.Message(body=stale_payload), routing_key="progress.in_progress"
        )

        poison_marker = f"poison-{uuid4().hex}"
        await exchange.publish(
            aio_pika.Message(body=f"{{invalid-json-{poison_marker}".encode()),
            routing_key="progress.done",
        )

        # Verify poison lands on DLQ (non-JSON bodies are preserved as raw_base64)
        dlq_body = None
        for _ in range(30):
            msg = await dlq.get(fail=False)
            if msg is not None:
                await msg.ack()
                envelope = json.loads(msg.body.decode())
                raw_b64 = envelope.get("original_body", {}).get("raw_base64")
                decoded_original = (
                    base64.b64decode(raw_b64).decode(errors="replace") if raw_b64 else ""
                )
                if poison_marker in decoded_original:
                    dlq_body = envelope
                    break
            await asyncio.sleep(0.1)

        assert dlq_body is not None
        assert "Malformed JSON" in dlq_body["reason"]

    # Confirm tenant and task did not regress and control plane still serves traffic
    async with httpx.AsyncClient(base_url=API_BASE_URL, timeout=10.0) as client:
        tenant_after = (await client.get(f"/api/v1/tenants/{tenant_id}")).json()
        task_after = (await client.get(f"/api/v1/tasks/{task_id}")).json()
        assert tenant_after["status"] == "active"
        assert tenant_after["version"] == 2
        assert task_after["status"] == "done"

    # Confirm outbox entry was marked published in Postgres
    async with await psycopg.AsyncConnection.connect(DATABASE_URL) as pg_conn:
        row = await (
            await pg_conn.execute(
                "SELECT published_at FROM outbox_events WHERE task_id = %s",
                (task_id,),
            )
        ).fetchone()
        assert row is not None and row[0] is not None


async def test_unroutable_outbound_publish_raises_retryable_error() -> None:
    publisher = RabbitMQPublisher(RABBITMQ_URL)
    await publisher.connect()
    try:
        unroutable_event = OutboxEvent(
            id=uuid4(),
            task_id=uuid4(),
            event_type="task.unroutable",
            routing_key="unroutable.no_queue",
            payload={"id": str(uuid4()), "type": "deploy", "status": "accepted"},
            created_at=datetime.now(tz=UTC),
        )
        with pytest.raises(RetryableError):
            await publisher.publish_outbox_event(unroutable_event)
    finally:
        await publisher.close()
