# Tenant Provisioning Control Plane

An asynchronous, fault-tolerant multi-tenant provisioning control plane written in Python (FastAPI, PostgreSQL 16, RabbitMQ 3.13) with a companion async worker simulator.

Built around durable state machines, transactional outbox publishing, optimistic locking (`version`), and idempotent/order-tolerant message consumption.

---

## Cold Setup & Quick Start

### Prerequisites

- Docker Engine with Docker Compose v2 (`docker compose`)
- `make` (optional; raw `docker compose` commands are shown alongside every step)

### Boot & Verify (Cold Start)

```bash
git clone https://github.com/pandyapankil/tenant-control-plane.git && cd tenant-control-plane
docker compose up -d --build
make check
```

What each command does:

1. `docker compose up -d --build` builds the service images and starts `postgres`, `rabbitmq`, `control-plane` (port `8000`), and `worker`. Database migrations in `migrations/001_init.sql` apply automatically on API startup.
2. `make check` (alias for `docker compose --profile test run --rm --build test-runner`) runs:
   - `ruff check src tests` (linting)
   - `ruff format --check src tests` (formatting check)
   - `bandit -r src -c pyproject.toml` (static security scan)
   - `pytest -v` (58 deterministic unit tests + 5 live containerized concurrency, E2E lifecycle, and RabbitMQ chaos tests)

> **API Docs & Broker UI**
> - FastAPI Swagger UI: `http://localhost:8000/docs`
> - Health endpoint: `http://localhost:8000/health`
> - RabbitMQ Management UI: `http://localhost:15672` (`controlplane` / `controlplane_dev_only`)

To tear down containers and volumes cleanly:

```bash
make down
# or: docker compose down -v
```

---

## Architecture Overview

```text
+-----------------------------------------------------------------------------+
|                              Docker Compose                                 |
|                                                                             |
|   HTTP Client                                                               |
|       |  REST (POST/GET/PATCH/DELETE)                                       |
|       v                                                                     |
|  +-----------------------------------------------------------------------+  |
|  | control-plane (FastAPI + Uvicorn :8000)                               |  |
|  |                                                                       |  |
|  |  API Routes -> Services -> Domain State Machine (pure, Clock-injected)|  |
|  |                    |                                                  |  |
|  |        (1) Single ACID TX: tenants + tasks + outbox_events            |  |
|  |                    v                                                  |  |
|  |            +---------------+                                          |  |
|  |            | PostgreSQL 16 |   <-- processed_events (idempotency)     |  |
|  |            +---------------+                                          |  |
|  |                    ^                                                  |  |
|  |        (2) Post-commit wakeup + FOR UPDATE SKIP LOCKED                |  |
|  |                    |                                                  |  |
|  |             OutboxRelay  -------(4) Apply progress + ACK / DLQ        |  |
|  +--------------------|----------------------------^---------------------+  |
|                       | publish (tasks.*)          | consume (progress.*)   |
|                       v                            |                        |
|  +-----------------------------------------------------------------------+  |
|  | RabbitMQ 3.13 (topic exchange: control_plane.events)                  |  |
|  |   - control_plane.tasks.outbound  (tasks.*)                           |  |
|  |   - control_plane.tasks.progress  (progress.*)                        |  |
|  |   - control_plane.tasks.progress.dlq (via control_plane.dlx)          |  |
|  +--------------------|----------------------------^---------------------+  |
|                       | consume                    | publish progress       |
|                       v                            |                        |
|  +-----------------------------------------------------------------------+  |
|  | worker simulator (python -m worker.cli)                               |  |
|  |   Configurable: --fail-rate, --min-delay-ms, --max-delay-ms,          |  |
|  |                 --duplicate-rate, --out-of-order-rate, --seed         |  |
|  +-----------------------------------------------------------------------+  |
+-----------------------------------------------------------------------------+
```

### Layering (Clean / Hexagonal LLD)

- **`domain/`**: Zero I/O, zero SQL, zero HTTP imports. Owns `Tenant` and `Task` frozen snapshots, injected `Clock`, slug/name validation, declarative transition maps, and pure `TenantMutationPlan` / `ProgressApplicationResult` decisions.
- **`services/`**: Orchestrates transactions and messaging through `typing.Protocol` ports (`ControlPlaneRepository`, `TaskEventPublisher`, `DeadLetterSink`, `OutboxSignal`), plus bounded `ExponentialBackoffPolicy`.
- **`adapters/postgres/`**: Ordered `.sql` migration runner and `PostgresControlPlaneRepository` implementing pessimistic row locks (`FOR UPDATE`), static parameterized queries, and `FOR UPDATE SKIP LOCKED` outbox batching.
- **`adapters/rabbitmq/`**: Durable topic exchange, dead-letter exchange/queue (`control_plane.tasks.progress.dlq`), publisher confirms, startup connection retries, and manual ACK/NACK consumer.
- **`api/`**: REST routers (`/api/v1/tenants`, `/api/v1/tasks`, `/health`), strict Pydantic request/response DTOs, and global structured error handlers.
- **`src/worker/`**: Independent process simulating asynchronous provisioning work and configurable chaos behavior.

---

## Domain Model & State Machines

### Tenant

- `id`: Server-generated UUID
- `slug`: 3–28 chars matching `^[a-z][-a-z0-9]{1,26}[a-z0-9]$`, globally unique forever (slugs of `destroyed` tenants remain reserved)
- `name`: Non-empty trimmed string
- `status`: One of `provisioning`, `active`, `updating`, `destroying`, `destroyed`, `failed` (see legal transitions below)
- `version`: Positive integer (`>= 1`), incremented on every API mutation and every worker-applied terminal outcome
- `created_at` / `updated_at`: UTC ISO-8601 with millisecond precision and `Z` suffix (`YYYY-MM-DDTHH:MM:SS.mmmZ`)

```text
  POST /tenants      ---> provisioning --(deploy done)---> active
                               |                            |  ^
                         (deploy failed)        PATCH       |  | (update done)
                               |              (version)     v  |
                               v                        updating
                            failed <----(update failed)-----+
                               |                            |
                               |       DELETE               | DELETE
                               +-------------> destroying <-+
                                                 |    |
                                 (destroy done)  |    | (destroy failed)
                                                 v    v
                                          destroyed  failed
```

### Task

- `id`: Server-generated UUID (also used as outbound message `message_id` / event `id`)
- `type`: `deploy` | `update` | `destroy`
- `tenant_id`: Owning tenant UUID
- `status`: `accepted` → `in_progress` → `done` | `failed` (`done` and `failed` are terminal)
- `created_at` / `updated_at`: UTC ISO-8601 with millisecond precision and `Z` suffix

At most one open task (`accepted` or `in_progress`) can exist per tenant, guaranteed both by domain status guards and a database partial unique index (`uq_tasks_one_open_per_tenant`).

---

## HTTP API Contract & Examples

| Method | Path | Semantics | Success Status |
| :--- | :--- | :--- | :--- |
| `POST` | `/api/v1/tenants` | Create tenant (`provisioning`) + `deploy` task | `201 Created` (`Location` header) |
| `GET` | `/api/v1/tenants` | List tenants (`status`, `limit`, `offset`) | `200 OK` |
| `GET` | `/api/v1/tenants/{id}` | Fetch single tenant | `200 OK` |
| `PATCH` | `/api/v1/tenants/{id}` | Partial update (`name`, `version`) when `active` | `202 Accepted` |
| `DELETE` | `/api/v1/tenants/{id}` | Destroy tenant when `active` or `failed` (optional `?version=`) | `202 Accepted` |
| `GET` | `/api/v1/tasks` | List tasks (`tenant_id`, `status`, `type`, `limit`, `offset`) | `200 OK` |
| `GET` | `/api/v1/tasks/{id}` | Fetch single task (`POST`/`PATCH`/`DELETE` return `405`) | `200 OK` |
| `GET` | `/health` | Readiness probe for PostgreSQL and RabbitMQ | `200 OK` / `503` |

### End-to-End Walkthrough with `curl`

1. **Create a tenant** (starts in `provisioning`, `version=1`, with an `accepted` `deploy` task):

```bash
curl -s -X POST http://localhost:8000/api/v1/tenants   -H "Content-Type: application/json"   -d '{"slug": "acme-prod", "name": "Acme Production"}' | python3 -m json.tool
```

2. **Observe async progression** (~1 second later, worker moves task `accepted` → `in_progress` → `done` and tenant → `active`, `version=2`):

```bash
TENANT_ID="<paste-tenant-id>"
curl -s "http://localhost:8000/api/v1/tenants/${TENANT_ID}" | python3 -m json.tool
curl -s "http://localhost:8000/api/v1/tasks?tenant_id=${TENANT_ID}" | python3 -m json.tool
```

3. **Update the tenant with optimistic locking (`version`)**:

```bash
curl -s -X PATCH "http://localhost:8000/api/v1/tenants/${TENANT_ID}"   -H "Content-Type: application/json"   -d '{"name": "Acme Enterprise", "version": 2}' | python3 -m json.tool
```

Re-sending the same request with stale `"version": 2` returns `409 Conflict` with `code: "tenant_version_conflict"`.

4. **Delete the tenant** (once `active` at `version=4`, or from `failed`):

```bash
curl -s -X DELETE "http://localhost:8000/api/v1/tenants/${TENANT_ID}" | python3 -m json.tool
```

5. **Confirm permanent slug reservation** (after tenant reaches `destroyed`, reusing `"acme-prod"` returns `409 Conflict` with `tenant_already_exists`):

```bash
curl -s -X POST http://localhost:8000/api/v1/tenants   -H "Content-Type: application/json"   -d '{"slug": "acme-prod", "name": "Duplicate"}' | python3 -m json.tool
```

---

## Structured Error Contract

All errors (domain errors, Pydantic validation errors, and unexpected faults) return a uniform JSON envelope:

```json
{
  "error": {
    "code": "tenant_version_conflict",
    "message": "Tenant '...' version conflict: expected 2, current 3.",
    "details": {
      "tenant_id": "...",
      "expected_version": 2,
      "current_version": 3
    }
  }
}
```

| Error Code | HTTP Status | When Raised |
| :--- | :--- | :--- |
| `tenant_not_found` | `404` | `GET` / `PATCH` / `DELETE` for an unknown tenant UUID |
| `task_not_found` | `404` | `GET /api/v1/tasks/{id}` for an unknown task UUID |
| `tenant_already_exists` | `409` | `POST /api/v1/tenants` with a duplicate slug (including `destroyed`) |
| `tenant_version_conflict` | `409` | `PATCH` or versioned `DELETE` whose `version` does not match DB |
| `tenant_update_not_allowed` | `409` | `PATCH` when not `active`, or `DELETE` when not `active`/`failed` |
| `method_not_allowed` | `405` | Mutating method (`POST`/`PATCH`/`DELETE`) on read-only `/api/v1/tasks` |
| `validation_error` | `422` | Invalid slug format, blank name, malformed UUID, or extra JSON fields |
| `internal_error` | `500` | Unhandled server exception (stack trace logged server-side, never leaked) |

---

## Reproducing Failure, Duplicate, Out-of-Order & Poison-DLQ Scenarios

### Option A: Restart the Worker Simulator with Failure / Chaos Parameters

Stop the default worker and start a failure-inducing worker (`--fail-rate=1.0`, custom delays, duplicates, or out-of-order emission):

```bash
docker compose stop worker
docker compose run --rm --no-deps worker   python -m worker.cli   --fail-rate=1.0   --min-delay-ms=100   --max-delay-ms=200
```

Now create a tenant via `POST /api/v1/tenants`: the worker drives the `deploy` task to `failed` and the tenant to `failed`, allowing recovery cleanup via `DELETE /api/v1/tenants/{id}`.

You can also simulate broker duplicates and out-of-order delivery (`done`/`failed` emitted before `in_progress`):

```bash
docker compose run --rm --no-deps worker   python -m worker.cli   --fail-rate=0.0   --duplicate-rate=1.0   --out-of-order-rate=1.0   --seed=42
```

When finished, restore the normal worker:

```bash
docker compose up -d worker
```

### Option B: Publish Directly to RabbitMQ with `rabbitmqadmin`

With the stack running (`docker compose up -d`), inject duplicate, stale/out-of-order, or poison messages directly onto the `control_plane.events` exchange:

1. **Duplicate & Stale `in_progress` after task is `done`:**

```bash
TASK_ID="<paste-completed-task-id>"
EVENT_ID="$(python3 -c 'import uuid; print(uuid.uuid4())')"
PAYLOAD="{\"event_id\":\"${EVENT_ID}\",\"task_id\":\"${TASK_ID}\",\"status\":\"in_progress\"}"

# Deliver the exact same event twice: first is stale-ignored, second is duplicate-ignored.
docker compose exec -T rabbitmq rabbitmqadmin -u controlplane -p controlplane_dev_only   publish exchange=control_plane.events routing_key=progress.in_progress payload="${PAYLOAD}"
docker compose exec -T rabbitmq rabbitmqadmin -u controlplane -p controlplane_dev_only   publish exchange=control_plane.events routing_key=progress.in_progress payload="${PAYLOAD}"
```

Verify via `GET /api/v1/tasks/${TASK_ID}` that status remains `done` (never regresses).

2. **Poison message routed directly to Dead Letter Queue (DLQ):**

```bash
docker compose exec -T rabbitmq rabbitmqadmin -u controlplane -p controlplane_dev_only   publish exchange=control_plane.events routing_key=progress.done payload='{malformed-json'

# Inspect the DLQ envelope (non-JSON bodies are wrapped safely with reason + timestamp):
docker compose exec -T rabbitmq rabbitmqadmin -u controlplane -p controlplane_dev_only   get queue=control_plane.tasks.progress.dlq ackmode=ack_requeue_false
```

---

## Design Decisions & Trade-offs

1. **Transactional Outbox (`outbox_events` + post-commit wakeup) vs Publishing Inline in Request Handlers**
   - *Decision:* Persist `tenants`, `tasks`, and `outbox_events` in one PostgreSQL ACID transaction; `OutboxRelay` is woken post-commit via `asyncio.Event` and polls with `FOR UPDATE SKIP LOCKED` as a fallback if a process crashes right after commit.
   - *Trade-off:* Adds one outbox table and local-process async wakeup, eliminating dual-write ghost events on DB rollback and lost events on broker hiccups. Delivery is **at-least-once** (if the relay crashes after broker confirmation but before stamping `published_at`, the task replays on restart); control-plane terminal-state guards prevent duplicate tenant mutations, and real provisioning workers should use the task ID (`message_id`) for external idempotency.

2. **PostgreSQL Pessimistic Row Lock (`FOR UPDATE`) + Optimistic `version` Check Ordering**
   - *Decision:* `mutate_tenant_atomically` locks the `tenants` row with `FOR UPDATE` and validates `version != expected_version` *before* checking `status != active`.
   - *Trade-off:* Two simultaneous `PATCH` requests carrying `version=2` serialize deterministically at the DB row: the winner updates `name`, sets `updating` + `version=3`; the loser always sees `version=3 != 2` and receives `tenant_version_conflict` (not an ambiguous `tenant_update_not_allowed`).

3. **Order-Tolerant Consumer + `processed_events` Idempotency**
   - *Decision:* Lock `tenants` → `tasks` (strict global lock order preventing cross-table deadlocks), deduplicate `event_id` in `processed_events`, and evaluate pure domain transition rules allowing `accepted` → `done`/`failed` directly when messages arrive out of order, while silently ignoring late `in_progress` updates after completion.
   - *Trade-off:* `processed_events` grows over time (trivially trimmable by TTL/retention window in production), in exchange for exact, race-free idempotency across retries and broker redeliveries.

4. **In-Process Bounded Exponential Backoff + Explicit DLQ Envelope vs RabbitMQ TTL Retry Exchanges**
   - *Decision:* Transient errors (`RetryableError`, e.g., temporary DB pool exhaustion) retry with capped exponential backoff (`ExponentialBackoffPolicy`); once exhausted—or immediately on `PoisonMessageError`—the message is wrapped with failure reason + timestamp and published to `control_plane.tasks.progress.dlq`, then ACKed.
   - *Trade-off:* Keeps RabbitMQ topology minimal and legible for local inspection. Note that long retries delay channel prefetch slots; production high-volume deployments could complement this with delayed retry queues.

5. **PostgreSQL Unique Constraints & Partial Index as Last Line of Defense**
   - *Decision:* `UNIQUE(slug)` guarantees concurrent `POST /api/v1/tenants` races yield one `201 Created` and N `409 Conflict` (`tenant_already_exists`), while `uq_tasks_one_open_per_tenant` guarantees at most one open task per tenant at the storage level.

---

## Project Structure

```text
tenant-control-plane/
├── Dockerfile                    # Multi-stage non-root runtime + dev/test image
├── Makefile                      # up, down, logs, check, test, lint, format, security
├── docker-compose.yml            # postgres, rabbitmq, control-plane, worker, test-runner
├── migrations/
│   └── 001_init.sql              # tenants, tasks, outbox_events, processed_events + indexes
├── pyproject.toml                # Dependencies, ruff, bandit, pytest configuration
├── src/
│   ├── control_plane/
│   │   ├── api/                  # FastAPI app, schemas, routes, error handlers
│   │   ├── domain/               # Models, injected Clock, errors, state machine
│   │   ├── services/             # Tenant/Task services, OutboxRelay, ProgressProcessor, Retry
│   │   └── adapters/
│   │       ├── postgres/         # Migrations & transactional repository
│   │       └── rabbitmq/         # Topology, publisher, consumer
│   └── worker/                   # Configurable async provisioning simulator CLI
└── tests/
    ├── unit/                     # State machine, API contract, outbox/consumer/worker tests
    └── integration/              # Live Docker concurrency races, E2E lifecycle & RabbitMQ chaos
```
