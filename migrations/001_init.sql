CREATE TABLE IF NOT EXISTS schema_migrations (
    version TEXT PRIMARY KEY,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS tenants (
    id UUID PRIMARY KEY,
    slug VARCHAR(28) NOT NULL UNIQUE,
    name TEXT NOT NULL CHECK (btrim(name) <> ''),
    status TEXT NOT NULL CHECK (
        status IN ('provisioning', 'active', 'updating', 'destroying', 'destroyed', 'failed')
    ),
    version INTEGER NOT NULL CHECK (version >= 1),
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_tenants_status ON tenants (status);
CREATE INDEX IF NOT EXISTS idx_tenants_created_at ON tenants (created_at DESC, id DESC);

CREATE TABLE IF NOT EXISTS tasks (
    id UUID PRIMARY KEY,
    type TEXT NOT NULL CHECK (type IN ('deploy', 'update', 'destroy')),
    tenant_id UUID NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    status TEXT NOT NULL CHECK (status IN ('accepted', 'in_progress', 'done', 'failed')),
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_tasks_tenant_created_at ON tasks (tenant_id, created_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_tasks_status ON tasks (status);
CREATE INDEX IF NOT EXISTS idx_tasks_created_at ON tasks (created_at DESC, id DESC);

-- Defense-in-depth invariant: at most one open task per tenant at any instant.
CREATE UNIQUE INDEX IF NOT EXISTS uq_tasks_one_open_per_tenant
    ON tasks (tenant_id)
    WHERE status IN ('accepted', 'in_progress');

CREATE TABLE IF NOT EXISTS outbox_events (
    id UUID PRIMARY KEY,
    task_id UUID NOT NULL UNIQUE REFERENCES tasks(id) ON DELETE RESTRICT,
    event_type TEXT NOT NULL,
    routing_key TEXT NOT NULL,
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    published_at TIMESTAMPTZ NULL
);

CREATE INDEX IF NOT EXISTS idx_outbox_unpublished
    ON outbox_events (created_at ASC, id ASC)
    WHERE published_at IS NULL;

CREATE TABLE IF NOT EXISTS processed_events (
    event_id UUID PRIMARY KEY,
    task_id UUID NOT NULL REFERENCES tasks(id) ON DELETE RESTRICT,
    status TEXT NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL
);
