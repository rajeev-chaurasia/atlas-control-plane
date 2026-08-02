-- Applied on every start. Every statement is idempotent so that any number of
-- replicas can start at once against one database.

CREATE TABLE IF NOT EXISTS tenants (
    id             text PRIMARY KEY,
    namespace      text NOT NULL UNIQUE,
    weight         integer NOT NULL CHECK (weight > 0),
    max_concurrent integer NOT NULL CHECK (max_concurrent >= 0),
    gpu_quota      integer NOT NULL CHECK (gpu_quota >= 0),
    max_queued     integer NOT NULL CHECK (max_queued >= 0),
    token_sha256   text NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS specs (
    id              text PRIMARY KEY,
    tenant_id       text NOT NULL REFERENCES tenants (id),
    idempotency_key text NOT NULL,
    kind            text NOT NULL,
    spec            jsonb NOT NULL,
    spec_sha256     text NOT NULL,
    priority_rank   smallint NOT NULL,
    gpus            integer NOT NULL,
    shard           smallint NOT NULL,
    state           text NOT NULL DEFAULT 'QUEUED',
    status_reason   text NOT NULL DEFAULT '',
    attempt         integer NOT NULL DEFAULT 1,
    max_attempts    integer NOT NULL,
    not_before      timestamptz NOT NULL DEFAULT clock_timestamp(),
    -- The fence of the admission lease that admitted the current attempt, and
    -- of the shard lease under which its workload object was written. The
    -- ownership audit compares the object's own annotation against these.
    admit_fence     bigint,
    object_fence    bigint,
    object_name     text,
    submitted_at    timestamptz NOT NULL DEFAULT clock_timestamp(),
    admitted_at     timestamptz,
    running_at      timestamptz,
    finished_at     timestamptz,
    updated_at      timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (tenant_id, idempotency_key)
);

CREATE INDEX IF NOT EXISTS specs_queued ON specs (tenant_id, priority_rank, submitted_at) WHERE state = 'QUEUED';
CREATE INDEX IF NOT EXISTS specs_holding ON specs (tenant_id) WHERE state IN ('ADMITTED', 'RUNNING');
CREATE INDEX IF NOT EXISTS specs_shard_live ON specs (shard, state) WHERE state IN ('ADMITTED', 'RUNNING', 'CANCELLED');

-- Append only. One row per accepted move, written in the same transaction as
-- the move, so the ledger and the job can never disagree.
CREATE TABLE IF NOT EXISTS transitions (
    id         bigserial PRIMARY KEY,
    spec_id    text NOT NULL REFERENCES specs (id),
    attempt    integer NOT NULL,
    from_state text NOT NULL,
    to_state   text NOT NULL,
    lease      text NOT NULL,
    fence      bigint NOT NULL,
    holder     text NOT NULL,
    reason     text NOT NULL DEFAULT '',
    at         timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX IF NOT EXISTS transitions_spec ON transitions (spec_id, id);

CREATE TABLE IF NOT EXISTS leases (
    name       text PRIMARY KEY,
    -- Only ever increases. Every grant gets a new value, so a holder that lost
    -- the lease without noticing carries a fence nobody accepts any more.
    fence      bigint NOT NULL DEFAULT 0,
    holder     text,
    expires_at timestamptz
);

-- Which object each attempt owns, and the newest fence that wrote it. The
-- row is written before the object, so an object the audit finds without a
-- row here was written by something that never held the shard.
CREATE TABLE IF NOT EXISTS attempts (
    spec_id     text NOT NULL REFERENCES specs (id),
    attempt     integer NOT NULL,
    object_name text NOT NULL,
    lease       text NOT NULL,
    fence       bigint NOT NULL,
    holder      text NOT NULL,
    claimed_at  timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (spec_id, attempt)
);
