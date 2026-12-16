-- fairqueue-go schema.
--
-- Design notes:
--   * virtual_finish is assigned once at enqueue (WFQ accounting) and is
--     the primary claim ordering key, adjusted at claim time by priority
--     and aging. Storing it is what makes fair claiming a single indexed
--     ORDER BY instead of an application-side scan.
--   * fencing_token increments on every claim. Ack/Nack/Heartbeat only
--     succeed WHERE fencing_token matches and the lease is still valid,
--     so a worker that lost its lease cannot complete the job.
--   * fairqueue_tenants.tail_virtual_finish is the virtual finish of the
--     tenant's most recently enqueued job; fairqueue_state holds the
--     system virtual time (virtual finish of the most recently claimed
--     job) so idle tenants cannot bank credit.

CREATE TABLE IF NOT EXISTS fairqueue_tenants (
    tenant              TEXT PRIMARY KEY,
    weight              DOUBLE PRECISION NOT NULL DEFAULT 1 CHECK (weight > 0),
    tail_virtual_finish DOUBLE PRECISION NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS fairqueue_state (
    id                  INTEGER PRIMARY KEY CHECK (id = 1),
    system_virtual_time DOUBLE PRECISION NOT NULL DEFAULT 0
);

INSERT INTO fairqueue_state (id, system_virtual_time)
VALUES (1, 0)
ON CONFLICT (id) DO NOTHING;

CREATE TABLE IF NOT EXISTS fairqueue_jobs (
    id              TEXT PRIMARY KEY,
    tenant          TEXT NOT NULL REFERENCES fairqueue_tenants (tenant),
    cost            DOUBLE PRECISION NOT NULL CHECK (cost > 0),
    priority        INTEGER NOT NULL DEFAULT 0,
    deadline        TIMESTAMPTZ,
    payload         BYTEA,
    attempts        INTEGER NOT NULL DEFAULT 0,
    max_attempts    INTEGER NOT NULL DEFAULT 5 CHECK (max_attempts > 0),
    status          TEXT NOT NULL DEFAULT 'pending'
                    CHECK (status IN ('pending', 'leased', 'done', 'dead')),
    virtual_finish  DOUBLE PRECISION NOT NULL,
    seq             BIGSERIAL UNIQUE NOT NULL,
    enqueued_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    lease_owner     TEXT,
    lease_expires_at TIMESTAMPTZ,
    fencing_token   BIGINT NOT NULL DEFAULT 0,
    dead_reason     TEXT,
    completed_at    TIMESTAMPTZ
);

-- Claim path: pending jobs in virtual-finish order. The claim query also
-- considers expired leases; the second index serves that branch.
CREATE INDEX IF NOT EXISTS fairqueue_jobs_claim_idx
    ON fairqueue_jobs (virtual_finish, seq)
    WHERE status = 'pending';

CREATE INDEX IF NOT EXISTS fairqueue_jobs_lease_expiry_idx
    ON fairqueue_jobs (lease_expires_at)
    WHERE status = 'leased';

CREATE INDEX IF NOT EXISTS fairqueue_jobs_tenant_idx
    ON fairqueue_jobs (tenant, status);
