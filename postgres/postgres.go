// Package postgres implements fairqueue.Queue on top of Postgres using
// only database/sql. No driver is imported: the caller opens the
// database with whatever driver they already use (pgx stdlib, lib/pq,
// ...) and passes the *sql.DB here. Apply migrations/001_init.sql first.
//
// The hard part of a fair queue on Postgres is claiming: selecting "the
// fairest job" and leasing it must be atomic, or two workers compute the
// same fairest job and both run it. Claim therefore runs in one
// transaction and selects with FOR UPDATE SKIP LOCKED: concurrent
// claimants skip rows another transaction is leasing instead of blocking
// on them or duplicating them. Fencing is enforced in the WHERE clause
// of Ack/Nack/Heartbeat (token match + unexpired lease), so correctness
// does not depend on workers behaving.
//
// All lease arithmetic uses the database clock (now()), never worker
// clocks, so clock skew between workers cannot resurrect a stale lease.
//
// Verification status: this package compiles and vets, and its SQL is
// unit-tested for the load-bearing clauses (SKIP LOCKED, fencing guard,
// virtual-finish ordering). It has NOT been integration-tested against a
// live Postgres in the environment where it was written, because none
// was available there. An integration test gated on
// FAIRQUEUE_TEST_DATABASE_URL is included; run it against a scratch
// database before trusting this store in production.
package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/Bloby22/fairqueue-go"
)

// DB is the subset of *sql.DB the store needs. *sql.DB satisfies it.
type DB interface {
	BeginTx(ctx context.Context, opts *sql.TxOptions) (*sql.Tx, error)
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// Store is a Postgres-backed fairqueue.Queue.
type Store struct {
	db  DB
	cfg fairqueue.Config
}

var _ fairqueue.Queue = (*Store)(nil)

// New creates a Store. cfg.Clock is ignored; the database clock is
// authoritative for leases, deadlines, and aging.
func New(db DB, cfg fairqueue.Config) (*Store, error) {
	if db == nil {
		return nil, fmt.Errorf("%w: nil database", fairqueue.ErrInvalidJob)
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &Store{db: db, cfg: cfg.Normalized()}, nil
}

// SQL statements. They are constants so unit tests can pin the clauses
// correctness depends on.
const (
	// Enqueue locks the tenant row (serialising virtual-finish
	// assignment per tenant) and the state row (reading system virtual
	// time). Lock order is always tenant, then state, then job insert,
	// which keeps concurrent enqueues deadlock-free.
	sqlUpsertTenant = `
		INSERT INTO fairqueue_tenants (tenant, weight)
		VALUES ($1, $2)
		ON CONFLICT (tenant) DO UPDATE SET weight = EXCLUDED.weight
		RETURNING tail_virtual_finish, weight`

	sqlSystemVirtualTime = `
		SELECT system_virtual_time FROM fairqueue_state WHERE id = 1 FOR UPDATE`

	sqlInsertJob = `
		INSERT INTO fairqueue_jobs
			(id, tenant, cost, priority, deadline, payload, max_attempts, virtual_finish)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		RETURNING seq, enqueued_at`

	sqlUpdateTenantTail = `
		UPDATE fairqueue_tenants SET tail_virtual_finish = $2 WHERE tenant = $1`

	// Claim first dead-letters jobs that must never run. SKIP LOCKED
	// keeps the sweep from blocking behind another worker's claim.
	sqlSweepDead = `
		UPDATE fairqueue_jobs
		SET status = 'dead',
		    dead_reason = CASE
		        WHEN deadline IS NOT NULL AND deadline <= now() THEN 'deadline_exceeded'
		        ELSE 'max_attempts'
		    END,
		    lease_owner = NULL,
		    lease_expires_at = NULL
		WHERE id IN (
		    SELECT id FROM fairqueue_jobs
		    WHERE (status = 'pending' AND deadline IS NOT NULL AND deadline <= now())
		       OR (status = 'leased' AND lease_expires_at <= now()
		           AND (attempts >= max_attempts
		                OR (deadline IS NOT NULL AND deadline <= now())))
		    FOR UPDATE SKIP LOCKED
		)`

	// The claim selection. Ordering is the WFQ score: virtual finish,
	// minus priority nudge, minus aging bonus for time waited. FOR
	// UPDATE SKIP LOCKED makes selection+leasing atomic across workers:
	// a row another transaction is claiming is skipped, not duplicated
	// and not waited on.
	sqlSelectClaimable = `
		SELECT id, tenant, cost, priority, deadline, payload, attempts,
		       max_attempts, virtual_finish, seq, enqueued_at
		FROM fairqueue_jobs
		WHERE status = 'pending'
		   OR (status = 'leased' AND lease_expires_at <= now())
		ORDER BY (virtual_finish
		          - priority * $1
		          - EXTRACT(EPOCH FROM (now() - enqueued_at)) * $2) ASC,
		         virtual_finish ASC,
		         seq ASC
		LIMIT 1
		FOR UPDATE SKIP LOCKED`

	// Leasing increments attempts and the fencing token in the same
	// statement that marks the job leased; the increment is what makes
	// every previously issued token for this job stale.
	sqlLeaseJob = `
		UPDATE fairqueue_jobs
		SET status = 'leased',
		    attempts = attempts + 1,
		    fencing_token = fencing_token + 1,
		    lease_owner = $2,
		    lease_expires_at = now() + $3::interval
		WHERE id = $1
		RETURNING attempts, fencing_token, lease_expires_at`

	sqlAdvanceSystemVirtualTime = `
		UPDATE fairqueue_state
		SET system_virtual_time = GREATEST(system_virtual_time, $1)
		WHERE id = 1`

	// Ack/Nack/Heartbeat all guard on fencing token and unexpired lease
	// in the WHERE clause: a stale worker matches zero rows and gets
	// ErrStaleFencingToken, never a silent success.
	sqlAck = `
		UPDATE fairqueue_jobs
		SET status = 'done', completed_at = now(),
		    lease_owner = NULL, lease_expires_at = NULL
		WHERE id = $1 AND fencing_token = $2
		  AND status = 'leased' AND lease_expires_at > now()
		RETURNING id`

	sqlNack = `
		UPDATE fairqueue_jobs
		SET status = CASE
		        WHEN NOT $3 THEN 'dead'
		        WHEN attempts >= max_attempts THEN 'dead'
		        WHEN deadline IS NOT NULL AND deadline <= now() THEN 'dead'
		        ELSE 'pending'
		    END,
		    dead_reason = CASE
		        WHEN NOT $3 THEN 'nacked_without_retry'
		        WHEN attempts >= max_attempts THEN 'max_attempts'
		        WHEN deadline IS NOT NULL AND deadline <= now() THEN 'deadline_exceeded'
		        ELSE NULL
		    END,
		    lease_owner = NULL,
		    lease_expires_at = NULL
		WHERE id = $1 AND fencing_token = $2
		  AND status = 'leased' AND lease_expires_at > now()
		RETURNING id`

	sqlHeartbeat = `
		UPDATE fairqueue_jobs
		SET lease_expires_at = now() + $3::interval
		WHERE id = $1 AND fencing_token = $2
		  AND status = 'leased' AND lease_expires_at > now()
		RETURNING lease_expires_at`

	// Used to classify a zero-row Ack/Nack/Heartbeat: unknown job vs
	// stale token vs expired lease.
	sqlJobState = `
		SELECT status, fencing_token, lease_expires_at <= now()
		FROM fairqueue_jobs WHERE id = $1`

	sqlDeadLetters = `
		SELECT id, tenant, cost, priority, deadline, payload, attempts,
		       max_attempts, virtual_finish, seq, enqueued_at, dead_reason
		FROM fairqueue_jobs
		WHERE status = 'dead'
		ORDER BY seq ASC`
)

// interval renders a duration as a Postgres interval literal parameter.
// Seconds with microsecond precision avoids driver-specific handling of
// time.Duration.
func interval(d time.Duration) string {
	return fmt.Sprintf("%f seconds", d.Seconds())
}

func (s *Store) Enqueue(ctx context.Context, job fairqueue.Job) (fairqueue.Job, error) {
	job, err := fairqueue.ValidateJob(job, s.cfg)
	if err != nil {
		return fairqueue.Job{}, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fairqueue.Job{}, fmt.Errorf("fairqueue/postgres: begin enqueue: %w", err)
	}
	defer tx.Rollback() //nolint:errcheck // no-op after Commit

	var tail, weight float64
	if err := tx.QueryRowContext(ctx, sqlUpsertTenant, job.Tenant, s.cfg.WeightFor(job.Tenant)).
		Scan(&tail, &weight); err != nil {
		return fairqueue.Job{}, fmt.Errorf("fairqueue/postgres: upsert tenant: %w", err)
	}
	var systemVT float64
	if err := tx.QueryRowContext(ctx, sqlSystemVirtualTime).Scan(&systemVT); err != nil {
		return fairqueue.Job{}, fmt.Errorf("fairqueue/postgres: read system virtual time: %w", err)
	}
	job.VirtualFinish = fairqueue.VirtualFinish(tail, systemVT, job.Cost, weight)

	var deadline any
	if !job.Deadline.IsZero() {
		deadline = job.Deadline
	}
	var seq int64
	if err := tx.QueryRowContext(ctx, sqlInsertJob,
		job.ID, job.Tenant, job.Cost, job.Priority, deadline, job.Payload,
		job.MaxAttempts, job.VirtualFinish,
	).Scan(&seq, &job.EnqueuedAt); err != nil {
		// A duplicate ID surfaces here as a driver-specific unique
		// violation; without importing a driver we cannot reliably map
		// it to ErrDuplicateJob, so it is returned wrapped.
		return fairqueue.Job{}, fmt.Errorf("fairqueue/postgres: insert job %s: %w", job.ID, err)
	}
	job.Seq = uint64(seq)
	if _, err := tx.ExecContext(ctx, sqlUpdateTenantTail, job.Tenant, job.VirtualFinish); err != nil {
		return fairqueue.Job{}, fmt.Errorf("fairqueue/postgres: update tenant tail: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fairqueue.Job{}, fmt.Errorf("fairqueue/postgres: commit enqueue: %w", err)
	}
	job.Status = fairqueue.StatusPending
	job.Attempts = 0
	job.Payload = append([]byte(nil), job.Payload...)
	return job, nil
}

func (s *Store) Claim(ctx context.Context, workerID string, leaseDuration time.Duration) (fairqueue.Job, fairqueue.FencingToken, error) {
	if workerID == "" {
		return fairqueue.Job{}, fairqueue.FencingToken{}, fmt.Errorf("%w: worker ID is required", fairqueue.ErrInvalidJob)
	}
	if leaseDuration <= 0 {
		return fairqueue.Job{}, fairqueue.FencingToken{}, fmt.Errorf("%w: lease duration must be positive", fairqueue.ErrInvalidJob)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fairqueue.Job{}, fairqueue.FencingToken{}, fmt.Errorf("fairqueue/postgres: begin claim: %w", err)
	}
	defer tx.Rollback() //nolint:errcheck // no-op after Commit

	if _, err := tx.ExecContext(ctx, sqlSweepDead); err != nil {
		return fairqueue.Job{}, fairqueue.FencingToken{}, fmt.Errorf("fairqueue/postgres: sweep dead jobs: %w", err)
	}

	job, err := scanJob(tx.QueryRowContext(ctx, sqlSelectClaimable, s.cfg.PriorityScale, s.cfg.AgingRate))
	if errors.Is(err, sql.ErrNoRows) {
		return fairqueue.Job{}, fairqueue.FencingToken{}, fairqueue.ErrNoJob
	}
	if err != nil {
		return fairqueue.Job{}, fairqueue.FencingToken{}, fmt.Errorf("fairqueue/postgres: select claimable: %w", err)
	}

	var fencing int64
	var leaseExpiry time.Time
	if err := tx.QueryRowContext(ctx, sqlLeaseJob, job.ID, workerID, interval(leaseDuration)).
		Scan(&job.Attempts, &fencing, &leaseExpiry); err != nil {
		return fairqueue.Job{}, fairqueue.FencingToken{}, fmt.Errorf("fairqueue/postgres: lease job: %w", err)
	}
	if _, err := tx.ExecContext(ctx, sqlAdvanceSystemVirtualTime, job.VirtualFinish); err != nil {
		return fairqueue.Job{}, fairqueue.FencingToken{}, fmt.Errorf("fairqueue/postgres: advance system virtual time: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fairqueue.Job{}, fairqueue.FencingToken{}, fmt.Errorf("fairqueue/postgres: commit claim: %w", err)
	}
	job.Status = fairqueue.StatusLeased
	return job, fairqueue.FencingToken{JobID: job.ID, Value: uint64(fencing)}, nil
}

func (s *Store) Ack(ctx context.Context, token fairqueue.FencingToken) error {
	var id string
	err := s.db.QueryRowContext(ctx, sqlAck, token.JobID, int64(token.Value)).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return s.classifyStale(ctx, token)
	}
	if err != nil {
		return fmt.Errorf("fairqueue/postgres: ack: %w", err)
	}
	return nil
}

func (s *Store) Nack(ctx context.Context, token fairqueue.FencingToken, retry bool) error {
	var id string
	err := s.db.QueryRowContext(ctx, sqlNack, token.JobID, int64(token.Value), retry).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return s.classifyStale(ctx, token)
	}
	if err != nil {
		return fmt.Errorf("fairqueue/postgres: nack: %w", err)
	}
	return nil
}

func (s *Store) Heartbeat(ctx context.Context, token fairqueue.FencingToken, extendBy time.Duration) (time.Time, error) {
	if extendBy <= 0 {
		return time.Time{}, fmt.Errorf("%w: heartbeat extension must be positive", fairqueue.ErrInvalidJob)
	}
	var expiry time.Time
	err := s.db.QueryRowContext(ctx, sqlHeartbeat, token.JobID, int64(token.Value), interval(extendBy)).Scan(&expiry)
	if errors.Is(err, sql.ErrNoRows) {
		return time.Time{}, s.classifyStale(ctx, token)
	}
	if err != nil {
		return time.Time{}, fmt.Errorf("fairqueue/postgres: heartbeat: %w", err)
	}
	return expiry, nil
}

// ExtendLease is an alias for Heartbeat.
func (s *Store) ExtendLease(ctx context.Context, token fairqueue.FencingToken, extendBy time.Duration) (time.Time, error) {
	return s.Heartbeat(ctx, token, extendBy)
}

// SetTenantWeight updates a tenant's stored weight. It affects jobs
// enqueued afterwards; Config.TenantWeights still wins at enqueue time
// because Enqueue upserts the configured weight.
func (s *Store) SetTenantWeight(ctx context.Context, tenant string, weight float64) error {
	if tenant == "" || weight <= 0 {
		return fmt.Errorf("%w: tenant and positive weight required", fairqueue.ErrInvalidJob)
	}
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO fairqueue_tenants (tenant, weight) VALUES ($1, $2)
		 ON CONFLICT (tenant) DO UPDATE SET weight = EXCLUDED.weight`,
		tenant, weight)
	if err != nil {
		return fmt.Errorf("fairqueue/postgres: set tenant weight: %w", err)
	}
	return nil
}

func (s *Store) DeadLetters(ctx context.Context) ([]fairqueue.DeadLetter, error) {
	rows, err := s.db.QueryContext(ctx, sqlDeadLetters)
	if err != nil {
		return nil, fmt.Errorf("fairqueue/postgres: dead letters: %w", err)
	}
	defer rows.Close()
	var out []fairqueue.DeadLetter
	for rows.Next() {
		var (
			job      fairqueue.Job
			deadline sql.NullTime
			seq      int64
			reason   sql.NullString
		)
		if err := rows.Scan(&job.ID, &job.Tenant, &job.Cost, &job.Priority,
			&deadline, &job.Payload, &job.Attempts, &job.MaxAttempts,
			&job.VirtualFinish, &seq, &job.EnqueuedAt, &reason); err != nil {
			return nil, fmt.Errorf("fairqueue/postgres: scan dead letter: %w", err)
		}
		if deadline.Valid {
			job.Deadline = deadline.Time
		}
		job.Seq = uint64(seq)
		job.Status = fairqueue.StatusDead
		out = append(out, fairqueue.DeadLetter{Job: job, Reason: reason.String})
	}
	return out, rows.Err()
}

// classifyStale explains why a guarded update matched no rows.
func (s *Store) classifyStale(ctx context.Context, token fairqueue.FencingToken) error {
	var (
		status  string
		fencing int64
		expired sql.NullBool
	)
	err := s.db.QueryRowContext(ctx, sqlJobState, token.JobID).Scan(&status, &fencing, &expired)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%w: %s", fairqueue.ErrJobNotFound, token.JobID)
	}
	if err != nil {
		return fmt.Errorf("fairqueue/postgres: classify stale token: %w", err)
	}
	if status == string(fairqueue.StatusLeased) && uint64(fencing) == token.Value && expired.Valid && expired.Bool {
		return fmt.Errorf("%w: %w: %s", fairqueue.ErrStaleFencingToken, fairqueue.ErrLeaseExpired, token)
	}
	return fmt.Errorf("%w: %s (job is %s, current token %d)",
		fairqueue.ErrStaleFencingToken, token, status, fencing)
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanJob(row rowScanner) (fairqueue.Job, error) {
	var (
		job      fairqueue.Job
		deadline sql.NullTime
		seq      int64
	)
	err := row.Scan(&job.ID, &job.Tenant, &job.Cost, &job.Priority,
		&deadline, &job.Payload, &job.Attempts, &job.MaxAttempts,
		&job.VirtualFinish, &seq, &job.EnqueuedAt)
	if err != nil {
		return fairqueue.Job{}, err
	}
	if deadline.Valid {
		job.Deadline = deadline.Time
	}
	job.Seq = uint64(seq)
	return job, nil
}
