package postgres

import (
	"database/sql"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Bloby22/fairqueue-go"
)

// These tests pin the SQL clauses correctness depends on. They are not a
// substitute for integration tests against a live Postgres (see
// TestPostgresIntegration below); they exist so a refactor cannot
// silently drop SKIP LOCKED or the fencing guard.

func TestClaimSQLUsesSkipLockedAndFairOrdering(t *testing.T) {
	for _, want := range []string{
		"FOR UPDATE SKIP LOCKED",
		"virtual_finish",
		"priority * $1", // priority nudge
		"EXTRACT(EPOCH FROM (now() - enqueued_at)) * $2", // aging bonus
		"status = 'pending'",
		"lease_expires_at <= now()", // expired leases reclaimable
		"LIMIT 1",
	} {
		if !strings.Contains(sqlSelectClaimable, want) {
			t.Errorf("claim SQL missing %q:\n%s", want, sqlSelectClaimable)
		}
	}
}

func TestLeaseSQLIncrementsFencingToken(t *testing.T) {
	for _, want := range []string{
		"fencing_token = fencing_token + 1",
		"attempts = attempts + 1",
		"lease_expires_at = now() + $3::interval",
	} {
		if !strings.Contains(sqlLeaseJob, want) {
			t.Errorf("lease SQL missing %q:\n%s", want, sqlLeaseJob)
		}
	}
}

func TestGuardedUpdatesCheckFencingAndLease(t *testing.T) {
	for name, query := range map[string]string{
		"ack": sqlAck, "nack": sqlNack, "heartbeat": sqlHeartbeat,
	} {
		for _, want := range []string{
			"fencing_token = $2",
			"status = 'leased'",
			"lease_expires_at > now()",
		} {
			if !strings.Contains(query, want) {
				t.Errorf("%s SQL missing guard %q:\n%s", name, want, query)
			}
		}
	}
}

func TestSweepSQLDeadLettersWithSkipLocked(t *testing.T) {
	for _, want := range []string{
		"FOR UPDATE SKIP LOCKED",
		"'deadline_exceeded'",
		"'max_attempts'",
		"attempts >= max_attempts",
	} {
		if !strings.Contains(sqlSweepDead, want) {
			t.Errorf("sweep SQL missing %q:\n%s", want, sqlSweepDead)
		}
	}
}

func TestSchemaFile(t *testing.T) {
	raw, err := os.ReadFile("../migrations/001_init.sql")
	if err != nil {
		t.Fatalf("read migration: %v", err)
	}
	schema := string(raw)
	for _, want := range []string{
		"CREATE TABLE IF NOT EXISTS fairqueue_jobs",
		"CREATE TABLE IF NOT EXISTS fairqueue_tenants",
		"CREATE TABLE IF NOT EXISTS fairqueue_state",
		"virtual_finish",
		"fencing_token",
		"lease_expires_at",
		"fairqueue_jobs_claim_idx",
		"WHERE status = 'pending'",
	} {
		if !strings.Contains(schema, want) {
			t.Errorf("schema missing %q", want)
		}
	}
}

func TestIntervalFormatting(t *testing.T) {
	if got := interval(90 * time.Second); got != "90.000000 seconds" {
		t.Fatalf("interval(90s) = %q", got)
	}
	if got := interval(1500 * time.Millisecond); got != "1.500000 seconds" {
		t.Fatalf("interval(1.5s) = %q", got)
	}
}

// fakeRow implements rowScanner for scanJob tests without a database.
type fakeRow struct {
	values []any
	err    error
}

func (r fakeRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	for i, d := range dest {
		switch p := d.(type) {
		case *string:
			*p = r.values[i].(string)
		case *float64:
			*p = r.values[i].(float64)
		case *int:
			*p = r.values[i].(int)
		case *int64:
			*p = r.values[i].(int64)
		case *[]byte:
			*p = r.values[i].([]byte)
		case *sql.NullTime:
			*p = r.values[i].(sql.NullTime)
		case *time.Time:
			*p = r.values[i].(time.Time)
		default:
			panic("unexpected scan type")
		}
	}
	return nil
}

func TestScanJob(t *testing.T) {
	enqueued := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	deadline := enqueued.Add(time.Hour)
	job, err := scanJob(fakeRow{values: []any{
		"j1", "tenant-a", 2.5, 3,
		sql.NullTime{Time: deadline, Valid: true},
		[]byte("payload"), 1, 5, 12.5, int64(42), enqueued,
	}})
	if err != nil {
		t.Fatal(err)
	}
	if job.ID != "j1" || job.Tenant != "tenant-a" || job.Cost != 2.5 ||
		job.Priority != 3 || !job.Deadline.Equal(deadline) ||
		string(job.Payload) != "payload" || job.Attempts != 1 ||
		job.MaxAttempts != 5 || job.VirtualFinish != 12.5 ||
		job.Seq != 42 || !job.EnqueuedAt.Equal(enqueued) {
		t.Fatalf("scanned job = %+v", job)
	}

	// NULL deadline scans to the zero time.
	job, err = scanJob(fakeRow{values: []any{
		"j2", "t", 1.0, 0, sql.NullTime{}, []byte(nil), 0, 5, 1.0, int64(1), enqueued,
	}})
	if err != nil {
		t.Fatal(err)
	}
	if !job.Deadline.IsZero() {
		t.Fatalf("deadline = %v, want zero", job.Deadline)
	}
}

func TestNewValidatesConfig(t *testing.T) {
	if _, err := New(nil, fairqueue.Config{}); err == nil {
		t.Fatal("New(nil) accepted, want error")
	}
}

// TestPostgresIntegration runs only when FAIRQUEUE_TEST_DATABASE_URL is
// set. This package deliberately imports no driver, so to run it you
// must also register one, e.g. add a file postgres/driver_test.go with:
//
//	package postgres
//
//	import _ "github.com/jackc/pgx/v5/stdlib"
//
// and set FAIRQUEUE_TEST_DRIVER=pgx (the default) plus
// FAIRQUEUE_TEST_DATABASE_URL to a scratch database DSN. The test
// applies the migration, then exercises enqueue/claim/ack and stale
// fencing against the real database.
func TestPostgresIntegration(t *testing.T) {
	dsn := os.Getenv("FAIRQUEUE_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("FAIRQUEUE_TEST_DATABASE_URL not set; skipping Postgres integration test")
	}
	driver := os.Getenv("FAIRQUEUE_TEST_DRIVER")
	if driver == "" {
		driver = "pgx"
	}
	db, err := sql.Open(driver, dsn)
	if err != nil {
		t.Fatalf("open database (is a driver registered?): %v", err)
	}
	defer db.Close()

	schema, err := os.ReadFile("../migrations/001_init.sql")
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	if _, err := db.ExecContext(ctx, string(schema)); err != nil {
		t.Fatalf("apply migration: %v", err)
	}
	if _, err := db.ExecContext(ctx,
		`TRUNCATE fairqueue_jobs, fairqueue_tenants;
		 UPDATE fairqueue_state SET system_virtual_time = 0 WHERE id = 1`); err != nil {
		t.Fatalf("reset tables: %v", err)
	}

	store, err := New(db, fairqueue.Config{})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		if _, err := store.Enqueue(ctx, fairqueue.Job{
			ID: "a" + string(rune('0'+i)), Tenant: "A", Cost: 10,
		}); err != nil {
			t.Fatalf("enqueue A: %v", err)
		}
	}
	if _, err := store.Enqueue(ctx, fairqueue.Job{ID: "b0", Tenant: "B", Cost: 10}); err != nil {
		t.Fatalf("enqueue B: %v", err)
	}
	first, token1, err := store.Claim(ctx, "w1", time.Minute)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	second, token2, err := store.Claim(ctx, "w2", time.Minute)
	if err != nil {
		t.Fatalf("claim 2: %v", err)
	}
	if first.Tenant == second.Tenant {
		t.Fatalf("first two claims both tenant %s (%s, %s); want interleaving",
			first.Tenant, first.ID, second.ID)
	}
	if err := store.Ack(ctx, token1); err != nil {
		t.Fatalf("ack: %v", err)
	}
	if err := store.Ack(ctx, token1); err == nil {
		t.Fatal("double ack succeeded, want stale fencing error")
	}
	if err := store.Ack(ctx, token2); err != nil {
		t.Fatalf("ack 2: %v", err)
	}
}
