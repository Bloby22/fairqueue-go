package fairqueue_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/Bloby22/fairqueue-go"
)

// fakeClock is a manually advanced, goroutine-safe clock.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func mustEnqueue(t *testing.T, q *fairqueue.MemoryQueue, job fairqueue.Job) fairqueue.Job {
	t.Helper()
	got, err := q.Enqueue(context.Background(), job)
	if err != nil {
		t.Fatalf("enqueue %s: %v", job.ID, err)
	}
	return got
}

func mustClaim(t *testing.T, q *fairqueue.MemoryQueue, worker string, lease time.Duration) (fairqueue.Job, fairqueue.FencingToken) {
	t.Helper()
	job, token, err := q.Claim(context.Background(), worker, lease)
	if err != nil {
		t.Fatalf("claim by %s: %v", worker, err)
	}
	return job, token
}

// claimOrder drains the queue, acking each job, and returns IDs in claim
// order.
func claimOrder(t *testing.T, q *fairqueue.MemoryQueue) []string {
	t.Helper()
	var ids []string
	for {
		job, token, err := q.Claim(context.Background(), "w", time.Minute)
		if errors.Is(err, fairqueue.ErrNoJob) {
			return ids
		}
		if err != nil {
			t.Fatalf("claim: %v", err)
		}
		if err := q.Ack(context.Background(), token); err != nil {
			t.Fatalf("ack %s: %v", job.ID, err)
		}
		ids = append(ids, job.ID)
	}
}

func equalIDs(t *testing.T, got, want []string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("order length: got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("order: got %v, want %v", got, want)
		}
	}
}

// A tenant that dumps a backlog must not starve a tenant that arrives
// later: equal-cost jobs interleave instead of B waiting behind all of A.
func TestWFQInterleavesBackloggedTenant(t *testing.T) {
	clock := newFakeClock()
	q := fairqueue.NewMemoryQueue(fairqueue.Config{Clock: clock.Now})
	for i := 0; i < 5; i++ {
		mustEnqueue(t, q, fairqueue.Job{ID: fmt.Sprintf("a%d", i), Tenant: "A", Cost: 10})
	}
	for i := 0; i < 3; i++ {
		mustEnqueue(t, q, fairqueue.Job{ID: fmt.Sprintf("b%d", i), Tenant: "B", Cost: 10})
	}
	equalIDs(t, claimOrder(t, q), []string{"a0", "b0", "a1", "b1", "a2", "b2", "a3", "a4"})
}

// Fairness is weighted by cost, not count: A's jobs cost 10x B's, so B
// should complete roughly 10 jobs per A job while both are backlogged.
func TestWFQWeightedByCostNotCount(t *testing.T) {
	clock := newFakeClock()
	q := fairqueue.NewMemoryQueue(fairqueue.Config{Clock: clock.Now})
	for i := 0; i < 3; i++ {
		mustEnqueue(t, q, fairqueue.Job{ID: fmt.Sprintf("a%d", i), Tenant: "A", Cost: 100})
	}
	for i := 0; i < 30; i++ {
		mustEnqueue(t, q, fairqueue.Job{ID: fmt.Sprintf("b%d", i), Tenant: "B", Cost: 10})
	}
	order := claimOrder(t, q)
	// Virtual finishes: a = 100,200,300; b = 10,20,...,300. So b0..b9
	// (finishes 10..100, tie at 100 broken by sequence towards a0 which
	// was enqueued first) — a0 must appear within the first 11 claims,
	// and at least 9 B jobs precede or accompany it. Under count-based
	// round robin a0 would be first and a1 third.
	pos := map[string]int{}
	for i, id := range order {
		pos[id] = i
	}
	if pos["a0"] > 10 {
		t.Fatalf("a0 claimed at position %d, want <= 10; order %v", pos["a0"], order)
	}
	if pos["a1"] < 15 {
		t.Fatalf("a1 claimed at position %d, want >= 15 (cost-weighted); order %v", pos["a1"], order)
	}
	bBeforeA1 := 0
	for _, id := range order[:pos["a1"]] {
		if id[0] == 'b' {
			bBeforeA1++
		}
	}
	if bBeforeA1 < 15 {
		t.Fatalf("only %d B jobs before a1, want >= 15; order %v", bBeforeA1, order)
	}
}

// A tenant with double weight receives roughly double the service.
func TestTenantWeights(t *testing.T) {
	clock := newFakeClock()
	q := fairqueue.NewMemoryQueue(fairqueue.Config{
		Clock:         clock.Now,
		TenantWeights: map[string]float64{"A": 2, "B": 1},
	})
	for i := 0; i < 10; i++ {
		mustEnqueue(t, q, fairqueue.Job{ID: fmt.Sprintf("a%d", i), Tenant: "A", Cost: 10})
	}
	for i := 0; i < 10; i++ {
		mustEnqueue(t, q, fairqueue.Job{ID: fmt.Sprintf("b%d", i), Tenant: "B", Cost: 10})
	}
	order := claimOrder(t, q)
	// Virtual finishes: A advances 5/job, B 10/job, so in the first 12
	// claims A should get about 8 and B about 4.
	a, b := 0, 0
	for _, id := range order[:12] {
		if id[0] == 'a' {
			a++
		} else {
			b++
		}
	}
	if a < 7 || b > 5 {
		t.Fatalf("first 12 claims: A=%d B=%d, want roughly 8/4; order %v", a, b, order)
	}
}

// An idle tenant must not bank credit: after the system has advanced far
// in virtual time, a newly arriving tenant starts at system virtual
// time, not at zero.
func TestIdleTenantDoesNotBankCredit(t *testing.T) {
	clock := newFakeClock()
	q := fairqueue.NewMemoryQueue(fairqueue.Config{Clock: clock.Now})
	for i := 0; i < 10; i++ {
		mustEnqueue(t, q, fairqueue.Job{ID: fmt.Sprintf("a%d", i), Tenant: "A", Cost: 10})
	}
	// Drain five A jobs; system virtual time is now 50.
	for i := 0; i < 5; i++ {
		_, token := mustClaim(t, q, "w", time.Minute)
		if err := q.Ack(context.Background(), token); err != nil {
			t.Fatal(err)
		}
	}
	b := mustEnqueue(t, q, fairqueue.Job{ID: "b0", Tenant: "B", Cost: 10})
	if b.VirtualFinish != 60 {
		t.Fatalf("B virtual finish = %v, want 60 (starts at system virtual time 50)", b.VirtualFinish)
	}
}

// The core safety property: many workers claiming concurrently must
// never receive the same job twice within a lease.
func TestNoDuplicateClaimUnderConcurrency(t *testing.T) {
	q := fairqueue.NewMemoryQueue(fairqueue.Config{})
	const jobs = 1000
	const workers = 50
	for i := 0; i < jobs; i++ {
		mustEnqueue(t, q, fairqueue.Job{
			ID: fmt.Sprintf("job-%d", i), Tenant: fmt.Sprintf("tenant-%d", i%7), Cost: float64(i%13 + 1),
		})
	}
	var mu sync.Mutex
	claimed := make(map[string]int)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for {
				job, token, err := q.Claim(context.Background(), fmt.Sprintf("worker-%d", w), time.Minute)
				if errors.Is(err, fairqueue.ErrNoJob) {
					return
				}
				if err != nil {
					t.Errorf("claim: %v", err)
					return
				}
				mu.Lock()
				claimed[job.ID]++
				mu.Unlock()
				if err := q.Ack(context.Background(), token); err != nil {
					t.Errorf("ack %s: %v", job.ID, err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	if len(claimed) != jobs {
		t.Fatalf("claimed %d distinct jobs, want %d", len(claimed), jobs)
	}
	for id, n := range claimed {
		if n != 1 {
			t.Fatalf("job %s claimed %d times, want exactly 1", id, n)
		}
	}
	if s := q.Stats(); s.Done != jobs {
		t.Fatalf("stats done = %d, want %d (%+v)", s.Done, jobs, s)
	}
}

// A worker that loses its lease and wakes up late must not be able to
// ack, nack, or heartbeat the job another worker now owns.
func TestStaleFencingTokenRejected(t *testing.T) {
	clock := newFakeClock()
	q := fairqueue.NewMemoryQueue(fairqueue.Config{Clock: clock.Now})
	mustEnqueue(t, q, fairqueue.Job{ID: "j1", Tenant: "A", Cost: 1})

	_, token1 := mustClaim(t, q, "slow-worker", 10*time.Second)
	clock.Advance(11 * time.Second) // lease expires
	job2, token2 := mustClaim(t, q, "fast-worker", time.Minute)
	if job2.ID != "j1" || job2.Attempts != 2 {
		t.Fatalf("reclaimed job = %+v, want j1 attempt 2", job2)
	}
	if token2.Value <= token1.Value {
		t.Fatalf("fencing token did not increase: %d -> %d", token1.Value, token2.Value)
	}

	ctx := context.Background()
	if err := q.Ack(ctx, token1); !errors.Is(err, fairqueue.ErrStaleFencingToken) {
		t.Fatalf("stale ack error = %v, want ErrStaleFencingToken", err)
	}
	if err := q.Nack(ctx, token1, true); !errors.Is(err, fairqueue.ErrStaleFencingToken) {
		t.Fatalf("stale nack error = %v, want ErrStaleFencingToken", err)
	}
	if _, err := q.Heartbeat(ctx, token1, time.Minute); !errors.Is(err, fairqueue.ErrStaleFencingToken) {
		t.Fatalf("stale heartbeat error = %v, want ErrStaleFencingToken", err)
	}
	// The current owner can still ack, exactly once.
	if err := q.Ack(ctx, token2); err != nil {
		t.Fatalf("current ack: %v", err)
	}
	if err := q.Ack(ctx, token2); !errors.Is(err, fairqueue.ErrStaleFencingToken) {
		t.Fatalf("double ack error = %v, want ErrStaleFencingToken", err)
	}
}

// Even before anyone reclaims it, an expired lease cannot ack.
func TestExpiredLeaseCannotAck(t *testing.T) {
	clock := newFakeClock()
	q := fairqueue.NewMemoryQueue(fairqueue.Config{Clock: clock.Now})
	mustEnqueue(t, q, fairqueue.Job{ID: "j1", Tenant: "A"})
	_, token := mustClaim(t, q, "w", 5*time.Second)
	clock.Advance(6 * time.Second)
	err := q.Ack(context.Background(), token)
	if !errors.Is(err, fairqueue.ErrLeaseExpired) || !errors.Is(err, fairqueue.ErrStaleFencingToken) {
		t.Fatalf("ack after expiry error = %v, want ErrLeaseExpired+ErrStaleFencingToken", err)
	}
}

// Heartbeat keeps a long job from being reclaimed; without it, expiry
// makes the job claimable again.
func TestHeartbeatExtendsLease(t *testing.T) {
	clock := newFakeClock()
	q := fairqueue.NewMemoryQueue(fairqueue.Config{Clock: clock.Now})
	mustEnqueue(t, q, fairqueue.Job{ID: "j1", Tenant: "A"})
	_, token := mustClaim(t, q, "w1", 10*time.Second)

	clock.Advance(8 * time.Second)
	expiry, err := q.Heartbeat(context.Background(), token, 10*time.Second)
	if err != nil {
		t.Fatalf("heartbeat: %v", err)
	}
	if !expiry.Equal(clock.Now().Add(10 * time.Second)) {
		t.Fatalf("expiry = %v, want %v", expiry, clock.Now().Add(10*time.Second))
	}
	clock.Advance(8 * time.Second) // past original expiry, inside extended
	if _, _, err := q.Claim(context.Background(), "w2", time.Minute); !errors.Is(err, fairqueue.ErrNoJob) {
		t.Fatalf("claim during extended lease error = %v, want ErrNoJob", err)
	}
	clock.Advance(3 * time.Second) // now past extended expiry too
	job, _ := mustClaim(t, q, "w2", time.Minute)
	if job.ID != "j1" || job.Attempts != 2 {
		t.Fatalf("reclaimed = %+v, want j1 attempt 2", job)
	}
}

// Aging: a low-priority job waiting long enough overtakes fresh
// high-priority arrivals instead of starving.
func TestAgingPreventsStarvation(t *testing.T) {
	clock := newFakeClock()
	cfg := fairqueue.Config{
		Clock:         clock.Now,
		PriorityScale: 1,
		AgingRate:     1, // 1 virtual unit per second waited
	}
	q := fairqueue.NewMemoryQueue(cfg)
	// Low priority job enqueued first, then a high priority one.
	mustEnqueue(t, q, fairqueue.Job{ID: "low", Tenant: "A", Cost: 10, Priority: 0})
	clock.Advance(100 * time.Second)
	// Fresh high-priority job from another tenant: virtual finish 10,
	// priority bonus 5, no aging yet -> score 5.
	// The low job: virtual finish 10, aged 100s -> score -90. It wins
	// despite priority, because it waited.
	mustEnqueue(t, q, fairqueue.Job{ID: "high", Tenant: "B", Cost: 10, Priority: 5})
	equalIDs(t, claimOrder(t, q), []string{"low", "high"})

	// Control: with aging disabled the high-priority job wins, proving
	// aging (not enqueue order) caused the result above.
	clock2 := newFakeClock()
	q2 := fairqueue.NewMemoryQueue(fairqueue.Config{
		Clock: clock2.Now, PriorityScale: 1, DisableAging: true,
	})
	mustEnqueue(t, q2, fairqueue.Job{ID: "low", Tenant: "A", Cost: 10, Priority: 0})
	clock2.Advance(100 * time.Second)
	mustEnqueue(t, q2, fairqueue.Job{ID: "high", Tenant: "B", Cost: 10, Priority: 5})
	equalIDs(t, claimOrder(t, q2), []string{"high", "low"})
}

// Priority nudges ordering when nothing has aged.
func TestPriorityNudge(t *testing.T) {
	clock := newFakeClock()
	q := fairqueue.NewMemoryQueue(fairqueue.Config{Clock: clock.Now, PriorityScale: 100})
	mustEnqueue(t, q, fairqueue.Job{ID: "normal", Tenant: "A", Cost: 10})
	mustEnqueue(t, q, fairqueue.Job{ID: "urgent", Tenant: "B", Cost: 10, Priority: 1})
	equalIDs(t, claimOrder(t, q), []string{"urgent", "normal"})
}

// Jobs past their deadline are dead-lettered, never claimed.
func TestDeadlineExpiryDeadLetters(t *testing.T) {
	clock := newFakeClock()
	q := fairqueue.NewMemoryQueue(fairqueue.Config{Clock: clock.Now})
	mustEnqueue(t, q, fairqueue.Job{
		ID: "stale", Tenant: "A", Cost: 1,
		Deadline: clock.Now().Add(time.Minute),
	})
	mustEnqueue(t, q, fairqueue.Job{ID: "fresh", Tenant: "B", Cost: 1})
	clock.Advance(2 * time.Minute)

	job, token := mustClaim(t, q, "w", time.Minute)
	if job.ID != "fresh" {
		t.Fatalf("claimed %s, want fresh (stale must be dead-lettered)", job.ID)
	}
	if err := q.Ack(context.Background(), token); err != nil {
		t.Fatal(err)
	}
	if _, _, err := q.Claim(context.Background(), "w", time.Minute); !errors.Is(err, fairqueue.ErrNoJob) {
		t.Fatalf("claim after drain error = %v, want ErrNoJob", err)
	}
	dead, err := q.DeadLetters(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(dead) != 1 || dead[0].Job.ID != "stale" || dead[0].Reason != fairqueue.ReasonDeadlineExceeded {
		t.Fatalf("dead letters = %+v, want stale/deadline_exceeded", dead)
	}
}

// Nack with retry requeues; exhausting attempts dead-letters; nack
// without retry dead-letters immediately.
func TestNackRetryAndMaxAttempts(t *testing.T) {
	clock := newFakeClock()
	q := fairqueue.NewMemoryQueue(fairqueue.Config{Clock: clock.Now, MaxAttempts: 3})
	ctx := context.Background()
	mustEnqueue(t, q, fairqueue.Job{ID: "flaky", Tenant: "A"})

	for attempt := 1; attempt <= 3; attempt++ {
		job, token := mustClaim(t, q, "w", time.Minute)
		if job.Attempts != attempt {
			t.Fatalf("attempt = %d, want %d", job.Attempts, attempt)
		}
		if err := q.Nack(ctx, token, true); err != nil {
			t.Fatalf("nack attempt %d: %v", attempt, err)
		}
	}
	if _, _, err := q.Claim(ctx, "w", time.Minute); !errors.Is(err, fairqueue.ErrNoJob) {
		t.Fatalf("claim after max attempts error = %v, want ErrNoJob", err)
	}
	dead, _ := q.DeadLetters(ctx)
	if len(dead) != 1 || dead[0].Reason != fairqueue.ReasonMaxAttempts {
		t.Fatalf("dead = %+v, want one max_attempts", dead)
	}

	mustEnqueue(t, q, fairqueue.Job{ID: "poison", Tenant: "A"})
	_, token := mustClaim(t, q, "w", time.Minute)
	if err := q.Nack(ctx, token, false); err != nil {
		t.Fatal(err)
	}
	dead, _ = q.DeadLetters(ctx)
	if len(dead) != 2 || dead[1].Job.ID != "poison" || dead[1].Reason != fairqueue.ReasonNacked {
		t.Fatalf("dead = %+v, want poison/nacked_without_retry second", dead)
	}
}

// A job whose worker keeps crashing (lease expiry, no ack) is
// dead-lettered after its final attempt instead of looping forever.
func TestLeaseExpiryExhaustsAttempts(t *testing.T) {
	clock := newFakeClock()
	q := fairqueue.NewMemoryQueue(fairqueue.Config{Clock: clock.Now, MaxAttempts: 2})
	mustEnqueue(t, q, fairqueue.Job{ID: "crashy", Tenant: "A"})
	for i := 0; i < 2; i++ {
		mustClaim(t, q, "doomed", time.Second)
		clock.Advance(2 * time.Second)
	}
	if _, _, err := q.Claim(context.Background(), "w", time.Minute); !errors.Is(err, fairqueue.ErrNoJob) {
		t.Fatalf("claim error = %v, want ErrNoJob after attempts exhausted", err)
	}
	dead, _ := q.DeadLetters(context.Background())
	if len(dead) != 1 || dead[0].Reason != fairqueue.ReasonMaxAttempts {
		t.Fatalf("dead = %+v, want crashy/max_attempts", dead)
	}
}

func TestValidationAndDuplicates(t *testing.T) {
	q := fairqueue.NewMemoryQueue(fairqueue.Config{})
	ctx := context.Background()
	if _, err := q.Enqueue(ctx, fairqueue.Job{ID: "x"}); !errors.Is(err, fairqueue.ErrInvalidJob) {
		t.Fatalf("missing tenant error = %v", err)
	}
	if _, err := q.Enqueue(ctx, fairqueue.Job{ID: "x", Tenant: "A", Cost: -1}); !errors.Is(err, fairqueue.ErrInvalidJob) {
		t.Fatalf("negative cost error = %v", err)
	}
	mustEnqueue(t, q, fairqueue.Job{ID: "x", Tenant: "A"})
	if _, err := q.Enqueue(ctx, fairqueue.Job{ID: "x", Tenant: "A"}); !errors.Is(err, fairqueue.ErrDuplicateJob) {
		t.Fatalf("duplicate error = %v", err)
	}
	if err := q.Ack(ctx, fairqueue.FencingToken{JobID: "nope", Value: 1}); !errors.Is(err, fairqueue.ErrJobNotFound) {
		t.Fatalf("unknown ack error = %v", err)
	}
	if _, err := fairqueue.NewMemoryQueueE(fairqueue.Config{
		TenantWeights: map[string]float64{"A": 0},
	}); err == nil {
		t.Fatal("zero tenant weight accepted, want error")
	}
	// Auto-generated IDs are unique and non-empty.
	a := mustEnqueue(t, q, fairqueue.Job{Tenant: "A"})
	b := mustEnqueue(t, q, fairqueue.Job{Tenant: "A"})
	if a.ID == "" || a.ID == b.ID {
		t.Fatalf("auto IDs %q %q, want distinct non-empty", a.ID, b.ID)
	}
}

func TestJainIndex(t *testing.T) {
	cases := []struct {
		in   []float64
		want float64
	}{
		{nil, 0},
		{[]float64{0, 0}, 1},
		{[]float64{1, 1}, 1},
		{[]float64{1, 0}, 0.5},
		{[]float64{3, 1}, 0.8},        // 16 / (2*10)
		{[]float64{1, 1, 1, 0}, 0.75}, // 9 / (4*3)
		{[]float64{10, 10, 10}, 1},
	}
	for _, c := range cases {
		if got := fairqueue.JainIndex(c.in); got != c.want {
			t.Errorf("JainIndex(%v) = %v, want %v", c.in, got, c.want)
		}
	}
}

// The headline simulation: fair queuing must be dramatically fairer than
// FIFO for the small tenant, with identical makespan.
func TestSimulationFairBeatsFIFO(t *testing.T) {
	fifo, fair, err := fairqueue.RunSimulation(fairqueue.DefaultSimConfig())
	if err != nil {
		t.Fatal(err)
	}
	if fifo.JainIndex < 0.5 || fifo.JainIndex > 0.52 {
		t.Fatalf("FIFO Jain = %v, want ~0.51 (A took nearly all service during contention)", fifo.JainIndex)
	}
	if fair.JainIndex < 0.99 {
		t.Fatalf("fair Jain = %v, want >= 0.99", fair.JainIndex)
	}
	if fair.BLastPosition > 250 {
		t.Fatalf("fair B last position = %d, want <= 250 (FIFO: %d)", fair.BLastPosition, fifo.BLastPosition)
	}
	if fifo.BLastPosition != 10100 {
		t.Fatalf("FIFO B last position = %d, want 10100", fifo.BLastPosition)
	}
	if fair.BP95Wait >= fifo.BP95Wait/10 {
		t.Fatalf("fair B p95 wait %v not 10x better than FIFO %v", fair.BP95Wait, fifo.BP95Wait)
	}
	if fair.Makespan != fifo.Makespan {
		t.Fatalf("makespans differ: fair %v FIFO %v", fair.Makespan, fifo.Makespan)
	}
	// Determinism: a second run must produce identical results.
	fifo2, fair2, err := fairqueue.RunSimulation(fairqueue.DefaultSimConfig())
	if err != nil {
		t.Fatal(err)
	}
	if fifo != fifo2 || fair != fair2 {
		t.Fatalf("simulation not deterministic:\n%+v %+v\n%+v %+v", fifo, fair, fifo2, fair2)
	}
}

// Chaos test: workers claim jobs and a deterministic subset "crashes"
// (never acks, lease expires) while others keep working. Every job must
// eventually be acked exactly once, crashed workers' late acks must all
// be rejected as stale, and no job may be lost or double-completed.
func TestChaosCrashingWorkers(t *testing.T) {
	clock := newFakeClock()
	q := fairqueue.NewMemoryQueue(fairqueue.Config{Clock: clock.Now, MaxAttempts: 10})
	ctx := context.Background()
	const jobs = 300
	for i := 0; i < jobs; i++ {
		mustEnqueue(t, q, fairqueue.Job{
			ID: fmt.Sprintf("job-%d", i), Tenant: fmt.Sprintf("t%d", i%5), Cost: float64(i%7 + 1),
		})
	}

	acked := make(map[string]int)
	var zombieTokens []fairqueue.FencingToken // tokens held by "crashed" workers
	claims := 0
	// Rounds of work: each round, workers claim up to 40 jobs; every
	// third claim crashes (no ack). Then time jumps past all leases so
	// crashed jobs become claimable again, and zombies try to ack late.
	for round := 0; len(acked) < jobs; round++ {
		if round > 100 {
			t.Fatalf("chaos test did not converge: acked %d/%d", len(acked), jobs)
		}
		for i := 0; i < 40; i++ {
			job, token, err := q.Claim(ctx, fmt.Sprintf("worker-%d", i%8), 5*time.Second)
			if errors.Is(err, fairqueue.ErrNoJob) {
				break
			}
			if err != nil {
				t.Fatalf("claim: %v", err)
			}
			claims++
			if claims%3 == 0 {
				zombieTokens = append(zombieTokens, token) // crash: no ack
				continue
			}
			if err := q.Ack(ctx, token); err != nil {
				t.Fatalf("ack %s: %v", job.ID, err)
			}
			acked[job.ID]++
		}
		clock.Advance(10 * time.Second) // all outstanding leases expire
		// Zombies wake up and try to ack with stale tokens. Some jobs
		// may not have been reclaimed yet, but their leases expired, so
		// every zombie ack must fail either way.
		for _, token := range zombieTokens {
			if err := q.Ack(ctx, token); !errors.Is(err, fairqueue.ErrStaleFencingToken) {
				t.Fatalf("zombie ack %s error = %v, want ErrStaleFencingToken", token, err)
			}
		}
		zombieTokens = zombieTokens[:0]
	}
	if len(acked) != jobs {
		t.Fatalf("acked %d distinct jobs, want %d", len(acked), jobs)
	}
	for id, n := range acked {
		if n != 1 {
			t.Fatalf("job %s acked %d times, want exactly 1", id, n)
		}
	}
	if s := q.Stats(); s.Done != jobs || s.Dead != 0 {
		t.Fatalf("stats = %+v, want %d done, 0 dead", s, jobs)
	}
	dead, _ := q.DeadLetters(ctx)
	if len(dead) != 0 {
		t.Fatalf("unexpected dead letters: %+v", dead)
	}
}

// Concurrent chaos: goroutine workers, some abandoning jobs, with a real
// (short) lease and real clock. Jobs must all complete exactly once.
// Abandoned jobs are reclaimed after lease expiry by surviving workers.
func TestChaosConcurrentWorkersWithCrashes(t *testing.T) {
	q := fairqueue.NewMemoryQueue(fairqueue.Config{MaxAttempts: 20})
	ctx := context.Background()
	const jobs = 200
	for i := 0; i < jobs; i++ {
		mustEnqueue(t, q, fairqueue.Job{
			ID: fmt.Sprintf("job-%d", i), Tenant: fmt.Sprintf("t%d", i%4), Cost: 1,
		})
	}
	var mu sync.Mutex
	acked := make(map[string]int)
	done := make(chan struct{})
	var once sync.Once
	recordAck := func(id string) {
		mu.Lock()
		acked[id]++
		complete := len(acked) == jobs
		mu.Unlock()
		if complete {
			once.Do(func() { close(done) })
		}
	}

	var wg sync.WaitGroup
	for w := 0; w < 16; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			claims := 0
			for {
				select {
				case <-done:
					return
				default:
				}
				job, token, err := q.Claim(ctx, fmt.Sprintf("worker-%d", w), 30*time.Millisecond)
				if errors.Is(err, fairqueue.ErrNoJob) {
					select {
					case <-done:
						return
					case <-time.After(5 * time.Millisecond):
						continue
					}
				}
				if err != nil {
					t.Errorf("claim: %v", err)
					return
				}
				claims++
				if (w+claims)%4 == 0 {
					continue // crash: abandon the lease
				}
				if err := q.Ack(ctx, token); err != nil {
					// Lease may have expired under load; that job will
					// be reclaimed and completed by someone else. A
					// stale-token error here is correct behaviour,
					// not a failure.
					if errors.Is(err, fairqueue.ErrStaleFencingToken) {
						continue
					}
					t.Errorf("ack %s: %v", job.ID, err)
					return
				}
				recordAck(job.ID)
			}
		}(w)
	}

	select {
	case <-done:
	case <-time.After(30 * time.Second):
		mu.Lock()
		n := len(acked)
		mu.Unlock()
		t.Fatalf("timed out: acked %d/%d jobs", n, jobs)
	}
	wg.Wait()
	mu.Lock()
	defer mu.Unlock()
	for id, n := range acked {
		if n != 1 {
			t.Fatalf("job %s acked %d times, want exactly 1", id, n)
		}
	}
}
