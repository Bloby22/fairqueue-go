# fairqueue-go

A fair job queue for Go, weighted by the **actual cost** of each job — not by
job count — with leases, fencing tokens, priority aging, and deadlines.
In-memory implementation included; Postgres store included (schema + SQL,
`database/sql` only, bring your own driver).

## The problem: the noisy neighbour

One tenant enqueues 100,000 jobs. Every other tenant's jobs sit behind all of
them in a FIFO queue, even though they matter just as much. The usual fixes
are all slightly wrong:

- **Round-robin by count** is unfair when jobs have different costs: a tenant
  running 100-second jobs gets the same number of slots as a tenant running
  1-second jobs, i.e. 100× the service.
- **Per-tenant queues with naive polling** produce duplicates: two workers
  both decide "the fairest job is X" and both run it, because fair selection
  and claiming were not atomic.
- **Leases without fencing** produce duplicate completion: a worker stalls
  (GC pause, partition, slow disk), its lease expires, another worker redoes
  the job, then the first worker wakes up and acks — overwriting or
  double-applying the result.

fairqueue addresses all three.

## Simulation

Tenant A enqueues 10,000 jobs (cost 10 each), then tenant B enqueues 100 jobs
(cost 10 each). One worker drains the queue. Deterministic; run it yourself
with `go run ./cmd/fairqueue-sim`.

| method    | Jain index | B mean position | B last position | B p95 wait | B done at |
|-----------|-----------:|----------------:|----------------:|-----------:|----------:|
| FIFO      |     0.5100 |         10050.5 |           10100 |     100940 |    101000 |
| fairqueue |     1.0000 |           101.0 |             200 |       1890 |      2000 |

The Jain index is computed over weight-normalised service during the
contention period (until B finishes, while both tenants are backlogged):
1.0 is perfectly fair, ~0.5 means one tenant took nearly everything. B's last
job completes at position 200 instead of 10100, and its p95 wait drops ~53×.
Total makespan is 101000 under both — fairness reorders work, it does not
create capacity.

Two more scenarios (`go run ./cmd/fairqueue-sim -weight-b 2` and
`-cost-a 100 -a-jobs 1000`):

- **B has double weight:** Jain 1.0000, B's last job at position 150, done at
  t=1500 — B receives twice A's service while both are backlogged, exactly as
  configured.
- **A's jobs cost 10× B's** (100 vs 10, 1000 vs 100 jobs): Jain 1.0000, B's
  last job at position 110. Fairness follows cost, so B completes ~10 jobs
  per A job. Count-based round-robin would give them equal slots and B would
  receive a tenth of the service it is owed.

## Design

### Weighted fair queuing by virtual finish time

At enqueue, each job is assigned a **virtual finish time**:

```
virtualFinish = max(tenantTail, systemVirtualTime) + cost / tenantWeight
```

- `tenantTail` is the virtual finish of the tenant's previously enqueued job,
  so a tenant's own backlog queues behind itself in virtual time,
  proportionally to cost. Dumping 100,000 jobs pushes your own tail far into
  the virtual future; it does not push anyone else.
- `systemVirtualTime` is the virtual finish of the most recently claimed job.
  A tenant that was idle starts at system virtual time, not at zero, so it
  cannot bank credit while idle and then monopolise the queue with a burst.
- Dividing by weight means a weight-2 tenant advances virtual time half as
  fast per unit cost, receiving twice the service under contention.

Claim picks the lowest **score**:

```
score = virtualFinish - priority*priorityScale - ageSeconds*agingRate
```

Priority is a bounded nudge. Aging grows without bound, so a low-priority job
eventually overtakes any stream of fresh high-priority arrivals — starvation
is impossible while aging is enabled (it is by default). Note that because
aging is linear and equal for all waiting jobs, relative order is actually
static after enqueue; the in-memory implementation exploits this with a heap
keyed by `virtualFinish - priority*scale + enqueuedAt*agingRate`, giving
O(log n) claims.

### Leases and fencing tokens

`Claim(workerID, leaseDuration)` atomically leases the fairest available job
and returns a **fencing token**: a per-job counter that increments on every
claim. `Ack`, `Nack`, and `Heartbeat` require the current token and an
unexpired lease.

- Worker crashes → lease expires → job becomes claimable again.
- Worker stalls past its lease, job is reclaimed → the stalled worker's token
  is stale; its late `Ack`/`Nack`/`Heartbeat` is rejected with
  `ErrStaleFencingToken`. It cannot overwrite the retry's outcome.
- Even before anyone reclaims the job, an expired lease cannot ack
  (`ErrLeaseExpired`, wrapped with `ErrStaleFencingToken`).
- Long jobs call `Heartbeat` (alias `ExtendLease`) to extend the lease.

Atomicity of fair selection + leasing is the whole point: in memory it is one
mutex; on Postgres it is `SELECT ... FOR UPDATE SKIP LOCKED` inside the claim
transaction, so concurrent claimants skip rows being leased instead of
duplicating or blocking on them.

### Deadlines and dead letters

A job may carry a `Deadline`: the last moment it may *start*. A job still
waiting after its deadline is dead-lettered with reason
`deadline_exceeded` instead of running late and useless. A job already
running when its deadline passes may still ack normally.

Jobs are also dead-lettered when they exhaust `MaxAttempts` (counted per
claim, including crash-reclaims) or are nacked without retry. Dead letters
are queryable via `DeadLetters` with their reason; nothing vanishes silently.

### Delivery semantics

**At-least-once.** Exactly-once execution is impossible when a worker can
crash after doing the work but before acking it — no queue can distinguish
"crashed before" from "crashed after". Fencing guarantees only the current
lease owner can *complete* a job, but a stalled worker may already have
performed side effects before losing its lease. Handlers must be idempotent
(or make side effects conditional on the fencing token, e.g. store the
highest token seen per job and reject older writes downstream — that is what
fencing tokens are for).

## Usage

```go
package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Bloby22/fairqueue-go"
)

func main() {
	ctx := context.Background()
	q := fairqueue.NewMemoryQueue(fairqueue.Config{
		TenantWeights: map[string]float64{"premium": 2}, // others default to 1
		MaxAttempts:   5,
	})

	_, err := q.Enqueue(ctx, fairqueue.Job{
		Tenant:   "premium",
		Cost:     30, // expected cost in your units: seconds, credits, MB...
		Priority: 1,
		Deadline: time.Now().Add(10 * time.Minute),
		Payload:  []byte(`{"resize":"image-123"}`),
	})
	if err != nil {
		panic(err)
	}

	for {
		job, token, err := q.Claim(ctx, "worker-1", 30*time.Second)
		if errors.Is(err, fairqueue.ErrNoJob) {
			break // nothing claimable right now; poll or wait on your own signal
		}
		if err != nil {
			panic(err)
		}
		fmt.Printf("running %s for tenant %s (attempt %d)\n", job.ID, job.Tenant, job.Attempts)
		// ... do the work; Heartbeat(ctx, token, 30*time.Second) if it runs long ...
		if err := q.Ack(ctx, token); err != nil {
			// ErrStaleFencingToken: we lost the lease; someone else owns
			// the outcome now. Do not retry the ack.
			fmt.Println("ack rejected:", err)
		}
	}
}
```

`Claim` never blocks. Poll it, or pair it with your own notification
mechanism (e.g. Postgres `LISTEN/NOTIFY`).

## Postgres store

Apply `migrations/001_init.sql`, then:

```go
import (
	"database/sql"

	"github.com/Bloby22/fairqueue-go"
	"github.com/Bloby22/fairqueue-go/postgres"
	_ "github.com/jackc/pgx/v5/stdlib" // your driver; fairqueue imports none
)

db, _ := sql.Open("pgx", dsn)
store, err := postgres.New(db, fairqueue.Config{
	TenantWeights: map[string]float64{"premium": 2},
})
```

The store implements the same `fairqueue.Queue` interface using only
`database/sql`. Schema highlights:

- `fairqueue_jobs.virtual_finish` is assigned at enqueue (inside a transaction
  that locks the tenant row and the system-virtual-time row, in that order),
  so claiming is a single ordered query rather than an application-side scan.
- The claim query orders by the WFQ score expression
  (`virtual_finish - priority*$1 - epoch(now()-enqueued_at)*$2`), tie-broken
  by virtual finish then enqueue sequence, with `FOR UPDATE SKIP LOCKED`.
  Leasing increments `attempts` and `fencing_token` in the same transaction.
- `Ack`/`Nack`/`Heartbeat` are single guarded updates
  (`WHERE id=$1 AND fencing_token=$2 AND status='leased' AND lease_expires_at > now()`);
  a stale worker matches zero rows and gets `ErrStaleFencingToken`.
- All lease/deadline/aging arithmetic uses the database clock `now()`, never
  worker clocks, so worker clock skew cannot resurrect a stale lease.
- Partial indexes cover the pending-claim and lease-expiry paths.

**Verification status, honestly:** the Postgres store compiles, vets, and its
load-bearing SQL clauses (SKIP LOCKED, fencing guard, score ordering) are
pinned by unit tests. It has **not** been integration-tested against a live
Postgres — none was available in the environment where this was written. An
integration test is included, gated on `FAIRQUEUE_TEST_DATABASE_URL` (see
`postgres/postgres_test.go` for how to register a driver for it). Run it
against a scratch database before trusting the store in production. Known
scaling bottleneck to watch: enqueue and claim touch the single
`fairqueue_state` row (system virtual time), which serialises briefly;
deriving it from an index instead is on the roadmap.

## Tests

```
go test ./... -race
go run ./cmd/fairqueue-sim
```

Coverage includes: WFQ interleaving under a dumped backlog, cost-weighted
(not count-weighted) fairness, tenant weights, idle tenants not banking
credit, **no duplicate claims with 50 goroutines claiming 1000 jobs**,
stale fencing tokens rejected for ack/nack/heartbeat, expired-lease ack
rejected, heartbeat extension, aging vs starvation (with an aging-disabled
control), deadline dead-lettering, nack retry / max-attempts / crash-reclaim
exhaustion, Jain index values, simulation fairness and determinism, and two
chaos tests — deterministic crash rounds with zombie workers acking late, and
concurrent workers randomly abandoning leases — asserting every job is acked
exactly once and none are lost.

## Limitations

- At-least-once delivery; handlers must be idempotent (see above).
- Cost is an estimate supplied at enqueue. If actual durations differ wildly
  from estimates, fairness follows the estimates. Feeding measured durations
  back into tenant accounting is future work.
- Aging slightly favours tenants that enqueued earlier (their jobs have aged
  more). The default rate is small; tune `AgingRate` or disable it if strict
  WFQ order matters more than starvation-freedom.
- `Claim` does not block and there is no built-in notification; polling with
  backoff or `LISTEN/NOTIFY` is the caller's job.
- No delayed/scheduled jobs (`run_at`), no job dependencies, no recurring
  jobs, no admin UI. This is a queue core, not a workflow engine.
- Postgres store not yet integration-verified (see above), and its
  system-virtual-time row is a known contention point at high claim rates.
- In-memory queue keeps done/dead jobs in memory for `Stats`/`DeadLetters`;
  it is for single-process use and tests, not unbounded history.

## Roadmap

- Integration-test the Postgres store in CI against a real database,
  including concurrent claimants.
- Remove the `fairqueue_state` contention point (derive system virtual time
  from the claim index or shard it).
- Actual-cost feedback: report measured duration on `Ack` and correct the
  tenant's virtual time.
- `run_at` delayed jobs and `LISTEN/NOTIFY` wakeups for the Postgres store.
- Metrics hooks (claim latency, per-tenant service share, dead-letter rate).

## License

MIT — see [LICENSE](LICENSE).
