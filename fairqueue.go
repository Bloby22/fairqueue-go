// Package fairqueue is a fair job queue weighted by the actual cost of
// each job, not by job count.
//
// The problem it solves is the noisy neighbour: one tenant enqueues
// 100,000 jobs and every other tenant waits behind all of them in a FIFO
// queue, even though their jobs are just as important. fairqueue orders
// jobs by weighted fair queuing (WFQ) virtual finish time, so each tenant
// receives service in proportion to its weight regardless of how deep its
// backlog is.
//
// On top of fair ordering the package provides the pieces a real job queue
// needs and a naive one gets wrong:
//
//   - Leases: a claimed job is invisible to other workers until its lease
//     expires, so a crashed worker's job becomes claimable again.
//   - Fencing tokens: every claim increments a per-job monotonic token.
//     A worker that lost its lease (it was slow, partitioned, or paused)
//     cannot Ack or Nack the job afterwards; its token is stale and is
//     rejected. This is what stops the classic duplicate-completion bug
//     where the original worker wakes up and overwrites the retry's work.
//   - Priority aging: a waiting job's effective score improves with age,
//     so low-priority jobs cannot starve forever under a stream of
//     high-priority arrivals.
//   - Deadlines: a job that is pointless to run after a point in time is
//     dead-lettered instead of executed late.
//   - Dead letters: jobs that exhaust their attempts, miss their
//     deadline, or are explicitly nacked without retry are recorded with
//     a reason instead of vanishing.
//
// Delivery semantics are at-least-once. Exactly-once execution is
// impossible when workers can crash after doing work but before
// acknowledging it; fencing plus idempotent handlers is the honest
// substitute. See the README for the full discussion.
package fairqueue

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"time"
)

// Errors returned by Queue implementations. Test them with errors.Is.
var (
	// ErrNoJob is returned by Claim when nothing is currently claimable.
	ErrNoJob = errors.New("fairqueue: no job available")
	// ErrStaleFencingToken is returned when a worker tries to Ack, Nack,
	// or heartbeat a job with a token that is no longer current: the job
	// was reclaimed by another worker, already finished, or never leased
	// to this worker.
	ErrStaleFencingToken = errors.New("fairqueue: stale fencing token")
	// ErrLeaseExpired is returned (wrapped together with
	// ErrStaleFencingToken) when the caller's lease has already expired,
	// even if no other worker has reclaimed the job yet.
	ErrLeaseExpired = errors.New("fairqueue: lease expired")
	// ErrJobNotFound is returned when a token references an unknown job.
	ErrJobNotFound = errors.New("fairqueue: job not found")
	// ErrDuplicateJob is returned when enqueuing an ID that already exists.
	ErrDuplicateJob = errors.New("fairqueue: duplicate job ID")
	// ErrInvalidJob is returned for jobs or arguments that fail validation.
	ErrInvalidJob = errors.New("fairqueue: invalid job")
)

// Status is the lifecycle state of a job.
type Status string

const (
	StatusPending Status = "pending"
	StatusLeased  Status = "leased"
	StatusDone    Status = "done"
	StatusDead    Status = "dead"
)

// Dead-letter reasons recorded in DeadLetter.Reason.
const (
	ReasonDeadlineExceeded = "deadline_exceeded"
	ReasonMaxAttempts      = "max_attempts"
	ReasonNacked           = "nacked_without_retry"
)

// Job is a unit of work. The caller sets ID (optional), Tenant, Cost,
// Priority, Deadline, Payload, and optionally MaxAttempts. The queue fills
// in Attempts, EnqueuedAt, VirtualFinish, Seq, and Status.
type Job struct {
	// ID uniquely identifies the job. If empty on Enqueue, the queue
	// generates one.
	ID string
	// Tenant is the fairness domain: WFQ shares service between tenants.
	// Required.
	Tenant string
	// Cost is the expected cost of the job in abstract units (seconds of
	// work, credits, megabytes — the queue only needs relative values).
	// Fairness is weighted by cost, so a tenant running expensive jobs
	// consumes its share faster than one running cheap jobs. Zero means
	// the default cost of 1.
	Cost float64
	// Priority nudges ordering: higher runs earlier. Each priority point
	// subtracts Config.PriorityScale virtual-time units from the job's
	// score. Priority is a nudge, not a preemption mechanism; aging
	// eventually overrides it.
	Priority int
	// Deadline, if set, is the last moment the job may start. A job still
	// waiting after its deadline is dead-lettered with
	// ReasonDeadlineExceeded instead of running late. A job already
	// running when its deadline passes may still Ack normally.
	Deadline time.Time
	// Payload is opaque caller data. The queue copies it on enqueue and
	// on claim.
	Payload []byte
	// Attempts counts how many times the job has been claimed. Set by the
	// queue.
	Attempts int
	// MaxAttempts caps claims before the job is dead-lettered. Zero uses
	// Config.MaxAttempts.
	MaxAttempts int
	// EnqueuedAt is when the queue accepted the job.
	EnqueuedAt time.Time
	// VirtualFinish is the WFQ virtual finish time assigned at enqueue:
	// max(tenant tail, system virtual time) + Cost/tenantWeight. Lower
	// runs earlier, subject to priority and aging adjustments.
	VirtualFinish float64
	// Seq is a monotonic enqueue sequence number used as the final
	// tie-breaker, which keeps ordering deterministic.
	Seq uint64
	// Status is the job's current lifecycle state.
	Status Status
}

// FencingToken proves ownership of a lease. Claim returns one; Ack, Nack,
// and Heartbeat require it. The token value increases on every claim of
// the same job, so any token from an earlier claim is stale.
type FencingToken struct {
	JobID string
	Value uint64
}

func (t FencingToken) String() string {
	return fmt.Sprintf("%s#%d", t.JobID, t.Value)
}

// DeadLetter records a job that will never run again, and why.
type DeadLetter struct {
	Job    Job
	Reason string
	At     time.Time
}

// Stats counts jobs by status.
type Stats struct {
	Pending int
	Leased  int
	Done    int
	Dead    int
}

// Config controls fairness and retry behaviour. The zero value is usable:
// call Normalized (the constructors do) to fill in defaults.
type Config struct {
	// TenantWeights maps tenant name to its WFQ weight. A tenant with
	// weight 2 receives twice the service of a weight-1 tenant when both
	// are backlogged. Tenants not listed use DefaultWeight.
	TenantWeights map[string]float64
	// DefaultWeight applies to tenants without an explicit weight.
	// Zero means 1.
	DefaultWeight float64
	// PriorityScale is how many virtual-time units one priority point is
	// worth. Zero means 1.
	PriorityScale float64
	// AgingRate is how many virtual-time units of score a job gains per
	// second of waiting. Zero means the default of 0.01; set
	// DisableAging to turn aging off entirely.
	AgingRate float64
	// DisableAging turns off priority aging (not recommended: without it
	// a steady stream of high-priority jobs can starve low-priority ones
	// indefinitely).
	DisableAging bool
	// MaxAttempts is the default claim cap before dead-lettering.
	// Zero means 5.
	MaxAttempts int
	// Clock supplies the current time. Nil means time.Now. Tests inject
	// a fake clock; the Postgres store ignores it and uses the database
	// clock so all workers agree on lease expiry.
	Clock func() time.Time
}

// DefaultConfig returns the documented defaults.
func DefaultConfig() Config {
	return Config{}.Normalized()
}

// Normalized returns a copy of the config with defaults applied.
func (c Config) Normalized() Config {
	if c.DefaultWeight <= 0 {
		c.DefaultWeight = 1
	}
	if c.PriorityScale == 0 {
		c.PriorityScale = 1
	}
	if c.AgingRate == 0 && !c.DisableAging {
		c.AgingRate = 0.01
	}
	if c.DisableAging {
		c.AgingRate = 0
	}
	if c.MaxAttempts <= 0 {
		c.MaxAttempts = 5
	}
	if c.Clock == nil {
		c.Clock = time.Now
	}
	return c
}

// WeightFor returns the WFQ weight of a tenant.
func (c Config) WeightFor(tenant string) float64 {
	if w, ok := c.TenantWeights[tenant]; ok && w > 0 {
		return w
	}
	if c.DefaultWeight > 0 {
		return c.DefaultWeight
	}
	return 1
}

// Validate reports configuration errors that would silently break
// fairness, such as non-positive tenant weights.
func (c Config) Validate() error {
	for tenant, w := range c.TenantWeights {
		if tenant == "" {
			return fmt.Errorf("%w: empty tenant name in weights", ErrInvalidJob)
		}
		if w <= 0 {
			return fmt.Errorf("%w: weight for tenant %q must be positive, got %v", ErrInvalidJob, tenant, w)
		}
	}
	if c.AgingRate < 0 {
		return fmt.Errorf("%w: aging rate must not be negative", ErrInvalidJob)
	}
	return nil
}

// Queue is the interface implemented by the in-memory queue and by the
// Postgres store in the postgres subpackage.
type Queue interface {
	// Enqueue accepts a job and returns it with queue-assigned fields
	// filled in.
	Enqueue(ctx context.Context, job Job) (Job, error)
	// Claim atomically leases the fairest available job to workerID for
	// leaseDuration and returns it with its fencing token. It returns
	// ErrNoJob when nothing is claimable. Claim never blocks; callers
	// poll or wait on their own notification mechanism.
	Claim(ctx context.Context, workerID string, leaseDuration time.Duration) (Job, FencingToken, error)
	// Ack marks the job done. It fails with ErrStaleFencingToken if the
	// token is no longer current.
	Ack(ctx context.Context, token FencingToken) error
	// Nack releases the job. With retry=true the job becomes claimable
	// again (unless it exhausted MaxAttempts or passed its deadline, in
	// which case it is dead-lettered). With retry=false it is
	// dead-lettered immediately.
	Nack(ctx context.Context, token FencingToken, retry bool) error
	// Heartbeat extends the lease to now+extendBy and returns the new
	// expiry. Long-running workers should heartbeat well before expiry.
	Heartbeat(ctx context.Context, token FencingToken, extendBy time.Duration) (time.Time, error)
	// DeadLetters returns jobs that will never run again, with reasons.
	DeadLetters(ctx context.Context) ([]DeadLetter, error)
}

// NewID returns a random job ID. Stores use it when the caller leaves
// Job.ID empty.
func NewID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		// crypto/rand failing is effectively impossible on supported
		// platforms; fall back to a timestamp so enqueue still works.
		return fmt.Sprintf("job-%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(b[:])
}

// ValidateJob checks caller-supplied fields and applies per-job defaults
// (cost, max attempts). It returns the job to store.
func ValidateJob(job Job, cfg Config) (Job, error) {
	if job.Tenant == "" {
		return job, fmt.Errorf("%w: tenant is required", ErrInvalidJob)
	}
	if job.Cost < 0 {
		return job, fmt.Errorf("%w: cost must not be negative, got %v", ErrInvalidJob, job.Cost)
	}
	if job.Cost == 0 {
		job.Cost = 1
	}
	if job.MaxAttempts < 0 {
		return job, fmt.Errorf("%w: max attempts must not be negative", ErrInvalidJob)
	}
	if job.MaxAttempts == 0 {
		job.MaxAttempts = cfg.MaxAttempts
	}
	if job.ID == "" {
		job.ID = NewID()
	}
	return job, nil
}
