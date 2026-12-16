package fairqueue

import (
	"container/heap"
	"context"
	"fmt"
	"sync"
	"time"
)

// entry is the in-memory record for one job. All fields are guarded by
// MemoryQueue.mu; a job is only ever handed out as a copy.
type entry struct {
	job         Job
	leaseOwner  string
	leaseExpiry time.Time
	fencing     uint64
	// readyKey is the static claim-ordering key. The claim-time score is
	//
	//	virtualFinish - priority*scale - (now-enqueuedAt)*agingRate
	//
	// The -now*agingRate term is common to every waiting job, so ordering
	// by score is identical to ordering by the static key
	//
	//	virtualFinish - priority*scale + enqueuedAt*agingRate
	//
	// which never changes after enqueue. That is what allows a heap:
	// aging improves every job's score at the same rate, so relative
	// order is fixed even though absolute scores drift. (A job enqueued
	// later starts with less aging bonus, which the enqueuedAt term
	// captures exactly.)
	readyKey float64
}

// readyHeap orders pending jobs by readyKey, then virtual finish, then
// enqueue sequence. Entries are removed lazily: a popped entry whose
// status is no longer pending is discarded.
type readyHeap []*entry

func (h readyHeap) Len() int { return len(h) }
func (h readyHeap) Less(i, j int) bool {
	a, b := h[i], h[j]
	if a.readyKey != b.readyKey {
		return a.readyKey < b.readyKey
	}
	if a.job.VirtualFinish != b.job.VirtualFinish {
		return a.job.VirtualFinish < b.job.VirtualFinish
	}
	return a.job.Seq < b.job.Seq
}
func (h readyHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *readyHeap) Push(x any)   { *h = append(*h, x.(*entry)) }
func (h *readyHeap) Pop() any {
	old := *h
	e := old[len(old)-1]
	old[len(old)-1] = nil
	*h = old[:len(old)-1]
	return e
}

// timedHeap orders entries by a timestamp (lease expiry or deadline).
// Stale entries (superseded heartbeats, finished jobs) are recognised
// and discarded when popped.
type timedItem struct {
	e  *entry
	at time.Time
}
type timedHeap []timedItem

func (h timedHeap) Len() int           { return len(h) }
func (h timedHeap) Less(i, j int) bool { return h[i].at.Before(h[j].at) }
func (h timedHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *timedHeap) Push(x any)        { *h = append(*h, x.(timedItem)) }
func (h *timedHeap) Pop() any {
	old := *h
	item := old[len(old)-1]
	*h = old[:len(old)-1]
	return item
}

// MemoryQueue is a mutex-protected in-memory Queue. It is a complete
// implementation, not a stub: the simulation and the chaos tests run
// against it, and it is suitable for single-process use and for tests of
// worker code. Claim is O(log n) via the ready heap; use the Postgres
// store for multi-process queues.
//
// The crucial property is that selection and leasing happen atomically
// under one lock. Fair selection without atomic claiming is where naive
// implementations produce duplicates: two workers both compute "the
// fairest job is X" and both run it. The Postgres store gets the same
// atomicity from SELECT ... FOR UPDATE SKIP LOCKED.
type MemoryQueue struct {
	mu         sync.Mutex
	cfg        Config
	jobs       map[string]*entry
	order      []*entry // every job ever enqueued, for Stats
	ready      readyHeap
	leases     timedHeap // by lease expiry
	deadlines  timedHeap // by job deadline
	tenantTail map[string]float64
	// systemVT is the virtual finish of the most recently claimed job,
	// monotonic. New jobs start no earlier than this in virtual time.
	systemVT float64
	seq      uint64
	dead     []DeadLetter
}

var _ Queue = (*MemoryQueue)(nil)

// NewMemoryQueue creates an in-memory queue. It panics on invalid config
// (see Config.Validate) because a silently mis-weighted queue is worse
// than a loud startup failure; use NewMemoryQueueE to handle the error.
func NewMemoryQueue(cfg Config) *MemoryQueue {
	q, err := NewMemoryQueueE(cfg)
	if err != nil {
		panic(err)
	}
	return q
}

// NewMemoryQueueE is NewMemoryQueue with an error return.
func NewMemoryQueueE(cfg Config) (*MemoryQueue, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &MemoryQueue{
		cfg:        cfg.Normalized(),
		jobs:       make(map[string]*entry),
		tenantTail: make(map[string]float64),
	}, nil
}

// SetTenantWeight changes a tenant's weight for jobs enqueued afterwards.
// Already-enqueued jobs keep the virtual finish they were assigned.
func (q *MemoryQueue) SetTenantWeight(tenant string, weight float64) error {
	if tenant == "" || weight <= 0 {
		return fmt.Errorf("%w: tenant and positive weight required", ErrInvalidJob)
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.cfg.TenantWeights == nil {
		q.cfg.TenantWeights = make(map[string]float64)
	}
	q.cfg.TenantWeights[tenant] = weight
	return nil
}

func (q *MemoryQueue) Enqueue(ctx context.Context, job Job) (Job, error) {
	if err := ctx.Err(); err != nil {
		return Job{}, err
	}
	q.mu.Lock()
	defer q.mu.Unlock()

	job, err := ValidateJob(job, q.cfg)
	if err != nil {
		return Job{}, err
	}
	if _, exists := q.jobs[job.ID]; exists {
		return Job{}, fmt.Errorf("%w: %s", ErrDuplicateJob, job.ID)
	}
	weight := q.cfg.WeightFor(job.Tenant)
	job.VirtualFinish = VirtualFinish(q.tenantTail[job.Tenant], q.systemVT, job.Cost, weight)
	q.tenantTail[job.Tenant] = job.VirtualFinish
	q.seq++
	job.Seq = q.seq
	job.EnqueuedAt = q.cfg.Clock()
	job.Attempts = 0
	job.Status = StatusPending
	job.Payload = append([]byte(nil), job.Payload...)

	e := &entry{job: job}
	e.readyKey = job.VirtualFinish - float64(job.Priority)*q.cfg.PriorityScale +
		float64(job.EnqueuedAt.UnixNano())/1e9*q.cfg.AgingRate
	q.jobs[job.ID] = e
	q.order = append(q.order, e)
	heap.Push(&q.ready, e)
	if !job.Deadline.IsZero() {
		heap.Push(&q.deadlines, timedItem{e: e, at: job.Deadline})
	}
	return copyJob(job), nil
}

func (q *MemoryQueue) Claim(ctx context.Context, workerID string, leaseDuration time.Duration) (Job, FencingToken, error) {
	if err := ctx.Err(); err != nil {
		return Job{}, FencingToken{}, err
	}
	if workerID == "" {
		return Job{}, FencingToken{}, fmt.Errorf("%w: worker ID is required", ErrInvalidJob)
	}
	if leaseDuration <= 0 {
		return Job{}, FencingToken{}, fmt.Errorf("%w: lease duration must be positive", ErrInvalidJob)
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	now := q.cfg.Clock()

	q.reclaimExpiredLeasesLocked(now)
	q.sweepDeadlinesLocked(now)

	for q.ready.Len() > 0 {
		e := heap.Pop(&q.ready).(*entry)
		if e.job.Status != StatusPending {
			continue // stale heap entry (dead-lettered while waiting)
		}
		e.fencing++
		e.job.Attempts++
		e.job.Status = StatusLeased
		e.leaseOwner = workerID
		e.leaseExpiry = now.Add(leaseDuration)
		heap.Push(&q.leases, timedItem{e: e, at: e.leaseExpiry})
		if e.job.VirtualFinish > q.systemVT {
			q.systemVT = e.job.VirtualFinish
		}
		return copyJob(e.job), FencingToken{JobID: e.job.ID, Value: e.fencing}, nil
	}
	return Job{}, FencingToken{}, ErrNoJob
}

// reclaimExpiredLeasesLocked returns jobs whose lease expired to the
// ready heap — their worker is presumed dead or stuck — or dead-letters
// them if they exhausted their attempts or passed their deadline. A job
// still inside a valid lease is never touched, even past its deadline:
// the deadline governs starting, not finishing.
func (q *MemoryQueue) reclaimExpiredLeasesLocked(now time.Time) {
	for q.leases.Len() > 0 && !q.leases[0].at.After(now) {
		item := heap.Pop(&q.leases).(timedItem)
		e := item.e
		if e.job.Status != StatusLeased || !e.leaseExpiry.Equal(item.at) {
			continue // stale: acked, nacked, or heartbeat extended it
		}
		switch {
		case !e.job.Deadline.IsZero() && now.After(e.job.Deadline):
			q.deadLetterLocked(e, ReasonDeadlineExceeded, now)
		case e.job.Attempts >= e.job.MaxAttempts:
			q.deadLetterLocked(e, ReasonMaxAttempts, now)
		default:
			e.job.Status = StatusPending
			e.leaseOwner = ""
			e.leaseExpiry = time.Time{}
			heap.Push(&q.ready, e)
		}
	}
}

// sweepDeadlinesLocked dead-letters pending jobs past their deadline.
// Leased jobs are skipped here; if their lease later expires or they are
// nacked, those paths apply the deadline check.
func (q *MemoryQueue) sweepDeadlinesLocked(now time.Time) {
	for q.deadlines.Len() > 0 && q.deadlines[0].at.Before(now) {
		item := heap.Pop(&q.deadlines).(timedItem)
		if item.e.job.Status == StatusPending {
			q.deadLetterLocked(item.e, ReasonDeadlineExceeded, now)
		}
	}
}

func (q *MemoryQueue) deadLetterLocked(e *entry, reason string, now time.Time) {
	e.job.Status = StatusDead
	e.leaseOwner = ""
	e.leaseExpiry = time.Time{}
	q.dead = append(q.dead, DeadLetter{Job: copyJob(e.job), Reason: reason, At: now})
}

// lookupLocked resolves a fencing token to its entry, enforcing fencing:
// the job must exist, be leased, carry exactly this token, and still be
// inside its lease. Any mismatch is a stale-token error, never a silent
// success.
func (q *MemoryQueue) lookupLocked(token FencingToken) (*entry, error) {
	e, ok := q.jobs[token.JobID]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrJobNotFound, token.JobID)
	}
	if e.job.Status != StatusLeased || e.fencing != token.Value {
		return nil, fmt.Errorf("%w: %s (job is %s, current token %d)",
			ErrStaleFencingToken, token, e.job.Status, e.fencing)
	}
	if !e.leaseExpiry.After(q.cfg.Clock()) {
		return nil, fmt.Errorf("%w: %w: %s", ErrStaleFencingToken, ErrLeaseExpired, token)
	}
	return e, nil
}

func (q *MemoryQueue) Ack(ctx context.Context, token FencingToken) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	e, err := q.lookupLocked(token)
	if err != nil {
		return err
	}
	e.job.Status = StatusDone
	e.leaseOwner = ""
	e.leaseExpiry = time.Time{}
	return nil
}

func (q *MemoryQueue) Nack(ctx context.Context, token FencingToken, retry bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	e, err := q.lookupLocked(token)
	if err != nil {
		return err
	}
	now := q.cfg.Clock()
	switch {
	case !retry:
		q.deadLetterLocked(e, ReasonNacked, now)
	case e.job.Attempts >= e.job.MaxAttempts:
		q.deadLetterLocked(e, ReasonMaxAttempts, now)
	case !e.job.Deadline.IsZero() && now.After(e.job.Deadline):
		q.deadLetterLocked(e, ReasonDeadlineExceeded, now)
	default:
		// Keep the original virtual finish and ready key: a retried job
		// keeps its place in virtual time instead of going to the back
		// of its tenant's queue. The fencing token is kept too; the next
		// claim increments it, which is what makes this worker's token
		// stale.
		e.job.Status = StatusPending
		e.leaseOwner = ""
		e.leaseExpiry = time.Time{}
		heap.Push(&q.ready, e)
		// Its deadline-heap entry may already have been swept while it
		// was leased, so re-register it.
		if !e.job.Deadline.IsZero() {
			heap.Push(&q.deadlines, timedItem{e: e, at: e.job.Deadline})
		}
	}
	return nil
}

func (q *MemoryQueue) Heartbeat(ctx context.Context, token FencingToken, extendBy time.Duration) (time.Time, error) {
	if err := ctx.Err(); err != nil {
		return time.Time{}, err
	}
	if extendBy <= 0 {
		return time.Time{}, fmt.Errorf("%w: heartbeat extension must be positive", ErrInvalidJob)
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	e, err := q.lookupLocked(token)
	if err != nil {
		return time.Time{}, err
	}
	e.leaseExpiry = q.cfg.Clock().Add(extendBy)
	heap.Push(&q.leases, timedItem{e: e, at: e.leaseExpiry})
	return e.leaseExpiry, nil
}

// ExtendLease is an alias for Heartbeat.
func (q *MemoryQueue) ExtendLease(ctx context.Context, token FencingToken, extendBy time.Duration) (time.Time, error) {
	return q.Heartbeat(ctx, token, extendBy)
}

func (q *MemoryQueue) DeadLetters(ctx context.Context) ([]DeadLetter, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	out := make([]DeadLetter, len(q.dead))
	for i, d := range q.dead {
		out[i] = DeadLetter{Job: copyJob(d.Job), Reason: d.Reason, At: d.At}
	}
	return out, nil
}

// Stats counts jobs by status. Note that expired leases still count as
// leased until the next Claim reclaims them.
func (q *MemoryQueue) Stats() Stats {
	q.mu.Lock()
	defer q.mu.Unlock()
	var s Stats
	for _, e := range q.order {
		switch e.job.Status {
		case StatusPending:
			s.Pending++
		case StatusLeased:
			s.Leased++
		case StatusDone:
			s.Done++
		case StatusDead:
			s.Dead++
		}
	}
	return s
}

func copyJob(j Job) Job {
	j.Payload = append([]byte(nil), j.Payload...)
	return j
}
