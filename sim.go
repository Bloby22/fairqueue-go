package fairqueue

import (
	"context"
	"fmt"
	"sort"
	"time"
)

// SimConfig describes the skewed-load simulation: tenant A dumps a huge
// backlog, then tenant B arrives with a small one. A single worker drains
// the queue; processing a job takes Cost time units. The simulation is
// fully deterministic (fixed costs, fixed clock, sequence tie-breaks), so
// repeated runs produce identical numbers.
type SimConfig struct {
	TenantAJobs int
	TenantBJobs int
	CostA       float64
	CostB       float64
	WeightA     float64
	WeightB     float64
}

// DefaultSimConfig is the headline scenario: A enqueues 10,000 jobs of
// cost 10, then B enqueues 100 jobs of cost 10, equal weights.
func DefaultSimConfig() SimConfig {
	return SimConfig{
		TenantAJobs: 10000,
		TenantBJobs: 100,
		CostA:       10,
		CostB:       10,
		WeightA:     1,
		WeightB:     1,
	}
}

// SimResult summarises one simulated drain. Positions are 1-based
// completion positions in the overall order; waits are start times in
// cost units (how long B's jobs sat before a worker picked them up).
type SimResult struct {
	Method string
	// JainIndex is Jain's fairness index over weight-normalised service
	// received during the contention period: from the start until B's
	// last job completes, while both tenants are backlogged. Measuring
	// only while both tenants actually want service is what makes the
	// index meaningful; after B finishes, A legitimately gets everything.
	JainIndex     float64
	BMeanPosition float64
	BLastPosition int
	BP95Wait      float64
	BMeanWait     float64
	// BDoneAt is the simulated time at which B's last job completes.
	BDoneAt float64
	// Makespan is the simulated time to drain everything.
	Makespan float64
}

type simJob struct {
	tenant string
	cost   float64
}

// RunSimulation drains the same workload with a plain FIFO queue and with
// a MemoryQueue, and reports both. The fair run goes through the real
// Enqueue/Claim/Ack path, so it measures the shipped ordering logic, not
// a reimplementation of it.
func RunSimulation(cfg SimConfig) (fifo, fair SimResult, err error) {
	if cfg.TenantAJobs <= 0 || cfg.TenantBJobs <= 0 || cfg.CostA <= 0 || cfg.CostB <= 0 {
		return fifo, fair, fmt.Errorf("%w: simulation needs positive job counts and costs", ErrInvalidJob)
	}
	if cfg.WeightA <= 0 {
		cfg.WeightA = 1
	}
	if cfg.WeightB <= 0 {
		cfg.WeightB = 1
	}

	jobs := make([]simJob, 0, cfg.TenantAJobs+cfg.TenantBJobs)
	for i := 0; i < cfg.TenantAJobs; i++ {
		jobs = append(jobs, simJob{tenant: "A", cost: cfg.CostA})
	}
	for i := 0; i < cfg.TenantBJobs; i++ {
		jobs = append(jobs, simJob{tenant: "B", cost: cfg.CostB})
	}

	fifo = summarise("FIFO", cfg, jobs)

	// Fair run: fixed clock so aging does not distort the comparison;
	// every job is enqueued at the same instant anyway.
	epoch := time.Unix(0, 0)
	q := NewMemoryQueue(Config{
		TenantWeights: map[string]float64{"A": cfg.WeightA, "B": cfg.WeightB},
		Clock:         func() time.Time { return epoch },
	})
	ctx := context.Background()
	for i, j := range jobs {
		if _, err := q.Enqueue(ctx, Job{
			ID: fmt.Sprintf("job-%06d", i), Tenant: j.tenant, Cost: j.cost,
		}); err != nil {
			return fifo, fair, err
		}
	}
	order := make([]simJob, 0, len(jobs))
	for {
		job, token, err := q.Claim(ctx, "sim-worker", time.Hour)
		if err == ErrNoJob {
			break
		}
		if err != nil {
			return fifo, fair, err
		}
		if err := q.Ack(ctx, token); err != nil {
			return fifo, fair, err
		}
		order = append(order, simJob{tenant: job.Tenant, cost: job.Cost})
	}
	fair = summarise("fairqueue", cfg, order)
	return fifo, fair, nil
}

// summarise computes B's completion statistics and the Jain index for one
// completion order.
func summarise(method string, cfg SimConfig, order []simJob) SimResult {
	var serviceA, serviceB float64
	bSeen := 0
	for _, j := range order {
		if j.tenant == "A" {
			serviceA += j.cost
		} else {
			serviceB += j.cost
			bSeen++
		}
		if bSeen == cfg.TenantBJobs {
			break // contention period ends when B is done
		}
	}

	res := SimResult{
		Method:    method,
		JainIndex: JainIndex([]float64{serviceA / cfg.WeightA, serviceB / cfg.WeightB}),
	}
	var clock float64
	var waits []float64
	var positionSum int
	for i, j := range order {
		if j.tenant == "B" {
			waits = append(waits, clock)
			positionSum += i + 1
			res.BLastPosition = i + 1
			res.BDoneAt = clock + j.cost
		}
		clock += j.cost
	}
	res.Makespan = clock
	if len(waits) > 0 {
		res.BMeanPosition = float64(positionSum) / float64(len(waits))
		var waitSum float64
		for _, w := range waits {
			waitSum += w
		}
		res.BMeanWait = waitSum / float64(len(waits))
		sorted := append([]float64(nil), waits...)
		sort.Float64s(sorted)
		idx := int(0.95*float64(len(sorted)) + 0.999999) // ceil
		if idx < 1 {
			idx = 1
		}
		if idx > len(sorted) {
			idx = len(sorted)
		}
		res.BP95Wait = sorted[idx-1]
	}
	return res
}
