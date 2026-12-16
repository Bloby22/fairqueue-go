package fairqueue

import "time"

// VirtualFinish computes the WFQ virtual finish time of a job.
//
// start is max(tenantTail, systemVirtualTime): tenantTail is the virtual
// finish of the tenant's previously enqueued job, so a tenant's own jobs
// queue behind each other in virtual time proportionally to their cost;
// systemVirtualTime is the virtual finish of the most recently claimed
// job, so a tenant that was idle cannot bank unbounded credit and then
// monopolise the queue with a burst. The job then occupies
// cost/weight virtual-time units: expensive jobs and low-weight tenants
// advance virtual time faster, which is exactly the fairness accounting.
func VirtualFinish(tenantTail, systemVirtualTime, cost, weight float64) float64 {
	if weight <= 0 {
		weight = 1
	}
	start := tenantTail
	if systemVirtualTime > start {
		start = systemVirtualTime
	}
	return start + cost/weight
}

// Score is the effective ordering key at claim time: lower runs earlier.
// It starts from the virtual finish time and subtracts the priority nudge
// and the aging bonus earned by waiting. Aging is what guarantees that a
// low-priority job eventually overtakes fresh high-priority arrivals:
// their bonus is near zero while the waiting job's keeps growing.
func Score(job Job, now time.Time, cfg Config) float64 {
	score := job.VirtualFinish - float64(job.Priority)*cfg.PriorityScale
	if cfg.AgingRate > 0 && !job.EnqueuedAt.IsZero() {
		if age := now.Sub(job.EnqueuedAt).Seconds(); age > 0 {
			score -= age * cfg.AgingRate
		}
	}
	return score
}

// JainIndex computes Jain's fairness index over per-tenant service
// amounts (already normalised by tenant weight by the caller):
//
//	(sum x)^2 / (n * sum x^2)
//
// It ranges from 1/n (one tenant got everything) to 1 (perfectly equal
// shares). An empty slice returns 0; all-zero service returns 1 because
// the shares are trivially equal.
func JainIndex(service []float64) float64 {
	n := len(service)
	if n == 0 {
		return 0
	}
	var sum, sumSq float64
	for _, x := range service {
		sum += x
		sumSq += x * x
	}
	if sumSq == 0 {
		return 1
	}
	return (sum * sum) / (float64(n) * sumSq)
}
