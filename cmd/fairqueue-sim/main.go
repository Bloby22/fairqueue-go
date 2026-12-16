// Command fairqueue-sim runs the skewed-tenant simulation: tenant A
// dumps a huge backlog, tenant B arrives afterwards with a small one,
// and a single worker drains the queue under FIFO and under fairqueue.
package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/Bloby22/fairqueue-go"
)

func main() {
	def := fairqueue.DefaultSimConfig()
	aJobs := flag.Int("a-jobs", def.TenantAJobs, "jobs enqueued by tenant A")
	bJobs := flag.Int("b-jobs", def.TenantBJobs, "jobs enqueued by tenant B")
	costA := flag.Float64("cost-a", def.CostA, "cost of each tenant A job")
	costB := flag.Float64("cost-b", def.CostB, "cost of each tenant B job")
	weightA := flag.Float64("weight-a", def.WeightA, "WFQ weight of tenant A")
	weightB := flag.Float64("weight-b", def.WeightB, "WFQ weight of tenant B")
	flag.Parse()

	cfg := fairqueue.SimConfig{
		TenantAJobs: *aJobs, TenantBJobs: *bJobs,
		CostA: *costA, CostB: *costB,
		WeightA: *weightA, WeightB: *weightB,
	}
	fifo, fair, err := fairqueue.RunSimulation(cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	fmt.Printf("Scenario: tenant A enqueues %d jobs (cost %g, weight %g), then tenant B enqueues %d jobs (cost %g, weight %g). One worker.\n\n",
		cfg.TenantAJobs, cfg.CostA, cfg.WeightA, cfg.TenantBJobs, cfg.CostB, cfg.WeightB)
	fmt.Printf("%-12s %14s %16s %14s %14s %14s\n",
		"method", "Jain index", "B mean position", "B last pos", "B p95 wait", "B done at")
	for _, r := range []fairqueue.SimResult{fifo, fair} {
		fmt.Printf("%-12s %14.4f %16.1f %14d %14.0f %14.0f\n",
			r.Method, r.JainIndex, r.BMeanPosition, r.BLastPosition, r.BP95Wait, r.BDoneAt)
	}
	fmt.Println("\nJain index: weight-normalised service during the contention period (until B finishes, while both tenants are backlogged). 1.0 = perfectly fair, ~0.5 = one tenant got nearly everything.")
	fmt.Printf("Waits and times are in cost units. Total makespan is %.0f under both: fairness reorders work, it does not create capacity.\n", fifo.Makespan)
}
