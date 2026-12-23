// Package scheduler decides which pending job goes on which node. It is pure:
// it reads a cluster snapshot and returns placements, and the caller applies
// them (re-validated atomically by cluster.State.AssignJob).
package scheduler

import (
	"github.com/aarshparashar/project-1-gpu-aware-kubernetes-cluster/internal/cluster"
)

type Placement struct {
	JobID  string
	NodeID string
}

// Plan returns placements for as many pending jobs as fit.
//
// Ordering: highest priority first; among equal priority, the tenant with the
// fewest GPUs currently allocated goes first (fair share, recomputed after
// every placement so one tenant cannot drain the queue); then oldest first.
// A job that cannot be placed is skipped, so smaller jobs can backfill.
//
// Placement: among healthy nodes of the right GPU type with enough free GPUs
// and memory, pick the one left with the fewest free GPUs (best-fit bin
// packing) to keep large contiguous capacity available for big jobs.
func Plan(snap cluster.Snapshot) []Placement {
	nodes := make([]cluster.Node, len(snap.Nodes))
	copy(nodes, snap.Nodes)
	usage := make(map[string]int, len(snap.Usage))
	for t, u := range snap.Usage {
		usage[t] = u
	}
	remaining := make([]cluster.Job, len(snap.Pending))
	copy(remaining, snap.Pending)

	var placements []Placement
	for len(remaining) > 0 {
		best := 0
		for i := 1; i < len(remaining); i++ {
			if before(remaining[i], remaining[best], usage) {
				best = i
			}
		}
		job := remaining[best]
		remaining = append(remaining[:best], remaining[best+1:]...)

		if quota, ok := snap.Quotas[job.Tenant]; ok && usage[job.Tenant]+job.GPUReq > quota {
			continue
		}
		idx := pickNode(job, nodes)
		if idx < 0 {
			continue
		}
		nodes[idx].GPUUsed += job.GPUReq
		nodes[idx].MemoryUsed += job.MemoryReq
		usage[job.Tenant] += job.GPUReq
		placements = append(placements, Placement{JobID: job.ID, NodeID: nodes[idx].ID})
	}
	return placements
}

func before(a, b cluster.Job, usage map[string]int) bool {
	if a.Priority != b.Priority {
		return a.Priority > b.Priority
	}
	if ua, ub := usage[a.Tenant], usage[b.Tenant]; ua != ub {
		return ua < ub
	}
	if !a.SubmittedAt.Equal(b.SubmittedAt) {
		return a.SubmittedAt.Before(b.SubmittedAt)
	}
	return a.ID < b.ID
}

func pickNode(job cluster.Job, nodes []cluster.Node) int {
	best := -1
	for i, n := range nodes {
		if !n.Healthy {
			continue
		}
		if job.GPUType != "" && job.GPUType != n.GPUType {
			continue
		}
		if n.FreeGPU() < job.GPUReq || n.FreeMemory() < job.MemoryReq {
			continue
		}
		if best < 0 || tighter(n, nodes[best], job) {
			best = i
		}
	}
	return best
}

func tighter(a, b cluster.Node, job cluster.Job) bool {
	ra, rb := a.FreeGPU()-job.GPUReq, b.FreeGPU()-job.GPUReq
	if ra != rb {
		return ra < rb
	}
	ma, mb := a.FreeMemory()-job.MemoryReq, b.FreeMemory()-job.MemoryReq
	if ma != mb {
		return ma < mb
	}
	return a.ID < b.ID
}
