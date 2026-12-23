package scheduler

import (
	"testing"
	"time"

	"github.com/aarshparashar/project-1-gpu-aware-kubernetes-cluster/internal/cluster"
)

var t0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func node(id, gpuType string, capacity, used, mem int) cluster.Node {
	return cluster.Node{ID: id, GPUType: gpuType, GPUCapacity: capacity, GPUUsed: used, MemoryCapacity: mem, Healthy: true}
}

func job(id, tenant string, prio, gpus int, age int) cluster.Job {
	return cluster.Job{ID: id, Tenant: tenant, Priority: prio, GPUReq: gpus, SubmittedAt: t0.Add(time.Duration(age) * time.Second)}
}

func placed(ps []Placement) map[string]string {
	m := map[string]string{}
	for _, p := range ps {
		m[p.JobID] = p.NodeID
	}
	return m
}

func TestPlanPriorityWinsScarceCapacity(t *testing.T) {
	snap := cluster.Snapshot{
		Nodes:   []cluster.Node{node("n1", "a100", 1, 0, 80)},
		Pending: []cluster.Job{job("low", "a", 1, 1, 0), job("high", "b", 10, 1, 5)},
		Usage:   map[string]int{},
		Quotas:  map[string]int{"a": 8, "b": 8},
	}
	got := placed(Plan(snap))
	if got["high"] != "n1" || len(got) != 1 {
		t.Fatalf("expected only high-priority job placed on n1, got %v", got)
	}
}

func TestPlanFairShareAcrossTenants(t *testing.T) {
	snap := cluster.Snapshot{
		Nodes: []cluster.Node{node("n1", "a100", 2, 0, 80)},
		Pending: []cluster.Job{
			job("a1", "a", 5, 1, 0), job("a2", "a", 5, 1, 1), job("b1", "b", 5, 1, 2),
		},
		Usage:  map[string]int{},
		Quotas: map[string]int{"a": 8, "b": 8},
	}
	got := placed(Plan(snap))
	if _, ok := got["a1"]; !ok {
		t.Fatalf("oldest job should go first: %v", got)
	}
	if _, ok := got["b1"]; !ok {
		t.Fatalf("tenant b should get the second GPU ahead of a's second job: %v", got)
	}
	if _, ok := got["a2"]; ok {
		t.Fatalf("a2 must wait: %v", got)
	}
}

func TestPlanRespectsQuota(t *testing.T) {
	snap := cluster.Snapshot{
		Nodes:   []cluster.Node{node("n1", "a100", 8, 0, 640)},
		Pending: []cluster.Job{job("j1", "a", 1, 2, 0), job("j2", "a", 1, 2, 1)},
		Usage:   map[string]int{"a": 1},
		Quotas:  map[string]int{"a": 4},
	}
	got := placed(Plan(snap))
	if len(got) != 1 || got["j1"] != "n1" {
		t.Fatalf("quota 4 with 1 used allows exactly one 2-GPU job, got %v", got)
	}
}

func TestPlanGPUTypeMemoryAndHealth(t *testing.T) {
	unhealthy := node("down", "h100", 8, 0, 640)
	unhealthy.Healthy = false
	snap := cluster.Snapshot{
		Nodes: []cluster.Node{unhealthy, node("t4", "t4", 4, 0, 16), node("h1", "h100", 8, 0, 640)},
		Pending: func() []cluster.Job {
			typed := job("typed", "a", 1, 1, 0)
			typed.GPUType = "h100"
			big := job("big-mem", "a", 1, 1, 1)
			big.MemoryReq = 100
			return []cluster.Job{typed, big}
		}(),
		Usage:  map[string]int{},
		Quotas: map[string]int{"a": 8},
	}
	got := placed(Plan(snap))
	if got["typed"] != "h1" {
		t.Fatalf("h100 job must land on healthy h100 node, got %v", got)
	}
	if got["big-mem"] != "h1" {
		t.Fatalf("100GiB job only fits h1, got %v", got)
	}
}

func TestPlanBestFitPacking(t *testing.T) {
	snap := cluster.Snapshot{
		Nodes:   []cluster.Node{node("big", "a100", 8, 0, 640), node("part", "a100", 8, 6, 640)},
		Pending: []cluster.Job{job("j", "a", 1, 2, 0)},
		Usage:   map[string]int{},
		Quotas:  map[string]int{"a": 8},
	}
	if got := placed(Plan(snap)); got["j"] != "part" {
		t.Fatalf("best-fit should fill the partly used node first, got %v", got)
	}
}

func TestPlanBackfillsPastUnplaceableJob(t *testing.T) {
	snap := cluster.Snapshot{
		Nodes:   []cluster.Node{node("n1", "a100", 2, 0, 80)},
		Pending: []cluster.Job{job("huge", "a", 9, 8, 0), job("small", "a", 1, 1, 1)},
		Usage:   map[string]int{},
		Quotas:  map[string]int{"a": 16},
	}
	got := placed(Plan(snap))
	if _, ok := got["huge"]; ok || got["small"] != "n1" {
		t.Fatalf("small job should backfill, got %v", got)
	}
}
