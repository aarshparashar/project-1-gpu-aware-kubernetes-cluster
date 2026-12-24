package cluster

import (
	"errors"
	"testing"
	"time"
)

type clock struct{ t time.Time }

func (c *clock) now() time.Time { return c.t }

func newTestState() (*State, *clock) {
	c := &clock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	s := NewState(4, 15*time.Second)
	s.now = c.now
	return s, c
}

func mustNode(t *testing.T, s *State, id string, gpus, mem int) {
	t.Helper()
	if _, err := s.RegisterNode(Node{ID: id, GPUType: "a100", GPUCapacity: gpus, MemoryCapacity: mem}); err != nil {
		t.Fatal(err)
	}
}

func mustJob(t *testing.T, s *State, id string, gpus int) {
	t.Helper()
	if _, err := s.SubmitJob(Job{ID: id, Tenant: "a", GPUReq: gpus}); err != nil {
		t.Fatal(err)
	}
}

func TestSubmitAdmissionControl(t *testing.T) {
	s, _ := newTestState()
	if _, err := s.SubmitJob(Job{ID: "", GPUReq: 1}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("empty id: %v", err)
	}
	if _, err := s.SubmitJob(Job{ID: "x", GPUReq: 0}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("zero gpus: %v", err)
	}
	if _, err := s.SubmitJob(Job{ID: "x", Tenant: "a", GPUReq: 5}); !errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("job larger than quota must be rejected: %v", err)
	}
	mustJob(t, s, "ok", 1)
	if _, err := s.SubmitJob(Job{ID: "ok", GPUReq: 1}); !errors.Is(err, ErrDuplicate) {
		t.Fatalf("duplicate: %v", err)
	}
}

func TestAssignEnforcesCapacityAndQuota(t *testing.T) {
	s, _ := newTestState()
	mustNode(t, s, "n1", 2, 100)
	mustJob(t, s, "j1", 2)
	mustJob(t, s, "j2", 1)

	if _, err := s.AssignJob("j1", "n1"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.AssignJob("j2", "n1"); !errors.Is(err, ErrInsufficientCapacity) {
		t.Fatalf("node is full: %v", err)
	}
	if _, err := s.AssignJob("j1", "n1"); !errors.Is(err, ErrNotPending) {
		t.Fatalf("double assign: %v", err)
	}

	mustNode(t, s, "n2", 8, 100)
	mustJob(t, s, "j3", 2)
	mustJob(t, s, "j4", 1)
	if _, err := s.AssignJob("j3", "n2"); err != nil {
		t.Fatal(err)
	}
	// tenant a now uses 4 of 4 GPUs
	if _, err := s.AssignJob("j4", "n2"); !errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("quota: %v", err)
	}
}

func TestCompleteReleasesResources(t *testing.T) {
	s, _ := newTestState()
	mustNode(t, s, "n1", 2, 100)
	mustJob(t, s, "j1", 2)
	if _, err := s.AssignJob("j1", "n1"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CompleteJob("j1", "n1"); err != nil {
		t.Fatal(err)
	}
	if n := s.Nodes()[0]; n.GPUUsed != 0 {
		t.Fatalf("GPUs not released: %+v", n)
	}
	if _, err := s.CompleteJob("j1", "n1"); !errors.Is(err, ErrNotRunning) {
		t.Fatalf("double complete: %v", err)
	}
}

func TestHeartbeatPreservesAllocation(t *testing.T) {
	s, _ := newTestState()
	mustNode(t, s, "n1", 4, 100)
	mustJob(t, s, "j1", 3)
	if _, err := s.AssignJob("j1", "n1"); err != nil {
		t.Fatal(err)
	}
	n, err := s.RegisterNode(Node{ID: "n1", GPUType: "a100", GPUCapacity: 4, MemoryCapacity: 100, GPUUsed: 0})
	if err != nil {
		t.Fatal(err)
	}
	if n.GPUUsed != 3 {
		t.Fatalf("heartbeat must not reset control-plane allocation, got %d", n.GPUUsed)
	}
}

func TestStaleNodeJobsAreRequeued(t *testing.T) {
	s, c := newTestState()
	mustNode(t, s, "n1", 2, 100)
	mustJob(t, s, "j1", 1)
	if _, err := s.AssignJob("j1", "n1"); err != nil {
		t.Fatal(err)
	}

	c.t = c.t.Add(10 * time.Second)
	if got := s.ReapStaleNodes(); len(got) != 0 {
		t.Fatalf("node still healthy, got %v", got)
	}
	c.t = c.t.Add(10 * time.Second)
	got := s.ReapStaleNodes()
	if len(got) != 1 || got[0] != "j1" {
		t.Fatalf("expected j1 requeued, got %v", got)
	}
	j, _ := s.GetJob("j1")
	if j.Status != StatusPending || j.NodeID != "" {
		t.Fatalf("job not requeued: %+v", j)
	}
	if _, err := s.AssignJob("j1", "n1"); !errors.Is(err, ErrNodeUnhealthy) {
		t.Fatalf("unhealthy node must not accept work: %v", err)
	}

	// j1 moves to n2; a late completion from n1 must not touch it.
	mustNode(t, s, "n2", 2, 100)
	if _, err := s.AssignJob("j1", "n2"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CompleteJob("j1", "n1"); !errors.Is(err, ErrWrongNode) {
		t.Fatalf("stale node completed a job it no longer owns: %v", err)
	}
	if j, _ := s.GetJob("j1"); j.Status != StatusRunning || j.NodeID != "n2" {
		t.Fatalf("job disturbed by stale completion: %+v", j)
	}
}
