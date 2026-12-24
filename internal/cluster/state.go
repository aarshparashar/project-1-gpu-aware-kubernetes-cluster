package cluster

import (
	"fmt"
	"sort"
	"sync"
	"time"
)

// State is the thread-safe source of truth for jobs, nodes and tenant quotas.
// All methods return copies, so callers never share memory with the store.
type State struct {
	mu           sync.RWMutex
	jobs         map[string]*Job
	nodes        map[string]*Node
	quotas       map[string]int
	defaultQuota int
	nodeTimeout  time.Duration
	now          func() time.Time
}

func NewState(defaultQuota int, nodeTimeout time.Duration) *State {
	return &State{
		jobs:         make(map[string]*Job),
		nodes:        make(map[string]*Node),
		quotas:       make(map[string]int),
		defaultQuota: defaultQuota,
		nodeTimeout:  nodeTimeout,
		now:          time.Now,
	}
}

func (s *State) healthy(n *Node) bool {
	return s.now().Sub(n.LastSeen) <= s.nodeTimeout
}

func (s *State) copyNode(n *Node) Node {
	c := *n
	c.Healthy = s.healthy(n)
	if n.Labels != nil {
		c.Labels = make(map[string]string, len(n.Labels))
		for k, v := range n.Labels {
			c.Labels[k] = v
		}
	}
	return c
}

func copyJob(j *Job) Job {
	return *j
}

func (s *State) quotaLocked(tenant string) int {
	if q, ok := s.quotas[tenant]; ok {
		return q
	}
	return s.defaultQuota
}

func (s *State) usageLocked(tenant string) int {
	used := 0
	for _, j := range s.jobs {
		if j.Tenant == tenant && j.Status == StatusRunning {
			used += j.GPUReq
		}
	}
	return used
}

func (s *State) Quota(tenant string) int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.quotaLocked(tenant)
}

func (s *State) SetQuota(tenant string, gpus int) error {
	if tenant == "" || gpus < 0 {
		return fmt.Errorf("%w: tenant and non-negative quota required", ErrInvalid)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.quotas[tenant] = gpus
	return nil
}

// SubmitJob validates and enqueues a job as pending (admission control).
func (s *State) SubmitJob(j Job) (Job, error) {
	if j.ID == "" {
		return Job{}, fmt.Errorf("%w: id is required", ErrInvalid)
	}
	if j.GPUReq < 1 {
		return Job{}, fmt.Errorf("%w: gpu_req must be >= 1", ErrInvalid)
	}
	if j.MemoryReq < 0 || j.DurationSeconds < 0 {
		return Job{}, fmt.Errorf("%w: memory_req and duration_seconds must be >= 0", ErrInvalid)
	}
	if j.Tenant == "" {
		j.Tenant = DefaultTenant
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.jobs[j.ID]; exists {
		return Job{}, fmt.Errorf("%w: job %q", ErrDuplicate, j.ID)
	}
	if q := s.quotaLocked(j.Tenant); j.GPUReq > q {
		return Job{}, fmt.Errorf("%w: job needs %d GPUs, tenant %q quota is %d", ErrQuotaExceeded, j.GPUReq, j.Tenant, q)
	}
	j.Status = StatusPending
	j.NodeID = ""
	j.SubmittedAt = s.now()
	j.StartedAt, j.FinishedAt = nil, nil
	s.jobs[j.ID] = &j
	return copyJob(&j), nil
}

// RegisterNode registers a node or refreshes its heartbeat. Allocation fields
// of an already-known node are preserved.
func (s *State) RegisterNode(n Node) (Node, error) {
	if n.ID == "" || n.GPUCapacity < 1 {
		return Node{}, fmt.Errorf("%w: id and gpu_capacity >= 1 are required", ErrInvalid)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if existing, ok := s.nodes[n.ID]; ok {
		n.GPUUsed, n.MemoryUsed = existing.GPUUsed, existing.MemoryUsed
		if n.GPUCapacity < n.GPUUsed || n.MemoryCapacity < n.MemoryUsed {
			return Node{}, fmt.Errorf("%w: capacity below current allocation", ErrInvalid)
		}
	} else {
		n.GPUUsed, n.MemoryUsed = 0, 0
	}
	n.LastSeen = s.now()
	s.nodes[n.ID] = &n
	return s.copyNode(&n), nil
}

// AssignJob places a pending job on a node after re-validating every
// constraint under the lock, so concurrent schedulers cannot over-commit.
func (s *State) AssignJob(jobID, nodeID string) (Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	job, ok := s.jobs[jobID]
	if !ok {
		return Job{}, ErrJobNotFound
	}
	node, ok := s.nodes[nodeID]
	if !ok {
		return Job{}, ErrNodeNotFound
	}
	if job.Status != StatusPending {
		return Job{}, ErrNotPending
	}
	if !s.healthy(node) {
		return Job{}, ErrNodeUnhealthy
	}
	if job.GPUType != "" && job.GPUType != node.GPUType {
		return Job{}, ErrGPUTypeMismatch
	}
	if node.FreeGPU() < job.GPUReq || node.FreeMemory() < job.MemoryReq {
		return Job{}, ErrInsufficientCapacity
	}
	if s.usageLocked(job.Tenant)+job.GPUReq > s.quotaLocked(job.Tenant) {
		return Job{}, ErrQuotaExceeded
	}

	now := s.now()
	job.Status = StatusRunning
	job.NodeID = node.ID
	job.StartedAt = &now
	node.GPUUsed += job.GPUReq
	node.MemoryUsed += job.MemoryReq
	return copyJob(job), nil
}

// CompleteJob marks a running job finished and releases its resources. The
// reporting node must be the one the job is currently placed on: after a
// requeue, a late report from the old node must not free the new node's GPUs.
func (s *State) CompleteJob(jobID, nodeID string) (Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	job, ok := s.jobs[jobID]
	if !ok {
		return Job{}, ErrJobNotFound
	}
	if job.Status != StatusRunning {
		return Job{}, ErrNotRunning
	}
	if job.NodeID != nodeID {
		return Job{}, ErrWrongNode
	}
	s.releaseLocked(job)
	now := s.now()
	job.Status = StatusCompleted
	job.FinishedAt = &now
	return copyJob(job), nil
}

func (s *State) releaseLocked(job *Job) {
	if node, ok := s.nodes[job.NodeID]; ok {
		node.GPUUsed -= job.GPUReq
		node.MemoryUsed -= job.MemoryReq
	}
}

// ReapStaleNodes requeues running jobs on nodes that stopped heartbeating and
// returns the affected job IDs. The node stays registered but unhealthy.
func (s *State) ReapStaleNodes() []string {
	s.mu.Lock()
	defer s.mu.Unlock()

	var requeued []string
	for _, job := range s.jobs {
		if job.Status != StatusRunning {
			continue
		}
		node, ok := s.nodes[job.NodeID]
		if ok && s.healthy(node) {
			continue
		}
		s.releaseLocked(job)
		job.Status = StatusPending
		job.NodeID = ""
		job.StartedAt = nil
		requeued = append(requeued, job.ID)
	}
	sort.Strings(requeued)
	return requeued
}

func (s *State) GetJob(id string) (Job, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	j, ok := s.jobs[id]
	if !ok {
		return Job{}, false
	}
	return copyJob(j), true
}

// Jobs lists jobs, optionally filtered by status and/or node, ordered by
// submission time.
func (s *State) Jobs(status, nodeID string) []Job {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]Job, 0)
	for _, j := range s.jobs {
		if (status == "" || j.Status == status) && (nodeID == "" || j.NodeID == nodeID) {
			out = append(out, copyJob(j))
		}
	}
	sort.Slice(out, func(a, b int) bool {
		if !out[a].SubmittedAt.Equal(out[b].SubmittedAt) {
			return out[a].SubmittedAt.Before(out[b].SubmittedAt)
		}
		return out[a].ID < out[b].ID
	})
	return out
}

func (s *State) Nodes() []Node {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]Node, 0, len(s.nodes))
	for _, n := range s.nodes {
		out = append(out, s.copyNode(n))
	}
	sort.Slice(out, func(a, b int) bool { return out[a].ID < out[b].ID })
	return out
}

// Snapshot is a consistent view used by the scheduler.
type Snapshot struct {
	Pending []Job
	Nodes   []Node
	Usage   map[string]int // running GPUs per tenant
	Quotas  map[string]int // effective quota per tenant seen in the snapshot
}

func (s *State) Snapshot() Snapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()

	snap := Snapshot{Usage: map[string]int{}, Quotas: map[string]int{}}
	for _, j := range s.jobs {
		snap.Quotas[j.Tenant] = s.quotaLocked(j.Tenant)
		switch j.Status {
		case StatusPending:
			snap.Pending = append(snap.Pending, copyJob(j))
		case StatusRunning:
			snap.Usage[j.Tenant] += j.GPUReq
		}
	}
	for _, n := range s.nodes {
		snap.Nodes = append(snap.Nodes, s.copyNode(n))
	}
	sort.Slice(snap.Nodes, func(a, b int) bool { return snap.Nodes[a].ID < snap.Nodes[b].ID })
	return snap
}

// TenantUsage describes quota consumption for one tenant.
type TenantUsage struct {
	Tenant  string `json:"tenant"`
	Quota   int    `json:"gpu_quota"`
	Used    int    `json:"gpu_used"`
	Pending int    `json:"pending_jobs"`
}

func (s *State) Tenants() []TenantUsage {
	s.mu.RLock()
	defer s.mu.RUnlock()

	byTenant := map[string]*TenantUsage{}
	get := func(t string) *TenantUsage {
		if u, ok := byTenant[t]; ok {
			return u
		}
		u := &TenantUsage{Tenant: t, Quota: s.quotaLocked(t)}
		byTenant[t] = u
		return u
	}
	for t := range s.quotas {
		get(t)
	}
	for _, j := range s.jobs {
		u := get(j.Tenant)
		switch j.Status {
		case StatusRunning:
			u.Used += j.GPUReq
		case StatusPending:
			u.Pending++
		}
	}
	out := make([]TenantUsage, 0, len(byTenant))
	for _, u := range byTenant {
		out = append(out, *u)
	}
	sort.Slice(out, func(a, b int) bool { return out[a].Tenant < out[b].Tenant })
	return out
}
