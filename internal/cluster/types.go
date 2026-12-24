package cluster

import (
	"errors"
	"time"
)

const (
	StatusPending   = "pending"
	StatusRunning   = "running"
	StatusCompleted = "completed"

	DefaultTenant = "default"
)

var (
	ErrInvalid              = errors.New("invalid request")
	ErrDuplicate            = errors.New("already exists")
	ErrJobNotFound          = errors.New("job not found")
	ErrNodeNotFound         = errors.New("node not found")
	ErrNotPending           = errors.New("job is not pending")
	ErrNotRunning           = errors.New("job is not running")
	ErrWrongNode            = errors.New("job is not running on this node")
	ErrNodeUnhealthy        = errors.New("node is unhealthy")
	ErrGPUTypeMismatch      = errors.New("node GPU type does not match job requirement")
	ErrInsufficientCapacity = errors.New("node lacks GPU or memory capacity")
	ErrQuotaExceeded        = errors.New("tenant GPU quota exceeded")
)

// Job is a unit of GPU work submitted by a tenant.
type Job struct {
	ID              string     `json:"id"`
	Tenant          string     `json:"tenant"`
	Priority        int        `json:"priority"`
	GPUReq          int        `json:"gpu_req"`
	MemoryReq       int        `json:"memory_req"` // GiB
	GPUType         string     `json:"gpu_type,omitempty"`
	DurationSeconds int        `json:"duration_seconds"`
	Status          string     `json:"status"`
	NodeID          string     `json:"node_id,omitempty"`
	SubmittedAt     time.Time  `json:"submitted_at"`
	StartedAt       *time.Time `json:"started_at,omitempty"`
	FinishedAt      *time.Time `json:"finished_at,omitempty"`
}

// Node is a simulated GPU worker. GPUUsed and MemoryUsed are owned by the
// control plane; workers cannot overwrite them through a heartbeat.
type Node struct {
	ID             string            `json:"id"`
	GPUType        string            `json:"gpu_type"`
	GPUCapacity    int               `json:"gpu_capacity"`
	GPUUsed        int               `json:"gpu_used"`
	MemoryCapacity int               `json:"memory_capacity"` // GiB
	MemoryUsed     int               `json:"memory_used"`
	Utilization    float64           `json:"utilization"` // reported by the worker, 0..1
	Labels         map[string]string `json:"labels,omitempty"`
	LastSeen       time.Time         `json:"last_seen"`
	Healthy        bool              `json:"healthy"`
}

func (n Node) FreeGPU() int    { return n.GPUCapacity - n.GPUUsed }
func (n Node) FreeMemory() int { return n.MemoryCapacity - n.MemoryUsed }
