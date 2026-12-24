package main

import (
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/aarshparashar/project-1-gpu-aware-kubernetes-cluster/internal/cluster"
	"github.com/aarshparashar/project-1-gpu-aware-kubernetes-cluster/internal/metrics"
)

type Server struct {
	state   *cluster.State
	metrics *metrics.Metrics
	log     *slog.Logger
}

func (s *Server) Router() *gin.Engine {
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(gin.Recovery(), s.accessLog())

	r.GET("/health", func(c *gin.Context) { c.JSON(http.StatusOK, gin.H{"status": "healthy"}) })
	r.GET("/metrics", gin.WrapH(promhttp.HandlerFor(s.metrics.Registry, promhttp.HandlerOpts{})))

	v1 := r.Group("/api/v1")
	v1.POST("/jobs", s.submitJob)
	v1.GET("/jobs", s.listJobs)
	v1.GET("/jobs/pending", s.pendingJobs)
	v1.GET("/jobs/:id", s.getJob)
	v1.PUT("/jobs/:id/assign", s.assignJob)
	v1.POST("/jobs/:id/complete", s.completeJob)

	v1.POST("/nodes/register", s.registerNode)
	v1.GET("/nodes", s.listNodes)
	v1.GET("/nodes/:id/jobs", s.nodeJobs)

	v1.GET("/tenants", func(c *gin.Context) { c.JSON(http.StatusOK, s.state.Tenants()) })
	v1.PUT("/tenants/:tenant/quota", s.setQuota)
	return r
}

func (s *Server) accessLog() gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		c.Next()
		if c.FullPath() == "/health" || c.FullPath() == "/metrics" {
			return
		}
		s.log.Info("request",
			"method", c.Request.Method,
			"path", c.FullPath(),
			"status", c.Writer.Status(),
			"duration_ms", float64(time.Since(start).Microseconds())/1000,
		)
	}
}

func statusFor(err error) int {
	switch {
	case errors.Is(err, cluster.ErrInvalid):
		return http.StatusBadRequest
	case errors.Is(err, cluster.ErrJobNotFound):
		return http.StatusNotFound
	case errors.Is(err, cluster.ErrNodeNotFound):
		return http.StatusBadRequest
	case errors.Is(err, cluster.ErrDuplicate), errors.Is(err, cluster.ErrNotPending), errors.Is(err, cluster.ErrNotRunning), errors.Is(err, cluster.ErrWrongNode),
		errors.Is(err, cluster.ErrInsufficientCapacity), errors.Is(err, cluster.ErrGPUTypeMismatch), errors.Is(err, cluster.ErrNodeUnhealthy):
		return http.StatusConflict
	case errors.Is(err, cluster.ErrQuotaExceeded):
		return http.StatusForbidden
	default:
		return http.StatusInternalServerError
	}
}

func rejectReason(err error) string {
	switch {
	case errors.Is(err, cluster.ErrQuotaExceeded):
		return "quota"
	case errors.Is(err, cluster.ErrDuplicate):
		return "duplicate"
	default:
		return "invalid"
	}
}

func fail(c *gin.Context, err error) {
	c.JSON(statusFor(err), gin.H{"error": err.Error()})
}

func (s *Server) submitJob(c *gin.Context) {
	var job cluster.Job
	if err := c.ShouldBindJSON(&job); err != nil {
		s.metrics.JobsRejected.WithLabelValues("invalid").Inc()
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	created, err := s.state.SubmitJob(job)
	if err != nil {
		s.metrics.JobsRejected.WithLabelValues(rejectReason(err)).Inc()
		fail(c, err)
		return
	}
	s.metrics.JobsSubmitted.Inc()
	s.log.Info("job submitted", "job", created.ID, "tenant", created.Tenant, "gpus", created.GPUReq, "priority", created.Priority)
	c.JSON(http.StatusCreated, created)
}

func (s *Server) listJobs(c *gin.Context) {
	c.JSON(http.StatusOK, s.state.Jobs(c.Query("status"), c.Query("node")))
}

func (s *Server) pendingJobs(c *gin.Context) {
	c.JSON(http.StatusOK, s.state.Jobs(cluster.StatusPending, ""))
}

func (s *Server) getJob(c *gin.Context) {
	job, ok := s.state.GetJob(c.Param("id"))
	if !ok {
		fail(c, cluster.ErrJobNotFound)
		return
	}
	c.JSON(http.StatusOK, job)
}

func (s *Server) assignJob(c *gin.Context) {
	var req struct {
		NodeID string `json:"node_id"`
	}
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	job, err := s.place(c.Param("id"), req.NodeID)
	if err != nil {
		fail(c, err)
		return
	}
	c.JSON(http.StatusOK, job)
}

// place is shared by the scheduler loop and the manual assign endpoint.
func (s *Server) place(jobID, nodeID string) (cluster.Job, error) {
	job, err := s.state.AssignJob(jobID, nodeID)
	if err != nil {
		return cluster.Job{}, err
	}
	s.metrics.ObserveStart(job)
	s.log.Info("job started", "job", job.ID, "node", job.NodeID, "tenant", job.Tenant)
	return job, nil
}

func (s *Server) completeJob(c *gin.Context) {
	var req struct {
		NodeID string `json:"node_id" binding:"required"`
	}
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "node_id is required"})
		return
	}
	job, err := s.state.CompleteJob(c.Param("id"), req.NodeID)
	if err != nil {
		fail(c, err)
		return
	}
	s.metrics.JobsCompleted.Inc()
	s.log.Info("job completed", "job", job.ID, "node", job.NodeID)
	c.JSON(http.StatusOK, job)
}

func (s *Server) registerNode(c *gin.Context) {
	var node cluster.Node
	if err := c.ShouldBindJSON(&node); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	registered, err := s.state.RegisterNode(node)
	if err != nil {
		fail(c, err)
		return
	}
	c.JSON(http.StatusOK, registered)
}

func (s *Server) listNodes(c *gin.Context) {
	c.JSON(http.StatusOK, s.state.Nodes())
}

func (s *Server) nodeJobs(c *gin.Context) {
	c.JSON(http.StatusOK, s.state.Jobs(cluster.StatusRunning, c.Param("id")))
}

func (s *Server) setQuota(c *gin.Context) {
	var req struct {
		GPUQuota int `json:"gpu_quota"`
	}
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	tenant := c.Param("tenant")
	if err := s.state.SetQuota(tenant, req.GPUQuota); err != nil {
		fail(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"tenant": tenant, "gpu_quota": req.GPUQuota})
}
