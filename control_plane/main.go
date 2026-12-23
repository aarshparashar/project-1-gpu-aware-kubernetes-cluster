package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/aarshparashar/project-1-gpu-aware-kubernetes-cluster/internal/cluster"
	"github.com/aarshparashar/project-1-gpu-aware-kubernetes-cluster/internal/metrics"
	"github.com/aarshparashar/project-1-gpu-aware-kubernetes-cluster/internal/scheduler"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	state := cluster.NewState(
		envInt("DEFAULT_TENANT_GPU_QUOTA", 8),
		envDuration("NODE_TIMEOUT", 15*time.Second),
	)
	srv := &Server{state: state, metrics: metrics.New(state), log: log}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go srv.runScheduler(ctx, envDuration("SCHEDULER_INTERVAL", time.Second))

	httpSrv := &http.Server{
		Addr:              ":" + envString("PORT", "8080"),
		Handler:           srv.Router(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(shutdownCtx)
	}()

	log.Info("control plane starting", "addr", httpSrv.Addr)
	if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Error("server failed", "error", err)
		os.Exit(1)
	}
}

// runScheduler requeues work from dead nodes, then places pending jobs.
func (s *Server) runScheduler(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.scheduleOnce()
		}
	}
}

func (s *Server) scheduleOnce() {
	start := time.Now()
	for _, id := range s.state.ReapStaleNodes() {
		s.metrics.JobsRequeued.Inc()
		s.log.Warn("job requeued: node stopped heartbeating", "job", id)
	}
	for _, p := range scheduler.Plan(s.state.Snapshot()) {
		if _, err := s.place(p.JobID, p.NodeID); err != nil {
			// A concurrent change made the plan stale; the next cycle replans.
			s.log.Debug("placement skipped", "job", p.JobID, "node", p.NodeID, "error", err)
		}
	}
	s.metrics.ObserveCycle(time.Since(start))
}

func envString(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envInt(key string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(key)); err == nil {
		return v
	}
	return def
}

func envDuration(key string, def time.Duration) time.Duration {
	if v, err := time.ParseDuration(os.Getenv(key)); err == nil {
		return v
	}
	return def
}
