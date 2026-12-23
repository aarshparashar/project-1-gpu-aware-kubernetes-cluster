// Command worker simulates a GPU node: it heartbeats to the control plane,
// "runs" the jobs assigned to it for their duration, and reports completion.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math/rand"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"
)

type job struct {
	ID              string `json:"id"`
	GPUReq          int    `json:"gpu_req"`
	DurationSeconds int    `json:"duration_seconds"`
}

type worker struct {
	base     string
	id       string
	gpuType  string
	gpus     int
	memory   int
	client   *http.Client
	log      *slog.Logger
	mu       sync.Mutex
	running  map[string]job
	reported map[string]bool
}

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	hostname, _ := os.Hostname()
	w := &worker{
		base:     env("CONTROL_PLANE_URL", "http://localhost:8080"),
		id:       env("NODE_ID", hostname),
		gpuType:  env("GPU_TYPE", "a100"),
		gpus:     envInt("GPU_CAPACITY", 8),
		memory:   envInt("MEMORY_GIB", 640),
		client:   &http.Client{Timeout: 5 * time.Second},
		log:      log.With("node", env("NODE_ID", hostname)),
		running:  map[string]job{},
		reported: map[string]bool{},
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	interval := time.Duration(envInt("HEARTBEAT_SECONDS", 5)) * time.Second
	w.log.Info("worker starting", "gpu_type", w.gpuType, "gpus", w.gpus, "control_plane", w.base)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		w.tick(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (w *worker) tick(ctx context.Context) {
	var assigned []job
	if err := w.do(ctx, http.MethodGet, "/api/v1/nodes/"+w.id+"/jobs", nil, &assigned); err == nil {
		w.sync(ctx, assigned)
	}

	used := 0
	w.mu.Lock()
	for _, j := range w.running {
		used += j.GPUReq
	}
	w.mu.Unlock()

	// Simulated utilization: busy GPUs run hot with some jitter; idle ones idle.
	util := 0.0
	if used > 0 {
		util = float64(used) / float64(w.gpus) * (0.85 + 0.15*rand.Float64())
	}
	hb := map[string]any{
		"id": w.id, "gpu_type": w.gpuType, "gpu_capacity": w.gpus,
		"memory_capacity": w.memory, "utilization": util,
	}
	if err := w.do(ctx, http.MethodPost, "/api/v1/nodes/register", hb, nil); err != nil {
		w.log.Warn("heartbeat failed", "error", err)
	}
}

// sync starts a timer for each newly assigned job. Registering first matters:
// a node must be known before jobs can be assigned, so the heartbeat above is
// what makes the next poll return work.
func (w *worker) sync(ctx context.Context, assigned []job) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, j := range assigned {
		if _, ok := w.running[j.ID]; ok || w.reported[j.ID] {
			continue
		}
		w.running[j.ID] = j
		w.log.Info("job running", "job", j.ID, "gpus", j.GPUReq, "duration_s", j.DurationSeconds)
		go w.finish(ctx, j)
	}
}

func (w *worker) finish(ctx context.Context, j job) {
	select {
	case <-ctx.Done():
		return
	case <-time.After(time.Duration(j.DurationSeconds) * time.Second):
	}
	for attempt := 0; attempt < 5; attempt++ {
		if err := w.do(ctx, http.MethodPost, "/api/v1/jobs/"+j.ID+"/complete", nil, nil); err == nil {
			break
		}
		time.Sleep(time.Second)
	}
	w.mu.Lock()
	delete(w.running, j.ID)
	w.reported[j.ID] = true
	w.mu.Unlock()
	w.log.Info("job completed", "job", j.ID)
}

func (w *worker) do(ctx context.Context, method, path string, in, out any) error {
	var body bytes.Buffer
	if in != nil {
		if err := json.NewEncoder(&body).Encode(in); err != nil {
			return err
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, w.base+path, &body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := w.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("%s %s: status %d", method, path, resp.StatusCode)
	}
	if out != nil {
		return json.NewDecoder(resp.Body).Decode(out)
	}
	return nil
}

func env(key, def string) string {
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
