package main

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/aarshparashar/project-1-gpu-aware-kubernetes-cluster/internal/cluster"
	"github.com/aarshparashar/project-1-gpu-aware-kubernetes-cluster/internal/metrics"
)

func newTestServer() *Server {
	state := cluster.NewState(4, time.Minute)
	return &Server{state: state, metrics: metrics.New(state), log: slog.New(slog.NewTextHandler(io.Discard, nil))}
}

func call(t *testing.T, s *Server, method, path string, body any) (int, []byte) {
	t.Helper()
	var buf bytes.Buffer
	if body != nil {
		_ = json.NewEncoder(&buf).Encode(body)
	}
	req := httptest.NewRequest(method, path, &buf)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	s.Router().ServeHTTP(rec, req)
	return rec.Code, rec.Body.Bytes()
}

func TestEndToEndSchedulingFlow(t *testing.T) {
	s := newTestServer()

	if code, _ := call(t, s, "POST", "/api/v1/nodes/register",
		map[string]any{"id": "n1", "gpu_type": "a100", "gpu_capacity": 2, "memory_capacity": 80}); code != 200 {
		t.Fatalf("register: %d", code)
	}
	if code, _ := call(t, s, "POST", "/api/v1/jobs",
		map[string]any{"id": "j1", "tenant": "t", "gpu_req": 1, "memory_req": 10, "priority": 3}); code != 201 {
		t.Fatalf("submit: %d", code)
	}
	if code, _ := call(t, s, "POST", "/api/v1/jobs",
		map[string]any{"id": "j1", "gpu_req": 1}); code != 409 {
		t.Fatalf("duplicate should be 409, got %d", code)
	}
	if code, _ := call(t, s, "POST", "/api/v1/jobs",
		map[string]any{"id": "huge", "tenant": "t", "gpu_req": 99}); code != 403 {
		t.Fatalf("over-quota should be 403, got %d", code)
	}

	s.scheduleOnce()

	code, body := call(t, s, "GET", "/api/v1/nodes/n1/jobs", nil)
	var running []cluster.Job
	_ = json.Unmarshal(body, &running)
	if code != 200 || len(running) != 1 || running[0].ID != "j1" {
		t.Fatalf("expected j1 running on n1, got %d %s", code, body)
	}

	if code, _ := call(t, s, "POST", "/api/v1/jobs/j1/complete", nil); code != 400 {
		t.Fatalf("complete without node_id should be 400, got %d", code)
	}
	if code, _ := call(t, s, "POST", "/api/v1/jobs/j1/complete", map[string]any{"node_id": "other"}); code != 409 {
		t.Fatalf("complete from wrong node should be 409, got %d", code)
	}
	if code, _ := call(t, s, "POST", "/api/v1/jobs/j1/complete", map[string]any{"node_id": "n1"}); code != 200 {
		t.Fatalf("complete: %d", code)
	}
	if code, _ := call(t, s, "POST", "/api/v1/jobs/j1/complete", map[string]any{"node_id": "n1"}); code != 409 {
		t.Fatalf("second complete should be 409, got %d", code)
	}
}

func TestMetricsEndpointExposesClusterState(t *testing.T) {
	s := newTestServer()
	call(t, s, "POST", "/api/v1/nodes/register", map[string]any{"id": "n1", "gpu_type": "t4", "gpu_capacity": 4})
	call(t, s, "POST", "/api/v1/jobs", map[string]any{"id": "j1", "gpu_req": 1})

	code, body := call(t, s, "GET", "/metrics", nil)
	if code != 200 {
		t.Fatalf("metrics: %d", code)
	}
	for _, want := range []string{"gpu_queue_depth 1", `gpu_node_gpus_total{gpu_type="t4",node="n1"} 4`, "gpu_jobs_submitted_total 1"} {
		if !bytes.Contains(body, []byte(want)) {
			t.Errorf("metrics missing %q", want)
		}
	}
}
