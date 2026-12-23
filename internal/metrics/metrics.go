// Package metrics exposes control-plane state as Prometheus metrics.
package metrics

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/aarshparashar/project-1-gpu-aware-kubernetes-cluster/internal/cluster"
)

type Metrics struct {
	Registry         *prometheus.Registry
	JobsSubmitted    prometheus.Counter
	JobsRejected     *prometheus.CounterVec
	JobsCompleted    prometheus.Counter
	JobsRequeued     prometheus.Counter
	SchedulingDelay  prometheus.Histogram
	ScheduleDuration prometheus.Histogram
}

func New(state *cluster.State) *Metrics {
	m := &Metrics{
		Registry: prometheus.NewRegistry(),
		JobsSubmitted: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "gpu_jobs_submitted_total", Help: "Jobs accepted by admission control."}),
		JobsRejected: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gpu_jobs_rejected_total", Help: "Jobs rejected at submission."}, []string{"reason"}),
		JobsCompleted: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "gpu_jobs_completed_total", Help: "Jobs that finished."}),
		JobsRequeued: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "gpu_jobs_requeued_total", Help: "Jobs requeued after their node stopped heartbeating."}),
		SchedulingDelay: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "gpu_scheduling_latency_seconds", Help: "Time from submission to start of execution.",
			Buckets: []float64{.1, .25, .5, 1, 2.5, 5, 10, 30, 60, 120, 300}}),
		ScheduleDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "gpu_scheduler_cycle_duration_seconds", Help: "Duration of one scheduling cycle.",
			Buckets: prometheus.ExponentialBuckets(0.0001, 4, 8)}),
	}
	m.Registry.MustRegister(
		m.JobsSubmitted, m.JobsRejected, m.JobsCompleted, m.JobsRequeued,
		m.SchedulingDelay, m.ScheduleDuration,
		&stateCollector{state: state},
	)
	return m
}

func (m *Metrics) ObserveStart(j cluster.Job) {
	if j.StartedAt != nil {
		m.SchedulingDelay.Observe(j.StartedAt.Sub(j.SubmittedAt).Seconds())
	}
}

func (m *Metrics) ObserveCycle(d time.Duration) { m.ScheduleDuration.Observe(d.Seconds()) }

// stateCollector reads cluster state at scrape time, so gauges are never stale
// and need no bookkeeping on every mutation.
type stateCollector struct{ state *cluster.State }

var (
	queueDepth   = prometheus.NewDesc("gpu_queue_depth", "Pending jobs.", nil, nil)
	jobsByStatus = prometheus.NewDesc("gpu_jobs", "Jobs by status.", []string{"status"}, nil)
	nodeCapacity = prometheus.NewDesc("gpu_node_gpus_total", "GPU capacity per node.", []string{"node", "gpu_type"}, nil)
	nodeUsed     = prometheus.NewDesc("gpu_node_gpus_allocated", "GPUs allocated per node.", []string{"node", "gpu_type"}, nil)
	nodeUtil     = prometheus.NewDesc("gpu_node_utilization_ratio", "Worker-reported GPU utilization (0..1).", []string{"node", "gpu_type"}, nil)
	nodeHealthy  = prometheus.NewDesc("gpu_node_healthy", "1 if the node is heartbeating.", []string{"node", "gpu_type"}, nil)
	tenantUsed   = prometheus.NewDesc("gpu_tenant_gpus_allocated", "GPUs allocated per tenant.", []string{"tenant"}, nil)
	tenantQuota  = prometheus.NewDesc("gpu_tenant_gpu_quota", "GPU quota per tenant.", []string{"tenant"}, nil)
)

func (c *stateCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{queueDepth, jobsByStatus, nodeCapacity, nodeUsed, nodeUtil, nodeHealthy, tenantUsed, tenantQuota} {
		ch <- d
	}
}

func (c *stateCollector) Collect(ch chan<- prometheus.Metric) {
	counts := map[string]float64{cluster.StatusPending: 0, cluster.StatusRunning: 0, cluster.StatusCompleted: 0}
	for _, j := range c.state.Jobs("", "") {
		counts[j.Status]++
	}
	ch <- prometheus.MustNewConstMetric(queueDepth, prometheus.GaugeValue, counts[cluster.StatusPending])
	for status, n := range counts {
		ch <- prometheus.MustNewConstMetric(jobsByStatus, prometheus.GaugeValue, n, status)
	}
	for _, n := range c.state.Nodes() {
		healthy := 0.0
		if n.Healthy {
			healthy = 1
		}
		ch <- prometheus.MustNewConstMetric(nodeCapacity, prometheus.GaugeValue, float64(n.GPUCapacity), n.ID, n.GPUType)
		ch <- prometheus.MustNewConstMetric(nodeUsed, prometheus.GaugeValue, float64(n.GPUUsed), n.ID, n.GPUType)
		ch <- prometheus.MustNewConstMetric(nodeUtil, prometheus.GaugeValue, n.Utilization, n.ID, n.GPUType)
		ch <- prometheus.MustNewConstMetric(nodeHealthy, prometheus.GaugeValue, healthy, n.ID, n.GPUType)
	}
	for _, t := range c.state.Tenants() {
		ch <- prometheus.MustNewConstMetric(tenantUsed, prometheus.GaugeValue, float64(t.Used), t.Tenant)
		ch <- prometheus.MustNewConstMetric(tenantQuota, prometheus.GaugeValue, float64(t.Quota), t.Tenant)
	}
}
