// Package metrics holds the worker's Prometheus metrics, served on /metrics.
//
// Repair success rate, per task kind:
//
//	sum by (kind) (rate(ttl_worker_repairs_total{result="succeeded"}[15m]))
//	  / sum by (kind) (rate(ttl_worker_repairs_total[15m]))
package metrics

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metrics implements generate.Metrics and counts dead-lettered records.
type Metrics struct {
	registry *prometheus.Registry
	repairs  *prometheus.CounterVec
	retries  *prometheus.CounterVec
	dlq      *prometheus.CounterVec
}

// New registers the worker's metrics (plus Go runtime and process metrics)
// on a fresh registry.
func New() *Metrics {
	m := &Metrics{
		registry: prometheus.NewRegistry(),
		repairs: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "ttl_worker_repairs_total",
			Help: "Repair calls made for invalid model output, by task kind and whether the repaired output passed validation.",
		}, []string{"kind", "result"}),
		retries: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "ttl_worker_retries_total",
			Help: "Failed attempts that were retried, by task kind and error class.",
		}, []string{"kind", "class"}),
		dlq: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "ttl_worker_dlq_records_total",
			Help: "Records published to a dead-letter topic, by DLQ topic and error class.",
		}, []string{"topic", "error_class"}),
	}
	m.registry.MustRegister(m.repairs, m.retries, m.dlq,
		collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	return m
}

// Repair implements generate.Metrics.
func (m *Metrics) Repair(kind string, ok bool) {
	result := "failed"
	if ok {
		result = "succeeded"
	}
	m.repairs.WithLabelValues(kind, result).Inc()
}

// Retry implements generate.Metrics.
func (m *Metrics) Retry(kind, class string) { m.retries.WithLabelValues(kind, class).Inc() }

// DeadLettered counts one record published to a DLQ topic.
func (m *Metrics) DeadLettered(topic, class string) { m.dlq.WithLabelValues(topic, class).Inc() }

// Handler serves the registry in the Prometheus text format.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}
