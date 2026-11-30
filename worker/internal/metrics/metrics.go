// Package metrics holds the worker's Prometheus metrics, served on /metrics.
//
// Repair success rate, per task kind:
//
//	sum by (kind) (rate(ttl_worker_repairs_total{result="succeeded"}[15m]))
//	  / sum by (kind) (rate(ttl_worker_repairs_total[15m]))
//
// Share of lessons served by each provider (the failover share):
//
//	sum by (provider) (rate(ttl_worker_served_total{kind="lesson"}[1h]))
//	  / ignoring(provider) group_left sum(rate(ttl_worker_served_total{kind="lesson"}[1h]))
package metrics

import (
	"net/http"
	"time"

	"github.com/Sourav108/text-to-learn/worker/internal/llm/breaker"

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

	served       *prometheus.CounterVec
	failovers    *prometheus.CounterVec
	breakerState *prometheus.GaugeVec
	transitions  *prometheus.CounterVec
	cooldowns    *prometheus.CounterVec

	limitWaits    *prometheus.CounterVec
	limitWaitSecs *prometheus.CounterVec
	limitFailOpen *prometheus.CounterVec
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
		served: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "ttl_worker_served_total",
			Help: "Tasks that succeeded, by task kind and the provider and model whose output was accepted.",
		}, []string{"kind", "provider", "model"}),
		failovers: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "ttl_worker_failovers_total",
			Help: "Calls served by a provider other than the primary, by primary, serving provider and why the primary was passed over (circuit_open or quota).",
		}, []string{"from", "to", "reason"}),
		breakerState: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "ttl_worker_breaker_state",
			Help: "Circuit breaker state per provider: 0 closed, 1 half-open, 2 open.",
		}, []string{"provider"}),
		transitions: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "ttl_worker_breaker_transitions_total",
			Help: "Circuit breaker state changes, by provider, from and to state, and reason (failures, quota, timeout, probe_succeeded, probe_failed).",
		}, []string{"provider", "from", "to", "reason"}),
		cooldowns: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "ttl_worker_model_cooldowns_total",
			Help: "Times a model of a multi-model provider was set aside after a 429, by provider, model and reason (rate_limit or quota).",
		}, []string{"provider", "model", "reason"}),
	}
	m.limitWaits = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "ttl_worker_rate_limit_waits_total",
		Help: "Calls that waited for a slot from the per-provider rate limiter, by provider and model.",
	}, []string{"provider", "model"})
	m.limitWaitSecs = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "ttl_worker_rate_limit_wait_seconds_total",
		Help: "Total time calls waited for a rate limiter slot, by provider and model.",
	}, []string{"provider", "model"})
	m.limitFailOpen = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "ttl_worker_rate_limit_fail_open_total",
		Help: "Calls let through unpaced because the rate limiter's Redis was unavailable, by provider.",
	}, []string{"provider"})
	m.registry.MustRegister(m.repairs, m.retries, m.dlq,
		m.served, m.failovers, m.breakerState, m.transitions, m.cooldowns,
		m.limitWaits, m.limitWaitSecs, m.limitFailOpen,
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

// Served implements generate.Metrics.
func (m *Metrics) Served(kind, provider, model string) {
	m.served.WithLabelValues(kind, provider, model).Inc()
}

// Failover implements failover.Metrics.
func (m *Metrics) Failover(from, to, reason string) {
	m.failovers.WithLabelValues(from, to, reason).Inc()
}

// BreakerInit sets a provider's breaker gauge to closed, so it is exported
// before the first transition.
func (m *Metrics) BreakerInit(provider string) {
	m.breakerState.WithLabelValues(provider).Set(float64(breaker.Closed))
}

// BreakerTransition is a breaker.Config.OnTransition.
func (m *Metrics) BreakerTransition(provider string, from, to breaker.State, reason string) {
	m.breakerState.WithLabelValues(provider).Set(float64(to))
	m.transitions.WithLabelValues(provider, from.String(), to.String(), reason).Inc()
}

// ModelCooldown counts a model set aside after a 429.
func (m *Metrics) ModelCooldown(provider, model, reason string) {
	m.cooldowns.WithLabelValues(provider, model, reason).Inc()
}

// Waited implements ratelimit.Metrics.
func (m *Metrics) Waited(provider, model string, d time.Duration) {
	m.limitWaits.WithLabelValues(provider, model).Inc()
	m.limitWaitSecs.WithLabelValues(provider, model).Add(d.Seconds())
}

// FailedOpen implements ratelimit.Metrics.
func (m *Metrics) FailedOpen(provider string) { m.limitFailOpen.WithLabelValues(provider).Inc() }

// DeadLettered counts one record published to a DLQ topic.
func (m *Metrics) DeadLettered(topic, class string) { m.dlq.WithLabelValues(topic, class).Inc() }

// Handler serves the registry in the Prometheus text format.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}
