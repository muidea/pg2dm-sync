// Package admin exposes Prometheus metrics and Bearer-authenticated HTTP operational endpoints (§6.2 / §6.3).
package admin

import (
	"github.com/prometheus/client_golang/prometheus"

	"github.com/muidea/pg2dm-sync/internal/model"
)

// Metrics owns the dedicated Prometheus registry matching all 12 §6.3 indicators.
type Metrics struct {
	Registry *prometheus.Registry

	ReplicationLagSeconds   *prometheus.GaugeVec
	PGSlotLagBytes          *prometheus.GaugeVec
	LocalQueueBytes         prometheus.Gauge
	LocalQueueLogicalBytes  prometheus.Gauge
	PebbleCompactionsTotal  prometheus.Counter
	ApplyEventsTotal        *prometheus.CounterVec
	BackfillProgressRatio   *prometheus.GaugeVec
	BackfillRowsPerSec      *prometheus.GaugeVec
	BackfillThrottled       *prometheus.GaugeVec
	WorkerState             *prometheus.GaugeVec
	DLQEventsTotal          *prometheus.CounterVec
	ReconcileMismatchTables *prometheus.GaugeVec
}

// NewMetrics initializes and registers all Prometheus collectors.
func NewMetrics() *Metrics {
	reg := prometheus.NewRegistry()
	m := &Metrics{
		Registry: reg,
		ReplicationLagSeconds: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "pg2dm_replication_lag_seconds",
			Help: "Difference between PostgreSQL commit time and DM8 apply commit time in seconds.",
		}, []string{"db"}),
		PGSlotLagBytes: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "pg2dm_pg_slot_lag_bytes",
			Help: "PostgreSQL replication slot WAL lag in bytes.",
		}, []string{"db"}),
		LocalQueueBytes: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "pg2dm_local_queue_bytes",
			Help: "Physical disk space used by Pebble SSTs and WAL in bytes.",
		}),
		LocalQueueLogicalBytes: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "pg2dm_local_queue_logical_bytes",
			Help: "Estimated logical payload bytes queued in Pebble across all databases.",
		}),
		PebbleCompactionsTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "pg2dm_pebble_compactions_total",
			Help: "Total number of explicit Pebble range compactions triggered.",
		}),
		ApplyEventsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "pg2dm_apply_events_total",
			Help: "Total number of events applied to DM8 by operation type.",
		}, []string{"db", "op"}),
		BackfillProgressRatio: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "pg2dm_backfill_progress_ratio",
			Help: "Per-table incremental watermark backfill progress ratio (0.0-1.0).",
		}, []string{"db", "table"}),
		BackfillRowsPerSec: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "pg2dm_backfill_rows_per_sec",
			Help: "Current backfill throughput in rows/sec per database.",
		}, []string{"db"}),
		BackfillThrottled: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "pg2dm_backfill_throttled",
			Help: "Whether backfill is currently throttled by LoadGuard or outside window (0 or 1).",
		}, []string{"db"}),
		WorkerState: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "pg2dm_worker_state",
			Help: "One-hot DBWorker lifecycle state matching the 8-state isomorphic enum.",
		}, []string{"db", "state"}),
		DLQEventsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "pg2dm_dlq_events_total",
			Help: "Total number of events routed to DLQ.",
		}, []string{"db"}),
		ReconcileMismatchTables: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "pg2dm_reconcile_mismatch_tables",
			Help: "Number of tables still mismatched after freeze-window recheck.",
		}, []string{"db"}),
	}

	reg.MustRegister(
		m.ReplicationLagSeconds,
		m.PGSlotLagBytes,
		m.LocalQueueBytes,
		m.LocalQueueLogicalBytes,
		m.PebbleCompactionsTotal,
		m.ApplyEventsTotal,
		m.BackfillProgressRatio,
		m.BackfillRowsPerSec,
		m.BackfillThrottled,
		m.WorkerState,
		m.DLQEventsTotal,
		m.ReconcileMismatchTables,
	)
	return m
}

// SetWorkerState maintains strict 8-state mutual exclusivity for a database (§2.2 / §6.3).
func (m *Metrics) SetWorkerState(db string, active model.WorkerState) {
	if m == nil {
		return
	}
	for _, st := range model.AllWorkerStates {
		v := 0.0
		if st == active {
			v = 1.0
		}
		m.WorkerState.WithLabelValues(db, string(st)).Set(v)
	}
}
