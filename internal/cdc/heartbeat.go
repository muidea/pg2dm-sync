package cdc

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/muidea/pg2dm-sync/internal/model"
)

// HeartbeatExec abstracts PG SQL execution for periodic heartbeat updates.
type HeartbeatExec interface {
	ExecContext(ctx context.Context, sql string, args ...any) error
}

// HeartbeatWorker periodically updates _pg2dm_heartbeat to prevent inactive DB slots
// from pinning old WAL, and automatically suspends on PAUSED/ERROR/SLOT_INVALIDATED or backpressure (§5.1).
type HeartbeatWorker struct {
	dbName        string
	tableName     string
	interval      time.Duration
	exec          HeartbeatExec
	getState      func() model.WorkerState
	isBackpressed func() bool
	logger        *slog.Logger
}

// NewHeartbeatWorker constructs a per-DB heartbeat updater.
func NewHeartbeatWorker(
	dbName, tableName string,
	interval time.Duration,
	exec HeartbeatExec,
	getState func() model.WorkerState,
	isBackpressed func() bool,
	logger *slog.Logger,
) *HeartbeatWorker {
	return &HeartbeatWorker{
		dbName:        dbName,
		tableName:     tableName,
		interval:      interval,
		exec:          exec,
		getState:      getState,
		isBackpressed: isBackpressed,
		logger:        logger,
	}
}

// EnsureHeartbeatTable creates the single-row heartbeat table if missing.
func EnsureHeartbeatTable(ctx context.Context, exec HeartbeatExec, tableName string) error {
	qTbl := `"` + strings.ReplaceAll(tableName, `"`, `""`) + `"`
	sql := fmt.Sprintf(`CREATE TABLE IF NOT EXISTS public.%s (id INT PRIMARY KEY, ts TIMESTAMPTZ NOT NULL DEFAULT NOW())`, qTbl)
	return exec.ExecContext(ctx, sql)
}

// BeatOnce executes a single heartbeat tick unless suspended by worker state or backpressure.
func (h *HeartbeatWorker) BeatOnce(ctx context.Context) (sent bool, err error) {
	st := model.StateStreaming
	if h.getState != nil {
		st = h.getState()
	}
	bp := false
	if h.isBackpressed != nil {
		bp = h.isBackpressed()
	}
	if !StateAllowsHeartbeat(st, bp) {
		return false, nil
	}
	qTbl := `"` + strings.ReplaceAll(h.tableName, `"`, `""`) + `"`
	sql := fmt.Sprintf(`INSERT INTO public.%s (id, ts) VALUES (1, NOW()) ON CONFLICT (id) DO UPDATE SET ts = EXCLUDED.ts`, qTbl)
	if err := h.exec.ExecContext(ctx, sql); err != nil {
		return false, err
	}
	return true, nil
}

// Run ticks until ctx is cancelled.
func (h *HeartbeatWorker) Run(ctx context.Context) {
	ticker := time.NewTicker(h.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if _, err := h.BeatOnce(ctx); err != nil && h.logger != nil {
				h.logger.Warn("heartbeat write failed", "db", h.dbName, "error", err)
			}
		}
	}
}
