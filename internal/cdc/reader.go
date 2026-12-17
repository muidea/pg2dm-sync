package cdc

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/muidea/pg2dm-sync/internal/config"
	"github.com/muidea/pg2dm-sync/internal/model"
	"github.com/muidea/pg2dm-sync/internal/store"
)

// IsSlotInvalidatedError detects PostgreSQL replication slot invalidation or deletion (§5.1).
func IsSlotInvalidatedError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "replication slot") &&
		(strings.Contains(msg, "does not exist") ||
			strings.Contains(msg, "invalidated") ||
			strings.Contains(msg, "has been invalidated") ||
			strings.Contains(msg, "max_slot_wal_keep_size"))
}

// BackpressureController evaluates Pebble disk vs logical usage to prevent tombstone deadlocks (§2.3).
type BackpressureController struct {
	store           *store.PebbleStore
	maxLocalQueueMB int64
	paused          atomic.Bool
	logger          *slog.Logger
}

// NewBackpressureController creates a controller checking disk space against maxLocalQueueMB.
func NewBackpressureController(st *store.PebbleStore, maxLocalQueueMB int64, logger *slog.Logger) *BackpressureController {
	return &BackpressureController{
		store:           st,
		maxLocalQueueMB: maxLocalQueueMB,
		logger:          logger,
	}
}

// ShouldPausePull checks the 90% disk threshold, attempting ForceCompactAll first when
// logical queued payload is low so tombstones never cause a false backpressure deadlock (§2.3).
func (b *BackpressureController) ShouldPausePull() bool {
	maxBytes := uint64(b.maxLocalQueueMB) << 20
	if maxBytes == 0 {
		b.paused.Store(false)
		return false
	}
	hardThreshold := uint64(float64(maxBytes) * 0.90)
	phys := b.store.DiskSpaceUsageBytes()
	if phys < hardThreshold {
		b.paused.Store(false)
		return false
	}

	logical := uint64(b.store.TotalLogicalQueueBytes())
	lowLogical := uint64(float64(maxBytes) * 0.15)
	if logical < lowLogical {
		if b.logger != nil {
			b.logger.Warn("pebble physical usage >= 90% with low logical queue; forcing compaction to reclaim tombstones",
				"physical_bytes", phys, "logical_bytes", logical)
		}
		_ = b.store.ForceCompactAll()
		phys = b.store.DiskSpaceUsageBytes()
		if phys < hardThreshold {
			b.paused.Store(false)
			return false
		}
	}

	b.paused.Store(true)
	return true
}

// IsPaused reports whether local disk backpressure currently halts WAL pulling.
func (b *BackpressureController) IsPaused() bool {
	return b.paused.Load()
}

// StreamRunner manages a single database's pglogrepl replication stream loop.
type StreamRunner struct {
	dbName        string
	connStr       string
	slotName      string
	pubName       string
	pgVersionNum  int
	assembler     *TxAssembler
	store         *store.PebbleStore
	bp            *BackpressureController
	logger        *slog.Logger
	onSlotInvalid func(error)
	onConnected   func()
}

// NewStreamRunner builds a pglogrepl streaming loop for one database.
func NewStreamRunner(
	dbName, connStr, slotName, pubName string,
	pgVersionNum int,
	assembler *TxAssembler,
	st *store.PebbleStore,
	bp *BackpressureController,
	logger *slog.Logger,
	onSlotInvalid func(error),
) *StreamRunner {
	return &StreamRunner{
		dbName:        dbName,
		connStr:       connStr,
		slotName:      slotName,
		pubName:       pubName,
		pgVersionNum:  pgVersionNum,
		assembler:     assembler,
		store:         st,
		bp:            bp,
		logger:        logger,
		onSlotInvalid: onSlotInvalid,
	}
}

// SetOnConnected registers a callback invoked after StartReplication succeeds.
func (r *StreamRunner) SetOnConnected(fn func()) {
	r.onConnected = fn
}

// Run streams logical replication changes until ctx is cancelled or the slot is invalidated.
func (r *StreamRunner) Run(ctx context.Context) error {
	replConnStr := r.connStr
	if strings.Contains(replConnStr, "?") {
		replConnStr += "&replication=database"
	} else {
		replConnStr += "?replication=database"
	}

	conn, err := pgconn.Connect(ctx, replConnStr)
	if err != nil {
		return fmt.Errorf("connect replication stream for %s: %w", r.dbName, err)
	}
	defer conn.Close(context.Background())

	st, err := r.store.GetDBState(r.dbName)
	if err != nil {
		return err
	}
	var startLSN pglogrepl.LSN
	if st != nil && st.ConfirmedLSN > 0 {
		startLSN = pglogrepl.LSN(st.ConfirmedLSN)
	}

	pluginArgs := []string{"proto_version '2'", "streaming 'on'", fmt.Sprintf("publication_names '%s'", r.pubName)}
	if r.pgVersionNum < 140000 {
		pluginArgs = []string{"proto_version '1'", fmt.Sprintf("publication_names '%s'", r.pubName)}
	}
	if err := pglogrepl.StartReplication(ctx, conn, r.slotName, startLSN, pglogrepl.StartReplicationOptions{
		PluginArgs: pluginArgs,
	}); err != nil {
		if IsSlotInvalidatedError(err) {
			if r.onSlotInvalid != nil {
				r.onSlotInvalid(err)
			}
			return fmt.Errorf("%w: slot invalidated", err)
		}
		return fmt.Errorf("start replication on %s (%s): %w", r.dbName, r.slotName, err)
	}
	if r.onConnected != nil {
		r.onConnected()
	}
	if r.logger != nil {
		r.logger.Debug("logical replication started", "db", r.dbName, "slot", r.slotName, "start_lsn", startLSN.String())
	}

	nextAckDeadline := time.Now().Add(10 * time.Second)
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if r.bp != nil && r.bp.ShouldPausePull() {
			// Still send periodic StandbyStatusUpdate keepalives so PG wal_sender_timeout does not drop the connection.
			if time.Now().After(nextAckDeadline) {
				safeLSN := r.assembler.SafeFlushLSN(0)
				if err := pglogrepl.SendStandbyStatusUpdate(ctx, conn, pglogrepl.StandbyStatusUpdate{
					WALWritePosition: pglogrepl.LSN(safeLSN),
					WALFlushPosition: pglogrepl.LSN(safeLSN),
				}); err != nil {
					return err
				}
				nextAckDeadline = time.Now().Add(10 * time.Second)
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(500 * time.Millisecond):
			}
			continue
		}

		if time.Now().After(nextAckDeadline) {
			safeLSN := r.assembler.SafeFlushLSN(0)
			if err := pglogrepl.SendStandbyStatusUpdate(ctx, conn, pglogrepl.StandbyStatusUpdate{
				WALWritePosition: pglogrepl.LSN(safeLSN),
				WALFlushPosition: pglogrepl.LSN(safeLSN),
			}); err != nil {
				return err
			}
			nextAckDeadline = time.Now().Add(10 * time.Second)
		}

		recvCtx, cancel := context.WithDeadline(ctx, nextAckDeadline)
		rawMsg, err := conn.ReceiveMessage(recvCtx)
		cancel()
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) || pgconn.Timeout(err) {
				continue
			}
			if IsSlotInvalidatedError(err) && r.onSlotInvalid != nil {
				r.onSlotInvalid(err)
			}
			return err
		}

		switch msg := rawMsg.(type) {
		case *pgproto3.ErrorResponse:
			pgErr := pgconn.ErrorResponseToPgError(msg)
			if IsSlotInvalidatedError(pgErr) && r.onSlotInvalid != nil {
				r.onSlotInvalid(pgErr)
			}
			return pgErr
		case *pgproto3.CopyData:
			if len(msg.Data) == 0 {
				continue
			}
			switch msg.Data[0] {
			case pglogrepl.PrimaryKeepaliveMessageByteID:
				pkm, err := pglogrepl.ParsePrimaryKeepaliveMessage(msg.Data[1:])
				if err != nil {
					return err
				}
				safeLSN := r.assembler.SafeFlushLSN(uint64(pkm.ServerWALEnd))
				if pkm.ReplyRequested {
					if err := pglogrepl.SendStandbyStatusUpdate(ctx, conn, pglogrepl.StandbyStatusUpdate{
						WALWritePosition: pglogrepl.LSN(safeLSN),
						WALFlushPosition: pglogrepl.LSN(safeLSN),
					}); err != nil {
						return err
					}
					nextAckDeadline = time.Now().Add(10 * time.Second)
				}
			case pglogrepl.XLogDataByteID:
				xld, err := pglogrepl.ParseXLogData(msg.Data[1:])
				if err != nil {
					return err
				}
				if err := r.assembler.ProcessWALData(ctx, uint64(xld.WALStart), xld.WALData); err != nil {
					return err
				}
			}
		}
	}
}

// ConfigAccessor exposes needed config helpers cleanly.
func StateAllowsHeartbeat(st model.WorkerState, backpressured bool) bool {
	if backpressured {
		return false
	}
	return st == model.StateStreaming || st == model.StateStreamingWithBackfill
}

var _ = config.DefaultConfig
