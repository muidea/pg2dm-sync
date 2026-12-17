package backfill

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/muidea/pg2dm-sync/internal/model"
	"github.com/muidea/pg2dm-sync/internal/store"
)

// SnapshotSession abstracts the PG export_snapshot replication connection + COPY readers
// and DM8 cleanup on disconnect (§3.2 Mode A).
type SnapshotSession interface {
	// OpenSlotAndExportSnapshot creates a logical slot and keeps the replication conn idle open.
	OpenSlotAndExportSnapshot(ctx context.Context) (snapshotName string, consistentLSN uint64, err error)
	// CopyTable runs REPEATABLE READ + SET TRANSACTION SNAPSHOT + COPY TO STDOUT and writes into DM8.
	CopyTable(ctx context.Context, snapshotName string, meta *model.TableMeta) (rowsCopied int64, err error)
	// ResetOnFailure truncates partially copied DM tables and drops the aborted PG slot.
	ResetOnFailure(ctx context.Context, tables []*model.TableMeta) error
	// Close closes the idle replication connection after all COPY workers commit.
	Close() error
}

// SnapshotRunner executes Mode A (export_snapshot) for small/medium databases or keyless small tables.
type SnapshotRunner struct {
	dbName  string
	workers int
	store   *store.PebbleStore
	sess    SnapshotSession
}

// NewSnapshotRunner constructs a Mode A snapshot copier.
func NewSnapshotRunner(dbName string, workers int, st *store.PebbleStore, sess SnapshotSession) *SnapshotRunner {
	if workers <= 0 {
		workers = 2
	}
	return &SnapshotRunner{
		dbName:  dbName,
		workers: workers,
		store:   st,
		sess:    sess,
	}
}

// Run executes snapshot export -> concurrent table copy -> state transition to STREAMING,
// or full cleanup + rollback to NEW if the snapshot replication connection drops mid-copy (§3.2).
func (r *SnapshotRunner) Run(ctx context.Context, tables []*model.TableMeta) (uint64, error) {
	if err := r.store.SaveDBState(&model.DBState{
		DB:     r.dbName,
		Status: model.StateSnapshotCopy,
	}); err != nil {
		return 0, err
	}

	snapName, consistentLSN, err := r.sess.OpenSlotAndExportSnapshot(ctx)
	if err != nil {
		_ = r.store.SaveDBState(&model.DBState{DB: r.dbName, Status: model.StateError, LastError: err.Error()})
		return 0, fmt.Errorf("open export snapshot for %s: %w", r.dbName, err)
	}
	defer r.sess.Close()

	workCh := make(chan *model.TableMeta, len(tables))
	for _, t := range tables {
		workCh <- t
	}
	close(workCh)

	copyCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var wg sync.WaitGroup
	var firstErr error
	var errOnce sync.Once

	n := r.workers
	if n > len(tables) && len(tables) > 0 {
		n = len(tables)
	}
	if len(tables) == 0 {
		n = 0
	}

	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for meta := range workCh {
				if copyCtx.Err() != nil {
					return
				}
				if _, err := r.sess.CopyTable(copyCtx, snapName, meta); err != nil {
					errOnce.Do(func() {
						firstErr = err
						cancel()
					})
					return
				}
			}
		}()
	}
	wg.Wait()

	if firstErr != nil {
		// Snapshot invalidated on disconnect/failure: truncate partial DM tables, drop slot, reset NEW (§3.2).
		_ = r.sess.ResetOnFailure(context.Background(), tables)
		_ = r.store.SaveDBState(&model.DBState{
			DB:        r.dbName,
			Status:    model.StateNew,
			LastError: "snapshot copy interrupted; cleaned partial target tables and reset to NEW: " + firstErr.Error(),
		})
		return 0, firstErr
	}

	if err := r.store.SaveDBState(&model.DBState{
		DB:           r.dbName,
		Status:       model.StateStreaming,
		ConfirmedLSN: consistentLSN,
		AppliedLSN:   consistentLSN,
	}); err != nil {
		return 0, err
	}
	return consistentLSN, nil
}

func sleepWithCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
