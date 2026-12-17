package backfill

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/muidea/pg2dm-sync/internal/ddl"
	"github.com/muidea/pg2dm-sync/internal/model"
	"github.com/muidea/pg2dm-sync/internal/store"
)

// ErrRequiresSnapshotMode indicates a keyless small table must use Mode A (export_snapshot).
var ErrRequiresSnapshotMode = errors.New("table has no primary key or unique not-null index; route to export_snapshot")

// SelectBackfillKeys resolves the Keyset cursor columns for a table.
// Physical page offsets (ctid) are strictly disallowed (§3.2).
func SelectBackfillKeys(meta *model.TableMeta, estRows, autoWatermarkRows int64) ([]string, error) {
	if meta == nil {
		return nil, fmt.Errorf("nil TableMeta")
	}
	if len(meta.PKs) > 0 {
		return meta.PKs, nil
	}
	if len(meta.UniqueFallbackCols) > 0 {
		return meta.UniqueFallbackCols, nil
	}
	if estRows >= autoWatermarkRows && autoWatermarkRows > 0 {
		return nil, fmt.Errorf(
			"preflight blocked: table %s.%s (%d est rows) has neither PRIMARY KEY nor UNIQUE NOT NULL index; "+
				"physical ctid watermark is unsafe — add a surrogate key or load via offline static snapshot",
			meta.Schema, meta.Table, estRows,
		)
	}
	return nil, ErrRequiresSnapshotMode
}

// BuildKeysetQuery generates a typed Keyset pagination query avoiding OFFSET (§3.2).
func BuildKeysetQuery(meta *model.TableMeta, keyCols []string, lastPK []model.TypedPKValue, chunkSize int) (string, []any, error) {
	if len(keyCols) == 0 {
		return "", nil, fmt.Errorf("keyCols must not be empty")
	}
	var selectCols []string
	for _, c := range meta.Cols {
		if c.IsGenerated {
			continue
		}
		selectCols = append(selectCols, quotePGIdent(c.Name))
	}
	if len(selectCols) == 0 {
		return "", nil, fmt.Errorf("table %s.%s has no syncable columns", meta.Schema, meta.Table)
	}
	qTable := quotePGIdent(meta.Schema) + "." + quotePGIdent(meta.Table)

	orderParts := make([]string, len(keyCols))
	for i, k := range keyCols {
		orderParts[i] = quotePGIdent(k) + " ASC"
	}

	if len(lastPK) == 0 {
		sql := fmt.Sprintf("SELECT %s FROM %s ORDER BY %s LIMIT $1",
			strings.Join(selectCols, ", "), qTable, strings.Join(orderParts, ", "))
		return sql, []any{chunkSize}, nil
	}
	if len(lastPK) != len(keyCols) {
		return "", nil, fmt.Errorf("last_pk len %d != keyCols len %d", len(lastPK), len(keyCols))
	}

	args := make([]any, 0, len(keyCols)+1)
	if len(keyCols) == 1 {
		castType := pgCastType(lastPK[0].PGType)
		args = append(args, lastPK[0].TextVal, chunkSize)
		sql := fmt.Sprintf("SELECT %s FROM %s WHERE %s > $1::%s ORDER BY %s LIMIT $2",
			strings.Join(selectCols, ", "), qTable, quotePGIdent(keyCols[0]), castType, strings.Join(orderParts, ", "))
		return sql, args, nil
	}

	lhs := make([]string, len(keyCols))
	rhs := make([]string, len(keyCols))
	for i, k := range keyCols {
		lhs[i] = quotePGIdent(k)
		rhs[i] = fmt.Sprintf("$%d::%s", i+1, pgCastType(lastPK[i].PGType))
		args = append(args, lastPK[i].TextVal)
	}
	args = append(args, chunkSize)
	sql := fmt.Sprintf("SELECT %s FROM %s WHERE (%s) > (%s) ORDER BY %s LIMIT $%d",
		strings.Join(selectCols, ", "),
		qTable,
		strings.Join(lhs, ", "),
		strings.Join(rhs, ", "),
		strings.Join(orderParts, ", "),
		len(keyCols)+1,
	)
	return sql, args, nil
}

func pgCastType(pgType string) string {
	t := strings.ToLower(strings.TrimSpace(pgType))
	if t == "" {
		return "text"
	}
	return t
}

func quotePGIdent(id string) string {
	return `"` + strings.ReplaceAll(id, `"`, `""`) + `"`
}

// SignalUpsertSQL builds the single-row-per-table UPSERT query preventing _pg2dm_signal bloat (§3.2).
func SignalUpsertSQL(signalTable string) string {
	return fmt.Sprintf(
		`INSERT INTO public.%s (id, type, data, ts) VALUES ($1, $2, $3, NOW()) `+
			`ON CONFLICT (id) DO UPDATE SET type = EXCLUDED.type, data = EXCLUDED.data, ts = EXCLUDED.ts`,
		quotePGIdent(signalTable),
	)
}

// EnsureSignalTableSQL returns DDL for _pg2dm_signal.
func EnsureSignalTableSQL(signalTable string) string {
	return fmt.Sprintf(
		`CREATE TABLE IF NOT EXISTS public.%s (id TEXT PRIMARY KEY, type TEXT NOT NULL, data TEXT NOT NULL, ts TIMESTAMPTZ NOT NULL DEFAULT NOW())`,
		quotePGIdent(signalTable),
	)
}

// WatermarkSource abstracts source PG short read-only chunk reads, signals, and load sampling.
type WatermarkSource interface {
	ExecSignal(ctx context.Context, sql string, id, sigType, data string) error
	ReadChunk(ctx context.Context, meta *model.TableMeta, keyCols []string, query string, args []any) (rows []*model.QueueEvent, maxPK []model.TypedPKValue, approxBytes int, err error)
	SampleLoad(ctx context.Context) (activeConns int, slotLagMB int64, err error)
}

// IndexApplier creates deferred compatible B-Tree indexes idempotently on DM8 (§3.2).
type IndexApplier interface {
	EnsureIndexOnline(ctx context.Context, meta *model.TableMeta, idx model.IndexMeta) error
}

// GhostRowCleaner deletes extra ghost rows on target DM8 within a resynced keyset chunk (§5.3).
// When upperInclusive is empty, it cleans rows strictly greater than lowerExclusive (tail cleanup).
type GhostRowCleaner interface {
	CleanGhostRows(ctx context.Context, meta *model.TableMeta, keyCols []string, lowerExclusive, upperInclusive []model.TypedPKValue, sourcePKs [][]model.TypedPKValue) (int, error)
}

// BarrierTracker coordinates waiting for DM Applier to commit a specific chunk barrier before advancing.
type BarrierTracker struct {
	mu      sync.Mutex
	waiters map[uint64]chan error
}

// NewBarrierTracker creates a barrier completion waiter.
func NewBarrierTracker() *BarrierTracker {
	return &BarrierTracker{waiters: make(map[uint64]chan error)}
}

// Register creates a notification channel for chunkID before writing OPEN_WINDOW.
func (b *BarrierTracker) Register(chunkID uint64) <-chan error {
	b.mu.Lock()
	defer b.mu.Unlock()
	ch := make(chan error, 1)
	b.waiters[chunkID] = ch
	return ch
}

// Notify resolves a waiting chunk (err == nil means committed on DM8; non-nil aborts/retries).
func (b *BarrierTracker) Notify(chunkID uint64, err error) {
	b.mu.Lock()
	ch, ok := b.waiters[chunkID]
	if ok {
		delete(b.waiters, chunkID)
	}
	b.mu.Unlock()
	if ok {
		select {
		case ch <- err:
		default:
		}
	}
}

// WatermarkRunner executes Mode B Keyset watermark backfill for a single table.
type WatermarkRunner struct {
	dbName       string
	signalTable  string
	chunkSize    int
	deferIndexes bool
	identCase    string
	store        *store.PebbleStore
	source       WatermarkSource
	indexApplier IndexApplier
	limiter      *DualRateLimiter
	loadGuard    *LoadGuard
	barriers     *BarrierTracker
	onThrottled  func(throttled bool)
	isPaused     func() bool
	ghostCleaner GhostRowCleaner
	onProgress   func(table string, ratio float64, rowsPerSec float64, slotLagBytes int64)
}

// NewWatermarkRunner constructs a table backfill runner.
func NewWatermarkRunner(
	dbName, signalTable string,
	chunkSize int,
	deferIndexes bool,
	identCase string,
	st *store.PebbleStore,
	src WatermarkSource,
	idxApplier IndexApplier,
	limiter *DualRateLimiter,
	guard *LoadGuard,
	barriers *BarrierTracker,
	onThrottled func(bool),
) *WatermarkRunner {
	return &WatermarkRunner{
		dbName:       dbName,
		signalTable:  signalTable,
		chunkSize:    chunkSize,
		deferIndexes: deferIndexes,
		identCase:    identCase,
		store:        st,
		source:       src,
		indexApplier: idxApplier,
		limiter:      limiter,
		loadGuard:    guard,
		barriers:     barriers,
		onThrottled:  onThrottled,
	}
}

// SetPausedCheck registers a worker pause predicate checked between backfill chunks.
func (r *WatermarkRunner) SetPausedCheck(fn func() bool) { r.isPaused = fn }

// SetGhostCleaner registers an optional ghost-row cleaner used during table resync (§5.3).
func (r *WatermarkRunner) SetGhostCleaner(c GhostRowCleaner) { r.ghostCleaner = c }

// SetProgressHook registers a callback emitting backfill ratio, throughput, and PG slot lag metrics.
func (r *WatermarkRunner) SetProgressHook(fn func(table string, ratio float64, rowsPerSec float64, slotLagBytes int64)) {
	r.onProgress = fn
}

// RunTable resumes or executes full Keyset watermark backfill and builds deferred ONLINE indexes.
func (r *WatermarkRunner) RunTable(ctx context.Context, meta *model.TableMeta, estRows, autoWatermarkRows int64) error {
	return r.RunTableWithOptions(ctx, meta, estRows, autoWatermarkRows, false)
}

// RunTableWithOptions runs Keyset watermark backfill with optional ghost-row cleanup for table resync.
func (r *WatermarkRunner) RunTableWithOptions(ctx context.Context, meta *model.TableMeta, estRows, autoWatermarkRows int64, cleanGhosts bool) error {
	keyCols, err := SelectBackfillKeys(meta, estRows, autoWatermarkRows)
	if err != nil {
		return err
	}
	fqTable := meta.Schema + "." + meta.Table
	st, err := r.store.GetBackfillState(r.dbName, fqTable)
	if err != nil {
		return err
	}
	if st == nil {
		st = &model.BackfillTableState{
			Table:           fqTable,
			Mode:            "incremental_watermark",
			PKCols:          keyCols,
			EstTotalRows:    estRows,
			DeferredIndexes: meta.DeferredIndexes,
		}
		if err := r.store.SaveBackfillState(r.dbName, st); err != nil {
			return err
		}
	}

	signalSQL := SignalUpsertSQL(r.signalTable)
	var lastSampleAt time.Time
	var lastActiveConns int
	var lastLagMB int64

	for !st.Done {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if r.isPaused != nil && r.isPaused() {
			if err := sleepWithCtx(ctx, 500*time.Millisecond); err != nil {
				return err
			}
			continue
		}
		if r.loadGuard != nil {
			sampleInt := r.loadGuard.SampleInterval()
			if lastSampleAt.IsZero() || time.Since(lastSampleAt) >= sampleInt {
				if active, lagMB, sErr := r.source.SampleLoad(ctx); sErr == nil {
					lastActiveConns = active
					lastLagMB = lagMB
					lastSampleAt = time.Now()
				}
			}
			sleepDur, throttled := r.loadGuard.Evaluate(lastActiveConns, lastLagMB)
			if r.onThrottled != nil {
				r.onThrottled(throttled)
			}
			if sleepDur > 0 {
				if err := sleepWithCtx(ctx, sleepDur); err != nil {
					return err
				}
			}
		}

		// Gate on manual pause and active time window before opening a WAL window.
		if r.limiter != nil {
			if err := r.limiter.WaitChunk(ctx, 0, 0); err != nil {
				return err
			}
		}

		query, args, err := BuildKeysetQuery(meta, keyCols, st.LastPK, r.chunkSize)
		if err != nil {
			return err
		}
		chunkID, err := r.store.NextChunkID(r.dbName)
		if err != nil {
			return err
		}
		waitCh := r.barriers.Register(chunkID)
		prevLastPK := append([]model.TypedPKValue(nil), st.LastPK...)
		chunkStart := time.Now()

		openPayload, _ := json.Marshal(map[string]any{"type": "OPEN_WINDOW", "table": fqTable, "chunk_id": chunkID})
		if err := r.source.ExecSignal(ctx, signalSQL, fqTable, "OPEN_WINDOW", string(openPayload)); err != nil {
			r.barriers.Notify(chunkID, err)
			return fmt.Errorf("write OPEN_WINDOW for %s: %w", fqTable, err)
		}

		rows, maxPK, approxBytes, readErr := r.source.ReadChunk(ctx, meta, keyCols, query, args)
		if readErr != nil {
			r.sendAbortSignal(fqTable, chunkID, signalSQL)
			r.barriers.Notify(chunkID, readErr)
			return readErr
		}

		if len(rows) > 0 {
			if err := r.store.WriteBackfillChunk(r.dbName, fqTable, chunkID, rows); err != nil {
				r.sendAbortSignal(fqTable, chunkID, signalSQL)
				r.barriers.Notify(chunkID, err)
				return err
			}
		}

		closePayload, _ := json.Marshal(map[string]any{
			"type":         "CLOSE_WINDOW",
			"table":        fqTable,
			"chunk_id":     chunkID,
			"chunk_max_pk": maxPK,
		})
		if err := r.source.ExecSignal(ctx, signalSQL, fqTable, "CLOSE_WINDOW", string(closePayload)); err != nil {
			r.sendAbortSignal(fqTable, chunkID, signalSQL)
			_ = r.store.DeleteBackfillChunk(r.dbName, fqTable, chunkID)
			r.barriers.Notify(chunkID, err)
			return err
		}

		// Wait until DM Applier commits the barrier + chunk atomically to DM8 (§3.2).
		select {
		case <-ctx.Done():
			r.sendAbortSignal(fqTable, chunkID, signalSQL)
			r.barriers.Notify(chunkID, ctx.Err())
			return ctx.Err()
		case waitErr := <-waitCh:
			if waitErr != nil {
				// Window was aborted (e.g., TRUNCATE/timeout/DLQ); clean staged chunk and re-read latest state.
				_ = r.store.DeleteBackfillChunk(r.dbName, fqTable, chunkID)
				latest, _ := r.store.GetBackfillState(r.dbName, fqTable)
				if latest != nil {
					st = latest
				}
				continue
			}
		}

		// Re-read authoritative state saved atomically by Applier during AckQueueRange.
		latest, err := r.store.GetBackfillState(r.dbName, fqTable)
		if err != nil {
			return err
		}
		if latest != nil {
			// Detect concurrent TRUNCATE reset while this chunk was in flight (cursor cleared to nil).
			if len(rows) > 0 && len(latest.LastPK) == 0 && latest.DoneChunks == 0 {
				st = latest
				continue
			}
			st = latest
		}

		if cleanGhosts && r.ghostCleaner != nil {
			if len(rows) > 0 {
				sourcePKs := extractRowPKs(meta, keyCols, rows)
				if _, err := r.ghostCleaner.CleanGhostRows(ctx, meta, keyCols, prevLastPK, maxPK, sourcePKs); err != nil {
					return fmt.Errorf("clean ghost rows in range on %s: %w", fqTable, err)
				}
			}
			if len(rows) < r.chunkSize {
				tailLower := maxPK
				if len(rows) == 0 {
					tailLower = prevLastPK
				}
				if _, err := r.ghostCleaner.CleanGhostRows(ctx, meta, keyCols, tailLower, nil, nil); err != nil {
					return fmt.Errorf("clean trailing ghost rows on %s: %w", fqTable, err)
				}
			}
		}

		if len(rows) < r.chunkSize {
			st.Done = true
			if err := r.store.UpdateBackfillState(r.dbName, fqTable, func(s *model.BackfillTableState) {
				s.Done = true
			}); err != nil {
				return err
			}
		}

		if r.onProgress != nil {
			elapsed := time.Since(chunkStart).Seconds()
			if elapsed < 0.001 {
				elapsed = 0.001
			}
			rps := float64(len(rows)) / elapsed
			ratio := 0.0
			if st.Done {
				ratio = 1.0
			} else if st.EstTotalRows > 0 {
				ratio = float64(st.DoneRows) / float64(st.EstTotalRows)
				if ratio > 0.99 {
					ratio = 0.99
				}
			}
			r.onProgress(fqTable, ratio, rps, lastLagMB<<20)
		}

		if r.limiter != nil {
			if approxBytes <= 0 && len(rows) > 0 {
				approxBytes = len(rows) * 128
			}
			if err := r.limiter.WaitChunk(ctx, len(rows), approxBytes); err != nil {
				return err
			}
		}
	}

	// Build deferred compatible B-Tree indexes serially online (§3.2 / P1-7).
	if r.deferIndexes && !st.IndexesBuilt && r.indexApplier != nil {
		for _, idx := range meta.DeferredIndexes {
			if !idx.Compatible {
				continue
			}
			for r.isPaused != nil && r.isPaused() {
				if err := sleepWithCtx(ctx, 500*time.Millisecond); err != nil {
					return err
				}
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if err := r.indexApplier.EnsureIndexOnline(ctx, meta, idx); err != nil {
				return fmt.Errorf("create deferred index %s on %s: %w", idx.Name, fqTable, err)
			}
		}
		st.IndexesBuilt = true
		if err := r.store.UpdateBackfillState(r.dbName, fqTable, func(s *model.BackfillTableState) {
			s.IndexesBuilt = true
		}); err != nil {
			return err
		}
	}
	return nil
}

func (r *WatermarkRunner) sendAbortSignal(fqTable string, chunkID uint64, signalSQL string) {
	abortCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	abortPayload, _ := json.Marshal(map[string]any{"type": "ABORT_WINDOW", "table": fqTable, "chunk_id": chunkID})
	_ = r.source.ExecSignal(abortCtx, signalSQL, fqTable, "ABORT_WINDOW", string(abortPayload))
}

func extractRowPKs(meta *model.TableMeta, keyCols []string, rows []*model.QueueEvent) [][]model.TypedPKValue {
	pks := make([][]model.TypedPKValue, 0, len(rows))
	for _, ev := range rows {
		colMap := make(map[string]model.ColValueData, len(ev.NewCols))
		for _, c := range ev.NewCols {
			colMap[c.Name] = c
		}
		pk := make([]model.TypedPKValue, 0, len(keyCols))
		valid := true
		for _, k := range keyCols {
			cv, ok := colMap[k]
			if !ok || cv.Kind != model.ColValue {
				valid = false
				break
			}
			cm, _ := meta.ColByName(k)
			txtVal := string(cv.Data)
			if cv.Binary {
				txtVal = `\x` + hex.EncodeToString(cv.Data)
			}
			pk = append(pk, model.TypedPKValue{
				Col:     k,
				PGOID:   cm.PGOID,
				PGType:  cm.PGType,
				TextVal: txtVal,
			})
		}
		if valid && len(pk) == len(keyCols) {
			pks = append(pks, pk)
		}
	}
	return pks
}

// Unused import check guard when ddl package is used for index SQL formatting.
var _ = ddl.BuildCreateIndexOnlineSQL
