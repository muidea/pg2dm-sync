package applier

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/muidea/pg2dm-sync/internal/backfill"
	"github.com/muidea/pg2dm-sync/internal/config"
	"github.com/muidea/pg2dm-sync/internal/model"
	"github.com/muidea/pg2dm-sync/internal/store"
)

var errWorkerPaused = errors.New("worker paused")

// SourceRowFetcher fetches a current complete row (including TOAST columns) from PostgreSQL
// when a partial UnchangedToast UPDATE finds 0 rows on DM8 past the backfill cursor (§3.5).
type SourceRowFetcher func(ctx context.Context, meta *model.TableMeta, pk []model.TypedPKValue) ([]model.ColValueData, bool, error)

// ApplyMetricsHooks exposes counters/gauges to Prometheus without coupling packages.
type ApplyMetricsHooks struct {
	OnApplyEvent func(db, op string, count int)
	OnDLQ        func(db string, count int)
	OnLagSeconds func(db string, lag float64)
}

// WorkerApplier is the sole DM8 writer for a single database (§2.2 / §3.5).
type WorkerApplier struct {
	dbName        string
	cfg           *config.Config
	store         *store.PebbleStore
	target        TargetExecutor
	fetchSource   SourceRowFetcher
	barriers      *backfill.BarrierTracker
	hooks         ApplyMetricsHooks
	logger        *slog.Logger
	onPauseWorker func(reason string)
}

// NewWorkerApplier constructs a single-database DM8 applier.
func NewWorkerApplier(
	dbName string,
	cfg *config.Config,
	st *store.PebbleStore,
	target TargetExecutor,
	fetchSource SourceRowFetcher,
	barriers *backfill.BarrierTracker,
	hooks ApplyMetricsHooks,
	logger *slog.Logger,
	onPauseWorker func(string),
) *WorkerApplier {
	return &WorkerApplier{
		dbName:        dbName,
		cfg:           cfg,
		store:         st,
		target:        target,
		fetchSource:   fetchSource,
		barriers:      barriers,
		hooks:         hooks,
		logger:        logger,
		onPauseWorker: onPauseWorker,
	}
}

// ProcessOnce drains up to batch_size confirmed events from Pebble and commits them to DM8.
// Returns processed count and whether more work may remain immediately.
func (a *WorkerApplier) ProcessOnce(ctx context.Context) (int, error) {
	st, err := a.store.GetDBState(a.dbName)
	if err != nil {
		return 0, err
	}
	if st == nil || st.ConfirmedLSN == 0 {
		return 0, nil
	}
	if st.Status == model.StatePaused || st.Status == model.StateSlotInvalidated || st.Status == model.StateOrphaned {
		return 0, nil
	}

	recs, err := a.store.ReadQueueBatch(a.dbName, st.ConfirmedLSN, a.cfg.Sync.BatchSize)
	if err != nil {
		return 0, err
	}
	if len(recs) == 0 {
		return 0, nil
	}

	metaLookup := func(oid, ver uint32) (*model.TableMeta, error) {
		if ver == 0 {
			m, err := a.store.GetLatestTableMeta(a.dbName, oid)
			if err == nil && m != nil {
				return m, nil
			}
		}
		m, err := a.store.GetTableMeta(a.dbName, oid, ver)
		if err != nil {
			return nil, err
		}
		if m == nil {
			m, err = a.store.GetLatestTableMeta(a.dbName, oid)
		}
		if err != nil || m == nil {
			return nil, fmt.Errorf("missing TableMeta for db=%s oid=%d ver=%d", a.dbName, oid, ver)
		}
		return m, nil
	}

	events := make([]*model.QueueEvent, len(recs))
	for i := range recs {
		events[i] = recs[i].Event
	}
	groups, err := CoalesceEvents(events, a.cfg.Sync.PreserveTxOrder, metaLookup)
	if err != nil {
		return 0, err
	}

	// Execute group by group, mapping each group back to its exact Pebble record slice for safe partial acking!
	recIdx := 0
	for _, grp := range groups {
		var grpRecs []store.QueueRecord
		if grp.BarrierEv != nil {
			if recIdx >= len(recs) || recs[recIdx].Event != grp.BarrierEv {
				return 0, fmt.Errorf("applier barrier group alignment mismatch at index %d", recIdx)
			}
			grpRecs = recs[recIdx : recIdx+1]
			recIdx++
		} else {
			startIdx := recIdx
			for recIdx < len(recs) {
				ev := recs[recIdx].Event
				if ev.Op == model.OpDDL || ev.Op == model.OpTruncate || ev.Op == model.OpBackfillChunkBarrier {
					break
				}
				recIdx++
			}
			grpRecs = recs[startIdx:recIdx]
		}
		if len(grpRecs) == 0 {
			continue
		}

		if err := a.executeGroupWithRetry(ctx, grp, grpRecs, metaLookup); err != nil {
			if errors.Is(err, errWorkerPaused) {
				// Keep WorkerApplier Run loop alive while PAUSED so POST /resume seamlessly resumes applying.
				return 0, nil
			}
			return 0, err
		}
	}

	return len(recs), nil
}

func (a *WorkerApplier) executeGroupWithRetry(
	ctx context.Context,
	grp StepGroup,
	grpRecs []store.QueueRecord,
	metaLookup MetaLookup,
) error {
	backoff := 500 * time.Millisecond
	retries := 0
	for {
		err := a.executeGroupOnce(ctx, grp, grpRecs, metaLookup)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if IsDMTransientError(err) {
			retries++
			if a.logger != nil {
				a.logger.Warn("transient DM8 apply error, backing off",
					"db", a.dbName, "retry", retries, "backoff", backoff, "error", err)
			}
			t := time.NewTimer(backoff)
			select {
			case <-ctx.Done():
				t.Stop()
				return ctx.Err()
			case <-t.C:
			}
			backoff *= 2
			if backoff > 30*time.Second {
				backoff = 30 * time.Second
			}
			continue
		}

		// Non-transient error: handle per on_apply_error policy (§5.2).
		if a.cfg.Sync.OnApplyError == "dlq" {
			if a.logger != nil && a.cfg.Server.DebugLogRowValues {
				a.logger.Debug("routing failed events to DLQ (debug_log_row_values enabled)",
					"db", a.dbName, "count", len(grpRecs), "error", err, "first_op", grpRecs[0].Event.Op.String())
			}
			for _, r := range grpRecs {
				if _, dlqErr := a.store.AppendDLQ(a.dbName, r.Event, err.Error(), retries); dlqErr != nil {
					return dlqErr
				}
			}
			if a.hooks.OnDLQ != nil {
				a.hooks.OnDLQ(a.dbName, len(grpRecs))
			}
			var dropped int64
			for _, r := range grpRecs {
				dropped += r.RawBytes
			}
			last := grpRecs[len(grpRecs)-1]
			appliedLSN := last.CommitLSN
			if last.Event != nil && last.Event.TxEndLSN > appliedLSN {
				appliedLSN = last.Event.TxEndLSN
			}
			var bfAck *store.BackfillAckUpdate
			if grp.BarrierEv != nil && grp.BarrierEv.Op == model.OpBackfillChunkBarrier && grp.BarrierEv.Barrier != nil {
				bfAck = &store.BackfillAckUpdate{
					Table:   grp.BarrierEv.Barrier.Table,
					ChunkID: grp.BarrierEv.Barrier.ChunkID,
				}
			}
			if ackErr := a.store.AckQueueRange(a.dbName, grpRecs[0].Key, last.Key, appliedLSN, dropped, bfAck); ackErr != nil {
				return ackErr
			}
			if bfAck != nil && a.barriers != nil {
				a.barriers.Notify(bfAck.ChunkID, err)
			}
			return nil
		}

		if a.onPauseWorker != nil {
			a.onPauseWorker(err.Error())
		}
		return fmt.Errorf("%w: %s: %v", errWorkerPaused, a.dbName, err)
	}
}

func (a *WorkerApplier) executeGroupOnce(
	ctx context.Context,
	grp StepGroup,
	grpRecs []store.QueueRecord,
	metaLookup MetaLookup,
) error {
	// 1. Apply DML steps in the group.
	if len(grp.Steps) > 0 {
		zeroPartials, err := a.target.ApplySteps(ctx, grp.Steps, metaLookup)
		if err != nil {
			return err
		}
		if len(zeroPartials) > 0 {
			if err := a.handleZeroRowPartials(ctx, zeroPartials, metaLookup); err != nil {
				return err
			}
		}
		if a.hooks.OnApplyEvent != nil {
			for _, st := range grp.Steps {
				a.hooks.OnApplyEvent(a.dbName, stepOpLabel(st.Kind), 1)
			}
		}
	}

	// 2. Apply hard barrier event if present.
	var bfAck *store.BackfillAckUpdate
	if grp.BarrierEv != nil {
		bEv := grp.BarrierEv
		switch bEv.Op {
		case model.OpDDL:
			if bEv.DDL != nil && len(bEv.DDL.SQLs) > 0 {
				if err := a.target.ExecDDL(ctx, bEv.TableOID, bEv.DDL.SQLs); err != nil {
					return err
				}
			}
			if a.hooks.OnApplyEvent != nil {
				a.hooks.OnApplyEvent(a.dbName, "ddl", 1)
			}
		case model.OpTruncate:
			meta, err := metaLookup(bEv.TableOID, bEv.SchemaVer)
			if err != nil {
				return err
			}
			if err := a.target.ExecDDL(ctx, bEv.TableOID, []string{BuildTruncateSQL(meta, a.cfg.TargetDM.IdentifierCase)}); err != nil {
				return err
			}
			fq := bEv.Schema + "." + bEv.Table
			if err := a.store.UpdateBackfillState(a.dbName, fq, func(bfSt *model.BackfillTableState) {
				if !bfSt.Done {
					bfSt.LastPK = nil
					bfSt.DoneChunks = 0
					bfSt.DoneRows = 0
				}
			}); err != nil {
				return err
			}
			_ = a.store.ClearTableBackfillChunks(a.dbName, fq)
			if a.hooks.OnApplyEvent != nil {
				a.hooks.OnApplyEvent(a.dbName, "truncate", 1)
			}
		case model.OpBackfillChunkBarrier:
			if bEv.Barrier != nil {
				chunkRows, err := a.store.ReadBackfillChunk(a.dbName, bEv.Barrier.Table, bEv.Barrier.ChunkID)
				if err != nil {
					return err
				}
				if len(chunkRows) > 0 {
					meta, err := metaLookup(chunkRows[0].TableOID, chunkRows[0].SchemaVer)
					if err != nil {
						return err
					}
					if err := a.target.ApplyBackfillChunk(ctx, meta, chunkRows); err != nil {
						return err
					}
					if a.hooks.OnApplyEvent != nil {
						a.hooks.OnApplyEvent(a.dbName, "backfill_insert", len(chunkRows))
					}
				}
				bfSt, _ := a.store.GetBackfillState(a.dbName, bEv.Barrier.Table)
				if bfSt != nil {
					bfSt.DoneChunks++
					bfSt.DoneRows += int64(len(chunkRows))
					if len(bEv.Barrier.ChunkMaxPK) > 0 {
						bfSt.LastPK = bEv.Barrier.ChunkMaxPK
					}
				}
				bfAck = &store.BackfillAckUpdate{
					Table:   bEv.Barrier.Table,
					ChunkID: bEv.Barrier.ChunkID,
					State:   bfSt,
				}
			}
		}
	}

	// 3. Atomically ack Pebble range [first, last], advance applied_lsn, and clean bf_chunk if barrier!
	var dropped int64
	for _, r := range grpRecs {
		dropped += r.RawBytes
	}
	last := grpRecs[len(grpRecs)-1]
	appliedLSN := last.CommitLSN
	if last.Event != nil && last.Event.TxEndLSN > appliedLSN {
		appliedLSN = last.Event.TxEndLSN
	}
	if err := a.store.AckQueueRange(a.dbName, grpRecs[0].Key, last.Key, appliedLSN, dropped, bfAck); err != nil {
		return err
	}
	if bfAck != nil && a.barriers != nil {
		if a.logger != nil {
			a.logger.Debug("notifying watermark barrier committed", "db", a.dbName, "table", bfAck.Table, "chunk_id", bfAck.ChunkID)
		}
		a.barriers.Notify(bfAck.ChunkID, nil)
	}
	if a.hooks.OnLagSeconds != nil && last.Event != nil && last.Event.CommitTimeUnixNano > 0 {
		lag := time.Since(time.Unix(0, last.Event.CommitTimeUnixNano)).Seconds()
		if lag < 0 {
			lag = 0
		}
		a.hooks.OnLagSeconds(a.dbName, lag)
	}
	return nil
}

// handleZeroRowPartials executes the §3.5 UnchangedToast 0-row fallback protocol:
//   - If STREAMING_WITH_BACKFILL and pk > table_last_pk (not yet backfilled): skip safely.
//   - Otherwise (past cursor or pure STREAMING): fetch full row from source PG and MERGE;
//     if absent on source PG (subsequently deleted), skip safely.
func (a *WorkerApplier) handleZeroRowPartials(ctx context.Context, partials []ApplyStep, metaLookup MetaLookup) error {
	dbSt, err := a.store.GetDBState(a.dbName)
	if err != nil {
		return err
	}
	inBackfill := dbSt != nil && dbSt.Status == model.StateStreamingWithBackfill

	var repairSteps []ApplyStep
	for _, st := range partials {
		meta, err := metaLookup(st.TableOID, st.SchemaVer)
		if err != nil {
			return err
		}
		targetPK := st.NewPK
		if len(targetPK) == 0 {
			targetPK = st.OldPK
		}
		if inBackfill {
			bfSt, _ := a.store.GetBackfillState(a.dbName, meta.Schema+"."+meta.Table)
			if bfSt != nil && !bfSt.Done {
				if len(bfSt.LastPK) == 0 || model.CompareTypedPK(targetPK, bfSt.LastPK) > 0 {
					// Not yet reached by keyset cursor -> Backfiller will load full latest row.
					continue
				}
			}
		}

		if a.fetchSource == nil {
			return fmt.Errorf("UnchangedToast 0-row fallback requires SourceRowFetcher for %s.%s", meta.Schema, meta.Table)
		}
		fullCols, found, err := a.fetchSource(ctx, meta, targetPK)
		if err != nil {
			return fmt.Errorf("source fallback query on %s.%s: %w", meta.Schema, meta.Table, err)
		}
		if !found {
			// Row was subsequently deleted on source; skip safely.
			continue
		}
		repairSteps = append(repairSteps, ApplyStep{
			Kind:      StepUpsert,
			DB:        a.dbName,
			TableOID:  st.TableOID,
			SchemaVer: st.SchemaVer,
			Schema:    st.Schema,
			Table:     st.Table,
			NewCols:   fullCols,
			KeyCols:   meta.BackfillKeyCols(),
			NewPK:     targetPK,
		})
	}
	if len(repairSteps) > 0 {
		_, err := a.target.ApplySteps(ctx, repairSteps, metaLookup)
		return err
	}
	return nil
}

// Run polls Pebble and drains batches until ctx cancels.
func (a *WorkerApplier) Run(ctx context.Context) error {
	flushWait := a.cfg.Sync.BatchFlushInterval.Duration
	if flushWait <= 0 {
		flushWait = 300 * time.Millisecond
	}
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		n, err := a.ProcessOnce(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}
		if n >= a.cfg.Sync.BatchSize {
			continue
		}
		t := time.NewTimer(flushWait)
		select {
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		case <-t.C:
		}
	}
}

func stepOpLabel(k StepKind) string {
	switch k {
	case StepUpsert, StepInsertKeyless:
		return "upsert"
	case StepUpdatePartial, StepUpdatePKInPlace, StepUpdateKeyless:
		return "update"
	case StepDeleteKeyed, StepDeleteKeyless:
		return "delete"
	default:
		return "other"
	}
}
