// Package control implements Control Plane discovery, per-DB worker lifecycle isolation,
// PG-to-DM8 adapters, graceful shutdown, and Admin Controller coordination (§2.2 / §5.2).
package control

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/csv"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/muidea/pg2dm-sync/internal/admin"
	"github.com/muidea/pg2dm-sync/internal/applier"
	"github.com/muidea/pg2dm-sync/internal/backfill"
	"github.com/muidea/pg2dm-sync/internal/cdc"
	"github.com/muidea/pg2dm-sync/internal/config"
	"github.com/muidea/pg2dm-sync/internal/ddl"
	"github.com/muidea/pg2dm-sync/internal/discovery"
	"github.com/muidea/pg2dm-sync/internal/model"
	"github.com/muidea/pg2dm-sync/internal/reconcile"
	"github.com/muidea/pg2dm-sync/internal/store"
)

// ControlPlane manages discovery, per-database workers, reconciliation, and Admin API.
type ControlPlane struct {
	cfg        *config.Config
	store      *store.PebbleStore
	dmTarget   *applier.DMTargetExecutor
	dmParams   ddl.DMParams
	metrics    *admin.Metrics
	logger     *slog.Logger
	adminSrv   *admin.Server
	reconciler *reconcile.Reconciler
	bp         *cdc.BackpressureController
	scheduler  *backfill.WindowScheduler

	mu          sync.RWMutex
	workers     map[string]*dbWorker
	schemaMap   map[string]string
	pgAdminPool *pgxpool.Pool
	pgVerNum    int
}

// NewControlPlane initializes storage, probes DM8 parameters, and wires the control plane.
func NewControlPlane(ctx context.Context, cfg *config.Config, logger *slog.Logger) (*ControlPlane, error) {
	st, err := store.Open(cfg.Storage)
	if err != nil {
		return nil, err
	}
	metrics := admin.NewMetrics()
	st.SetOnCompact(func() {
		metrics.PebbleCompactionsTotal.Inc()
	})

	dmExec, err := applier.OpenDM(cfg.TargetDM)
	if err != nil {
		_ = st.Close()
		return nil, err
	}
	dmParams, err := ddl.ProbeDM(ctx, &sqlRowRunner{db: dmExec.DB()})
	if err != nil {
		logger.Warn("DM8 parameter probe failed; falling back to UTF-8 byte defaults", "error", err)
		dmParams = ddl.DefaultDMParams()
	} else {
		logger.Info("probed DM8 parameters",
			"length_in_char", dmParams.LengthInChar,
			"compatible_mode", dmParams.CompatibleMode,
			"page_size_bytes", dmParams.PageSizeBytes,
			"unicode", dmParams.Unicode,
		)
	}

	ws, err := backfill.NewWindowScheduler(cfg.Backfill.WindowsTimezone, cfg.Backfill.Windows)
	if err != nil {
		_ = dmExec.Close()
		_ = st.Close()
		return nil, err
	}

	cp := &ControlPlane{
		cfg:       cfg,
		store:     st,
		dmTarget:  dmExec,
		dmParams:  dmParams,
		metrics:   metrics,
		logger:    logger,
		bp:        cdc.NewBackpressureController(st, cfg.Storage.MaxLocalQueueMB, logger),
		scheduler: ws,
		workers:   make(map[string]*dbWorker),
		schemaMap: make(map[string]string),
	}

	cp.reconciler = reconcile.NewReconciler(cfg.Reconcile, cp.reconcilePairs, func(db string, count int) {
		cp.metrics.ReconcileMismatchTables.WithLabelValues(db).Set(float64(count))
	}, logger)
	cp.adminSrv = admin.NewServer(cfg.Server.AdminAddr, cfg.Server.AdminToken, cp, metrics, logger)
	return cp, nil
}

// Start connects to PostgreSQL, starts Admin HTTP & Reconciler, and loops database discovery.
func (cp *ControlPlane) Start(ctx context.Context) error {
	pgAdminDSN := buildPGDSN(cp.cfg.SourcePG, "postgres")
	adminPool, err := pgxpool.New(ctx, pgAdminDSN)
	if err != nil {
		return fmt.Errorf("connect PG admin db: %w", err)
	}
	cp.pgAdminPool = adminPool
	insp := discovery.NewInspector(adminPool)
	if ver, err := insp.GetPGVersionNum(ctx); err == nil {
		cp.pgVerNum = ver
	}

	go func() {
		if err := cp.adminSrv.Start(); err != nil && ctx.Err() == nil {
			cp.logger.Error("admin server exited", "error", err)
		}
	}()
	if err := cp.reconciler.Start(ctx); err != nil {
		return fmt.Errorf("start reconciler: %w", err)
	}

	if err := cp.discoverOnce(ctx); err != nil {
		cp.logger.Warn("initial discovery pass failed", "error", err)
	}

	ticker := time.NewTicker(cp.cfg.SourcePG.DiscoveryInterval.Duration)
	defer ticker.Stop()

	metricsTick := time.NewTicker(5 * time.Second)
	defer metricsTick.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-metricsTick.C:
			cp.metrics.LocalQueueBytes.Set(float64(cp.store.DiskSpaceUsageBytes()))
			cp.metrics.LocalQueueLogicalBytes.Set(float64(cp.store.TotalLogicalQueueBytes()))
		case <-ticker.C:
			if err := cp.discoverOnce(ctx); err != nil {
				cp.logger.Warn("discovery scan error", "error", err)
			}
		}
	}
}

// Shutdown executes ordered graceful teardown (§5.2):
// stop Discovery & Backfill (ABORT_WINDOW) -> stop WAL Readers -> wait <=15s for Appliers -> close Pebble & pools.
func (cp *ControlPlane) Shutdown(ctx context.Context) {
	cp.reconciler.Stop()
	_ = cp.adminSrv.Shutdown(ctx)

	cp.mu.Lock()
	workers := make([]*dbWorker, 0, len(cp.workers))
	for _, w := range cp.workers {
		workers = append(workers, w)
	}
	cp.mu.Unlock()

	var wg sync.WaitGroup
	for _, w := range workers {
		wg.Add(1)
		go func(dw *dbWorker) {
			defer wg.Done()
			dw.gracefulStop(15 * time.Second)
		}(w)
	}
	wg.Wait()

	if cp.pgAdminPool != nil {
		cp.pgAdminPool.Close()
	}
	_ = cp.dmTarget.Close()
	_ = cp.store.Close()
}

func (cp *ControlPlane) discoverOnce(ctx context.Context) error {
	if cp.pgAdminPool == nil {
		return nil
	}
	insp := discovery.NewInspector(cp.pgAdminPool)
	allDBs, err := insp.ListDatabases(ctx)
	if err != nil {
		return err
	}
	managed, err := discovery.FilterDatabases(allDBs, cp.cfg.SourcePG.IncludeDatabases, cp.cfg.SourcePG.ExcludeDatabases)
	if err != nil {
		return err
	}
	activeSet := make(map[string]bool, len(managed))
	for _, db := range managed {
		activeSet[db] = true
		cp.ensureWorker(ctx, db)
	}

	// Mark removed databases as ORPHANED without deleting archived DM8 data (§3.1).
	cp.mu.RLock()
	var missing []string
	for db := range cp.workers {
		if !activeSet[db] {
			missing = append(missing, db)
		}
	}
	cp.mu.RUnlock()

	for _, db := range missing {
		cp.mu.Lock()
		w := cp.workers[db]
		delete(cp.workers, db)
		cp.mu.Unlock()
		if w != nil {
			w.gracefulStop(10 * time.Second)
		}
		if st, _ := cp.store.GetDBState(db); st != nil && st.Status != model.StateOrphaned {
			st.Status = model.StateOrphaned
			_ = cp.store.SaveDBState(st)
			cp.metrics.SetWorkerState(db, model.StateOrphaned)
			cp.logger.Warn("source database disappeared; retaining DM8 archive as ORPHANED", "db", db)
		}
	}
	return nil
}

func (cp *ControlPlane) ensureWorker(ctx context.Context, dbName string) {
	cp.mu.Lock()
	if w, exists := cp.workers[dbName]; exists {
		cp.mu.Unlock()
		w.scanExplicitNewTables(ctx)
		return
	}
	w := newDBWorker(dbName, cp)
	cp.workers[dbName] = w
	cp.mu.Unlock()
	w.start(ctx)
}

func (cp *ControlPlane) reconcilePairs() []reconcile.SourceTargetPair {
	cp.mu.RLock()
	defer cp.mu.RUnlock()
	var out []reconcile.SourceTargetPair
	for _, w := range cp.workers {
		if p := w.reconcilePair(); p != nil {
			out = append(out, p)
		}
	}
	return out
}

// --- admin.Controller implementation (§6.2) ---

func (cp *ControlPlane) IsHealthy() error {
	if cp.store == nil {
		return fmt.Errorf("pebble store not initialized")
	}
	return nil
}

func (cp *ControlPlane) ListDatabaseStatuses() ([]admin.DatabaseStatusDTO, uint64, int64, error) {
	states, err := cp.store.ListDBStates()
	if err != nil {
		return nil, 0, 0, err
	}
	out := make([]admin.DatabaseStatusDTO, len(states))
	for i, st := range states {
		var lag float64
		cp.mu.RLock()
		if w, ok := cp.workers[st.DB]; ok {
			lag = w.lagSeconds()
		}
		cp.mu.RUnlock()
		out[i] = admin.DatabaseStatusDTO{
			DB:                st.DB,
			Status:            st.Status,
			SlotName:          st.SlotName,
			ConfirmedLSN:      pglogrepl.LSN(st.ConfirmedLSN).String(),
			AppliedLSN:        pglogrepl.LSN(st.AppliedLSN).String(),
			LagSeconds:        lag,
			LogicalQueueBytes: cp.store.LogicalQueueBytes(st.DB),
			LastError:         st.LastError,
		}
	}
	return out, cp.store.DiskSpaceUsageBytes(), cp.store.TotalLogicalQueueBytes(), nil
}

func (cp *ControlPlane) GetBackfillProgress(db string) ([]model.BackfillTableState, error) {
	return cp.store.ListBackfillStates(db)
}

func (cp *ControlPlane) UpdateBackfillThrottle(db string, req admin.ThrottleRequest) error {
	cp.mu.RLock()
	w := cp.workers[db]
	cp.mu.RUnlock()
	if w == nil || w.limiter == nil {
		return fmt.Errorf("database %q has no active backfill limiter", db)
	}
	w.limiter.Update(req.MaxMBPerSec, req.MaxRowsPerSec, req.Paused)
	return nil
}

func (cp *ControlPlane) PauseDB(db string) error {
	cp.mu.RLock()
	w := cp.workers[db]
	cp.mu.RUnlock()
	if w == nil {
		return fmt.Errorf("database %q not managed", db)
	}
	w.pause("manual pause via admin API")
	return nil
}

func (cp *ControlPlane) ResumeDB(db string) error {
	cp.mu.RLock()
	w := cp.workers[db]
	cp.mu.RUnlock()
	if w == nil {
		return fmt.Errorf("database %q not managed", db)
	}
	w.resume()
	return nil
}

func (cp *ControlPlane) ResyncDB(ctx context.Context, db string) error {
	cp.mu.Lock()
	w := cp.workers[db]
	delete(cp.workers, db)
	cp.mu.Unlock()
	if w != nil {
		w.gracefulStop(10 * time.Second)
	}
	st, _ := cp.store.GetDBState(db)
	slotName := discovery.SanitizeSlotName(cp.cfg.SourcePG.SlotPrefix, db)
	if st != nil && st.SlotName != "" {
		slotName = st.SlotName
	}
	// Reset DB state to NEW for fresh slot + full backfill (§5.1 / §6.2).
	if err := cp.store.SaveDBState(&model.DBState{
		DB:       db,
		Status:   model.StateNew,
		SlotName: slotName,
	}); err != nil {
		return err
	}
	cp.ensureWorker(ctx, db)
	return nil
}

func (cp *ControlPlane) ResyncTable(ctx context.Context, db, table string) error {
	cp.mu.RLock()
	w := cp.workers[db]
	cp.mu.RUnlock()
	if w == nil {
		return fmt.Errorf("database %q not active", db)
	}
	return w.resyncSingleTable(ctx, table)
}

func (cp *ControlPlane) ListDLQ(db string, offset, limit int) ([]model.DLQEntry, int, error) {
	return cp.store.ListDLQ(db, offset, limit)
}

func (cp *ControlPlane) ReplayDLQ(ctx context.Context, db string, keys []string) (int, error) {
	entries, err := cp.store.GetDLQByKeys(db, keys)
	if err != nil {
		return 0, err
	}
	if len(entries) == 0 {
		return 0, nil
	}
	events := make([]*model.QueueEvent, 0, len(entries))
	replayedKeys := make([]string, 0, len(entries))
	for _, e := range entries {
		ev := e.Event
		events = append(events, &ev)
		replayedKeys = append(replayedKeys, e.Key)
	}
	st, err := cp.store.GetDBState(db)
	if err != nil {
		return 0, err
	}
	lsn := uint64(1)
	if st != nil {
		if st.AppliedLSN > 0 {
			lsn = st.AppliedLSN
		} else if st.ConfirmedLSN > 0 {
			lsn = st.ConfirmedLSN
		}
	}
	// txEndLSN=0 avoids fabricating/advancing ConfirmedLSN past PG's actual WAL position.
	if err := cp.store.AppendTxEvents(db, lsn, 0, events); err != nil {
		return 0, err
	}
	_, err = cp.store.DeleteDLQByKeys(db, replayedKeys)
	return len(entries), err
}

func (cp *ControlPlane) DeleteDLQ(db string, keys []string) (int, error) {
	return cp.store.DeleteDLQByKeys(db, keys)
}

// --- Per-database worker ---

type dbWorker struct {
	dbName   string
	cp       *ControlPlane
	dsn      string
	pool     *pgxpool.Pool
	limiter  *backfill.DualRateLimiter
	guard    *backfill.LoadGuard
	barriers *backfill.BarrierTracker

	mu         sync.RWMutex
	state      model.WorkerState
	lastLagSec float64
	runCtx     context.Context
	cancel     context.CancelFunc
	doneCh     chan struct{}
}

func newDBWorker(dbName string, cp *ControlPlane) *dbWorker {
	return &dbWorker{
		dbName:   dbName,
		cp:       cp,
		dsn:      buildPGDSN(cp.cfg.SourcePG, dbName),
		limiter:  backfill.NewDualRateLimiter(cp.cfg.Backfill, cp.scheduler),
		guard:    backfill.NewLoadGuard(cp.cfg.Backfill.LoadGuard),
		barriers: backfill.NewBarrierTracker(),
		state:    model.StateNew,
	}
}

func (w *dbWorker) start(parent context.Context) {
	ctx, cancel := context.WithCancel(parent)
	w.mu.Lock()
	w.runCtx = ctx
	w.cancel = cancel
	w.doneCh = make(chan struct{})
	w.mu.Unlock()

	go func() {
		defer close(w.doneCh)
		if err := w.runLoop(ctx); err != nil && ctx.Err() == nil {
			w.cp.logger.Error("dbWorker exited with error", "db", w.dbName, "error", err)
		}
	}()
}

func (w *dbWorker) gracefulStop(timeout time.Duration) {
	w.mu.Lock()
	cancel := w.cancel
	done := w.doneCh
	w.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if done != nil {
		select {
		case <-done:
		case <-time.After(timeout):
			w.cp.logger.Warn("dbWorker shutdown timed out", "db", w.dbName)
		}
	}
	if w.pool != nil {
		w.pool.Close()
	}
}

func (w *dbWorker) setState(st model.WorkerState, lastErr string) {
	w.mu.Lock()
	w.state = st
	w.mu.Unlock()
	cur, _ := w.cp.store.GetDBState(w.dbName)
	if cur == nil {
		cur = &model.DBState{
			DB:       w.dbName,
			SlotName: discovery.SanitizeSlotName(w.cp.cfg.SourcePG.SlotPrefix, w.dbName),
		}
	}
	cur.Status = st
	cur.LastError = lastErr
	_ = w.cp.store.SaveDBState(cur)
	w.cp.metrics.SetWorkerState(w.dbName, st)
}

func (w *dbWorker) getState() model.WorkerState {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.state
}

func (w *dbWorker) lagSeconds() float64 {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.lastLagSec
}

func (w *dbWorker) pause(reason string) {
	w.setState(model.StatePaused, reason)
}

func (w *dbWorker) resume() {
	states, err := w.cp.store.ListBackfillStates(w.dbName)
	if err != nil {
		w.setState(model.StateStreaming, "")
		return
	}
	for _, st := range states {
		if !st.Done {
			w.setState(model.StateStreamingWithBackfill, "")
			return
		}
	}
	w.setState(model.StateStreaming, "")
}

func (w *dbWorker) runLoop(ctx context.Context) error {
	pool, err := pgxpool.New(ctx, w.dsn)
	if err != nil {
		w.setState(model.StateError, err.Error())
		return err
	}
	w.pool = pool

	// Crash tail recovery before consuming any queue records (§3.3).
	if _, err := w.cp.store.RecoverQueueTail(w.dbName); err != nil {
		w.setState(model.StateError, err.Error())
		return err
	}

	insp := discovery.NewInspector(pool)
	verNum := w.cp.pgVerNum
	if verNum == 0 {
		verNum, _ = insp.GetPGVersionNum(ctx)
	}

	// Ensure heartbeat & signal control tables exist.
	hbExec := &pgPoolExec{pool: pool}
	_ = cdc.EnsureHeartbeatTable(ctx, hbExec, w.cp.cfg.SourcePG.HeartbeatTable)
	_, _ = pool.Exec(ctx, backfill.EnsureSignalTableSQL(w.cp.cfg.SourcePG.SignalTable))

	elig, unlogged, err := insp.DiscoverTables(ctx, verNum, w.cp.cfg.SourcePG.PublicationMode,
		w.cp.cfg.SourcePG.HeartbeatTable, w.cp.cfg.SourcePG.SignalTable)
	if err != nil {
		w.setState(model.StateError, err.Error())
		return err
	}
	for _, u := range unlogged {
		w.cp.logger.Warn("skipping UNLOGGED table (PG logical replication unsupported)", "db", w.dbName, "table", u)
	}

	_, _ = insp.EnsurePublication(ctx, w.cp.cfg.SourcePG.PublicationName, w.cp.cfg.SourcePG.PublicationMode,
		verNum, elig, w.cp.cfg.SourcePG.HeartbeatTable, w.cp.cfg.SourcePG.SignalTable)

	var metas []*model.TableMeta
	estRowsByTable := make(map[string]int64)
	for _, t := range elig {
		sum, err := insp.InspectTableMeta(ctx, w.dbName, t.Schema, t.Table, t.OID, verNum,
			w.cp.dmParams, w.cp.cfg.TargetDM.SchemaMappingMode, w.cp.cfg.TargetDM.IdentifierCase, w.cp.schemaMap)
		if err != nil {
			w.cp.logger.Error("inspect table failed", "db", w.dbName, "table", t.Schema+"."+t.Table, "error", err)
			continue
		}
		for _, warn := range sum.Warnings {
			w.cp.logger.Warn("table preflight warning", "db", w.dbName, "detail", warn)
		}
		if cw := ddl.CheckCharPKCompatWarning(sum.Meta, w.cp.dmParams); cw != "" {
			w.cp.logger.Warn(cw, "db", w.dbName)
		}
		_ = w.cp.store.SaveTableMeta(w.dbName, sum.Meta)
		createSQL, _, err := ddl.BuildCreateTableSQL(sum.Meta, w.cp.dmParams, w.cp.cfg.TargetDM.StrictNotNull, w.cp.cfg.TargetDM.IdentifierCase)
		if err == nil {
			_ = w.cp.dmTarget.ExecDDL(ctx, sum.Meta.TableOID, []string{
				ddl.BuildCreateSchemaSQL(sum.Meta.DMSchema, w.cp.cfg.TargetDM.IdentifierCase),
				createSQL,
			})
		}
		if w.cp.cfg.SourcePG.PublicationMode == "explicit_tables" {
			_, _ = pool.Exec(ctx, discovery.BuildAddTablePublicationSQL(w.cp.cfg.SourcePG.PublicationName, t.Schema, t.Table))
		}
		metas = append(metas, sum.Meta)
		estRowsByTable[t.Schema+"."+t.Table] = t.EstimatedRows
	}

	dbState, _ := w.cp.store.GetDBState(w.dbName)
	slotName := discovery.SanitizeSlotName(w.cp.cfg.SourcePG.SlotPrefix, w.dbName)
	if dbState != nil && dbState.SlotName != "" {
		slotName = dbState.SlotName
	}

	// Ensure slot exists or route snapshot vs incremental watermark (§3.2).
	slotSt, _ := insp.InspectSlotStatus(ctx, slotName, verNum)
	if slotSt.Exists && slotSt.WALStatus == "lost" {
		w.setState(model.StateSlotInvalidated, "replication slot WAL status is lost")
		return fmt.Errorf("slot %s invalidated", slotName)
	}

	dbSize, _ := insp.DatabaseSizeBytes(ctx)
	useWatermark := w.shouldUseWatermark(dbSize, metas, estRowsByTable)
	if !slotSt.Exists {
		if !useWatermark {
			snapRunner := backfill.NewSnapshotRunner(w.dbName, w.cp.cfg.Backfill.MaxConcurrentTables, w.cp.store,
				&pgSnapshotSession{dsn: w.dsn, slotName: slotName, pgVer: verNum, pool: pool, dm: w.cp.dmTarget, identCase: w.cp.cfg.TargetDM.IdentifierCase})
			if _, err := snapRunner.Run(ctx, metas); err != nil {
				return err
			}
		} else {
			if err := w.createNoExportSlot(ctx, slotName, verNum); err != nil {
				return err
			}
			w.setState(model.StateStreamingWithBackfill, "")
		}
	}

	// Wire CDC assembler, Applier, Heartbeat, and optional Backfiller.
	asm := cdc.NewTxAssembler(w.dbName, w.cp.cfg, w.cp.dmParams, w.cp.store,
		func(c context.Context, oid uint32, schema, table string) (*model.TableMeta, error) {
			sum, err := insp.InspectTableMeta(c, w.dbName, schema, table, oid, verNum,
				w.cp.dmParams, w.cp.cfg.TargetDM.SchemaMappingMode, w.cp.cfg.TargetDM.IdentifierCase, w.cp.schemaMap)
			if err != nil {
				return nil, err
			}
			return sum.Meta, nil
		},
		func(n cdc.WindowNotification) {
			if !n.Spliced {
				w.barriers.Notify(n.ChunkID, fmt.Errorf("window aborted: %s", n.Reason))
			}
		},
		func(reason string) { w.pause(reason) },
	)

	applierHooks := applier.ApplyMetricsHooks{
		OnApplyEvent: func(db, op string, count int) {
			w.cp.metrics.ApplyEventsTotal.WithLabelValues(db, op).Add(float64(count))
		},
		OnDLQ: func(db string, count int) {
			w.cp.metrics.DLQEventsTotal.WithLabelValues(db).Add(float64(count))
		},
		OnLagSeconds: func(db string, lag float64) {
			w.mu.Lock()
			w.lastLagSec = lag
			w.mu.Unlock()
			w.cp.metrics.ReplicationLagSeconds.WithLabelValues(db).Set(lag)
		},
	}

	srcFetcher := &pgSourceFetcher{pool: pool}
	workerApplier := applier.NewWorkerApplier(w.dbName, w.cp.cfg, w.cp.store, w.cp.dmTarget,
		srcFetcher.Fetch, w.barriers, applierHooks, w.cp.logger, func(reason string) { w.pause(reason) })

	streamRunner := cdc.NewStreamRunner(w.dbName, w.dsn, slotName, w.cp.cfg.SourcePG.PublicationName,
		verNum, asm, w.cp.store, w.cp.bp, w.cp.logger, func(err error) {
			w.setState(model.StateSlotInvalidated, err.Error())
		})

	hbWorker := cdc.NewHeartbeatWorker(w.dbName, w.cp.cfg.SourcePG.HeartbeatTable,
		w.cp.cfg.SourcePG.HeartbeatInterval.Duration, hbExec, w.getState, w.cp.bp.IsPaused, w.cp.logger)

	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		hbWorker.Run(ctx)
	}()
	go func() {
		defer wg.Done()
		_ = workerApplier.Run(ctx)
	}()
	go func() {
		defer wg.Done()
		if err := streamRunner.Run(ctx); err != nil && ctx.Err() == nil && w.getState() != model.StateSlotInvalidated {
			w.setState(model.StateError, err.Error())
		}
	}()

	if useWatermark {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w.runBackfills(ctx, pool, metas, estRowsByTable)
		}()
	} else {
		w.setState(model.StateStreaming, "")
	}

	wg.Wait()
	return nil
}

func (w *dbWorker) shouldUseWatermark(dbBytes int64, metas []*model.TableMeta, estRows map[string]int64) bool {
	switch w.cp.cfg.Backfill.Mode {
	case "export_snapshot":
		return false
	case "incremental_watermark":
		return true
	default:
		if dbBytes >= int64(w.cp.cfg.Backfill.AutoWatermarkDBGB)<<30 {
			return true
		}
		for _, m := range metas {
			if estRows[m.Schema+"."+m.Table] >= w.cp.cfg.Backfill.AutoWatermarkTableRows {
				return true
			}
		}
		return false
	}
}

func (w *dbWorker) createNoExportSlot(ctx context.Context, slotName string, pgVer int) error {
	replDSN := w.dsn
	if strings.Contains(replDSN, "?") {
		replDSN += "&replication=database"
	} else {
		replDSN += "?replication=database"
	}
	conn, err := pgconn.Connect(ctx, replDSN)
	if err != nil {
		return err
	}
	defer conn.Close(context.Background())

	res, err := pglogrepl.CreateReplicationSlot(ctx, conn, slotName, "pgoutput", pglogrepl.CreateReplicationSlotOptions{
		SnapshotAction: discovery.SnapshotActionForPG(pgVer, false),
		Mode:           pglogrepl.LogicalReplication,
	})
	if err != nil {
		return err
	}
	lsn, _ := pglogrepl.ParseLSN(res.ConsistentPoint)
	return w.cp.store.SaveDBState(&model.DBState{
		DB:           w.dbName,
		Status:       model.StateStreamingWithBackfill,
		SlotName:     slotName,
		ConfirmedLSN: uint64(lsn),
		AppliedLSN:   uint64(lsn),
	})
}

func (w *dbWorker) runBackfills(ctx context.Context, pool *pgxpool.Pool, metas []*model.TableMeta, estRows map[string]int64) {
	wmSrc := &pgWatermarkSource{pool: pool}
	runner := backfill.NewWatermarkRunner(
		w.dbName, w.cp.cfg.SourcePG.SignalTable,
		w.cp.cfg.Backfill.ChunkSize, w.cp.cfg.Backfill.DeferSecondaryIndexes, w.cp.cfg.TargetDM.IdentifierCase,
		w.cp.store, wmSrc, w.cp.dmTarget, w.limiter, w.guard, w.barriers,
		func(throttled bool) {
			v := 0.0
			if throttled {
				v = 1.0
			}
			w.cp.metrics.BackfillThrottled.WithLabelValues(w.dbName).Set(v)
		},
	)

	sem := make(chan struct{}, max(1, w.cp.cfg.Backfill.MaxConcurrentTables))
	var wg sync.WaitGroup
	for _, meta := range metas {
		meta := meta
		wg.Add(1)
		go func() {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				return
			}
			est := estRows[meta.Schema+"."+meta.Table]
			if err := runner.RunTable(ctx, meta, est, w.cp.cfg.Backfill.AutoWatermarkTableRows); err != nil && ctx.Err() == nil {
				w.cp.logger.Error("table watermark backfill error", "db", w.dbName, "table", meta.Schema+"."+meta.Table, "error", err)
			}
		}()
	}
	wg.Wait()
	if ctx.Err() == nil && w.getState() == model.StateStreamingWithBackfill {
		w.setState(model.StateStreaming, "")
	}
}

func (w *dbWorker) scanExplicitNewTables(ctx context.Context) {
	if w.pool == nil || w.cp.cfg.SourcePG.PublicationMode != "explicit_tables" {
		return
	}
	insp := discovery.NewInspector(w.pool)
	elig, _, err := insp.DiscoverTables(ctx, w.cp.pgVerNum, "explicit_tables", w.cp.cfg.SourcePG.HeartbeatTable, w.cp.cfg.SourcePG.SignalTable)
	if err != nil {
		return
	}
	newly, err := insp.EnsurePublication(ctx, w.cp.cfg.SourcePG.PublicationName, "explicit_tables",
		w.cp.pgVerNum, elig, w.cp.cfg.SourcePG.HeartbeatTable, w.cp.cfg.SourcePG.SignalTable)
	if err != nil {
		return
	}
	for _, fq := range newly {
		parts := strings.SplitN(fq, ".", 2)
		if len(parts) != 2 {
			continue
		}
		for _, t := range elig {
			if t.Schema == parts[0] && t.Table == parts[1] {
				sum, err := insp.InspectTableMeta(ctx, w.dbName, t.Schema, t.Table, t.OID, w.cp.pgVerNum,
					w.cp.dmParams, w.cp.cfg.TargetDM.SchemaMappingMode, w.cp.cfg.TargetDM.IdentifierCase, w.cp.schemaMap)
				if err != nil {
					continue
				}
				_ = w.cp.store.SaveTableMeta(w.dbName, sum.Meta)
				if createSQL, _, err := ddl.BuildCreateTableSQL(sum.Meta, w.cp.dmParams, w.cp.cfg.TargetDM.StrictNotNull, w.cp.cfg.TargetDM.IdentifierCase); err == nil {
					_ = w.cp.dmTarget.ExecDDL(ctx, sum.Meta.TableOID, []string{createSQL})
				}
				_, _ = w.pool.Exec(ctx, discovery.BuildAddTablePublicationSQL(w.cp.cfg.SourcePG.PublicationName, t.Schema, t.Table))
				_ = w.resyncSingleTable(ctx, fq)
			}
		}
	}
}

func (w *dbWorker) resyncSingleTable(ctx context.Context, fqTable string) error {
	st, _ := w.cp.store.GetBackfillState(w.dbName, fqTable)
	if st != nil {
		st.LastPK = nil
		st.Done = false
		st.DoneChunks = 0
		st.DoneRows = 0
		if err := w.cp.store.SaveBackfillState(w.dbName, st); err != nil {
			return err
		}
	}
	_ = w.cp.store.ClearTableBackfillChunks(w.dbName, fqTable)
	w.setState(model.StateStreamingWithBackfill, "")

	w.mu.RLock()
	runCtx := w.runCtx
	w.mu.RUnlock()
	if runCtx != nil && w.pool != nil {
		parts := strings.SplitN(fqTable, ".", 2)
		if len(parts) == 2 {
			insp := discovery.NewInspector(w.pool)
			elig, _, err := insp.DiscoverTables(ctx, w.cp.pgVerNum, w.cp.cfg.SourcePG.PublicationMode,
				w.cp.cfg.SourcePG.HeartbeatTable, w.cp.cfg.SourcePG.SignalTable)
			if err == nil {
				for _, t := range elig {
					if t.Schema == parts[0] && t.Table == parts[1] {
						if meta, _ := w.cp.store.GetLatestTableMeta(w.dbName, t.OID); meta != nil {
							go w.runBackfills(runCtx, w.pool, []*model.TableMeta{meta}, map[string]int64{fqTable: t.EstimatedRows})
						}
						break
					}
				}
			}
		}
	}
	return nil
}

func (w *dbWorker) reconcilePair() reconcile.SourceTargetPair {
	if w.pool == nil {
		return nil
	}
	return &dbReconcilePair{w: w}
}

// --- Adapter implementations ---

type sqlRowRunner struct{ db *sql.DB }

func (r *sqlRowRunner) QueryRowContext(ctx context.Context, query string, args ...any) ddl.RowScanner {
	return r.db.QueryRowContext(ctx, query, args...)
}

func buildPGDSN(cfg config.SourcePGConfig, dbName string) string {
	u := url.UserPassword(cfg.User, cfg.Password)
	q := url.Values{}
	if cfg.SSLMode != "" {
		q.Set("sslmode", cfg.SSLMode)
	}
	return fmt.Sprintf("postgres://%s@%s:%d/%s?%s", u.String(), cfg.Host, cfg.Port, url.PathEscape(dbName), q.Encode())
}

type pgPoolExec struct{ pool *pgxpool.Pool }

func (p *pgPoolExec) ExecContext(ctx context.Context, sql string, args ...any) error {
	_, err := p.pool.Exec(ctx, sql, args...)
	return err
}

type pgWatermarkSource struct{ pool *pgxpool.Pool }

func (s *pgWatermarkSource) ExecSignal(ctx context.Context, sql, id, sigType, data string) error {
	_, err := s.pool.Exec(ctx, sql, id, sigType, data)
	return err
}

func (s *pgWatermarkSource) ReadChunk(
	ctx context.Context,
	meta *model.TableMeta,
	keyCols []string,
	query string,
	args []any,
) (rows []*model.QueueEvent, maxPK []model.TypedPKValue, approxBytes int, err error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, nil, 0, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	r, err := tx.Query(ctx, query, args...)
	if err != nil {
		return nil, nil, 0, err
	}
	defer r.Close()

	var nonGenCols []model.ColumnMeta
	for _, c := range meta.Cols {
		if !c.IsGenerated {
			nonGenCols = append(nonGenCols, c)
		}
	}

	for r.Next() {
		vals, err := r.Values()
		if err != nil {
			return nil, nil, 0, err
		}
		cols := make([]model.ColValueData, len(nonGenCols))
		for i, cm := range nonGenCols {
			if vals[i] == nil {
				cols[i] = model.ColValueData{Name: cm.Name, Kind: model.ColNull}
				continue
			}
			var data []byte
			if b, ok := vals[i].([]byte); ok {
				data = append([]byte(nil), b...)
			} else {
				data = []byte(fmt.Sprint(vals[i]))
			}
			cols[i] = model.ColValueData{Name: cm.Name, Kind: model.ColValue, Data: data}
			approxBytes += len(data) + 24
		}
		ev := &model.QueueEvent{
			Op:        model.OpInsert,
			TableOID:  meta.TableOID,
			SchemaVer: meta.SchemaVer,
			Schema:    meta.Schema,
			Table:     meta.Table,
			NewCols:   cols,
		}
		rows = append(rows, ev)
		maxPK, _ = applier.ExtractTypedPK(meta, keyCols, cols)
	}
	if err := r.Err(); err != nil {
		return nil, nil, 0, err
	}
	_ = tx.Commit(ctx)
	return rows, maxPK, approxBytes, nil
}

func (s *pgWatermarkSource) SampleLoad(ctx context.Context) (activeConns int, slotLagMB int64, err error) {
	err = s.pool.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity WHERE state = 'active' AND usename != current_user`).Scan(&activeConns)
	if err != nil {
		return 0, 0, err
	}
	var lagBytes int64
	_ = s.pool.QueryRow(ctx, `SELECT COALESCE(MAX(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn))::bigint, 0) FROM pg_replication_slots`).Scan(&lagBytes)
	return activeConns, lagBytes >> 20, nil
}

type pgSourceFetcher struct{ pool *pgxpool.Pool }

func (f *pgSourceFetcher) Fetch(ctx context.Context, meta *model.TableMeta, pk []model.TypedPKValue) ([]model.ColValueData, bool, error) {
	var cols []string
	var nonGen []model.ColumnMeta
	for _, c := range meta.Cols {
		if !c.IsGenerated {
			cols = append(cols, `"`+strings.ReplaceAll(c.Name, `"`, `""`)+`"`)
			nonGen = append(nonGen, c)
		}
	}
	where := make([]string, len(pk))
	args := make([]any, len(pk))
	for i, p := range pk {
		pgType := p.PGType
		if pgType == "" {
			pgType = "text"
		}
		where[i] = fmt.Sprintf(`"%s" = $%d::%s`, strings.ReplaceAll(p.Col, `"`, `""`), i+1, pgType)
		args[i] = p.TextVal
	}
	q := fmt.Sprintf(`SELECT %s FROM "%s"."%s" WHERE %s`,
		strings.Join(cols, ", "), meta.Schema, meta.Table, strings.Join(where, " AND "))
	rows, err := f.pool.Query(ctx, q, args...)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	if !rows.Next() {
		return nil, false, rows.Err()
	}
	vals, err := rows.Values()
	if err != nil {
		return nil, false, err
	}
	out := make([]model.ColValueData, len(nonGen))
	for i, cm := range nonGen {
		if vals[i] == nil {
			out[i] = model.ColValueData{Name: cm.Name, Kind: model.ColNull}
		} else if b, ok := vals[i].([]byte); ok {
			out[i] = model.ColValueData{Name: cm.Name, Kind: model.ColValue, Data: append([]byte(nil), b...), Binary: true}
		} else {
			out[i] = model.ColValueData{Name: cm.Name, Kind: model.ColValue, Data: []byte(fmt.Sprint(vals[i]))}
		}
	}
	return out, true, nil
}

type pgSnapshotSession struct {
	dsn       string
	slotName  string
	pgVer     int
	pool      *pgxpool.Pool
	dm        *applier.DMTargetExecutor
	identCase string
	replConn  *pgconn.PgConn
}

func (s *pgSnapshotSession) OpenSlotAndExportSnapshot(ctx context.Context) (string, uint64, error) {
	replDSN := s.dsn
	if strings.Contains(replDSN, "?") {
		replDSN += "&replication=database"
	} else {
		replDSN += "?replication=database"
	}
	conn, err := pgconn.Connect(ctx, replDSN)
	if err != nil {
		return "", 0, err
	}
	s.replConn = conn
	res, err := pglogrepl.CreateReplicationSlot(ctx, conn, s.slotName, "pgoutput", pglogrepl.CreateReplicationSlotOptions{
		SnapshotAction: discovery.SnapshotActionForPG(s.pgVer, true),
		Mode:           pglogrepl.LogicalReplication,
	})
	if err != nil {
		return "", 0, err
	}
	lsn, _ := pglogrepl.ParseLSN(res.ConsistentPoint)
	return res.SnapshotName, uint64(lsn), nil
}

func (s *pgSnapshotSession) CopyTable(ctx context.Context, snapshotName string, meta *model.TableMeta) (int64, error) {
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return 0, err
	}
	defer conn.Release()

	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, fmt.Sprintf("SET TRANSACTION SNAPSHOT '%s'", strings.ReplaceAll(snapshotName, "'", "''"))); err != nil {
		return 0, err
	}

	var colNames []string
	var nonGen []model.ColumnMeta
	for _, c := range meta.Cols {
		if !c.IsGenerated {
			colNames = append(colNames, `"`+c.Name+`"`)
			nonGen = append(nonGen, c)
		}
	}

	pr, pw := io.Pipe()
	copyErrCh := make(chan error, 1)
	go func() {
		defer pw.Close()
		copySQL := fmt.Sprintf(`COPY (SELECT %s FROM "%s"."%s") TO STDOUT WITH (FORMAT csv, NULL '\N')`,
			strings.Join(colNames, ", "), meta.Schema, meta.Table)
		_, copyErr := tx.Conn().PgConn().CopyTo(ctx, pw, copySQL)
		copyErrCh <- copyErr
	}()

	reader := csv.NewReader(bufio.NewReader(pr))
	var batch []*model.QueueEvent
	var total int64
	for {
		rec, err := reader.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return total, err
		}
		cols := make([]model.ColValueData, len(nonGen))
		for i, cm := range nonGen {
			if rec[i] == `\N` {
				cols[i] = model.ColValueData{Name: cm.Name, Kind: model.ColNull}
			} else {
				cols[i] = model.ColValueData{Name: cm.Name, Kind: model.ColValue, Data: []byte(rec[i])}
			}
		}
		batch = append(batch, &model.QueueEvent{Op: model.OpInsert, TableOID: meta.TableOID, SchemaVer: meta.SchemaVer, Schema: meta.Schema, Table: meta.Table, NewCols: cols})
		total++
		if len(batch) >= 2000 {
			if err := s.dm.ApplyBackfillChunk(ctx, meta, batch); err != nil {
				return total, err
			}
			batch = nil
		}
	}
	if len(batch) > 0 {
		if err := s.dm.ApplyBackfillChunk(ctx, meta, batch); err != nil {
			return total, err
		}
	}
	if copyErr := <-copyErrCh; copyErr != nil {
		return total, copyErr
	}
	_ = tx.Commit(ctx)
	return total, nil
}

func (s *pgSnapshotSession) ResetOnFailure(ctx context.Context, tables []*model.TableMeta) error {
	for _, m := range tables {
		_ = s.dm.ExecDDL(ctx, m.TableOID, []string{applier.BuildTruncateSQL(m, s.identCase)})
	}
	_, _ = s.pool.Exec(ctx, `SELECT pg_drop_replication_slot($1) WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = $1)`, s.slotName)
	return nil
}

func (s *pgSnapshotSession) Close() error {
	if s.replConn != nil {
		return s.replConn.Close(context.Background())
	}
	return nil
}

type dbReconcilePair struct{ w *dbWorker }

func (p *dbReconcilePair) DatabaseName() string     { return p.w.dbName }
func (p *dbReconcilePair) CurrentLagSeconds() float64 { return p.w.lagSeconds() }
func (p *dbReconcilePair) DMCompatibleMode() int      { return p.w.cp.dmParams.CompatibleMode }
func (p *dbReconcilePair) ListTables(ctx context.Context) ([]*model.TableMeta, error) {
	insp := discovery.NewInspector(p.w.pool)
	elig, _, err := insp.DiscoverTables(ctx, p.w.cp.pgVerNum, p.w.cp.cfg.SourcePG.PublicationMode,
		p.w.cp.cfg.SourcePG.HeartbeatTable, p.w.cp.cfg.SourcePG.SignalTable)
	if err != nil {
		return nil, err
	}
	var out []*model.TableMeta
	for _, t := range elig {
		if m, _ := p.w.cp.store.GetLatestTableMeta(p.w.dbName, t.OID); m != nil {
			out = append(out, m)
		}
	}
	return out, nil
}
func (p *dbReconcilePair) CountRows(ctx context.Context, meta *model.TableMeta, timeCol string, cutoff *time.Time) (int64, error) {
	isDM := strings.HasPrefix(timeCol, "DM:")
	col := strings.TrimPrefix(timeCol, "DM:")
	var cnt int64
	if !isDM {
		if col == "" || cutoff == nil {
			err := p.w.pool.QueryRow(ctx, fmt.Sprintf(`SELECT COUNT(*) FROM "%s"."%s"`, meta.Schema, meta.Table)).Scan(&cnt)
			return cnt, err
		}
		err := p.w.pool.QueryRow(ctx, fmt.Sprintf(`SELECT COUNT(*) FROM "%s"."%s" WHERE "%s" < $1`, meta.Schema, meta.Table, col), *cutoff).Scan(&cnt)
		return cnt, err
	}
	tbl := ddl.QualifiedTable(meta, p.w.cp.cfg.TargetDM.IdentifierCase)
	if col == "" || cutoff == nil {
		err := p.w.cp.dmTarget.DB().QueryRowContext(ctx, "SELECT COUNT(*) FROM "+tbl).Scan(&cnt)
		return cnt, err
	}
	err := p.w.cp.dmTarget.DB().QueryRowContext(ctx, fmt.Sprintf(`SELECT COUNT(*) FROM %s WHERE %s < ?`, tbl, ddl.QuoteIdent(col, p.w.cp.cfg.TargetDM.IdentifierCase)), *cutoff).Scan(&cnt)
	return cnt, err
}
func (p *dbReconcilePair) FetchSampleRows(ctx context.Context, meta *model.TableMeta, timeCol string, cutoff *time.Time, limit int) ([][]any, [][]any, error) {
	if limit <= 0 {
		limit = 500
	}
	var pgColNames, dmColNames []string
	for _, c := range meta.Cols {
		if c.IsGenerated {
			continue
		}
		pgColNames = append(pgColNames, `"`+strings.ReplaceAll(c.Name, `"`, `""`)+`"`)
		dmColNames = append(dmColNames, ddl.QuoteIdent(c.Name, p.w.cp.cfg.TargetDM.IdentifierCase))
	}
	if len(pgColNames) == 0 {
		return nil, nil, nil
	}
	orderCols := meta.BackfillKeyCols()
	if len(orderCols) == 0 {
		orderCols = []string{meta.Cols[0].Name}
	}
	pgOrders := make([]string, len(orderCols))
	dmOrders := make([]string, len(orderCols))
	for i, k := range orderCols {
		pgOrders[i] = `"` + strings.ReplaceAll(k, `"`, `""`) + `" ASC`
		dmOrders[i] = ddl.QuoteIdent(k, p.w.cp.cfg.TargetDM.IdentifierCase) + " ASC"
	}

	pgWhere := ""
	var pgArgs []any
	if timeCol != "" && cutoff != nil {
		pgWhere = fmt.Sprintf(` WHERE "%s" < $1`, strings.ReplaceAll(timeCol, `"`, `""`))
		pgArgs = append(pgArgs, *cutoff)
	}
	pgSQL := fmt.Sprintf(`SELECT %s FROM "%s"."%s"%s ORDER BY %s LIMIT %d`,
		strings.Join(pgColNames, ", "), meta.Schema, meta.Table, pgWhere, strings.Join(pgOrders, ", "), limit)

	pgR, err := p.w.pool.Query(ctx, pgSQL, pgArgs...)
	if err != nil {
		return nil, nil, err
	}
	var pgOut [][]any
	for pgR.Next() {
		vals, err := pgR.Values()
		if err != nil {
			pgR.Close()
			return nil, nil, err
		}
		rowCopy := make([]any, len(vals))
		copy(rowCopy, vals)
		pgOut = append(pgOut, rowCopy)
	}
	pgErr := pgR.Err()
	pgR.Close()
	if pgErr != nil {
		return nil, nil, pgErr
	}

	dmTbl := ddl.QualifiedTable(meta, p.w.cp.cfg.TargetDM.IdentifierCase)
	dmWhere := ""
	var dmArgs []any
	if timeCol != "" && cutoff != nil {
		dmWhere = fmt.Sprintf(" WHERE %s < ?", ddl.QuoteIdent(timeCol, p.w.cp.cfg.TargetDM.IdentifierCase))
		dmArgs = append(dmArgs, *cutoff)
	}
	dmSQL := fmt.Sprintf("SELECT %s FROM %s%s ORDER BY %s FETCH FIRST %d ROWS ONLY",
		strings.Join(dmColNames, ", "), dmTbl, dmWhere, strings.Join(dmOrders, ", "), limit)

	dmR, err := p.w.cp.dmTarget.DB().QueryContext(ctx, dmSQL, dmArgs...)
	if err != nil {
		return nil, nil, err
	}
	defer dmR.Close()
	var dmOut [][]any
	for dmR.Next() {
		rawVals := make([]any, len(dmColNames))
		ptrs := make([]any, len(dmColNames))
		for i := range rawVals {
			ptrs[i] = &rawVals[i]
		}
		if err := dmR.Scan(ptrs...); err != nil {
			return nil, nil, err
		}
		dmOut = append(dmOut, rawVals)
	}
	return pgOut, dmOut, dmR.Err()
}

// Compile-time check against ddl.QueryRunner.
var _ ddl.QueryRunner = (*sqlRowRunner)(nil)
