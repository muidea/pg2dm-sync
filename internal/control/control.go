// Package control implements Control Plane discovery, per-DB worker lifecycle isolation,
// PG-to-DM8 adapters, graceful shutdown, and Admin Controller coordination (§2.2 / §5.2).
package control

import (
	"bufio"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"strconv"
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

	mu           sync.RWMutex
	schemaMu     sync.Mutex
	workers      map[string]*dbWorker
	schemaMap    map[string]string
	pgAdminPool  *pgxpool.Pool
	pgVerNum     int
	baseCtx      context.Context
	workerCtx    context.Context
	workerCancel context.CancelFunc
	shuttingDown bool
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
	dmExec.SetWriteBatchSize(cfg.Backfill.WriteBatchSize)
	if err := dmExec.VerifySSLRequired(ctx); err != nil {
		_ = dmExec.Close()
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

	workerCtx, workerCancel := context.WithCancel(context.Background())
	cp := &ControlPlane{
		cfg:          cfg,
		store:        st,
		dmTarget:     dmExec,
		dmParams:     dmParams,
		metrics:      metrics,
		logger:       logger,
		bp:           cdc.NewBackpressureController(st, cfg.Storage.MaxLocalQueueMB, logger),
		scheduler:    ws,
		workers:      make(map[string]*dbWorker),
		schemaMap:    make(map[string]string),
		baseCtx:      context.Background(),
		workerCtx:    workerCtx,
		workerCancel: workerCancel,
	}

	cp.reconciler = reconcile.NewReconciler(cfg.Reconcile, cp.reconcilePairs, func(db string, count int) {
		cp.metrics.ReconcileMismatchTables.WithLabelValues(db).Set(float64(count))
	}, logger)
	cp.adminSrv = admin.NewServer(cfg.Server.AdminAddr, cfg.Server.AdminToken, cp, metrics, logger)
	return cp, nil
}

// Start connects to PostgreSQL, starts Admin HTTP & Reconciler, and loops database discovery.
func (cp *ControlPlane) Start(ctx context.Context) error {
	cp.mu.Lock()
	cp.baseCtx = ctx
	cp.mu.Unlock()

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
		cp.logger.Warn("initial discovery pass failed", "error", cp.redactErr(err))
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
			cp.sampleSlotLagMetrics(ctx)
		case <-ticker.C:
			if err := cp.discoverOnce(ctx); err != nil {
				cp.logger.Warn("discovery scan error", "error", cp.redactErr(err))
			}
		}
	}
}

func (cp *ControlPlane) getBaseCtx() context.Context {
	cp.mu.RLock()
	ctx := cp.baseCtx
	cp.mu.RUnlock()
	if ctx == nil {
		return context.Background()
	}
	return ctx
}

func (cp *ControlPlane) getWorkerCtx() context.Context {
	cp.mu.RLock()
	ctx := cp.workerCtx
	cp.mu.RUnlock()
	if ctx != nil {
		return ctx
	}
	cp.mu.Lock()
	defer cp.mu.Unlock()
	if cp.workerCtx == nil {
		cp.workerCtx, cp.workerCancel = context.WithCancel(context.Background())
	}
	return cp.workerCtx
}

func (cp *ControlPlane) redactStr(s string) string {
	return config.RedactText(s, cp.cfg.SourcePG.Password, cp.cfg.TargetDM.Password, cp.cfg.Server.AdminToken)
}

func (cp *ControlPlane) redactErr(err error) string {
	if err == nil {
		return ""
	}
	return cp.redactStr(err.Error())
}

func (cp *ControlPlane) inspectTableMeta(
	ctx context.Context,
	insp *discovery.Inspector,
	dbName, schema, table string,
	oid uint32,
	pgVer int,
) (*discovery.TableInspectSummary, error) {
	cp.schemaMu.Lock()
	defer cp.schemaMu.Unlock()
	return insp.InspectTableMeta(ctx, dbName, schema, table, oid, pgVer,
		cp.dmParams, cp.cfg.TargetDM.SchemaMappingMode, cp.cfg.TargetDM.IdentifierCase, cp.schemaMap)
}

func (cp *ControlPlane) sampleSlotLagMetrics(ctx context.Context) {
	cp.mu.RLock()
	workers := make([]*dbWorker, 0, len(cp.workers))
	for _, w := range cp.workers {
		workers = append(workers, w)
	}
	verNum := cp.pgVerNum
	cp.mu.RUnlock()

	for _, w := range workers {
		pool := w.getPool()
		if pool == nil {
			continue
		}
		st, err := cp.store.GetDBState(w.dbName)
		if err != nil || st == nil || st.SlotName == "" {
			continue
		}
		qCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		insp := discovery.NewInspector(pool)
		slotSt, err := insp.InspectSlotStatus(qCtx, st.SlotName, verNum)
		cancel()
		if err != nil {
			continue
		}
		if slotSt.Exists {
			cp.metrics.PGSlotLagBytes.WithLabelValues(w.dbName).Set(float64(slotSt.LagBytes))
			if slotSt.WALStatus == "lost" {
				w.setState(model.StateSlotInvalidated, fmt.Sprintf("replication slot %s WAL status is lost", st.SlotName))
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
	cp.shuttingDown = true
	workers := make([]*dbWorker, 0, len(cp.workers))
	for _, w := range cp.workers {
		workers = append(workers, w)
	}
	workerCancel := cp.workerCancel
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

	if workerCancel != nil {
		workerCancel()
	}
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
			_, _ = cp.store.UpdateDBState(db, func(cur *model.DBState) {
				cur.Status = model.StateOrphaned
			})
			cp.metrics.SetWorkerState(db, model.StateOrphaned)
			cp.logger.Warn("source database disappeared; retaining DM8 archive as ORPHANED", "db", db)
		}
	}
	return nil
}

func (cp *ControlPlane) ensureWorker(ctx context.Context, dbName string) {
	cp.mu.Lock()
	if cp.shuttingDown {
		cp.mu.Unlock()
		return
	}
	if w, exists := cp.workers[dbName]; exists {
		cp.mu.Unlock()
		w.scanExplicitNewTables(ctx)
		return
	}
	w := newDBWorker(dbName, cp)
	cp.workers[dbName] = w
	cp.mu.Unlock()
	w.start(cp.getWorkerCtx())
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
	if strings.TrimSpace(db) == "" {
		return fmt.Errorf("database name must not be empty")
	}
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

	if cp.pgAdminPool != nil {
		opCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		pool, err := pgxpool.New(opCtx, buildPGDSN(cp.cfg.SourcePG, db))
		if err != nil {
			return fmt.Errorf("connect %s for full resync cleanup: %s", db, cp.redactErr(err))
		}
		insp := discovery.NewInspector(pool)
		elig, _, discErr := insp.DiscoverTables(opCtx, cp.pgVerNum, cp.cfg.SourcePG.PublicationMode,
			cp.cfg.SourcePG.HeartbeatTable, cp.cfg.SourcePG.SignalTable)
		if discErr == nil && cp.dmTarget != nil {
			for _, t := range elig {
				sum, metaErr := cp.inspectTableMeta(opCtx, insp, db, t.Schema, t.Table, t.OID, cp.pgVerNum)
				if metaErr == nil && sum != nil && sum.Meta != nil {
					_ = cp.dmTarget.ExecDDL(opCtx, sum.Meta.TableOID, []string{applier.BuildTruncateSQL(sum.Meta, cp.cfg.TargetDM.IdentifierCase)})
				}
			}
		}
		_, dropErr := pool.Exec(opCtx,
			`SELECT pg_drop_replication_slot($1) WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = $1)`,
			slotName)
		pool.Close()
		if dropErr != nil {
			return fmt.Errorf("drop PG slot %s on %s: %s", slotName, db, cp.redactErr(dropErr))
		}
	}

	// Reset Pebble queue, backfill progress, chunks, metadata, and LSN watermarks atomically (§5.1 / §6.2).
	if err := cp.store.ResetDBData(db, slotName); err != nil {
		return err
	}
	cp.metrics.SetWorkerState(db, model.StateNew)
	cp.ensureWorker(cp.getWorkerCtx(), db)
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

func (cp *ControlPlane) ReplayDLQ(_ context.Context, db string, keys []string) (int, error) {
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
	if err := cp.store.EnqueueReplayEvents(db, events); err != nil {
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
	limiter  *backfill.DualRateLimiter
	guard    *backfill.LoadGuard
	barriers *backfill.BarrierTracker

	mu              sync.RWMutex
	pool            *pgxpool.Pool
	state           model.WorkerState
	lastLagSec      float64
	activeBackfills map[string]bool
	runCtx          context.Context
	cancel          context.CancelFunc
	bfCancel        context.CancelFunc
	readerCancel    context.CancelFunc
	applierCancel   context.CancelFunc
	bfWG            sync.WaitGroup
	readerWG        sync.WaitGroup
	applierWG       sync.WaitGroup
	stopping        bool
	doneCh          chan struct{}
}

func newDBWorker(dbName string, cp *ControlPlane) *dbWorker {
	return &dbWorker{
		dbName:          dbName,
		cp:              cp,
		dsn:             buildPGDSN(cp.cfg.SourcePG, dbName),
		limiter:         backfill.NewDualRateLimiter(cp.cfg.Backfill, cp.scheduler),
		guard:           backfill.NewLoadGuard(cp.cfg.Backfill.LoadGuard),
		barriers:        backfill.NewBarrierTracker(),
		state:           model.StateNew,
		activeBackfills: make(map[string]bool),
	}
}

func (w *dbWorker) getPool() *pgxpool.Pool {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.pool
}

func (w *dbWorker) setPool(p *pgxpool.Pool) {
	w.mu.Lock()
	w.pool = p
	w.mu.Unlock()
}

func (w *dbWorker) tryAcquireTableBackfill(fq string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.activeBackfills == nil {
		w.activeBackfills = make(map[string]bool)
	}
	if w.activeBackfills[fq] {
		return false
	}
	w.activeBackfills[fq] = true
	return true
}

func (w *dbWorker) releaseTableBackfill(fq string) {
	w.mu.Lock()
	delete(w.activeBackfills, fq)
	w.mu.Unlock()
}

func (w *dbWorker) hasActiveBackfills() bool {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return len(w.activeBackfills) > 0
}

func (w *dbWorker) addWG(wg *sync.WaitGroup, delta int) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.stopping {
		return false
	}
	wg.Add(delta)
	return true
}

func (w *dbWorker) start(parent context.Context) {
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithCancel(parent)
	bfCtx, bfCancel := context.WithCancel(ctx)
	readerCtx, readerCancel := context.WithCancel(ctx)
	applierCtx, applierCancel := context.WithCancel(ctx)

	w.mu.Lock()
	w.runCtx = bfCtx
	w.cancel = cancel
	w.bfCancel = bfCancel
	w.readerCancel = readerCancel
	w.applierCancel = applierCancel
	w.doneCh = make(chan struct{})
	w.mu.Unlock()

	go func() {
		defer close(w.doneCh)
		defer bfCancel()
		defer readerCancel()
		defer applierCancel()
		if err := w.runLoop(ctx, bfCtx, readerCtx, applierCtx); err != nil && ctx.Err() == nil {
			w.cp.logger.Error("dbWorker exited with error", "db", w.dbName, "error", w.cp.redactErr(err))
		}
	}()
}

// gracefulStop enforces ordered teardown (§5.2):
// stop backfills (ABORT_WINDOW) -> stop WAL readers & heartbeat -> wait/drain Applier -> close PG pool.
func (w *dbWorker) gracefulStop(timeout time.Duration) {
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	deadline := time.Now().Add(timeout)

	w.mu.Lock()
	w.stopping = true
	bfCancel := w.bfCancel
	readerCancel := w.readerCancel
	applierCancel := w.applierCancel
	cancel := w.cancel
	done := w.doneCh
	w.mu.Unlock()

	if bfCancel != nil {
		bfCancel()
	}
	waitWGTimeout(&w.bfWG, minDuration(3*time.Second, timeout/4))

	if readerCancel != nil {
		readerCancel()
	}
	waitWGTimeout(&w.readerWG, minDuration(2*time.Second, timeout/5))

	// Allow WorkerApplier to drain already-confirmed records before shutting it down.
	drainBudget := minDuration(5*time.Second, time.Until(deadline)/2)
	if drainBudget > 0 {
		drainEnd := time.Now().Add(drainBudget)
		for time.Now().Before(drainEnd) {
			st, err := w.cp.store.GetDBState(w.dbName)
			if err != nil || st == nil || st.ConfirmedLSN == 0 ||
				st.Status == model.StatePaused ||
				st.Status == model.StateSlotInvalidated ||
				st.Status == model.StateOrphaned {
				break
			}
			recs, err := w.cp.store.ReadQueueBatch(w.dbName, st.ConfirmedLSN, 1)
			if err != nil || len(recs) == 0 {
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
	}

	if applierCancel != nil {
		applierCancel()
	}
	if cancel != nil {
		cancel()
	}
	if done != nil {
		rem := time.Until(deadline)
		if rem < time.Second {
			rem = time.Second
		}
		select {
		case <-done:
		case <-time.After(rem):
			w.cp.logger.Warn("dbWorker shutdown timed out", "db", w.dbName)
		}
	}

	w.mu.Lock()
	pool := w.pool
	w.pool = nil
	w.mu.Unlock()
	if pool != nil {
		pool.Close()
	}
}

func waitWGTimeout(wg *sync.WaitGroup, timeout time.Duration) {
	if timeout <= 0 {
		timeout = time.Second
	}
	ch := make(chan struct{})
	go func() {
		wg.Wait()
		close(ch)
	}()
	select {
	case <-ch:
	case <-time.After(timeout):
	}
}

func minDuration(a, b time.Duration) time.Duration {
	if a < b {
		return a
	}
	return b
}

func (w *dbWorker) setState(st model.WorkerState, lastErr string) {
	redacted := w.cp.redactStr(lastErr)
	w.mu.Lock()
	w.state = st
	w.mu.Unlock()
	slotFallback := discovery.SanitizeSlotName(w.cp.cfg.SourcePG.SlotPrefix, w.dbName)
	_, _ = w.cp.store.UpdateDBState(w.dbName, func(cur *model.DBState) {
		if cur.SlotName == "" {
			cur.SlotName = slotFallback
		}
		cur.Status = st
		cur.LastError = redacted
	})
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
	if err == nil {
		for _, st := range states {
			if !st.Done {
				w.setState(model.StateStreamingWithBackfill, "")
				return
			}
		}
	}
	if w.hasActiveBackfills() {
		w.setState(model.StateStreamingWithBackfill, "")
		return
	}
	w.setState(model.StateStreaming, "")
}

func (w *dbWorker) runLoop(ctx, bfCtx, readerCtx, applierCtx context.Context) error {
	pool, err := pgxpool.New(ctx, w.dsn)
	if err != nil {
		w.setState(model.StateError, err.Error())
		return err
	}
	w.setPool(pool)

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
	if err := cdc.EnsureHeartbeatTable(ctx, hbExec, w.cp.cfg.SourcePG.HeartbeatTable); err != nil {
		w.setState(model.StateError, fmt.Sprintf("ensure heartbeat table: %v", err))
		return err
	}
	if _, err := pool.Exec(ctx, backfill.EnsureSignalTableSQL(w.cp.cfg.SourcePG.SignalTable)); err != nil {
		w.setState(model.StateError, fmt.Sprintf("ensure signal table: %v", err))
		return err
	}

	elig, unlogged, err := insp.DiscoverTables(ctx, verNum, w.cp.cfg.SourcePG.PublicationMode,
		w.cp.cfg.SourcePG.HeartbeatTable, w.cp.cfg.SourcePG.SignalTable)
	if err != nil {
		w.setState(model.StateError, err.Error())
		return err
	}
	for _, u := range unlogged {
		w.cp.logger.Warn("skipping UNLOGGED table (PG logical replication unsupported)", "db", w.dbName, "table", u)
	}

	if _, err := insp.EnsurePublication(ctx, w.cp.cfg.SourcePG.PublicationName, w.cp.cfg.SourcePG.PublicationMode,
		verNum, elig, w.cp.cfg.SourcePG.HeartbeatTable, w.cp.cfg.SourcePG.SignalTable); err != nil {
		w.setState(model.StateError, fmt.Sprintf("ensure publication: %v", err))
		return err
	}

	var metas []*model.TableMeta
	estRowsByTable := make(map[string]int64)
	for _, t := range elig {
		sum, err := w.cp.inspectTableMeta(ctx, insp, w.dbName, t.Schema, t.Table, t.OID, verNum)
		if err != nil {
			w.setState(model.StateError, fmt.Sprintf("inspect table %s.%s: %v", t.Schema, t.Table, err))
			return err
		}
		if w.cp.cfg.SourcePG.AutoSetReplicaIdentity && len(sum.Meta.PKs) == 0 && len(sum.Meta.UniqueFallbackCols) == 0 && sum.Meta.ReplicaIdentity != "f" {
			qTbl := quotePGTable(t.Schema, t.Table)
			if _, err := pool.Exec(ctx, "ALTER TABLE "+qTbl+" REPLICA IDENTITY FULL"); err != nil {
				w.setState(model.StateError, fmt.Sprintf("auto_set_replica_identity on %s.%s: %v", t.Schema, t.Table, err))
				return err
			}
			sum.Meta.ReplicaIdentity = "f"
		}
		for _, warn := range sum.Warnings {
			w.cp.logger.Warn("table preflight warning", "db", w.dbName, "detail", warn)
		}
		if cw := ddl.CheckCharPKCompatWarning(sum.Meta, w.cp.dmParams); cw != "" {
			w.cp.logger.Warn(cw, "db", w.dbName)
		}
		if err := w.cp.store.SaveTableMeta(w.dbName, sum.Meta); err != nil {
			w.setState(model.StateError, err.Error())
			return err
		}
		createSQL, _, err := ddl.BuildCreateTableSQL(sum.Meta, w.cp.dmParams, w.cp.cfg.TargetDM.StrictNotNull, w.cp.cfg.TargetDM.IdentifierCase)
		if err != nil {
			w.setState(model.StateError, err.Error())
			return err
		}
		if err := w.cp.dmTarget.ExecDDL(ctx, sum.Meta.TableOID, []string{
			ddl.BuildCreateSchemaSQL(sum.Meta.DMSchema, w.cp.cfg.TargetDM.IdentifierCase),
			createSQL,
		}); err != nil {
			w.setState(model.StateError, err.Error())
			return err
		}
		if w.cp.cfg.SourcePG.PublicationMode == "explicit_tables" {
			if _, err := pool.Exec(ctx, discovery.BuildAddTablePublicationSQL(w.cp.cfg.SourcePG.PublicationName, t.Schema, t.Table)); err != nil && !isPGDuplicateObjectErr(err) {
				w.setState(model.StateError, fmt.Sprintf("add table %s.%s to publication: %v", t.Schema, t.Table, err))
				return err
			}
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
	needBackfill := useWatermark
	if !slotSt.Exists {
		if !useWatermark {
			snapRunner := backfill.NewSnapshotRunner(w.dbName, w.cp.cfg.Backfill.MaxConcurrentTables, w.cp.store,
				&pgSnapshotSession{
					dsn:            w.dsn,
					slotName:       slotName,
					pgVer:          verNum,
					pool:           pool,
					dm:             w.cp.dmTarget,
					identCase:      w.cp.cfg.TargetDM.IdentifierCase,
					writeBatchSize: w.cp.cfg.Backfill.WriteBatchSize,
				})
			if _, err := snapRunner.Run(ctx, metas); err != nil {
				return err
			}
			w.setState(model.StateStreaming, "")
		} else {
			if err := w.createNoExportSlot(ctx, slotName, verNum); err != nil {
				w.setState(model.StateError, err.Error())
				return err
			}
			w.setState(model.StateStreamingWithBackfill, "")
		}
	} else if dbState != nil && dbState.Status == model.StatePaused {
		w.mu.Lock()
		w.state = model.StatePaused
		w.mu.Unlock()
		w.cp.metrics.SetWorkerState(w.dbName, model.StatePaused)
		// Check whether unfinished watermark tables still remain.
		if useWatermark {
			needBackfill = w.hasPendingBackfillTables(metas)
		}
	} else if useWatermark {
		needBackfill = w.hasPendingBackfillTables(metas)
		if needBackfill {
			w.setState(model.StateStreamingWithBackfill, "")
		} else {
			w.setState(model.StateStreaming, "")
		}
	} else {
		w.setState(model.StateStreaming, "")
	}

	// Wire CDC assembler, Applier, Heartbeat, and optional Backfiller.
	asm := cdc.NewTxAssembler(w.dbName, w.cp.cfg, w.cp.dmParams, w.cp.store,
		func(c context.Context, oid uint32, schema, table string) (*model.TableMeta, error) {
			sum, err := w.cp.inspectTableMeta(c, insp, w.dbName, schema, table, oid, verNum)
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
		w.cp.logger,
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
	streamRunner.SetOnConnected(func() {
		cur, _ := w.cp.store.GetDBState(w.dbName)
		if cur != nil && (cur.Status == model.StatePaused || cur.Status == model.StateSlotInvalidated) {
			return
		}
		w.resume()
	})

	hbWorker := cdc.NewHeartbeatWorker(w.dbName, w.cp.cfg.SourcePG.HeartbeatTable,
		w.cp.cfg.SourcePG.HeartbeatInterval.Duration, hbExec, w.getState, w.cp.bp.IsPaused, w.cp.logger)

	if w.addWG(&w.applierWG, 1) {
		go func() {
			defer w.applierWG.Done()
			if err := workerApplier.Run(applierCtx); err != nil && applierCtx.Err() == nil {
				w.setState(model.StateError, err.Error())
			}
		}()
	}

	if w.addWG(&w.readerWG, 2) {
		go func() {
			defer w.readerWG.Done()
			hbWorker.Run(readerCtx)
		}()
		go func() {
			defer w.readerWG.Done()
			backoff := time.Second
			for {
				if readerCtx.Err() != nil || w.getState() == model.StateSlotInvalidated {
					return
				}
				err := streamRunner.Run(readerCtx)
				if err == nil || readerCtx.Err() != nil || w.getState() == model.StateSlotInvalidated {
					return
				}
				if cdc.IsSlotInvalidatedError(err) {
					w.setState(model.StateSlotInvalidated, err.Error())
					return
				}
				w.setState(model.StateError, err.Error())
				w.cp.logger.Warn("logical replication stream disconnected; retrying after backoff",
					"db", w.dbName, "backoff", backoff, "error", w.cp.redactErr(err))
				t := time.NewTimer(backoff)
				select {
				case <-readerCtx.Done():
					t.Stop()
					return
				case <-t.C:
				}
				backoff *= 2
				if backoff > 30*time.Second {
					backoff = 30 * time.Second
				}
				asm.Reset()
				_, _ = w.cp.store.RecoverQueueTail(w.dbName)
			}
		}()
	}

	if needBackfill {
		if w.addWG(&w.bfWG, 1) {
			go func() {
				defer w.bfWG.Done()
				w.runBackfills(bfCtx, pool, metas, estRowsByTable)
			}()
		}
	}

	w.readerWG.Wait()
	w.applierWG.Wait()
	w.mu.Lock()
	w.stopping = true
	w.mu.Unlock()
	w.bfWG.Wait()
	return nil
}

func (w *dbWorker) hasPendingBackfillTables(metas []*model.TableMeta) bool {
	if len(metas) == 0 {
		return false
	}
	states, err := w.cp.store.ListBackfillStates(w.dbName)
	if err != nil || len(states) == 0 {
		return true
	}
	doneMap := make(map[string]bool, len(states))
	for _, s := range states {
		doneMap[s.Table] = s.Done && (!w.cp.cfg.Backfill.DeferSecondaryIndexes || s.IndexesBuilt)
	}
	for _, m := range metas {
		if !doneMap[m.Schema+"."+m.Table] {
			return true
		}
	}
	return false
}

func isPGDuplicateObjectErr(err error) bool {
	if err == nil {
		return false
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "42710" {
		return true
	}
	return strings.Contains(strings.ToLower(err.Error()), "already member")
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
	_, err = w.cp.store.UpdateDBState(w.dbName, func(st *model.DBState) {
		st.Status = model.StateStreamingWithBackfill
		st.SlotName = slotName
		if uint64(lsn) > st.ConfirmedLSN {
			st.ConfirmedLSN = uint64(lsn)
		}
		if uint64(lsn) > st.AppliedLSN {
			st.AppliedLSN = uint64(lsn)
		}
		st.LastError = ""
	})
	return err
}

func (w *dbWorker) newWatermarkRunner(pool *pgxpool.Pool, cleanGhosts bool) *backfill.WatermarkRunner {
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
	runner.SetPausedCheck(func() bool {
		return w.getState() == model.StatePaused
	})
	runner.SetProgressHook(func(table string, ratio float64, rowsPerSec float64, slotLagBytes int64) {
		w.cp.metrics.BackfillProgressRatio.WithLabelValues(w.dbName, table).Set(ratio)
		w.cp.metrics.BackfillRowsPerSec.WithLabelValues(w.dbName).Set(rowsPerSec)
		if slotLagBytes >= 0 {
			w.cp.metrics.PGSlotLagBytes.WithLabelValues(w.dbName).Set(float64(slotLagBytes))
		}
	})
	if cleanGhosts && w.cp.dmTarget != nil {
		runner.SetGhostCleaner(&dmGhostCleaner{
			dbName:    w.dbName,
			store:     w.cp.store,
			dm:        w.cp.dmTarget,
			identCase: w.cp.cfg.TargetDM.IdentifierCase,
		})
	}
	return runner
}

func (w *dbWorker) runBackfills(ctx context.Context, pool *pgxpool.Pool, metas []*model.TableMeta, estRows map[string]int64) {
	runner := w.newWatermarkRunner(pool, false)
	sem := make(chan struct{}, max(1, w.cp.cfg.Backfill.MaxConcurrentTables))
	var wg sync.WaitGroup
	for _, meta := range metas {
		meta := meta
		fq := meta.Schema + "." + meta.Table
		if !w.tryAcquireTableBackfill(fq) {
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer w.releaseTableBackfill(fq)
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				return
			}
			est := estRows[fq]
			if err := runner.RunTable(ctx, meta, est, w.cp.cfg.Backfill.AutoWatermarkTableRows); err != nil && ctx.Err() == nil {
				w.cp.logger.Error("table watermark backfill error", "db", w.dbName, "table", fq, "error", w.cp.redactErr(err))
			}
		}()
	}
	wg.Wait()
	if ctx.Err() == nil && !w.hasActiveBackfills() && w.getState() == model.StateStreamingWithBackfill {
		w.setState(model.StateStreaming, "")
	}
}

func (w *dbWorker) scanExplicitNewTables(ctx context.Context) {
	pool := w.getPool()
	if pool == nil || w.cp.cfg.SourcePG.PublicationMode != "explicit_tables" {
		return
	}
	insp := discovery.NewInspector(pool)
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
				sum, err := w.cp.inspectTableMeta(ctx, insp, w.dbName, t.Schema, t.Table, t.OID, w.cp.pgVerNum)
				if err != nil {
					w.cp.logger.Error("inspect newly discovered table failed", "db", w.dbName, "table", fq, "error", w.cp.redactErr(err))
					continue
				}
				if w.cp.cfg.SourcePG.AutoSetReplicaIdentity && len(sum.Meta.PKs) == 0 && len(sum.Meta.UniqueFallbackCols) == 0 && sum.Meta.ReplicaIdentity != "f" {
					if _, err := pool.Exec(ctx, "ALTER TABLE "+quotePGTable(t.Schema, t.Table)+" REPLICA IDENTITY FULL"); err != nil {
						w.cp.logger.Error("auto_set_replica_identity failed on new table", "db", w.dbName, "table", fq, "error", w.cp.redactErr(err))
						continue
					}
					sum.Meta.ReplicaIdentity = "f"
				}
				if err := w.cp.store.SaveTableMeta(w.dbName, sum.Meta); err != nil {
					w.cp.logger.Error("save meta failed on new table", "db", w.dbName, "table", fq, "error", err)
					continue
				}
				createSQL, _, err := ddl.BuildCreateTableSQL(sum.Meta, w.cp.dmParams, w.cp.cfg.TargetDM.StrictNotNull, w.cp.cfg.TargetDM.IdentifierCase)
				if err != nil {
					w.cp.logger.Error("build create table failed on new table", "db", w.dbName, "table", fq, "error", err)
					continue
				}
				if err := w.cp.dmTarget.ExecDDL(ctx, sum.Meta.TableOID, []string{
					ddl.BuildCreateSchemaSQL(sum.Meta.DMSchema, w.cp.cfg.TargetDM.IdentifierCase),
					createSQL,
				}); err != nil {
					w.cp.logger.Error("exec ddl failed on new table", "db", w.dbName, "table", fq, "error", w.cp.redactErr(err))
					continue
				}
				if _, err := pool.Exec(ctx, discovery.BuildAddTablePublicationSQL(w.cp.cfg.SourcePG.PublicationName, t.Schema, t.Table)); err != nil && !isPGDuplicateObjectErr(err) {
					w.cp.logger.Error("add new table to publication failed", "db", w.dbName, "table", fq, "error", w.cp.redactErr(err))
					continue
				}
				if err := w.resyncSingleTable(ctx, fq); err != nil {
					w.cp.logger.Warn("start backfill for new table failed", "db", w.dbName, "table", fq, "error", err)
				}
			}
		}
	}
}

func (w *dbWorker) resyncSingleTable(ctx context.Context, fqTable string) error {
	parts := strings.SplitN(fqTable, ".", 2)
	if len(parts) != 2 {
		return fmt.Errorf("invalid table name %q: expected <schema>.<table>", fqTable)
	}
	pool := w.getPool()
	if pool == nil {
		return fmt.Errorf("database %q connection pool not ready", w.dbName)
	}

	insp := discovery.NewInspector(pool)
	elig, _, err := insp.DiscoverTables(ctx, w.cp.pgVerNum, w.cp.cfg.SourcePG.PublicationMode,
		w.cp.cfg.SourcePG.HeartbeatTable, w.cp.cfg.SourcePG.SignalTable)
	if err != nil {
		return fmt.Errorf("discover table %s in %s: %w", fqTable, w.dbName, err)
	}
	var target *discovery.EligibleTableRow
	for i := range elig {
		if elig[i].Schema == parts[0] && elig[i].Table == parts[1] {
			target = &elig[i]
			break
		}
	}
	if target == nil {
		return fmt.Errorf("table %q not found or ineligible in database %q", fqTable, w.dbName)
	}

	meta, err := w.cp.store.GetLatestTableMeta(w.dbName, target.OID)
	if err != nil {
		return err
	}
	if meta == nil {
		sum, err := w.cp.inspectTableMeta(ctx, insp, w.dbName, target.Schema, target.Table, target.OID, w.cp.pgVerNum)
		if err != nil {
			return err
		}
		meta = sum.Meta
		if err := w.cp.store.SaveTableMeta(w.dbName, meta); err != nil {
			return err
		}
	}
	keyCols := meta.BackfillKeyCols()
	if len(keyCols) == 0 {
		return fmt.Errorf("table %q has no PRIMARY KEY or UNIQUE NOT NULL key for online resync; use database resync instead", fqTable)
	}

	if !w.tryAcquireTableBackfill(fqTable) {
		return fmt.Errorf("backfill or resync already active for %s.%s", w.dbName, fqTable)
	}

	resetState := &model.BackfillTableState{
		Table:           fqTable,
		Mode:            "incremental_watermark",
		PKCols:          keyCols,
		EstTotalRows:    target.EstimatedRows,
		DeferredIndexes: meta.DeferredIndexes,
	}
	if err := w.cp.store.SaveBackfillState(w.dbName, resetState); err != nil {
		w.releaseTableBackfill(fqTable)
		return err
	}
	_ = w.cp.store.ClearTableBackfillChunks(w.dbName, fqTable)
	if w.getState() != model.StatePaused {
		w.setState(model.StateStreamingWithBackfill, "")
	}

	w.mu.RLock()
	bfCtx := w.runCtx
	w.mu.RUnlock()
	if bfCtx == nil {
		w.releaseTableBackfill(fqTable)
		return fmt.Errorf("database %q worker not running", w.dbName)
	}

	if !w.addWG(&w.bfWG, 1) {
		w.releaseTableBackfill(fqTable)
		return fmt.Errorf("database %q worker is stopping", w.dbName)
	}
	go func() {
		defer w.bfWG.Done()
		defer w.releaseTableBackfill(fqTable)
		runner := w.newWatermarkRunner(pool, true)
		if err := runner.RunTableWithOptions(bfCtx, meta, target.EstimatedRows, w.cp.cfg.Backfill.AutoWatermarkTableRows, true); err != nil && bfCtx.Err() == nil {
			w.cp.logger.Error("single-table resync failed", "db", w.dbName, "table", fqTable, "error", w.cp.redactErr(err))
		}
		if bfCtx.Err() == nil && !w.hasActiveBackfills() && w.getState() == model.StateStreamingWithBackfill {
			w.setState(model.StateStreaming, "")
		}
	}()
	return nil
}

func (w *dbWorker) reconcilePair() reconcile.SourceTargetPair {
	if w.getPool() == nil {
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

func quotePGIdent(id string) string {
	return `"` + strings.ReplaceAll(id, `"`, `""`) + `"`
}

func quotePGTable(schema, table string) string {
	return quotePGIdent(schema) + "." + quotePGIdent(table)
}

func decodePGTextRow(nonGen []model.ColumnMeta, rawFields [][]byte) ([]model.ColValueData, int, error) {
	if len(rawFields) != len(nonGen) {
		return nil, 0, fmt.Errorf("row column count %d != expected %d", len(rawFields), len(nonGen))
	}
	cols := make([]model.ColValueData, len(nonGen))
	approxBytes := 0
	for i, cm := range nonGen {
		raw := rawFields[i]
		if raw == nil {
			cols[i] = model.ColValueData{Name: cm.Name, Kind: model.ColNull}
			continue
		}
		if cm.PGOID == 17 || strings.EqualFold(cm.PGType, "bytea") {
			decoded, err := cdc.DecodePGByteaText(raw)
			if err != nil {
				return nil, 0, fmt.Errorf("decode bytea column %s: %w", cm.Name, err)
			}
			cols[i] = model.ColValueData{Name: cm.Name, Kind: model.ColValue, Data: decoded, Binary: true}
			approxBytes += len(decoded) + 24
			continue
		}
		data := append([]byte(nil), raw...)
		cols[i] = model.ColValueData{Name: cm.Name, Kind: model.ColValue, Data: data}
		approxBytes += len(data) + 24
	}
	return cols, approxBytes, nil
}

func parsePGCopyTextLine(line string, nonGen []model.ColumnMeta) ([]model.ColValueData, error) {
	line = strings.TrimSuffix(line, "\n")
	line = strings.TrimSuffix(line, "\r")
	rawFields := strings.Split(line, "\t")
	if len(rawFields) != len(nonGen) {
		return nil, fmt.Errorf("COPY text column count %d != expected %d", len(rawFields), len(nonGen))
	}
	cols := make([]model.ColValueData, len(nonGen))
	for i, cm := range nonGen {
		rf := rawFields[i]
		if rf == `\N` {
			cols[i] = model.ColValueData{Name: cm.Name, Kind: model.ColNull}
			continue
		}
		unescaped := unescapePGCopyText(rf)
		if cm.PGOID == 17 || strings.EqualFold(cm.PGType, "bytea") {
			decoded, err := cdc.DecodePGByteaText(unescaped)
			if err != nil {
				return nil, fmt.Errorf("decode COPY bytea column %s: %w", cm.Name, err)
			}
			cols[i] = model.ColValueData{Name: cm.Name, Kind: model.ColValue, Data: decoded, Binary: true}
			continue
		}
		cols[i] = model.ColValueData{Name: cm.Name, Kind: model.ColValue, Data: unescaped}
	}
	return cols, nil
}

func unescapePGCopyText(s string) []byte {
	out := make([]byte, 0, len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c != '\\' || i+1 >= len(s) {
			out = append(out, c)
			continue
		}
		i++
		esc := s[i]
		switch esc {
		case 'b':
			out = append(out, '\b')
		case 'f':
			out = append(out, '\f')
		case 'n':
			out = append(out, '\n')
		case 'r':
			out = append(out, '\r')
		case 't':
			out = append(out, '\t')
		case 'v':
			out = append(out, '\v')
		case '\\':
			out = append(out, '\\')
		case 'x':
			// Up to 2 hex digits
			j := i + 1
			for j < len(s) && j < i+3 && isHexDigit(s[j]) {
				j++
			}
			if j > i+1 {
				if v, err := strconv.ParseUint(s[i+1:j], 16, 8); err == nil {
					out = append(out, byte(v))
					i = j - 1
					continue
				}
			}
			out = append(out, esc)
		default:
			if esc >= '0' && esc <= '7' {
				j := i + 1
				for j < len(s) && j < i+3 && s[j] >= '0' && s[j] <= '7' {
					j++
				}
				if v, err := strconv.ParseUint(s[i:j], 8, 8); err == nil {
					out = append(out, byte(v))
					i = j - 1
					continue
				}
			}
			out = append(out, esc)
		}
	}
	return out
}

func isHexDigit(b byte) bool {
	return (b >= '0' && b <= '9') || (b >= 'a' && b <= 'f') || (b >= 'A' && b <= 'F')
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

	qArgs := make([]any, 0, len(args)+1)
	qArgs = append(qArgs, pgx.QueryResultFormats{pgx.TextFormatCode})
	qArgs = append(qArgs, args...)
	r, err := tx.Query(ctx, query, qArgs...)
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
		cols, rowBytes, err := decodePGTextRow(nonGenCols, r.RawValues())
		if err != nil {
			return nil, nil, 0, err
		}
		approxBytes += rowBytes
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
			cols = append(cols, quotePGIdent(c.Name))
			nonGen = append(nonGen, c)
		}
	}
	where := make([]string, len(pk))
	qArgs := make([]any, 0, len(pk)+1)
	qArgs = append(qArgs, pgx.QueryResultFormats{pgx.TextFormatCode})
	for i, p := range pk {
		pgType := p.PGType
		if pgType == "" {
			pgType = "text"
		}
		where[i] = fmt.Sprintf(`%s = $%d::%s`, quotePGIdent(p.Col), i+1, pgType)
		qArgs = append(qArgs, p.TextVal)
	}
	q := fmt.Sprintf(`SELECT %s FROM %s WHERE %s`,
		strings.Join(cols, ", "), quotePGTable(meta.Schema, meta.Table), strings.Join(where, " AND "))
	rows, err := f.pool.Query(ctx, q, qArgs...)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	if !rows.Next() {
		return nil, false, rows.Err()
	}
	out, _, err := decodePGTextRow(nonGen, rows.RawValues())
	if err != nil {
		return nil, false, err
	}
	return out, true, rows.Err()
}

type pgSnapshotSession struct {
	dsn            string
	slotName       string
	pgVer          int
	pool           *pgxpool.Pool
	dm             *applier.DMTargetExecutor
	identCase      string
	writeBatchSize int
	replConn       *pgconn.PgConn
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
			colNames = append(colNames, quotePGIdent(c.Name))
			nonGen = append(nonGen, c)
		}
	}

	pr, pw := io.Pipe()
	copyErrCh := make(chan error, 1)
	go func() {
		defer pw.Close()
		copySQL := fmt.Sprintf(`COPY (SELECT %s FROM %s) TO STDOUT WITH (FORMAT text)`,
			strings.Join(colNames, ", "), quotePGTable(meta.Schema, meta.Table))
		_, copyErr := tx.Conn().PgConn().CopyTo(ctx, pw, copySQL)
		copyErrCh <- copyErr
	}()
	defer pr.Close()

	batchSize := s.writeBatchSize
	if batchSize <= 0 {
		batchSize = 3000
	}
	br := bufio.NewReaderSize(pr, 256*1024)
	var batch []*model.QueueEvent
	var total int64
	for {
		line, err := br.ReadString('\n')
		if len(line) > 0 {
			cols, pErr := parsePGCopyTextLine(line, nonGen)
			if pErr != nil {
				_ = pr.Close()
				<-copyErrCh
				return total, pErr
			}
			batch = append(batch, &model.QueueEvent{
				Op:        model.OpInsert,
				TableOID:  meta.TableOID,
				SchemaVer: meta.SchemaVer,
				Schema:    meta.Schema,
				Table:     meta.Table,
				NewCols:   cols,
			})
			total++
			if len(batch) >= batchSize {
				if err := s.dm.ApplyBackfillChunk(ctx, meta, batch); err != nil {
					_ = pr.Close()
					<-copyErrCh
					return total, err
				}
				batch = nil
			}
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			_ = pr.Close()
			<-copyErrCh
			return total, err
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
	pool := p.w.getPool()
	if pool == nil {
		return nil, fmt.Errorf("database %s pool closed", p.w.dbName)
	}
	insp := discovery.NewInspector(pool)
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
		pool := p.w.getPool()
		if pool == nil {
			return 0, fmt.Errorf("database %s pool closed", p.w.dbName)
		}
		pgTbl := quotePGTable(meta.Schema, meta.Table)
		if col == "" || cutoff == nil {
			err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM "+pgTbl).Scan(&cnt)
			return cnt, err
		}
		err := pool.QueryRow(ctx, fmt.Sprintf(`SELECT COUNT(*) FROM %s WHERE %s < $1`, pgTbl, quotePGIdent(col)), *cutoff).Scan(&cnt)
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
	pool := p.w.getPool()
	if pool == nil {
		return nil, nil, fmt.Errorf("database %s pool closed", p.w.dbName)
	}
	var pgColNames, dmColNames []string
	var nonGen []model.ColumnMeta
	for _, c := range meta.Cols {
		if c.IsGenerated {
			continue
		}
		nonGen = append(nonGen, c)
		pgColNames = append(pgColNames, quotePGIdent(c.Name))
		dmColNames = append(dmColNames, ddl.QuoteIdent(c.Name, p.w.cp.cfg.TargetDM.IdentifierCase))
	}
	if len(pgColNames) == 0 {
		return nil, nil, nil
	}
	orderCols := meta.BackfillKeyCols()
	if len(orderCols) == 0 {
		orderCols = []string{nonGen[0].Name}
	}
	pgOrders := make([]string, len(orderCols))
	dmOrders := make([]string, len(orderCols))
	for i, k := range orderCols {
		pgOrders[i] = quotePGIdent(k) + " ASC"
		dmOrders[i] = ddl.QuoteIdent(k, p.w.cp.cfg.TargetDM.IdentifierCase) + " ASC"
	}

	pgWhere := ""
	pgArgs := []any{pgx.QueryResultFormats{pgx.TextFormatCode}}
	if timeCol != "" && cutoff != nil {
		pgWhere = fmt.Sprintf(` WHERE %s < $1`, quotePGIdent(timeCol))
		pgArgs = append(pgArgs, *cutoff)
	}
	pgSQL := fmt.Sprintf(`SELECT %s FROM %s%s ORDER BY %s LIMIT %d`,
		strings.Join(pgColNames, ", "), quotePGTable(meta.Schema, meta.Table), pgWhere, strings.Join(pgOrders, ", "), limit)

	pgR, err := pool.Query(ctx, pgSQL, pgArgs...)
	if err != nil {
		return nil, nil, err
	}
	var pgOut [][]any
	for pgR.Next() {
		rawFields := pgR.RawValues()
		rowCopy := make([]any, len(nonGen))
		for i, cm := range nonGen {
			if i >= len(rawFields) || rawFields[i] == nil {
				rowCopy[i] = nil
				continue
			}
			if cm.PGOID == 17 || strings.EqualFold(cm.PGType, "bytea") {
				dec, err := cdc.DecodePGByteaText(rawFields[i])
				if err != nil {
					pgR.Close()
					return nil, nil, err
				}
				rowCopy[i] = dec
				continue
			}
			rowCopy[i] = string(append([]byte(nil), rawFields[i]...))
		}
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

type dmGhostCleaner struct {
	dbName    string
	store     *store.PebbleStore
	dm        *applier.DMTargetExecutor
	identCase string
}

func (c *dmGhostCleaner) CleanGhostRows(
	ctx context.Context,
	meta *model.TableMeta,
	keyCols []string,
	lowerExclusive, upperInclusive []model.TypedPKValue,
	sourcePKs [][]model.TypedPKValue,
) (int, error) {
	if meta == nil || len(keyCols) == 0 || c.dm == nil {
		return 0, nil
	}
	query, args, err := buildDMKeyRangeSelectSQL(meta, keyCols, lowerExclusive, upperInclusive, c.identCase)
	if err != nil {
		return 0, err
	}
	rows, err := c.dm.DB().QueryContext(ctx, query, args...)
	if err != nil {
		return 0, err
	}
	defer rows.Close()

	keyMetas := make([]model.ColumnMeta, len(keyCols))
	for i, k := range keyCols {
		cm, _ := meta.ColByName(k)
		keyMetas[i] = cm
	}

	var targetPKs [][]model.TypedPKValue
	for rows.Next() {
		raw := make([]any, len(keyCols))
		ptrs := make([]any, len(keyCols))
		for i := range raw {
			ptrs[i] = &raw[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return 0, err
		}
		pk := make([]model.TypedPKValue, len(keyCols))
		for i, k := range keyCols {
			cm := keyMetas[i]
			txt := formatDMKeyText(raw[i], cm)
			pk[i] = model.TypedPKValue{
				Col:     k,
				PGOID:   cm.PGOID,
				PGType:  cm.PGType,
				TextVal: txt,
			}
		}
		targetPKs = append(targetPKs, pk)
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}

	extras := reconcile.DiffExtraTargetPKs(sourcePKs, targetPKs)
	if len(extras) == 0 {
		return 0, nil
	}

	steps := make([]applier.ApplyStep, 0, len(extras))
	for _, ex := range extras {
		steps = append(steps, applier.ApplyStep{
			Kind:      applier.StepDeleteKeyed,
			DB:        c.dbName,
			TableOID:  meta.TableOID,
			SchemaVer: meta.SchemaVer,
			Schema:    meta.Schema,
			Table:     meta.Table,
			KeyCols:   keyCols,
			OldPK:     ex,
		})
	}
	lookup := func(oid, ver uint32) (*model.TableMeta, error) {
		if oid == meta.TableOID && (ver == meta.SchemaVer || ver == 0) {
			return meta, nil
		}
		return c.store.GetTableMeta(c.dbName, oid, ver)
	}
	if _, err := c.dm.ApplySteps(ctx, steps, lookup); err != nil {
		return 0, err
	}
	return len(extras), nil
}

func formatDMKeyText(val any, cm model.ColumnMeta) string {
	if val == nil {
		return ""
	}
	if cm.PGOID == 17 || strings.EqualFold(cm.PGType, "bytea") {
		if b, ok := val.([]byte); ok {
			return fmt.Sprintf(`\x%x`, b)
		}
	}
	if b, ok := val.([]byte); ok {
		return string(b)
	}
	if strings.EqualFold(cm.PGType, "uuid") {
		return strings.ToLower(fmt.Sprint(val))
	}
	return fmt.Sprint(val)
}

func buildDMKeyRangeSelectSQL(
	meta *model.TableMeta,
	keyCols []string,
	lowerExclusive, upperInclusive []model.TypedPKValue,
	identCase string,
) (string, []any, error) {
	qCols := make([]string, len(keyCols))
	for i, k := range keyCols {
		qCols[i] = ddl.QuoteIdent(k, identCase)
	}
	var whereParts []string
	var args []any

	if len(lowerExclusive) > 0 {
		if len(lowerExclusive) != len(keyCols) {
			return "", nil, fmt.Errorf("lowerExclusive len %d != keyCols len %d", len(lowerExclusive), len(keyCols))
		}
		expr, lArgs := buildLexicographicBoundSQL(meta, keyCols, lowerExclusive, false, identCase)
		whereParts = append(whereParts, expr)
		args = append(args, lArgs...)
	}
	if len(upperInclusive) > 0 {
		if len(upperInclusive) != len(keyCols) {
			return "", nil, fmt.Errorf("upperInclusive len %d != keyCols len %d", len(upperInclusive), len(keyCols))
		}
		expr, uArgs := buildLexicographicBoundSQL(meta, keyCols, upperInclusive, true, identCase)
		whereParts = append(whereParts, expr)
		args = append(args, uArgs...)
	}

	whereClause := ""
	if len(whereParts) > 0 {
		whereClause = " WHERE " + strings.Join(whereParts, " AND ")
	}
	sql := fmt.Sprintf("SELECT %s FROM %s%s ORDER BY %s",
		strings.Join(qCols, ", "),
		ddl.QualifiedTable(meta, identCase),
		whereClause,
		strings.Join(qCols, " ASC, ")+" ASC",
	)
	return sql, args, nil
}

// buildLexicographicBoundSQL builds an ANSI-compatible tuple comparison:
// upper == false -> (k0, k1, ...) > (v0, v1, ...)
// upper == true  -> (k0, k1, ...) <= (v0, v1, ...)
func buildLexicographicBoundSQL(
	meta *model.TableMeta,
	keyCols []string,
	bound []model.TypedPKValue,
	upperInclusive bool,
	identCase string,
) (string, []any) {
	op := ">"
	if upperInclusive {
		op = "<"
	}
	var branches []string
	var args []any

	for i := 0; i < len(keyCols); i++ {
		var conjuncts []string
		for j := 0; j < i; j++ {
			conjuncts = append(conjuncts, fmt.Sprintf("%s = ?", ddl.QuoteIdent(keyCols[j], identCase)))
			args = append(args, applier.WrapPKArg(meta, bound[j]))
		}
		branchOp := op
		if upperInclusive && i == len(keyCols)-1 {
			branchOp = "<="
		}
		conjuncts = append(conjuncts, fmt.Sprintf("%s %s ?", ddl.QuoteIdent(keyCols[i], identCase), branchOp))
		args = append(args, applier.WrapPKArg(meta, bound[i]))
		branches = append(branches, "("+strings.Join(conjuncts, " AND ")+")")
	}
	return "(" + strings.Join(branches, " OR ") + ")", args
}

// Compile-time check against ddl.QueryRunner.
var _ ddl.QueryRunner = (*sqlRowRunner)(nil)
