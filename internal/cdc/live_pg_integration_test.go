package cdc_test

import (
	"context"
	"encoding/binary"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/muidea/pg2dm-sync/internal/applier"
	"github.com/muidea/pg2dm-sync/internal/backfill"
	"github.com/muidea/pg2dm-sync/internal/cdc"
	"github.com/muidea/pg2dm-sync/internal/config"
	"github.com/muidea/pg2dm-sync/internal/ddl"
	"github.com/muidea/pg2dm-sync/internal/discovery"
	"github.com/muidea/pg2dm-sync/internal/model"
	"github.com/muidea/pg2dm-sync/internal/store"
)

type liveTargetRow struct {
	cols map[string]model.ColValueData
}

type liveMemoryDM struct {
	mu               sync.RWMutex
	rows             map[string]liveTargetRow
	sawPartialUpdate atomic.Bool
}

func newLiveMemoryDM() *liveMemoryDM {
	return &liveMemoryDM{rows: make(map[string]liveTargetRow)}
}

func (m *liveMemoryDM) ApplyBackfillChunk(_ context.Context, _ *model.TableMeta, chunk []*model.QueueEvent) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, ev := range chunk {
		pk := ""
		colMap := make(map[string]model.ColValueData, len(ev.NewCols))
		for _, c := range ev.NewCols {
			colMap[c.Name] = c
			if c.Name == "id" || c.Name == "uid" {
				pk = string(c.Data)
			}
		}
		if _, exists := m.rows[pk]; !exists {
			m.rows[pk] = liveTargetRow{cols: colMap}
		}
	}
	return nil
}

func (m *liveMemoryDM) ApplySteps(_ context.Context, steps []applier.ApplyStep, _ applier.MetaLookup) ([]applier.ApplyStep, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var zeroPartials []applier.ApplyStep
	for _, st := range steps {
		switch st.Kind {
		case applier.StepUpsert:
			pk := st.NewPK[0].TextVal
			colMap := make(map[string]model.ColValueData, len(st.NewCols))
			for _, c := range st.NewCols {
				colMap[c.Name] = c
			}
			m.rows[pk] = liveTargetRow{cols: colMap}
		case applier.StepUpdatePartial:
			m.sawPartialUpdate.Store(true)
			pk := st.NewPK[0].TextVal
			row, ok := m.rows[pk]
			if !ok {
				zeroPartials = append(zeroPartials, st)
				continue
			}
			for _, c := range st.NewCols {
				if c.Kind != model.ColUnchangedToast {
					row.cols[c.Name] = c
				}
			}
			m.rows[pk] = row
		case applier.StepDeleteKeyed:
			delete(m.rows, st.OldPK[0].TextVal)
		}
	}
	return zeroPartials, nil
}

func (m *liveMemoryDM) ExecDDL(_ context.Context, _ uint32, sqls []string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, s := range sqls {
		if strings.HasPrefix(s, "TRUNCATE TABLE") {
			m.rows = make(map[string]liveTargetRow)
		}
	}
	return nil
}

func (m *liveMemoryDM) EnsureIndexOnline(_ context.Context, _ *model.TableMeta, _ model.IndexMeta) error {
	return nil
}
func (m *liveMemoryDM) Close() error { return nil }

func (m *liveMemoryDM) snapshot() map[string]liveTargetRow {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make(map[string]liveTargetRow, len(m.rows))
	for k, v := range m.rows {
		cCopy := make(map[string]model.ColValueData, len(v.cols))
		for ck, cv := range v.cols {
			cCopy[ck] = cv
		}
		out[k] = liveTargetRow{cols: cCopy}
	}
	return out
}

type liveWatermarkSrc struct {
	pool             *pgxpool.Pool
	afterFirstChunk  func(ctx context.Context)
	chunkHookFired   bool
}

func (s *liveWatermarkSrc) ExecSignal(ctx context.Context, sqlStr, id, sigType, data string) error {
	_, err := s.pool.Exec(ctx, sqlStr, id, sigType, data)
	return err
}

func (s *liveWatermarkSrc) ReadChunk(
	ctx context.Context,
	meta *model.TableMeta,
	keyCols []string,
	query string,
	args []any,
) ([]*model.QueueEvent, []model.TypedPKValue, int, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, nil, 0, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var out []*model.QueueEvent
	var maxPK []model.TypedPKValue
	var approx int
	qArgs := append([]any{pgx.QueryResultFormats{pgx.TextFormatCode}}, args...)
	r, err := tx.Query(ctx, query, qArgs...)
	if err != nil {
		return nil, nil, 0, err
	}
	defer r.Close()

	var nonGen []model.ColumnMeta
	for _, c := range meta.Cols {
		if !c.IsGenerated {
			nonGen = append(nonGen, c)
		}
	}

	for r.Next() {
		rawFields := r.RawValues()
		cols := make([]model.ColValueData, len(nonGen))
		for i, cm := range nonGen {
			if rawFields[i] == nil {
				cols[i] = model.ColValueData{Name: cm.Name, Kind: model.ColNull}
				continue
			}
			if cm.PGOID == 17 || strings.EqualFold(cm.PGType, "bytea") {
				dec, err := cdc.DecodePGByteaText(rawFields[i])
				if err != nil {
					return nil, nil, 0, err
				}
				cols[i] = model.ColValueData{Name: cm.Name, Kind: model.ColValue, Data: dec, Binary: true}
				approx += len(dec) + 24
				continue
			}
			data := append([]byte(nil), rawFields[i]...)
			cols[i] = model.ColValueData{Name: cm.Name, Kind: model.ColValue, Data: data}
			approx += len(data) + 24
		}
		out = append(out, &model.QueueEvent{
			Op:        model.OpInsert,
			TableOID:  meta.TableOID,
			SchemaVer: meta.SchemaVer,
			Schema:    meta.Schema,
			Table:     meta.Table,
			NewCols:   cols,
		})
		maxPK, _ = applier.ExtractTypedPK(meta, keyCols, cols)
	}
	if err := r.Err(); err != nil {
		return nil, nil, 0, err
	}
	_ = tx.Commit(ctx)

	if !s.chunkHookFired && s.afterFirstChunk != nil {
		s.chunkHookFired = true
		s.afterFirstChunk(ctx)
	}
	return out, maxPK, approx, nil
}

func (s *liveWatermarkSrc) SampleLoad(_ context.Context) (int, int64, error) {
	return 1, 0, nil
}

func TestLivePG17LogicalReplicationPipeline(t *testing.T) {
	dsn := strings.TrimSpace(os.Getenv("PG2DM_LIVE_PG_DSN"))
	if dsn == "" {
		t.Skip("set PG2DM_LIVE_PG_DSN to run live PostgreSQL 17 integration test")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("connect PG pool: %v", err)
	}
	defer pool.Close()

	// Setup schema: table with external TOAST text + bytea + STORED generated col, UNLOGGED table, partitioned table, indexes, control tables.
	setupSQLs := []string{
		`DROP TABLE IF EXISTS public.orders_toast CASCADE`,
		`DROP TABLE IF EXISTS public.orders_typed CASCADE`,
		`DROP TABLE IF EXISTS public.unlogged_tmp CASCADE`,
		`DROP TABLE IF EXISTS public.part_parent CASCADE`,
		`DROP TABLE IF EXISTS public._pg2dm_heartbeat CASCADE`,
		`DROP TABLE IF EXISTS public._pg2dm_signal CASCADE`,
		`DROP PUBLICATION IF EXISTS pg2dm_live_pub`,
		`CREATE TABLE public.orders_toast (
			id BIGINT PRIMARY KEY,
			status VARCHAR(64) NOT NULL,
			doc TEXT NOT NULL,
			raw_bin BYTEA,
			gen_len INT GENERATED ALWAYS AS (char_length(status)) STORED
		)`,
		`CREATE TABLE public.orders_typed (
			uid UUID PRIMARY KEY,
			amount NUMERIC(18,2) NOT NULL,
			meta JSONB NOT NULL,
			created_at TIMESTAMPTZ NOT NULL,
			payload BYTEA
		)`,
		`ALTER TABLE public.orders_toast ALTER COLUMN doc SET STORAGE EXTERNAL`,
		`CREATE INDEX idx_orders_status ON public.orders_toast (status)`,
		`CREATE INDEX idx_orders_partial ON public.orders_toast (status) WHERE status IS NOT NULL`,
		`CREATE UNLOGGED TABLE public.unlogged_tmp (id INT PRIMARY KEY)`,
		`CREATE TABLE public.part_parent (id INT, grp INT, PRIMARY KEY (id, grp)) PARTITION BY RANGE (grp)`,
		`CREATE TABLE public.part_child_1 PARTITION OF public.part_parent FOR VALUES FROM (0) TO (100)`,
		`CREATE TABLE public._pg2dm_heartbeat (id INT PRIMARY KEY, ts TIMESTAMPTZ NOT NULL DEFAULT NOW())`,
		backfill.EnsureSignalTableSQL("_pg2dm_signal"),
	}
	for _, q := range setupSQLs {
		if _, err := pool.Exec(ctx, q); err != nil {
			t.Fatalf("setup SQL failed (%s): %v", q, err)
		}
	}

	// Verify discovery & filtering against live PG 17.7
	insp := discovery.NewInspector(pool)
	verNum, err := insp.GetPGVersionNum(ctx)
	if err != nil || verNum < 170000 {
		t.Fatalf("expected PG 17+, got verNum=%d err=%v", verNum, err)
	}

	elig, unlogged, err := insp.DiscoverTables(ctx, verNum, "for_all_tables", "_pg2dm_heartbeat", "_pg2dm_signal")
	if err != nil {
		t.Fatal(err)
	}
	if len(unlogged) != 1 || unlogged[0] != "public.unlogged_tmp" {
		t.Fatalf("expected UNLOGGED public.unlogged_tmp filtered, got %v", unlogged)
	}
	var ordersOID, typedOID uint32
	foundPartParent, foundPartChild := false, false
	for _, tbl := range elig {
		if tbl.Schema == "public" && tbl.Table == "orders_toast" {
			ordersOID = tbl.OID
		}
		if tbl.Schema == "public" && tbl.Table == "orders_typed" {
			typedOID = tbl.OID
		}
		if tbl.Table == "part_parent" {
			foundPartParent = true
		}
		if tbl.Table == "part_child_1" {
			foundPartChild = true
		}
	}
	if ordersOID == 0 || typedOID == 0 || !foundPartParent || foundPartChild {
		t.Fatalf("unexpected partition/table discovery: ordersOID=%d typedOID=%d parent=%v child=%v elig=%+v",
			ordersOID, typedOID, foundPartParent, foundPartChild, elig)
	}

	schemaMap := make(map[string]string)
	sum, err := insp.InspectTableMeta(ctx, "live_db", "public", "orders_toast", ordersOID, verNum,
		ddl.DefaultDMParams(), "db_only", "preserve", schemaMap)
	if err != nil {
		t.Fatal(err)
	}
	sumTyped, err := insp.InspectTableMeta(ctx, "live_db", "public", "orders_typed", typedOID, verNum,
		ddl.DefaultDMParams(), "db_only", "preserve", schemaMap)
	if err != nil {
		t.Fatal(err)
	}
	if len(sum.GeneratedCols) != 1 || sum.GeneratedCols[0] != "gen_len" {
		t.Fatalf("expected generated col gen_len detected, got %v", sum.GeneratedCols)
	}
	if len(sum.Meta.DeferredIndexes) != 1 || sum.Meta.DeferredIndexes[0].Name != "idx_orders_status" {
		t.Fatalf("expected 1 compatible btree index, got %+v", sum.Meta.DeferredIndexes)
	}
	if len(sum.Warnings) == 0 {
		t.Fatalf("expected partial index warning")
	}

	if _, err := insp.EnsurePublication(ctx, "pg2dm_live_pub", "for_all_tables", verNum, elig, "_pg2dm_heartbeat", "_pg2dm_signal"); err != nil {
		t.Fatal(err)
	}

	// Verify both PG 15+ (SNAPSHOT 'export') and (SNAPSHOT 'nothing') slot creation.
	replDSN := dsn
	if strings.Contains(replDSN, "?") {
		replDSN += "&replication=database"
	} else {
		replDSN += "?replication=database"
	}

	exportConn, err := pgconn.Connect(ctx, replDSN)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = pool.Exec(ctx, `SELECT pg_drop_replication_slot('pg2dm_live_export') WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name='pg2dm_live_export')`)
	_, _ = pool.Exec(ctx, `SELECT pg_drop_replication_slot('pg2dm_live_main') WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name='pg2dm_live_main')`)
	expRes, err := pglogrepl.CreateReplicationSlot(ctx, exportConn, "pg2dm_live_export", "pgoutput", pglogrepl.CreateReplicationSlotOptions{
		SnapshotAction: discovery.SnapshotActionForPG(verNum, true),
		Mode:           pglogrepl.LogicalReplication,
	})
	if err != nil || expRes.SnapshotName == "" {
		exportConn.Close(context.Background())
		t.Fatalf("PG 17 SNAPSHOT 'export' slot failed: res=%+v err=%v", expRes, err)
	}
	exportConn.Close(context.Background())
	_, _ = pool.Exec(ctx, `SELECT pg_drop_replication_slot('pg2dm_live_export')`)

	// Seed 3 rows with 12KB external TOAST payloads BEFORE creating main NOEXPORT slot.
	doc1 := "DOC1_" + strings.Repeat("A", 12000)
	doc2 := "DOC2_" + strings.Repeat("B", 12000)
	doc3 := "DOC3_" + strings.Repeat("C", 12000)
	bin1 := []byte{0xde, 0xad, 0xbe, 0xef}
	for _, r := range []struct {
		id  int64
		doc string
	}{{1, doc1}, {2, doc2}, {3, doc3}} {
		if _, err := pool.Exec(ctx, `INSERT INTO public.orders_toast (id, status, doc, raw_bin) VALUES ($1, 'INIT', $2, $3)`, r.id, r.doc, bin1); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := pool.Exec(ctx, `INSERT INTO public.orders_typed (uid, amount, meta, created_at, payload) VALUES ($1, 1234.50, '{"env":"prod"}'::jsonb, '2026-12-17 08:00:00Z'::timestamptz, $2)`,
		"550e8400-e29b-41d4-a716-446655440000", []byte{0xca, 0xfe}); err != nil {
		t.Fatal(err)
	}

	// Create NOEXPORT slot for watermark backfill + streaming CDC.
	mainConn, err := pgconn.Connect(ctx, replDSN)
	if err != nil {
		t.Fatal(err)
	}
	slotRes, err := pglogrepl.CreateReplicationSlot(ctx, mainConn, "pg2dm_live_main", "pgoutput", pglogrepl.CreateReplicationSlotOptions{
		SnapshotAction: discovery.SnapshotActionForPG(verNum, false),
		Mode:           pglogrepl.LogicalReplication,
	})
	mainConn.Close(context.Background())
	if err != nil {
		t.Fatalf("PG 17 SNAPSHOT 'nothing' slot failed: %v", err)
	}
	consistentLSN, _ := pglogrepl.ParseLSN(slotRes.ConsistentPoint)
	defer func() {
		_, _ = pool.Exec(context.Background(), `SELECT pg_drop_replication_slot('pg2dm_live_main') WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name='pg2dm_live_main')`)
	}()

	// Wire PebbleStore + TxAssembler + StreamRunner + WorkerApplier + WatermarkRunner.
	st, err := store.Open(config.StorageConfig{
		DataDir: t.TempDir(), MaxLocalQueueMB: 512, PebbleCacheMB: 8, PebbleMemTableMB: 4, CompactDeleteThresholdMB: 64,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	_ = st.SaveTableMeta("live_db", sum.Meta)
	_ = st.SaveTableMeta("live_db", sumTyped.Meta)
	_ = st.SaveDBState(&model.DBState{
		DB:           "live_db",
		Status:       model.StateStreamingWithBackfill,
		SlotName:     "pg2dm_live_main",
		ConfirmedLSN: uint64(consistentLSN),
		AppliedLSN:   uint64(consistentLSN),
	})

	cfg := config.DefaultConfig()
	cfg.Server.AdminToken = "tok"
	cfg.SourcePG.Host = "127.0.0.1"
	cfg.SourcePG.User = "postgres"
	cfg.SourcePG.PublicationName = "pg2dm_live_pub"
	cfg.TargetDM.Host = "127.0.0.1"
	cfg.TargetDM.User = "ARCH"
	cfg.Sync.BatchFlushInterval = config.Duration{Duration: 50 * time.Millisecond}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))
	barriers := backfill.NewBarrierTracker()
	asm := cdc.NewTxAssembler("live_db", cfg, ddl.DefaultDMParams(), st,
		func(_ context.Context, oid uint32, schema, table string) (*model.TableMeta, error) {
			s, err := insp.InspectTableMeta(ctx, "live_db", schema, table, oid, verNum, ddl.DefaultDMParams(), "db_only", "preserve", schemaMap)
			if err != nil {
				return nil, err
			}
			return s.Meta, nil
		},
		func(n cdc.WindowNotification) {
			if !n.Spliced {
				barriers.Notify(n.ChunkID, fmt.Errorf("window aborted: %s", n.Reason))
			}
		},
		nil,
		logger,
	)

	dmTarget := newLiveMemoryDM()
	workerApplier := applier.NewWorkerApplier("live_db", cfg, st, dmTarget, nil, barriers, applier.ApplyMetricsHooks{}, logger, nil)
	streamRunner := cdc.NewStreamRunner("live_db", dsn, "pg2dm_live_main", "pg2dm_live_pub", verNum, asm, st, nil, logger, func(err error) {
		t.Logf("slot invalid callback: %v", err)
	})

	runCtx, stopRun := context.WithCancel(ctx)
	defer stopRun()
	var bgWG sync.WaitGroup
	bgWG.Add(2)
	go func() {
		defer bgWG.Done()
		if err := streamRunner.Run(runCtx); err != nil && runCtx.Err() == nil {
			t.Errorf("streamRunner exited: %v", err)
		}
	}()
	go func() {
		defer bgWG.Done()
		if err := workerApplier.Run(runCtx); err != nil && runCtx.Err() == nil {
			t.Errorf("workerApplier exited: %v", err)
		}
	}()
	defer func() {
		stopRun()
		bgWG.Wait()
	}()

	// Execute concurrent 2-table Watermark backfill (orders_toast + orders_typed with uuid/numeric/jsonb/timestamptz/bytea)!
	wmSrc := &liveWatermarkSrc{
		pool: pool,
		afterFirstChunk: func(c context.Context) {
			if _, err := pool.Exec(c, `UPDATE public.orders_toast SET status = 'PAID' WHERE id = 2`); err != nil {
				t.Errorf("in-window update failed: %v", err)
			}
			if _, err := pool.Exec(c, `DELETE FROM public.orders_toast WHERE id = 3`); err != nil {
				t.Errorf("in-window delete failed: %v", err)
			}
		},
	}
	wmSrcTyped := &liveWatermarkSrc{pool: pool}
	wmRunner := backfill.NewWatermarkRunner("live_db", "_pg2dm_signal", 100, false, "preserve", st, wmSrc, dmTarget, nil, nil, barriers, nil)
	wmRunnerTyped := backfill.NewWatermarkRunner("live_db", "_pg2dm_signal", 100, false, "preserve", st, wmSrcTyped, dmTarget, nil, nil, barriers, nil)

	var wmWG sync.WaitGroup
	wmWG.Add(2)
	go func() {
		defer wmWG.Done()
		if err := wmRunner.RunTable(ctx, sum.Meta, 3, 1); err != nil {
			t.Errorf("WatermarkRunner orders_toast failed: %v", err)
		}
	}()
	go func() {
		defer wmWG.Done()
		if err := wmRunnerTyped.RunTable(ctx, sumTyped.Meta, 1, 1); err != nil {
			t.Errorf("WatermarkRunner orders_typed failed: %v", err)
		}
	}()
	wmWG.Wait()

	// Wait until window UPDATE & DELETE settle on dmTarget.
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		snap := dmTarget.snapshot()
		if r2, ok := snap["2"]; ok && string(r2.cols["status"].Data) == "PAID" && snap["550e8400-e29b-41d4-a716-446655440000"].cols != nil && len(snap) == 3 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	snap := dmTarget.snapshot()
	if len(snap) != 3 {
		t.Fatalf("expected exactly 3 rows across orders_toast + orders_typed (id=3 deleted), got %d keys=%v", len(snap), keysOf(snap))
	}
	typedRow, ok := snap["550e8400-e29b-41d4-a716-446655440000"]
	if !ok || string(typedRow.cols["amount"].Data) != "1234.50" || len(typedRow.cols["payload"].Data) != 2 || typedRow.cols["payload"].Data[0] != 0xca {
		t.Fatalf("orders_typed text-protocol decoding failed: %+v", typedRow.cols)
	}
	if string(snap["1"].cols["doc"].Data) != doc1 || len(snap["1"].cols["raw_bin"].Data) != 4 || binary.BigEndian.Uint32(snap["1"].cols["raw_bin"].Data) != 0xdeadbeef {
		t.Fatalf("id=1 doc/bytea mismatch")
	}
	if string(snap["2"].cols["status"].Data) != "PAID" || string(snap["2"].cols["doc"].Data) != doc2 {
		t.Fatalf("id=2 failed real pgoutput UnchangedToast preservation: status=%q doc_len=%d",
			string(snap["2"].cols["status"].Data), len(snap["2"].cols["doc"].Data))
	}
	if !dmTarget.sawPartialUpdate.Load() {
		t.Fatalf("expected real pgoutput 'u' (ColUnchangedToast) -> StepUpdatePartial to fire")
	}

	// Finally test real PG TRUNCATE propagation.
	if _, err := pool.Exec(ctx, `TRUNCATE TABLE public.orders_toast, public.orders_typed`); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if len(dmTarget.snapshot()) == 0 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if len(dmTarget.snapshot()) != 0 {
		t.Fatalf("expected 0 rows after live PG TRUNCATE, got %d", len(dmTarget.snapshot()))
	}
}

func keysOf(m map[string]liveTargetRow) []string {
	var ks []string
	for k := range m {
		ks = append(ks, k)
	}
	return ks
}
