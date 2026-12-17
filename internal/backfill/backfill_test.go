package backfill

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/muidea/pg2dm-sync/internal/config"
	"github.com/muidea/pg2dm-sync/internal/model"
	"github.com/muidea/pg2dm-sync/internal/store"
)

func TestWindowSchedulerAndLoadGuard(t *testing.T) {
	ws, err := NewWindowScheduler("Asia/Shanghai", []string{"22:00-06:00"})
	if err != nil {
		t.Fatal(err)
	}
	loc, _ := time.LoadLocation("Asia/Shanghai")

	if !ws.InFullWindow(time.Date(2026, 12, 17, 23, 30, 0, 0, loc)) {
		t.Fatalf("23:30 should be inside cross-midnight window 22:00-06:00")
	}
	if !ws.InFullWindow(time.Date(2026, 12, 18, 5, 59, 0, 0, loc)) {
		t.Fatalf("05:59 should be inside cross-midnight window 22:00-06:00")
	}
	if ws.InFullWindow(time.Date(2026, 12, 17, 14, 0, 0, 0, loc)) {
		t.Fatalf("14:00 should be outside window 22:00-06:00")
	}

	guard := NewLoadGuard(config.LoadGuardConfig{
		Enabled:          true,
		MaxPGActiveConns: 40,
		MaxSlotLagMB:     5120,
		MaxSleepInterval: config.Duration{Duration: 3 * time.Second},
	})
	if d, th := guard.Evaluate(10, 100); th || d != 0 {
		t.Fatalf("expected unthrottled under thresholds, got d=%v th=%v", d, th)
	}
	d1, th1 := guard.Evaluate(45, 100)
	d2, _ := guard.Evaluate(10, 6000)
	if !th1 || d2 <= d1 {
		t.Fatalf("expected exponential backoff on active conns / slot lag, got d1=%v d2=%v", d1, d2)
	}
}

func TestKeySelectionNoCTIDAndKeysetSQL(t *testing.T) {
	// 1. Primary key preferred
	pkMeta := &model.TableMeta{
		Schema: "public", Table: "orders",
		PKs: []string{"tenant_id", "id"},
		Cols: []model.ColumnMeta{
			{Name: "tenant_id", PGType: "int4"},
			{Name: "id", PGType: "int8"},
			{Name: "gen_col", PGType: "text", IsGenerated: true},
		},
	}
	keys, err := SelectBackfillKeys(pkMeta, 50_000_000, 10_000_000)
	if err != nil || len(keys) != 2 {
		t.Fatalf("expected composite PK keys, got %v err=%v", keys, err)
	}

	sqlStr, args, err := BuildKeysetQuery(pkMeta, keys, []model.TypedPKValue{
		{Col: "tenant_id", PGType: "int4", TextVal: "7"},
		{Col: "id", PGType: "int8", TextVal: "9007199254740993"},
	}, 10000)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(sqlStr, `("tenant_id", "id") > ($1::int4, $2::int8)`) || strings.Contains(sqlStr, `"gen_col"`) {
		t.Fatalf("unexpected keyset SQL:\n%s", sqlStr)
	}
	if len(args) != 3 || args[1] != "9007199254740993" || args[2] != 10000 {
		t.Fatalf("unexpected keyset args: %+v", args)
	}

	// 2. Fallback to UNIQUE NOT NULL when PK absent
	uniqMeta := &model.TableMeta{
		Schema: "public", Table: "events",
		UniqueFallbackCols: []string{"event_uuid"},
		Cols:               []model.ColumnMeta{{Name: "event_uuid", PGType: "uuid"}},
	}
	uKeys, err := SelectBackfillKeys(uniqMeta, 20_000_000, 10_000_000)
	if err != nil || len(uKeys) != 1 || uKeys[0] != "event_uuid" {
		t.Fatalf("expected unique fallback key, got %v err=%v", uKeys, err)
	}

	// 3. Large keyless table MUST be blocked (no ctid!)
	keylessBig := &model.TableMeta{Schema: "public", Table: "raw_log"}
	if _, err := SelectBackfillKeys(keylessBig, 15_000_000, 10_000_000); err == nil || !strings.Contains(err.Error(), "preflight blocked") {
		t.Fatalf("expected preflight block for huge keyless table, got %v", err)
	}

	// 4. Small keyless table routes to snapshot mode
	if _, err := SelectBackfillKeys(keylessBig, 1000, 10_000_000); !errors.Is(err, ErrRequiresSnapshotMode) {
		t.Fatalf("expected ErrRequiresSnapshotMode for small keyless table, got %v", err)
	}

	// 5. Signal upsert SQL prevents bloat
	sigSQL := SignalUpsertSQL("_pg2dm_signal")
	if !strings.Contains(sigSQL, "ON CONFLICT (id) DO UPDATE") {
		t.Fatalf("expected ON CONFLICT upsert on _pg2dm_signal, got %s", sigSQL)
	}
}

type fakeSnapSess struct {
	failSecond bool
	resetCalls int
}

func (f *fakeSnapSess) OpenSlotAndExportSnapshot(_ context.Context) (string, uint64, error) {
	return "00000001-00000001-1", 0x900, nil
}
func (f *fakeSnapSess) CopyTable(_ context.Context, _ string, meta *model.TableMeta) (int64, error) {
	if f.failSecond && meta.Table == "t2" {
		return 0, errors.New("connection reset by peer")
	}
	return 100, nil
}
func (f *fakeSnapSess) ResetOnFailure(_ context.Context, _ []*model.TableMeta) error {
	f.resetCalls++
	return nil
}
func (f *fakeSnapSess) Close() error { return nil }

func TestSnapshotRunnerDisconnectRecovery(t *testing.T) {
	st, err := store.Open(config.StorageConfig{
		DataDir: t.TempDir(), MaxLocalQueueMB: 100, PebbleCacheMB: 4, PebbleMemTableMB: 2, CompactDeleteThresholdMB: 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	tables := []*model.TableMeta{
		{Schema: "public", Table: "t1"},
		{Schema: "public", Table: "t2"},
	}

	sess := &fakeSnapSess{failSecond: true}
	runner := NewSnapshotRunner("db_snap", 1, st, sess)
	if _, err := runner.Run(context.Background(), tables); err == nil {
		t.Fatalf("expected snapshot error on t2")
	}
	if sess.resetCalls != 1 {
		t.Fatalf("expected ResetOnFailure cleanup, got %d", sess.resetCalls)
	}
	dbSt, _ := st.GetDBState("db_snap")
	if dbSt == nil || dbSt.Status != model.StateNew {
		t.Fatalf("expected rollback to NEW after snapshot failure, got %+v", dbSt)
	}

	// Retry cleanly succeeds -> STREAMING
	sess.failSecond = false
	lsn, err := runner.Run(context.Background(), tables)
	if err != nil || lsn != 0x900 {
		t.Fatalf("expected clean snapshot retry to succeed at 0x900, got lsn=%x err=%v", lsn, err)
	}
	dbSt, _ = st.GetDBState("db_snap")
	if dbSt.Status != model.StateStreaming || dbSt.ConfirmedLSN != 0x900 {
		t.Fatalf("unexpected final snapshot DBState: %+v", dbSt)
	}
}

func TestDualRateLimiterActuallyThrottles(t *testing.T) {
	cfg := config.BackfillConfig{
		MaxMBPerSec:       10,
		OffWindowMBPerSec: 10,
		MaxRowsPerSec:     1000, // burst=1000
	}
	lim := NewDualRateLimiter(cfg, nil)
	start := time.Now()
	// Call 1 consumes initial burst (1000); Call 2 & 3 require 250 tokens -> >= 200ms elapsed!
	if err := lim.WaitChunk(context.Background(), 1000, 1024); err != nil {
		t.Fatal(err)
	}
	if err := lim.WaitChunk(context.Background(), 150, 1024); err != nil {
		t.Fatal(err)
	}
	if err := lim.WaitChunk(context.Background(), 150, 1024); err != nil {
		t.Fatal(err)
	}
	elapsed := time.Since(start)
	if elapsed < 220*time.Millisecond {
		t.Fatalf("DualRateLimiter failed to persist token bucket across calls (elapsed=%v < 220ms)", elapsed)
	}
}

type mockWMSrc struct {
	mu       sync.Mutex
	signals  []string
	batches  [][]*model.QueueEvent
	callIdx  int
	onSignal func(sigType string, payload map[string]any)
}

func (m *mockWMSrc) ExecSignal(_ context.Context, _, _, sigType, data string) error {
	m.mu.Lock()
	m.signals = append(m.signals, sigType)
	var p map[string]any
	_ = json.Unmarshal([]byte(data), &p)
	cb := m.onSignal
	m.mu.Unlock()
	if cb != nil {
		cb(sigType, p)
	}
	return nil
}

func (m *mockWMSrc) ReadChunk(_ context.Context, meta *model.TableMeta, _ []string, _ string, _ []any) ([]*model.QueueEvent, []model.TypedPKValue, int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.callIdx >= len(m.batches) {
		return nil, nil, 0, nil
	}
	rows := m.batches[m.callIdx]
	m.callIdx++
	var maxPK []model.TypedPKValue
	if len(rows) > 0 {
		last := rows[len(rows)-1]
		maxPK = []model.TypedPKValue{{Col: "id", PGOID: 20, PGType: "int8", TextVal: string(last.NewCols[0].Data)}}
	}
	return rows, maxPK, len(rows) * 64, nil
}

func (m *mockWMSrc) SampleLoad(_ context.Context) (int, int64, error) {
	return 2, 10, nil
}

type mockGhostCleaner struct {
	calls int
}

func (g *mockGhostCleaner) CleanGhostRows(_ context.Context, _ *model.TableMeta, _ []string, _, _ []model.TypedPKValue, _ [][]model.TypedPKValue) (int, error) {
	g.calls++
	return 1, nil
}

func TestWatermarkRunnerMonotonicChunkTruncateSafetyAndGhostCleanup(t *testing.T) {
	st, err := store.Open(config.StorageConfig{
		DataDir: t.TempDir(), MaxLocalQueueMB: 100, PebbleCacheMB: 4, PebbleMemTableMB: 2, CompactDeleteThresholdMB: 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	meta := &model.TableMeta{
		TableOID: 10, SchemaVer: 1, Schema: "public", Table: "orders",
		PKs:  []string{"id"},
		Cols: []model.ColumnMeta{{Name: "id", PGOID: 20, PGType: "int8", IsPK: true}},
	}
	barriers := NewBarrierTracker()

	src := &mockWMSrc{
		batches: [][]*model.QueueEvent{
			{{Op: model.OpInsert, NewCols: []model.ColValueData{{Name: "id", Kind: model.ColValue, Data: []byte("1")}}}},
			{}, // final short chunk
		},
	}
	src.onSignal = func(sigType string, p map[string]any) {
		if sigType != "CLOSE_WINDOW" {
			return
		}
		cid := uint64(p["chunk_id"].(float64))
		// Simulate Applier committing barrier -> UpdateBackfillState (or TRUNCATE reset on chunk 1!)
		if cid == 1 {
			// Concurrent TRUNCATE reset wiped DoneChunks & LastPK -> WatermarkRunner must NOT clobber or mark Done!
			_ = st.UpdateBackfillState("db", "public.orders", func(s *model.BackfillTableState) {
				s.DoneChunks = 0
				s.LastPK = nil
			})
		} else {
			_ = st.UpdateBackfillState("db", "public.orders", func(s *model.BackfillTableState) {
				s.DoneChunks++
			})
		}
		barriers.Notify(cid, nil)
	}

	runner := NewWatermarkRunner("db", "_pg2dm_signal", 10, false, "preserve", st, src, nil, nil, nil, barriers, nil)
	cleaner := &mockGhostCleaner{}
	runner.SetGhostCleaner(cleaner)
	var ratios []float64
	runner.SetProgressHook(func(_ string, ratio, _ float64, _ int64) {
		ratios = append(ratios, ratio)
	})

	if err := runner.RunTableWithOptions(context.Background(), meta, 1, 1, true); err != nil {
		t.Fatal(err)
	}
	if cleaner.calls != 1 {
		t.Fatalf("expected GhostRowCleaner called on resync trailing chunk, got %d", cleaner.calls)
	}
	final, _ := st.GetBackfillState("db", "public.orders")
	if final == nil || !final.Done || final.DoneChunks != 1 {
		t.Fatalf("unexpected final BackfillTableState (TRUNCATE detection or DoneChunks): %+v", final)
	}
	if len(ratios) != 1 || ratios[0] != 1.0 {
		t.Fatalf("expected progress ratio [1.0], got %v", ratios)
	}

	// Verify ABORT_WINDOW is emitted when ctx cancels mid-barrier wait.
	ctx2, cancel2 := context.WithCancel(context.Background())
	srcCancel := &mockWMSrc{
		batches: [][]*model.QueueEvent{
			{{Op: model.OpInsert, NewCols: []model.ColValueData{{Name: "id", Kind: model.ColValue, Data: []byte("99")}}}},
		},
	}
	srcCancel.onSignal = func(sigType string, _ map[string]any) {
		if sigType == "CLOSE_WINDOW" {
			cancel2()
		}
	}
	_ = st.SaveBackfillState("db2", &model.BackfillTableState{Table: "public.orders", Mode: "incremental_watermark", PKCols: []string{"id"}})
	runner2 := NewWatermarkRunner("db2", "_pg2dm_signal", 10, false, "preserve", st, srcCancel, nil, nil, nil, NewBarrierTracker(), nil)
	if err := runner2.RunTable(ctx2, meta, 1, 1); err == nil {
		t.Fatalf("expected cancellation error")
	}
	srcCancel.mu.Lock()
	sigs := fmt.Sprint(srcCancel.signals)
	srcCancel.mu.Unlock()
	if !strings.Contains(sigs, "ABORT_WINDOW") {
		t.Fatalf("expected ABORT_WINDOW emitted on ctx cancel while waiting on barrier, got signals=%s", sigs)
	}
}
