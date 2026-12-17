package backfill

import (
	"context"
	"errors"
	"strings"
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
