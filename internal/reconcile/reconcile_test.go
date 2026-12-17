package reconcile

import (
	"context"
	"testing"
	"time"

	"gitee.com/chunanyong/dm"

	"github.com/muidea/pg2dm-sync/internal/config"
	"github.com/muidea/pg2dm-sync/internal/model"
)

func TestCrossDBCanonicalizationAndGhostPKDiff(t *testing.T) {
	meta := &model.TableMeta{
		Schema: "public", Table: "orders",
		Cols: []model.ColumnMeta{
			{Name: "id", PGType: "int8"},
			{Name: "amount", PGType: "numeric"},
			{Name: "active", PGType: "boolean"},
			{Name: "note", PGType: "varchar"},
			{Name: "updated_at", PGType: "timestamptz"},
		},
	}

	ts := time.Date(2026, 12, 17, 6, 0, 0, 123000, time.UTC)
	pgRows := [][]any{
		{int64(1), "120.50", true, "", ts},
	}
	// DM8 under COMPATIBLE_MODE=2 maps '' -> NULL, boolean -> 1, numeric -> 120.5
	dmRows := [][]any{
		{"1", "120.5", int64(1), nil, "2026-12-17 06:00:00.000123+00:00"},
	}

	if d1, d2 := RowsDigest(pgRows, meta, 2), RowsDigest(dmRows, meta, 2); d1 != d2 {
		t.Fatalf("cross-DB canonical digest mismatch: pg=%s dm=%s", d1, d2)
	}

	// Ghost row PK cleanup diff (§5.3)
	srcPKs := [][]model.TypedPKValue{
		{{Col: "id", TextVal: "1"}},
		{{Col: "id", TextVal: "3"}},
	}
	dmPKs := [][]model.TypedPKValue{
		{{Col: "id", TextVal: "1"}},
		{{Col: "id", TextVal: "2"}},
		{{Col: "id", TextVal: "3"}},
	}
	extras := DiffExtraTargetPKs(srcPKs, dmPKs)
	if len(extras) != 1 || extras[0][0].TextVal != "2" {
		t.Fatalf("expected ghost pk 2, got %+v", extras)
	}
}

type fakePair struct {
	db         string
	lag        float64
	pgCounts   []int64
	dmCounts   []int64
	countCalls int
	lastCutoff *time.Time
}

func (f *fakePair) DatabaseName() string     { return f.db }
func (f *fakePair) CurrentLagSeconds() float64 { return f.lag }
func (f *fakePair) DMCompatibleMode() int      { return 0 }
func (f *fakePair) ListTables(_ context.Context) ([]*model.TableMeta, error) {
	return []*model.TableMeta{{Schema: "public", Table: "t1"}}, nil
}
func (f *fakePair) CountRows(_ context.Context, _ *model.TableMeta, timeCol string, cutoff *time.Time) (int64, error) {
	if cutoff != nil {
		f.lastCutoff = cutoff
	}
	idx := f.countCalls / 2
	f.countCalls++
	if stringsHasPrefixDM(timeCol) {
		return f.dmCounts[idx], nil
	}
	return f.pgCounts[idx], nil
}
func (f *fakePair) FetchSampleRows(_ context.Context, _ *model.TableMeta, _ string, _ *time.Time, _ int) ([][]any, [][]any, error) {
	return nil, nil, nil
}
func stringsHasPrefixDM(s string) bool { return len(s) >= 3 && s[:3] == "DM:" }

func TestReconcilerLagGateAndConvergingRecheck(t *testing.T) {
	cfg := config.ReconcileConfig{
		Enabled:      true,
		Cron:         "0 3 * * *",
		Concurrency:  2,
		FreezeWindow: config.Duration{Duration: 10 * time.Minute},
		TableTimeColumns: map[string]string{
			"db_ts.public.t1": "updated_at",
		},
	}

	// Lag >= freeze_window/2 (300s) -> skipped
	highLag := &fakePair{db: "db_lag", lag: 350, pgCounts: []int64{10}, dmCounts: []int64{5}}
	// Keyless converging table: mismatch at t0 (10 vs 9), converges at recheck (10 vs 10) -> 0 mismatch!
	converge := &fakePair{db: "db_conv", lag: 2, pgCounts: []int64{10, 10}, dmCounts: []int64{9, 10}}
	// Persistent mismatch (10 vs 8) -> 1 mismatch!
	broken := &fakePair{db: "db_bad", lag: 1, pgCounts: []int64{10, 10}, dmCounts: []int64{8, 8}}

	rec := NewReconciler(cfg, func() []SourceTargetPair {
		return []SourceTargetPair{highLag, converge, broken}
	}, nil, nil)
	rec.recheckDelay = 5 * time.Millisecond

	res := rec.RunOnce(context.Background())
	if _, skipped := res["db_lag"]; skipped {
		t.Fatalf("expected db_lag to be skipped by lag gate, got %+v", res)
	}
	if res["db_conv"] != 0 {
		t.Fatalf("expected converging table to pass after recheck, got %d", res["db_conv"])
	}
	if res["db_bad"] != 1 {
		t.Fatalf("expected persistent mismatch count=1, got %d", res["db_bad"])
	}
}

func TestRowsDigestWithGeneratedColsBytesAndDMLOBs(t *testing.T) {
	meta := &model.TableMeta{
		Schema: "public", Table: "docs",
		Cols: []model.ColumnMeta{
			{Name: "id", PGType: "int8"},
			{Name: "gen_col", PGType: "text", IsGenerated: true},
			{Name: "amount", PGType: "numeric"},
			{Name: "doc", PGType: "text"},
			{Name: "raw", PGType: "bytea"},
			{Name: "uid", PGType: "uuid"},
		},
	}

	pgRows := [][]any{
		{
			"10",
			"42.50",
			"hello-lob",
			[]byte{0xde, 0xad, 0xbe, 0xef},
			"550e8400-e29b-41d4-a716-446655440000",
		},
	}
	dmRows := [][]any{
		{
			int64(10),
			[]byte("42.5"),
			dm.NewClob("hello-lob"),
			dm.NewBlob([]byte{0xde, 0xad, 0xbe, 0xef}),
			[16]byte{0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66, 0x55, 0x44, 0x00, 0x00},
		},
	}

	if dPG, dDM := RowsDigest(pgRows, meta, 0), RowsDigest(dmRows, meta, 0); dPG != dDM {
		t.Fatalf("generated col / LOB / bytes / uuid digest mismatch: pg=%s dm=%s", dPG, dDM)
	}
}
