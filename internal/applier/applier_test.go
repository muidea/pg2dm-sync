package applier

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/muidea/pg2dm-sync/internal/backfill"
	"github.com/muidea/pg2dm-sync/internal/config"
	"github.com/muidea/pg2dm-sync/internal/model"
	"github.com/muidea/pg2dm-sync/internal/store"
)

func TestSQLBuilderDM8Compliance(t *testing.T) {
	meta := &model.TableMeta{
		TableOID: 10, SchemaVer: 1, Schema: "public", Table: "t_doc", DMSchema: "orders", DMTable: "t_doc",
		PKs:    []string{"id"},
		HasLOB: true,
		Cols: []model.ColumnMeta{
			{Name: "id", PGType: "int8", DMType: "BIGINT", IsPK: true},
			{Name: "title", PGType: "varchar", DMType: "VARCHAR(256)"},
			{Name: "body", PGType: "text", DMType: "CLOB", IsLOB: true},
		},
	}

	cols := []model.ColValueData{
		{Name: "id", Kind: model.ColValue, Data: []byte("1")},
		{Name: "title", Kind: model.ColValue, Data: []byte("hello")},
		{Name: "body", Kind: model.ColValue, Data: []byte("big text")},
	}
	mergeSQL, _, _, err := BuildMergeSQL(meta, cols, meta.PKs, "preserve", false)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(mergeSQL, `CAST(? AS BIGINT) AS "id"`) || !strings.Contains(mergeSQL, `CAST(? AS CLOB) AS "body"`) {
		t.Fatalf("MERGE missing explicit CAST(? AS <DM_TYPE>):\n%s", mergeSQL)
	}

	insertOnlySQL, _, _, err := BuildMergeSQL(meta, cols, meta.PKs, "preserve", true)
	if err != nil || strings.Contains(insertOnlySQL, "WHEN MATCHED") {
		t.Fatalf("Insert-only MERGE must omit WHEN MATCHED:\n%s err=%v", insertOnlySQL, err)
	}

	// Keyless table: must use nested ROWID subquery + DBMS_LOB.COMPARE, never direct AND ROWNUM = 1!
	keylessMeta := &model.TableMeta{
		TableOID: 11, SchemaVer: 1, Schema: "public", Table: "kless", DMSchema: "orders", DMTable: "kless",
		HasLOB: true,
		Cols: []model.ColumnMeta{
			{Name: "a", PGType: "int4", DMType: "INT"},
			{Name: "b", PGType: "varchar", DMType: "VARCHAR(64)"},
			{Name: "lob", PGType: "text", DMType: "CLOB", IsLOB: true},
		},
	}
	oldCols := []model.ColValueData{
		{Name: "a", Kind: model.ColValue, Data: []byte("7")},
		{Name: "b", Kind: model.ColNull},
		{Name: "lob", Kind: model.ColValue, Data: []byte("payload")},
	}
	delSQL, bound, _, err := BuildKeylessDeleteSQL(keylessMeta, oldCols, "preserve")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(delSQL, `DBMS_LOB.COMPARE("lob", ?) = 0`) ||
		!strings.Contains(delSQL, `WHERE ROWID IN (SELECT ROWID FROM (SELECT ROWID FROM`) ||
		strings.Contains(delSQL, "AND ROWNUM = 1") {
		t.Fatalf("keyless DELETE non-compliant:\n%s", delSQL)
	}
	if len(bound) != 2 {
		t.Fatalf("expected 2 bound params (IS NULL omitted), got %d", len(bound))
	}
}

func TestCoalesceTOASTAndPKChangeRules(t *testing.T) {
	meta := &model.TableMeta{
		TableOID: 20, SchemaVer: 1, Schema: "public", Table: "items", DMSchema: "orders", DMTable: "items",
		PKs:    []string{"id"},
		HasLOB: true,
		Cols: []model.ColumnMeta{
			{Name: "id", PGOID: 20, PGType: "int8", DMType: "BIGINT", IsPK: true},
			{Name: "name", PGOID: 1043, PGType: "varchar", DMType: "VARCHAR(128)"},
			{Name: "blob", PGOID: 25, PGType: "text", DMType: "CLOB", IsLOB: true},
		},
	}
	lookup := func(_, _ uint32) (*model.TableMeta, error) { return meta, nil }

	// Case 1: UPDATE(v1 with new CLOB) -> UPDATE(UnchangedToast) inherits new CLOB!
	// Case 2: UPDATE(OldPK=2 -> NewPK=3, UnchangedToast) emits StepUpdatePKInPlace!
	// Case 3: UPDATE(OldPK=4 -> NewPK=5, full cols) splits into DELETE(4) + UPSERT(5)!
	events := []*model.QueueEvent{
		{
			Op: model.OpUpdate, TableOID: 20, SchemaVer: 1, Schema: "public", Table: "items",
			NewCols: []model.ColValueData{
				{Name: "id", Kind: model.ColValue, Data: []byte("1")},
				{Name: "name", Kind: model.ColValue, Data: []byte("n1")},
				{Name: "blob", Kind: model.ColValue, Data: []byte("REAL_LOB_V1")},
			},
		},
		{
			Op: model.OpUpdate, TableOID: 20, SchemaVer: 1, Schema: "public", Table: "items",
			NewCols: []model.ColValueData{
				{Name: "id", Kind: model.ColValue, Data: []byte("1")},
				{Name: "name", Kind: model.ColValue, Data: []byte("n2")},
				{Name: "blob", Kind: model.ColUnchangedToast},
			},
		},
		{
			Op: model.OpUpdate, TableOID: 20, SchemaVer: 1, Schema: "public", Table: "items",
			OldCols: []model.ColValueData{{Name: "id", Kind: model.ColValue, Data: []byte("2")}},
			NewCols: []model.ColValueData{
				{Name: "id", Kind: model.ColValue, Data: []byte("3")},
				{Name: "name", Kind: model.ColValue, Data: []byte("renamed")},
				{Name: "blob", Kind: model.ColUnchangedToast},
			},
		},
		{
			Op: model.OpUpdate, TableOID: 20, SchemaVer: 1, Schema: "public", Table: "items",
			OldCols: []model.ColValueData{{Name: "id", Kind: model.ColValue, Data: []byte("4")}},
			NewCols: []model.ColValueData{
				{Name: "id", Kind: model.ColValue, Data: []byte("5")},
				{Name: "name", Kind: model.ColValue, Data: []byte("moved")},
				{Name: "blob", Kind: model.ColValue, Data: []byte("NEW_LOB_5")},
			},
		},
	}

	groups, err := CoalesceEvents(events, false, lookup)
	if err != nil || len(groups) != 1 {
		t.Fatalf("CoalesceEvents failed: len=%d err=%v", len(groups), err)
	}
	steps := groups[0].Steps
	if len(steps) != 4 {
		t.Fatalf("expected 4 coalesced steps, got %d: %+v", len(steps), steps)
	}
	if steps[0].Kind != StepUpsert || string(steps[0].NewCols[2].Data) != "REAL_LOB_V1" || string(steps[0].NewCols[1].Data) != "n2" {
		t.Fatalf("Step 0 failed to inherit CLOB from prior UPDATE: %+v", steps[0])
	}
	if steps[1].Kind != StepUpdatePKInPlace || steps[1].OldPK[0].TextVal != "2" || steps[1].NewPK[0].TextVal != "3" {
		t.Fatalf("Step 1 must be StepUpdatePKInPlace(2->3): %+v", steps[1])
	}
	if steps[2].Kind != StepDeleteKeyed || steps[2].OldPK[0].TextVal != "4" || steps[3].Kind != StepUpsert || steps[3].NewPK[0].TextVal != "5" {
		t.Fatalf("Steps 2/3 must split non-TOAST PK rename into Delete(4)+Upsert(5): %+v %+v", steps[2], steps[3])
	}
}

// fakeDMTarget simulates a remote DM8 table strictly preserving CLOB columns and testing P0-1/P0-2.
type fakeDMTarget struct {
	rows       map[string]map[string]string // pk -> col -> value
	ddlExecs   []string
}

func newFakeDMTarget() *fakeDMTarget {
	return &fakeDMTarget{rows: make(map[string]map[string]string)}
}

func (f *fakeDMTarget) ApplyBackfillChunk(_ context.Context, _ *model.TableMeta, chunk []*model.QueueEvent) error {
	for _, ev := range chunk {
		pk := ""
		row := make(map[string]string)
		for _, c := range ev.NewCols {
			if c.Name == "id" {
				pk = string(c.Data)
			}
			row[c.Name] = string(c.Data)
		}
		if _, exists := f.rows[pk]; !exists { // Insert-Only MERGE semantics on conflict
			f.rows[pk] = row
		}
	}
	return nil
}

func (f *fakeDMTarget) ApplySteps(_ context.Context, steps []ApplyStep, _ MetaLookup) ([]ApplyStep, error) {
	var zeroPartials []ApplyStep
	for _, st := range steps {
		switch st.Kind {
		case StepUpsert:
			pk := st.NewPK[0].TextVal
			row := make(map[string]string)
			for _, c := range st.NewCols {
				row[c.Name] = string(c.Data)
			}
			f.rows[pk] = row
		case StepUpdatePartial:
			pk := st.NewPK[0].TextVal
			row, exists := f.rows[pk]
			if !exists {
				zeroPartials = append(zeroPartials, st)
				continue
			}
			for _, c := range st.NewCols {
				if c.Kind != model.ColUnchangedToast {
					row[c.Name] = string(c.Data)
				}
			}
		case StepUpdatePKInPlace:
			oldPK := st.OldPK[0].TextVal
			newPK := st.NewPK[0].TextVal
			row, exists := f.rows[oldPK]
			if !exists {
				zeroPartials = append(zeroPartials, st)
				continue
			}
			delete(f.rows, oldPK)
			for _, c := range st.NewCols {
				if c.Kind != model.ColUnchangedToast {
					row[c.Name] = string(c.Data)
				}
			}
			f.rows[newPK] = row
		case StepDeleteKeyed:
			delete(f.rows, st.OldPK[0].TextVal)
		}
	}
	return zeroPartials, nil
}

func (f *fakeDMTarget) ExecDDL(_ context.Context, _ uint32, sqls []string) error {
	f.ddlExecs = append(f.ddlExecs, sqls...)
	for _, s := range sqls {
		if strings.HasPrefix(s, "TRUNCATE TABLE") {
			f.rows = make(map[string]map[string]string)
		}
	}
	return nil
}

func (f *fakeDMTarget) EnsureIndexOnline(_ context.Context, _ *model.TableMeta, _ model.IndexMeta) error {
	return nil
}

func (f *fakeDMTarget) Close() error { return nil }

func TestApplierEndToEndWatermarkAndUnchangedToastConsistency(t *testing.T) {
	st, err := store.Open(config.StorageConfig{
		DataDir: t.TempDir(), MaxLocalQueueMB: 1024, PebbleCacheMB: 8, PebbleMemTableMB: 4, CompactDeleteThresholdMB: 64,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	cfg := config.DefaultConfig()
	cfg.Server.AdminToken = "tok"
	cfg.SourcePG.Host = "127.0.0.1"
	cfg.SourcePG.User = "repl"
	cfg.TargetDM.Host = "127.0.0.1"
	cfg.TargetDM.User = "ARCH"
	cfg.Sync.BatchSize = 100

	meta := &model.TableMeta{
		TableOID: 50, SchemaVer: 1, Schema: "public", Table: "orders", DMSchema: "db", DMTable: "orders",
		PKs:    []string{"id"},
		HasLOB: true,
		Cols: []model.ColumnMeta{
			{AttNum: 1, Name: "id", PGOID: 20, PGType: "int8", DMType: "BIGINT", IsPK: true},
			{AttNum: 2, Name: "status", PGOID: 1043, PGType: "varchar", DMType: "VARCHAR(64)"},
			{AttNum: 3, Name: "doc", PGOID: 25, PGType: "text", DMType: "CLOB", IsLOB: true},
		},
	}
	_ = st.SaveTableMeta("db", meta)

	// Start in STREAMING_WITH_BACKFILL with cursor at id=5.
	_ = st.SaveDBState(&model.DBState{DB: "db", Status: model.StateStreamingWithBackfill})
	_ = st.SaveBackfillState("db", &model.BackfillTableState{
		Table:  "public.orders",
		Mode:   "incremental_watermark",
		PKCols: []string{"id"},
		LastPK: []model.TypedPKValue{{Col: "id", PGOID: 20, PGType: "int8", TextVal: "5"}},
	})

	// Source PG state for 0-row fallback queries (id=3 was already backfilled before cursor=5, lost on target; id=50 not yet backfilled).
	sourceRows := map[string][]model.ColValueData{
		"3": {
			{Name: "id", Kind: model.ColValue, Data: []byte("3")},
			{Name: "status", Kind: model.ColValue, Data: []byte("RECOVERED")},
			{Name: "doc", Kind: model.ColValue, Data: []byte("CLOB_3")},
		},
	}
	fetcher := func(_ context.Context, _ *model.TableMeta, pk []model.TypedPKValue) ([]model.ColValueData, bool, error) {
		cols, ok := sourceRows[pk[0].TextVal]
		return cols, ok, nil
	}

	dmTarget := newFakeDMTarget()
	barriers := backfill.NewBarrierTracker()
	waitCh := barriers.Register(1)

	applier := NewWorkerApplier("db", cfg, st, dmTarget, fetcher, barriers, ApplyMetricsHooks{}, nil, nil)

	// Step A: Prior to chunk [10..40]:
	//   - UPDATE(id=3, UnchangedToast) -> <= last_pk(5), missing on target -> MUST fetch from source & keep CLOB_3!
	//   - UPDATE(id=50, UnchangedToast) -> > last_pk(5), not yet backfilled -> MUST skip cleanly!
	_ = st.AppendTxEvents("db", 0x100, 0x110, []*model.QueueEvent{
		{
			Op: model.OpUpdate, DB: "db", TableOID: 50, SchemaVer: 1, Schema: "public", Table: "orders", CommitLSN: 0x100,
			NewCols: []model.ColValueData{
				{Name: "id", Kind: model.ColValue, Data: []byte("3")},
				{Name: "status", Kind: model.ColValue, Data: []byte("RECOVERED")},
				{Name: "doc", Kind: model.ColUnchangedToast},
			},
		},
		{
			Op: model.OpUpdate, DB: "db", TableOID: 50, SchemaVer: 1, Schema: "public", Table: "orders", CommitLSN: 0x100,
			NewCols: []model.ColValueData{
				{Name: "id", Kind: model.ColValue, Data: []byte("50")},
				{Name: "status", Kind: model.ColValue, Data: []byte("EARLY_SKIP")},
				{Name: "doc", Kind: model.ColUnchangedToast},
			},
		},
	})

	// Step B: Stage backfill chunk 1 (ids 10, 20, 30, 40) + splice barrier at 0x200 with:
	//   - window UPDATE(id=20, UnchangedToast, status="PAID")
	//   - window DELETE(id=30) -> must stay deleted!
	//   - window UPDATE(id=40 -> 41, UnchangedToast) -> in-place PK rename keeping CLOB_40!
	_ = st.WriteBackfillChunk("db", "public.orders", 1, []*model.QueueEvent{
		{Op: model.OpInsert, DB: "db", TableOID: 50, SchemaVer: 1, Schema: "public", Table: "orders", NewCols: []model.ColValueData{{Name: "id", Kind: model.ColValue, Data: []byte("10")}, {Name: "status", Kind: model.ColValue, Data: []byte("INIT")}, {Name: "doc", Kind: model.ColValue, Data: []byte("CLOB_10")}}},
		{Op: model.OpInsert, DB: "db", TableOID: 50, SchemaVer: 1, Schema: "public", Table: "orders", NewCols: []model.ColValueData{{Name: "id", Kind: model.ColValue, Data: []byte("20")}, {Name: "status", Kind: model.ColValue, Data: []byte("INIT")}, {Name: "doc", Kind: model.ColValue, Data: []byte("CLOB_20")}}},
		{Op: model.OpInsert, DB: "db", TableOID: 50, SchemaVer: 1, Schema: "public", Table: "orders", NewCols: []model.ColValueData{{Name: "id", Kind: model.ColValue, Data: []byte("30")}, {Name: "status", Kind: model.ColValue, Data: []byte("INIT")}, {Name: "doc", Kind: model.ColValue, Data: []byte("CLOB_30")}}},
		{Op: model.OpInsert, DB: "db", TableOID: 50, SchemaVer: 1, Schema: "public", Table: "orders", NewCols: []model.ColValueData{{Name: "id", Kind: model.ColValue, Data: []byte("40")}, {Name: "status", Kind: model.ColValue, Data: []byte("INIT")}, {Name: "doc", Kind: model.ColValue, Data: []byte("CLOB_40")}}},
	})
	_ = st.WriteWatermarkBarrierAndEvents("db", 0x200, 0x220, &model.QueueEvent{
		Op: model.OpBackfillChunkBarrier, DB: "db", Schema: "public", Table: "orders", CommitLSN: 0x200, TxEndLSN: 0x220,
		Barrier: &model.BarrierPayload{
			ChunkID: 1, Table: "public.orders", RowCount: 4,
			ChunkMaxPK: []model.TypedPKValue{{Col: "id", PGOID: 20, PGType: "int8", TextVal: "40"}},
		},
	}, []*model.QueueEvent{
		{
			Op: model.OpUpdate, DB: "db", TableOID: 50, SchemaVer: 1, Schema: "public", Table: "orders", CommitLSN: 0x200,
			NewCols: []model.ColValueData{{Name: "id", Kind: model.ColValue, Data: []byte("20")}, {Name: "status", Kind: model.ColValue, Data: []byte("PAID")}, {Name: "doc", Kind: model.ColUnchangedToast}},
		},
		{
			Op: model.OpDelete, DB: "db", TableOID: 50, SchemaVer: 1, Schema: "public", Table: "orders", CommitLSN: 0x200,
			OldCols: []model.ColValueData{{Name: "id", Kind: model.ColValue, Data: []byte("30")}},
		},
		{
			Op: model.OpUpdate, DB: "db", TableOID: 50, SchemaVer: 1, Schema: "public", Table: "orders", CommitLSN: 0x200,
			OldCols: []model.ColValueData{{Name: "id", Kind: model.ColValue, Data: []byte("40")}},
			NewCols: []model.ColValueData{{Name: "id", Kind: model.ColValue, Data: []byte("41")}, {Name: "status", Kind: model.ColValue, Data: []byte("RENAMED")}, {Name: "doc", Kind: model.ColUnchangedToast}},
		},
	})

	n, err := applier.ProcessOnce(context.Background())
	if err != nil {
		t.Fatalf("ProcessOnce failed: %v", err)
	}
	if n != 6 {
		t.Fatalf("expected 6 records processed, got %d", n)
	}
	if err := <-waitCh; err != nil {
		t.Fatalf("barrier notification error: %v", err)
	}

	// Assert exact final target rows:
	// id=3: CLOB_3 recovered via SourceRowFetcher
	// id=50: absent (skipped cleanly, never inserted with NULL CLOB!)
	// id=10: INIT / CLOB_10
	// id=20: PAID / CLOB_20 (CLOB preserved!)
	// id=30: deleted (never resurrected!)
	// id=40: deleted by PK change
	// id=41: RENAMED / CLOB_40 (CLOB preserved across PK change!)
	assertRow := func(id, wantStatus, wantDoc string) {
		t.Helper()
		r, ok := dmTarget.rows[id]
		if !ok {
			t.Fatalf("missing expected row id=%s", id)
		}
		if r["status"] != wantStatus || r["doc"] != wantDoc {
			t.Fatalf("row id=%s mismatch: got=%+v want=(%s,%s)", id, r, wantStatus, wantDoc)
		}
	}
	assertRow("3", "RECOVERED", "CLOB_3")
	assertRow("10", "INIT", "CLOB_10")
	assertRow("20", "PAID", "CLOB_20")
	assertRow("41", "RENAMED", "CLOB_40")
	for _, absent := range []string{"30", "40", "50"} {
		if _, exists := dmTarget.rows[absent]; exists {
			t.Fatalf("row id=%s should NOT exist on target, got %+v", absent, dmTarget.rows[absent])
		}
	}

	// Ensure DDL TRUNCATE executes on target and resets queue cleanly.
	_ = st.AppendTxEvents("db", 0x300, 0x310, []*model.QueueEvent{
		{Op: model.OpTruncate, DB: "db", TableOID: 50, SchemaVer: 1, Schema: "public", Table: "orders", CommitLSN: 0x300},
	})
	if _, err := applier.ProcessOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(dmTarget.rows) != 0 {
		t.Fatalf("expected 0 rows after TRUNCATE, got %v", fmt.Sprint(dmTarget.rows))
	}
}

func TestCoalesceCausalOrderBarrierSplitAndPauseResumeLifecycle(t *testing.T) {
	// 1. Cross-PK causal order preserved on unique keys: UPSERT(pk=3) -> DELETE(pk=2) -> UPSERT(pk=3) => DELETE(2) then UPSERT(3)!
	meta := &model.TableMeta{
		TableOID: 70, SchemaVer: 1, Schema: "public", Table: "u_tbl", DMSchema: "db", DMTable: "u_tbl",
		PKs:  []string{"id"},
		Cols: []model.ColumnMeta{{Name: "id", PGOID: 20, PGType: "int8", DMType: "BIGINT", IsPK: true}, {Name: "email", PGOID: 25, PGType: "text", DMType: "CLOB"}},
	}
	lookup := func(_, _ uint32) (*model.TableMeta, error) { return meta, nil }
	events := []*model.QueueEvent{
		{Op: model.OpInsert, DB: "db", TableOID: 70, SchemaVer: 1, NewCols: []model.ColValueData{{Name: "id", Kind: model.ColValue, Data: []byte("3")}, {Name: "email", Kind: model.ColValue, Data: []byte("old@x")}}},
		{Op: model.OpDelete, DB: "db", TableOID: 70, SchemaVer: 1, OldCols: []model.ColValueData{{Name: "id", Kind: model.ColValue, Data: []byte("2")}}},
		{Op: model.OpInsert, DB: "db", TableOID: 70, SchemaVer: 1, NewCols: []model.ColValueData{{Name: "id", Kind: model.ColValue, Data: []byte("3")}, {Name: "email", Kind: model.ColValue, Data: []byte("from2@x")}}},
		{Op: model.OpBackfillChunkBarrier, DB: "db", Schema: "public", Table: "u_tbl", Barrier: &model.BarrierPayload{ChunkID: 1, Table: "public.u_tbl"}},
	}
	groups, err := CoalesceEvents(events, false, lookup)
	if err != nil || len(groups) != 2 {
		t.Fatalf("expected separate DML group and Barrier group, got len=%d err=%v", len(groups), err)
	}
	steps := groups[0].Steps
	if len(steps) != 2 || steps[0].Kind != StepDeleteKeyed || steps[0].OldPK[0].TextVal != "2" || steps[1].Kind != StepUpsert || steps[1].NewPK[0].TextVal != "3" {
		t.Fatalf("causal cross-PK order broken: %+v", steps)
	}

	// 2. WorkerApplier Run loop stays alive on pause_db error and resumes seamlessly when Status switches back to STREAMING.
	st, err := store.Open(config.StorageConfig{
		DataDir: t.TempDir(), MaxLocalQueueMB: 100, PebbleCacheMB: 4, PebbleMemTableMB: 2, CompactDeleteThresholdMB: 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	_ = st.SaveTableMeta("db", meta)
	_ = st.SaveDBState(&model.DBState{DB: "db", Status: model.StateStreaming})

	cfg := config.DefaultConfig()
	cfg.Server.AdminToken = "tok"
	cfg.SourcePG.Host = "127.0.0.1"
	cfg.SourcePG.User = "repl"
	cfg.TargetDM.Host = "127.0.0.1"
	cfg.TargetDM.User = "ARCH"
	cfg.Sync.BatchFlushInterval = config.Duration{Duration: 20 * time.Millisecond}

	var mu sync.Mutex
	failNext := true
	appliedCount := 0
	mockTarget := &errSwitchDMTarget{onStep: func() error {
		mu.Lock()
		defer mu.Unlock()
		if failNext {
			return errors.New("constraint violation (non-transient)")
		}
		appliedCount++
		return nil
	}}
	ap := NewWorkerApplier("db", cfg, st, mockTarget, nil, nil, ApplyMetricsHooks{}, nil, func(reason string) {
		_, _ = st.UpdateDBState("db", func(s *model.DBState) {
			s.Status = model.StatePaused
			s.LastError = reason
		})
	})

	_ = st.AppendTxEvents("db", 0x10, 0x10, []*model.QueueEvent{
		{Op: model.OpInsert, DB: "db", TableOID: 70, SchemaVer: 1, Schema: "public", Table: "u_tbl", CommitLSN: 0x10, NewCols: []model.ColValueData{{Name: "id", Kind: model.ColValue, Data: []byte("1")}, {Name: "email", Kind: model.ColValue, Data: []byte("a@b")}}},
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	doneCh := make(chan error, 1)
	go func() { doneCh <- ap.Run(ctx) }()

	// Wait for WorkerApplier to flip DBState -> PAUSED without exiting Run!
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		cur, _ := st.GetDBState("db")
		if cur != nil && cur.Status == model.StatePaused {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	select {
	case err := <-doneCh:
		t.Fatalf("WorkerApplier exited on pause_db instead of waiting for resume: %v", err)
	default:
	}

	// Fix error condition & resume DB -> WorkerApplier applies pending event automatically!
	mu.Lock()
	failNext = false
	mu.Unlock()
	_, _ = st.UpdateDBState("db", func(s *model.DBState) { s.Status = model.StateStreaming })

	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		c := appliedCount
		mu.Unlock()
		if c > 0 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	mu.Lock()
	c := appliedCount
	mu.Unlock()
	if c == 0 {
		t.Fatalf("WorkerApplier did not resume applying after StatePaused -> StateStreaming")
	}
	cancel()
	<-doneCh

	// 3. DLQ on OpBackfillChunkBarrier notifies BarrierTracker and deletes bf_chunk.
	cfgDLQ := *cfg
	cfgDLQ.Sync.OnApplyError = "dlq"
	barriers := backfill.NewBarrierTracker()
	waitCh := barriers.Register(9)
	_ = st.WriteBackfillChunk("db", "public.u_tbl", 9, []*model.QueueEvent{{Op: model.OpInsert, TableOID: 70, SchemaVer: 1, NewCols: []model.ColValueData{{Name: "id", Kind: model.ColValue, Data: []byte("99")}}}})
	_ = st.WriteWatermarkBarrierAndEvents("db", 0x90, 0x90, &model.QueueEvent{
		Op: model.OpBackfillChunkBarrier, DB: "db", TableOID: 70, SchemaVer: 1, Schema: "public", Table: "u_tbl",
		Barrier: &model.BarrierPayload{ChunkID: 9, Table: "public.u_tbl"},
	}, nil)
	dlqAp := NewWorkerApplier("db", &cfgDLQ, st, &errSwitchDMTarget{onChunk: func() error {
		return errors.New("bad column value")
	}}, nil, barriers, ApplyMetricsHooks{}, nil, nil)
	if _, err := dlqAp.ProcessOnce(context.Background()); err != nil {
		t.Fatalf("DLQ ProcessOnce failed: %v", err)
	}
	if err := <-waitCh; err == nil {
		t.Fatalf("expected non-nil error notification to unblock BarrierTracker on barrier DLQ")
	}
	if remChunk, _ := st.ReadBackfillChunk("db", "public.u_tbl", 9); len(remChunk) != 0 {
		t.Fatalf("expected bf_chunk deleted on barrier DLQ")
	}

	// 4. BuildDMDSN includes SSL parameters.
	dmCfg := cfg.TargetDM
	dmCfg.SSLFilesPath = "/etc/dm/certs"
	dmCfg.SSLCertPath = "/etc/dm/c.pem"
	dmCfg.SSLKeyPath = "/etc/dm/k.pem"
	dsn := BuildDMDSN(dmCfg)
	if !strings.Contains(dsn, "sslFilesPath=") || !strings.Contains(dsn, "sslCertPath=") || !strings.Contains(dsn, "sslKeyPath=") {
		t.Fatalf("BuildDMDSN missing SSL parameters: %s", dsn)
	}
}

type errSwitchDMTarget struct {
	onStep  func() error
	onChunk func() error
}

func (e *errSwitchDMTarget) ApplySteps(_ context.Context, _ []ApplyStep, _ MetaLookup) ([]ApplyStep, error) {
	if e.onStep != nil {
		return nil, e.onStep()
	}
	return nil, nil
}
func (e *errSwitchDMTarget) ApplyBackfillChunk(_ context.Context, _ *model.TableMeta, _ []*model.QueueEvent) error {
	if e.onChunk != nil {
		return e.onChunk()
	}
	return nil
}
func (e *errSwitchDMTarget) ExecDDL(_ context.Context, _ uint32, _ []string) error { return nil }
func (e *errSwitchDMTarget) EnsureIndexOnline(_ context.Context, _ *model.TableMeta, _ model.IndexMeta) error {
	return nil
}
func (e *errSwitchDMTarget) Close() error { return nil }
