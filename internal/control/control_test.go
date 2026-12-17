package control

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/muidea/pg2dm-sync/internal/admin"
	"github.com/muidea/pg2dm-sync/internal/backfill"
	"github.com/muidea/pg2dm-sync/internal/config"
	"github.com/muidea/pg2dm-sync/internal/ddl"
	"github.com/muidea/pg2dm-sync/internal/model"
	"github.com/muidea/pg2dm-sync/internal/reconcile"
	"github.com/muidea/pg2dm-sync/internal/store"
)

func TestDecodePGTextRowAndCopyTextLine(t *testing.T) {
	nonGen := []model.ColumnMeta{
		{Name: "id", PGOID: 2950, PGType: "uuid"},
		{Name: "amount", PGOID: 1700, PGType: "numeric"},
		{Name: "payload", PGOID: 3802, PGType: "jsonb"},
		{Name: "raw_bin", PGOID: 17, PGType: "bytea"},
		{Name: "note", PGOID: 25, PGType: "text"},
		{Name: "nullable", PGOID: 25, PGType: "text"},
	}

	rawFields := [][]byte{
		[]byte("550e8400-e29b-41d4-a716-446655440000"),
		[]byte("12345.670"),
		[]byte(`{"k": "v"}`),
		[]byte(`\xdeadbeef`),
		[]byte(`\N`),
		nil,
	}
	cols, approx, err := decodePGTextRow(nonGen, rawFields)
	if err != nil {
		t.Fatal(err)
	}
	if approx <= 0 || len(cols) != 6 {
		t.Fatalf("unexpected cols/approx: %d %d", len(cols), approx)
	}
	if string(cols[0].Data) != "550e8400-e29b-41d4-a716-446655440000" ||
		string(cols[1].Data) != "12345.670" ||
		string(cols[2].Data) != `{"k": "v"}` {
		t.Fatalf("text decoding corrupted typed fields: %+v", cols[:3])
	}
	if !cols[3].Binary || !bytes.Equal(cols[3].Data, []byte{0xde, 0xad, 0xbe, 0xef}) {
		t.Fatalf("bytea decode failed: %+v", cols[3])
	}
	if cols[4].Kind != model.ColValue || string(cols[4].Data) != `\N` {
		t.Fatalf("literal text \\N mismatch: %+v", cols[4])
	}
	if cols[5].Kind != model.ColNull {
		t.Fatalf("nil rawField must map to ColNull")
	}

	// COPY WITH (FORMAT text): unescaped \N is NULL, escaped \\N is literal \N, \\t -> tab, \\x -> bytea hex!
	copyLine := "550e8400-e29b-41d4-a716-446655440000\t99.95\t{\"a\":1}\t\\\\x0102ff\t\\\\N\\trow\\n1\t\\N\n"
	copyCols, err := parsePGCopyTextLine(copyLine, nonGen)
	if err != nil {
		t.Fatal(err)
	}
	if !copyCols[3].Binary || !bytes.Equal(copyCols[3].Data, []byte{0x01, 0x02, 0xff}) {
		t.Fatalf("COPY text bytea failed: %+v", copyCols[3])
	}
	if copyCols[4].Kind != model.ColValue || string(copyCols[4].Data) != "\\N\trow\n1" {
		t.Fatalf("COPY text escaped literal \\N + tab + newline mismatch: %q", string(copyCols[4].Data))
	}
	if copyCols[5].Kind != model.ColNull {
		t.Fatalf("COPY text unescaped \\N must be ColNull, got %+v", copyCols[5])
	}
}

func TestControlPlaneSchemaMapRaceResyncAndRedaction(t *testing.T) {
	st, err := store.Open(config.StorageConfig{
		DataDir: t.TempDir(), MaxLocalQueueMB: 100, PebbleCacheMB: 4, PebbleMemTableMB: 2, CompactDeleteThresholdMB: 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	cfg := config.DefaultConfig()
	cfg.Server.AdminToken = "super-secret-admin-tok"
	cfg.SourcePG.Host = "127.0.0.1"
	cfg.SourcePG.User = "repl"
	cfg.SourcePG.Password = "pg-secret-pw"
	cfg.TargetDM.Host = "127.0.0.1"
	cfg.TargetDM.User = "ARCH"
	cfg.TargetDM.Password = "dm-secret-pw"

	cp := &ControlPlane{
		cfg:       cfg,
		store:     st,
		dmParams:  ddl.DefaultDMParams(),
		metrics:   admin.NewMetrics(),
		logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
		workers:   make(map[string]*dbWorker),
		schemaMap: make(map[string]string),
		baseCtx:   context.Background(),
	}

	// 1. Secret redaction
	msg := cp.redactErr(context.DeadlineExceeded)
	if msg == "" {
		t.Fatal("expected non-empty error")
	}
	red := cp.redactStr("connect failed: pg-secret-pw / dm-secret-pw / super-secret-admin-tok")
	if strings.Contains(red, "pg-secret-pw") || strings.Contains(red, "dm-secret-pw") || strings.Contains(red, "super-secret-admin-tok") {
		t.Fatalf("secret leaked in redacted string: %s", red)
	}

	// 2. Concurrent schemaMap locking under -race
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		g := g
		wg.Add(1)
		go func() {
			defer wg.Done()
			db := "db_" + string(rune('a'+g%4))
			sch := "sch_" + string(rune('x'+g%3))
			cp.schemaMu.Lock()
			_, err := ddl.ResolveSchemaName(db, sch, "db_and_schema", "preserve", cp.schemaMap)
			cp.schemaMu.Unlock()
			if err != nil {
				t.Errorf("ResolveSchemaName error: %v", err)
			}
		}()
	}
	wg.Wait()

	// 3. ResyncDB resets Pebble DBState + backfills + chunks and uses baseCtx (NOT expired HTTP ctx).
	_ = st.SaveDBState(&model.DBState{DB: "orders", Status: model.StateSlotInvalidated, SlotName: "slot_o", ConfirmedLSN: 0x500, AppliedLSN: 0x400})
	_ = st.AppendTxEvents("orders", 0x500, 0x500, []*model.QueueEvent{{Op: model.OpInsert, DB: "orders", Table: "t1"}})
	_ = st.SaveBackfillState("orders", &model.BackfillTableState{Table: "public.t1", Done: true})

	httpCtx, httpCancel := context.WithCancel(context.Background())
	httpCancel() // Immediately cancel HTTP request context before calling ResyncDB!

	if err := cp.ResyncDB(httpCtx, "orders"); err != nil {
		t.Fatalf("ResyncDB failed: %v", err)
	}

	cp.mu.RLock()
	w := cp.workers["orders"]
	cp.mu.RUnlock()
	if w == nil {
		t.Fatal("expected dbWorker recreated by ResyncDB")
	}
	// Cleanly stop worker before test ends.
	defer w.gracefulStop(2 * time.Second)

	// Wait briefly to confirm runCtx is still governed by baseCtx (not cancelled by httpCtx!).
	w.mu.RLock()
	rCtx := w.runCtx
	w.mu.RUnlock()
	if rCtx == nil || rCtx.Err() != nil {
		t.Fatalf("ResyncDB bound worker lifecycle to cancelled HTTP ctx instead of baseCtx")
	}

	// 4. Composite keyset SQL & ghost PK diff wiring
	meta := &model.TableMeta{
		Schema: "public", Table: "items", DMSchema: "orders", DMTable: "items",
		PKs: []string{"tenant_id", "id"},
		Cols: []model.ColumnMeta{
			{Name: "tenant_id", PGOID: 23, PGType: "int4", DMType: "INT", IsPK: true},
			{Name: "id", PGOID: 20, PGType: "int8", DMType: "BIGINT", IsPK: true},
		},
	}
	q, args, err := buildDMKeyRangeSelectSQL(
		meta,
		meta.PKs,
		[]model.TypedPKValue{{Col: "tenant_id", PGType: "int4", TextVal: "1"}, {Col: "id", PGType: "int8", TextVal: "10"}},
		[]model.TypedPKValue{{Col: "tenant_id", PGType: "int4", TextVal: "1"}, {Col: "id", PGType: "int8", TextVal: "50"}},
		"preserve",
	)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(q, `SELECT "tenant_id", "id" FROM "orders"."items" WHERE`) || !strings.Contains(q, `"id" <= ?`) || len(args) != 6 {
		t.Fatalf("unexpected composite DM range query sql=%s args=%v", q, args)
	}

	srcPKs := [][]model.TypedPKValue{
		{{Col: "tenant_id", TextVal: "1"}, {Col: "id", TextVal: "15"}},
	}
	tgtPKs := [][]model.TypedPKValue{
		{{Col: "tenant_id", TextVal: "1"}, {Col: "id", TextVal: "15"}},
		{{Col: "tenant_id", TextVal: "1"}, {Col: "id", TextVal: "25"}},
	}
	extras := reconcile.DiffExtraTargetPKs(srcPKs, tgtPKs)
	if len(extras) != 1 || extras[0][1].TextVal != "25" {
		t.Fatalf("expected ghost tuple (1, 25), got %+v", extras)
	}

	// Ensure unused import helper compiles cleanly with backfill package.
	_ = backfill.NewBarrierTracker()
}
