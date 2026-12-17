package cdc

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"

	"github.com/muidea/pg2dm-sync/internal/config"
	"github.com/muidea/pg2dm-sync/internal/ddl"
	"github.com/muidea/pg2dm-sync/internal/model"
	"github.com/muidea/pg2dm-sync/internal/store"
)

func openCDCTestStore(t *testing.T) *store.PebbleStore {
	t.Helper()
	st, err := store.Open(config.StorageConfig{
		DataDir:                  t.TempDir(),
		MaxLocalQueueMB:          1024,
		PebbleCacheMB:            8,
		PebbleMemTableMB:         4,
		CompactDeleteThresholdMB: 64,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func TestDecodeTupleTriStateAndBytea(t *testing.T) {
	meta := &model.TableMeta{
		Schema: "public",
		Table:  "docs",
		Cols: []model.ColumnMeta{
			{Name: "id", PGType: "int8"},
			{Name: "body", PGType: "text"},
			{Name: "raw", PGType: "bytea"},
			{Name: "gen_col", PGType: "text", IsGenerated: true},
		},
	}
	rel := &pglogrepl.RelationMessage{
		RelationID:   101,
		Namespace:    "public",
		RelationName: "docs",
		Columns: []*pglogrepl.RelationMessageColumn{
			{Name: "id", DataType: 20},
			{Name: "body", DataType: 25},
			{Name: "raw", DataType: 17},
		},
	}
	tuple := &pglogrepl.TupleData{
		Columns: []*pglogrepl.TupleDataColumn{
			{DataType: 't', Data: []byte("42")},
			{DataType: 'u'},
			{DataType: 't', Data: []byte(`\xdeadbeef`)},
		},
	}

	cols, err := DecodeTupleCols(rel, meta, tuple)
	if err != nil {
		t.Fatal(err)
	}
	if len(cols) != 3 {
		t.Fatalf("expected 3 cols, got %d", len(cols))
	}
	if cols[1].Kind != model.ColUnchangedToast {
		t.Fatalf("expected ColUnchangedToast, got %v", cols[1].Kind)
	}
	if !cols[2].Binary || len(cols[2].Data) != 4 || cols[2].Data[0] != 0xde {
		t.Fatalf("expected decoded bytea 0xdeadbeef, got %x binary=%v", cols[2].Data, cols[2].Binary)
	}
}

func TestPipelineDualThresholdSpillAndWatermarkSplicing(t *testing.T) {
	st := openCDCTestStore(t)
	cfg := config.DefaultConfig()
	cfg.Server.AdminToken = "tok"
	cfg.SourcePG.Host = "127.0.0.1"
	cfg.SourcePG.User = "repl"
	cfg.TargetDM.Host = "127.0.0.1"
	cfg.TargetDM.User = "ARCH"
	cfg.Sync.LargeTxSpillThreshold = 100
	cfg.Sync.LargeTxSpillBytes = 350 // tiny byte threshold to force byte-triggered spill!

	var notifications []WindowNotification
	metaMap := map[uint32]*model.TableMeta{
		1: {
			TableOID: 1, SchemaVer: 1, Schema: "public", Table: "t_big", DMSchema: "orders", DMTable: "t_big",
			PKs:  []string{"id"},
			Cols: []model.ColumnMeta{{AttNum: 1, Name: "id", PGOID: 20, PGType: "int8", DMType: "BIGINT", IsPK: true}, {AttNum: 2, Name: "txt", PGOID: 25, PGType: "text", DMType: "CLOB"}},
		},
		2: {
			TableOID: 2, SchemaVer: 1, Schema: "public", Table: "t_other", DMSchema: "orders", DMTable: "t_other",
			PKs:  []string{"id"},
			Cols: []model.ColumnMeta{{AttNum: 1, Name: "id", PGOID: 20, PGType: "int8", DMType: "BIGINT", IsPK: true}},
		},
	}
	for _, m := range metaMap {
		_ = st.SaveTableMeta("orders", m)
	}

	asm := NewTxAssembler("orders", cfg, ddl.DefaultDMParams(), st,
		func(_ context.Context, oid uint32, _, _ string) (*model.TableMeta, error) {
			return metaMap[oid], nil
		},
		func(n WindowNotification) { notifications = append(notifications, n) },
		nil,
	)

	// Register relation messages for t_big(1), t_other(2), and signal_table(99).
	relBig := &pglogrepl.RelationMessage{RelationID: 1, Namespace: "public", RelationName: "t_big", Columns: []*pglogrepl.RelationMessageColumn{{Name: "id", DataType: 20}, {Name: "txt", DataType: 25}}}
	relOther := &pglogrepl.RelationMessage{RelationID: 2, Namespace: "public", RelationName: "t_other", Columns: []*pglogrepl.RelationMessageColumn{{Name: "id", DataType: 20}}}
	relSig := &pglogrepl.RelationMessage{RelationID: 99, Namespace: "public", RelationName: "_pg2dm_signal", Columns: []*pglogrepl.RelationMessageColumn{{Name: "id", DataType: 25}, {Name: "type", DataType: 25}, {Name: "data", DataType: 25}}}
	_ = asm.handleRelation(context.Background(), 0x10, relBig)
	_ = asm.handleRelation(context.Background(), 0x10, relOther)
	_ = asm.handleRelation(context.Background(), 0x10, relSig)

	// 1. Test byte-triggered spill (3 rows < 100 count, but > 350 bytes total)
	asm.mu.Lock()
	asm.currentXID = 77
	asm.getOrCreateTx(77)
	asm.mu.Unlock()
	bigPayload := []byte(strings.Repeat("A", 180))
	for i := 0; i < 3; i++ {
		_ = asm.handleInsert(0x100, &pglogrepl.InsertMessage{
			RelationID: 1,
			Tuple: &pglogrepl.TupleData{Columns: []*pglogrepl.TupleDataColumn{
				{DataType: 't', Data: []byte(fmt.Sprintf("%d", i+1))},
				{DataType: 't', Data: bigPayload},
			}},
		})
	}
	asm.mu.Lock()
	spilled := asm.activeTxs[77].spilled
	asm.mu.Unlock()
	if !spilled {
		t.Fatalf("expected transaction to spill via byte threshold")
	}
	// Keepalive during active tx must NOT advance past confirmed_lsn (0)
	if got := asm.SafeFlushLSN(0x999); got != 0 {
		t.Fatalf("Keepalive leaked ServerWALEnd while tx active: got %x", got)
	}
	if err := asm.handleCommit(77, 0x100, 0x120, time.Now()); err != nil {
		t.Fatal(err)
	}

	// 2. Open watermark window on t_big chunk 5 at LSN 0x200
	asm.mu.Lock()
	asm.currentXID = 80
	asm.mu.Unlock()
	openData, _ := json.Marshal(SignalAction{Type: "OPEN_WINDOW", Table: "public.t_big", ChunkID: 5})
	_ = asm.handleInsert(0x200, &pglogrepl.InsertMessage{
		RelationID: 99,
		Tuple: &pglogrepl.TupleData{Columns: []*pglogrepl.TupleDataColumn{
			{DataType: 't', Data: []byte("public.t_big")},
			{DataType: 't', Data: []byte("OPEN_WINDOW")},
			{DataType: 't', Data: openData},
		}},
	})
	_ = asm.handleCommit(80, 0x200, 0x210, time.Now())

	// During open window: tx 81 updates t_big (held in win) and inserts t_other (written to q/ immediately, confirmed_lsn stays at 0x120!).
	asm.mu.Lock()
	asm.currentXID = 81
	asm.mu.Unlock()
	_ = asm.handleUpdate(0x250, &pglogrepl.UpdateMessage{
		RelationID: 1,
		NewTuple: &pglogrepl.TupleData{Columns: []*pglogrepl.TupleDataColumn{
			{DataType: 't', Data: []byte("2")},
			{DataType: 'u'},
		}},
	})
	_ = asm.handleInsert(0x250, &pglogrepl.InsertMessage{
		RelationID: 2,
		Tuple: &pglogrepl.TupleData{Columns: []*pglogrepl.TupleDataColumn{
			{DataType: 't', Data: []byte("99")},
		}},
	})
	_ = asm.handleCommit(81, 0x250, 0x260, time.Now())

	// Keepalive during open window must still hold confirmed_lsn at 0x120!
	if got := asm.SafeFlushLSN(0x999); got != 0x120 {
		t.Fatalf("expected SafeFlushLSN to hold at 0x120 during open window, got %x", got)
	}

	// Close window at LSN 0x300
	asm.mu.Lock()
	asm.currentXID = 82
	asm.mu.Unlock()
	closeData, _ := json.Marshal(SignalAction{
		Type: "CLOSE_WINDOW", Table: "public.t_big", ChunkID: 5,
		ChunkMaxPK: []model.TypedPKValue{{Col: "id", PGOID: 20, PGType: "int8", TextVal: "10000"}},
	})
	_ = asm.handleUpdate(0x300, &pglogrepl.UpdateMessage{
		RelationID: 99,
		NewTuple: &pglogrepl.TupleData{Columns: []*pglogrepl.TupleDataColumn{
			{DataType: 't', Data: []byte("public.t_big")},
			{DataType: 't', Data: []byte("CLOSE_WINDOW")},
			{DataType: 't', Data: closeData},
		}},
	})
	if err := asm.handleCommit(82, 0x300, 0x310, time.Now()); err != nil {
		t.Fatal(err)
	}

	if len(notifications) != 1 || !notifications[0].Spliced || notifications[0].ChunkID != 5 {
		t.Fatalf("expected spliced notification for chunk 5, got %+v", notifications)
	}

	// Verify exact Pebble queue order:
	// 0..2: spilled tx at 0x100
	// 3: t_other insert at 0x250
	// 4: OpBackfillChunkBarrier at 0x300 seq=0
	// 5: window t_big update(UnchangedToast) at 0x300 seq=1 (AFTER barrier!)
	recs, err := st.ReadQueueBatch("orders", 0x310, 20)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 6 {
		t.Fatalf("expected 6 records in queue, got %d", len(recs))
	}
	if recs[3].Event.Table != "t_other" || recs[4].Event.Op != model.OpBackfillChunkBarrier || recs[5].Event.Op != model.OpUpdate {
		t.Fatalf("unexpected ordering: [3]=%v [4]=%v [5]=%v", recs[3].Event.Table, recs[4].Event.Op, recs[5].Event.Op)
	}
	if recs[5].Event.NewCols[1].Kind != model.ColUnchangedToast {
		t.Fatalf("window update lost UnchangedToast state")
	}

	// Now SafeFlushLSN can advance when idle.
	if got := asm.SafeFlushLSN(0x400); got != 0x400 {
		t.Fatalf("expected idle SafeFlushLSN to advance to 0x400, got %x", got)
	}
}

type mockHBExec struct {
	calls int
}

func (m *mockHBExec) ExecContext(_ context.Context, _ string, _ ...any) error {
	m.calls++
	return nil
}

func TestHeartbeatRespectsStateAndBackpressure(t *testing.T) {
	exec := &mockHBExec{}
	state := model.StateStreaming
	bp := false
	hb := NewHeartbeatWorker("orders", "_pg2dm_heartbeat", time.Second, exec,
		func() model.WorkerState { return state },
		func() bool { return bp },
		nil,
	)

	sent, err := hb.BeatOnce(context.Background())
	if err != nil || !sent || exec.calls != 1 {
		t.Fatalf("expected beat sent in STREAMING, got sent=%v err=%v", sent, err)
	}

	state = model.StatePaused
	if sent, _ := hb.BeatOnce(context.Background()); sent {
		t.Fatalf("heartbeat must pause when worker is PAUSED")
	}

	state = model.StateSlotInvalidated
	if sent, _ := hb.BeatOnce(context.Background()); sent {
		t.Fatalf("heartbeat must pause when worker is SLOT_INVALIDATED")
	}

	state = model.StateStreaming
	bp = true
	if sent, _ := hb.BeatOnce(context.Background()); sent {
		t.Fatalf("heartbeat must pause during Pebble backpressure")
	}
}
