package store

import (
	"fmt"
	"testing"

	"github.com/muidea/pg2dm-sync/internal/config"
	"github.com/muidea/pg2dm-sync/internal/model"
)

func openTestStore(t *testing.T, compactThresholdMB int64) *PebbleStore {
	t.Helper()
	cfg := config.StorageConfig{
		DataDir:                  t.TempDir(),
		MaxLocalQueueMB:          1024,
		PebbleCacheMB:            8,
		PebbleMemTableMB:         4,
		CompactDeleteThresholdMB: compactThresholdMB,
	}
	st, err := Open(cfg)
	if err != nil {
		t.Fatalf("Open store failed: %v", err)
	}
	t.Cleanup(func() {
		_ = st.Close()
	})
	return st
}

func TestStoreQueueOrderingAndConfirmedLSNBound(t *testing.T) {
	st := openTestStore(t, 1)

	if err := st.SaveDBState(&model.DBState{
		DB:       "orders",
		Status:   model.StateStreaming,
		SlotName: "pg2dm_slot_orders",
	}); err != nil {
		t.Fatal(err)
	}

	ev1 := &model.QueueEvent{Op: model.OpInsert, DB: "orders", Table: "t1", CommitLSN: 0x100}
	ev2 := &model.QueueEvent{Op: model.OpUpdate, DB: "orders", Table: "t1", CommitLSN: 0x200}
	if err := st.AppendTxEvents("orders", 0x100, 0x120, []*model.QueueEvent{ev1}); err != nil {
		t.Fatal(err)
	}
	if err := st.AppendTxEvents("orders", 0x200, 0x220, []*model.QueueEvent{ev2}); err != nil {
		t.Fatal(err)
	}

	// Strictly limit consumption to confirmedLSN=0x120 (must not read 0x200).
	recs, err := st.ReadQueueBatch("orders", 0x120, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 1 || recs[0].CommitLSN != 0x100 {
		t.Fatalf("expected 1 record bounded by confirmed_lsn, got %d", len(recs))
	}

	// Read all up to 0x220.
	recs, err = st.ReadQueueBatch("orders", 0x220, 10)
	if err != nil || len(recs) != 2 {
		t.Fatalf("expected 2 records, got %d err=%v", len(recs), err)
	}

	// DeleteRange only first record, ensure second remains.
	if err := st.AckQueueRange("orders", recs[0].Key, recs[0].Key, 0x120, recs[0].RawBytes, nil); err != nil {
		t.Fatal(err)
	}
	rem, err := st.ReadQueueBatch("orders", 0x220, 10)
	if err != nil || len(rem) != 1 || rem[0].CommitLSN != 0x200 {
		t.Fatalf("expected only 0x200 remaining, got %+v err=%v", rem, err)
	}
}

func TestStoreWatermarkBarrierAndCrashTailRecovery(t *testing.T) {
	st := openTestStore(t, 1)

	if err := st.SaveDBState(&model.DBState{
		DB:           "orders",
		Status:       model.StateStreamingWithBackfill,
		ConfirmedLSN: 0x100,
	}); err != nil {
		t.Fatal(err)
	}

	// Spill a large tx into tx_tmp, then simulate a partial queue migration before crash.
	for i := 0; i < 5; i++ {
		ev := &model.QueueEvent{
			Op:        model.OpInsert,
			DB:        "orders",
			Table:     "big_tbl",
			XID:       99,
			CommitLSN: 0x300,
			NewCols:   []model.ColValueData{{Name: "id", Kind: model.ColValue, Data: []byte(fmt.Sprintf("%d", i))}},
		}
		if err := st.AppendTxTmpBatch("orders", 99, uint32(i+1), []*model.QueueEvent{ev}); err != nil {
			t.Fatal(err)
		}
	}
	// Manually write unconfirmed partial queue entry above confirmed_lsn=0x100.
	unconfirmed := &model.QueueEvent{Op: model.OpInsert, DB: "orders", Table: "big_tbl", CommitLSN: 0x300}
	wire, _ := model.MarshalQueueEvent(unconfirmed)
	if err := st.db.Set(QueueKey("orders", 0x300, 1), wire, nil); err != nil {
		t.Fatal(err)
	}

	// Crash recovery must wipe unconfirmed queue tail and tx_tmp.
	dropped, err := st.RecoverQueueTail("orders")
	if err != nil {
		t.Fatal(err)
	}
	if dropped != 1 {
		t.Fatalf("expected 1 dropped unconfirmed record, got %d", dropped)
	}
	recs, err := st.ReadQueueBatch("orders", 0x999, 10)
	if err != nil || len(recs) != 0 {
		t.Fatalf("expected empty queue after tail recovery, got %d err=%v", len(recs), err)
	}

	// Now test normal spill + PromoteTxTmpToQueue across multiple batches.
	for i := 0; i < 6; i++ {
		ev := &model.QueueEvent{Op: model.OpInsert, DB: "orders", Table: "big_tbl", XID: 101}
		if err := st.AppendTxTmpBatch("orders", 101, uint32(i+1), []*model.QueueEvent{ev}); err != nil {
			t.Fatal(err)
		}
	}
	moved, err := st.PromoteTxTmpToQueue("orders", 101, 0x400, 0x420, 2)
	if err != nil || moved != 6 {
		t.Fatalf("PromoteTxTmpToQueue got moved=%d err=%v", moved, err)
	}
	dbSt, _ := st.GetDBState("orders")
	if dbSt.ConfirmedLSN != 0x420 {
		t.Fatalf("expected confirmed_lsn=0x420, got %x", dbSt.ConfirmedLSN)
	}

	// Test Watermark Barrier atomic write + bf_chunk read + ack cleanup.
	chunkRows := []*model.QueueEvent{
		{Op: model.OpInsert, DB: "orders", Schema: "public", Table: "big_tbl"},
		{Op: model.OpInsert, DB: "orders", Schema: "public", Table: "big_tbl"},
	}
	if err := st.WriteBackfillChunk("orders", "public.big_tbl", 1, chunkRows); err != nil {
		t.Fatal(err)
	}
	barrier := &model.QueueEvent{
		Op:        model.OpBackfillChunkBarrier,
		DB:        "orders",
		Schema:    "public",
		Table:     "big_tbl",
		CommitLSN: 0x500,
		Barrier: &model.BarrierPayload{
			ChunkID:  1,
			Table:    "public.big_tbl",
			RowCount: 2,
			ChunkMaxPK: []model.TypedPKValue{
				{Col: "id", PGOID: 20, PGType: "int8", TextVal: "2"},
			},
		},
	}
	winEv := &model.QueueEvent{Op: model.OpUpdate, DB: "orders", Schema: "public", Table: "big_tbl", CommitLSN: 0x500}
	if err := st.WriteWatermarkBarrierAndEvents("orders", 0x500, 0x530, barrier, []*model.QueueEvent{winEv}); err != nil {
		t.Fatal(err)
	}

	// Read promoted + barrier + window event in strict LSN/seq order.
	all, err := st.ReadQueueBatch("orders", 0x530, 20)
	if err != nil || len(all) != 8 {
		t.Fatalf("expected 8 events, got %d err=%v", len(all), err)
	}
	if all[6].Event.Op != model.OpBackfillChunkBarrier || all[6].Seq != 0 || all[7].Event.Op != model.OpUpdate || all[7].Seq != 1 {
		t.Fatalf("barrier ordering violated: %+v, %+v", all[6], all[7])
	}

	// Verify bf_chunk readable before ack and cleaned after ack.
	gotChunk, err := st.ReadBackfillChunk("orders", "public.big_tbl", 1)
	if err != nil || len(gotChunk) != 2 {
		t.Fatalf("expected 2 chunk rows, got %d err=%v", len(gotChunk), err)
	}
	var sumBytes int64
	for _, r := range all {
		sumBytes += r.RawBytes
	}
	bfState := &model.BackfillTableState{
		Table:      "public.big_tbl",
		Mode:       "incremental_watermark",
		PKCols:     []string{"id"},
		LastPK:     barrier.Barrier.ChunkMaxPK,
		DoneChunks: 1,
	}
	if err := st.AckQueueRange("orders", all[0].Key, all[len(all)-1].Key, 0x530, sumBytes, &BackfillAckUpdate{
		Table:   "public.big_tbl",
		ChunkID: 1,
		State:   bfState,
	}); err != nil {
		t.Fatal(err)
	}

	remChunk, _ := st.ReadBackfillChunk("orders", "public.big_tbl", 1)
	if len(remChunk) != 0 {
		t.Fatalf("bf_chunk not cleaned on ack")
	}
	if st.LogicalQueueBytes("orders") != 0 {
		t.Fatalf("expected 0 logical bytes after full ack, got %d", st.LogicalQueueBytes("orders"))
	}
	savedBF, _ := st.GetBackfillState("orders", "public.big_tbl")
	if savedBF == nil || len(savedBF.LastPK) != 1 || savedBF.LastPK[0].TextVal != "2" {
		t.Fatalf("backfill state not atomically saved: %+v", savedBF)
	}
}

func TestStoreVersionedMetaCompactionAndDLQ(t *testing.T) {
	st := openTestStore(t, 1) // 1 MB threshold -> manual ForceCompact also tested
	compacted := false
	st.SetOnCompact(func() { compacted = true })

	m1 := &model.TableMeta{TableOID: 100, SchemaVer: 1, Schema: "public", Table: "t"}
	m2 := &model.TableMeta{TableOID: 100, SchemaVer: 2, Schema: "public", Table: "t"}
	if err := st.SaveTableMeta("db1", m1); err != nil {
		t.Fatal(err)
	}
	if err := st.SaveTableMeta("db1", m2); err != nil {
		t.Fatal(err)
	}
	latest, err := st.GetLatestTableMeta("db1", 100)
	if err != nil || latest == nil || latest.SchemaVer != 2 {
		t.Fatalf("expected schema_ver=2, got %+v err=%v", latest, err)
	}
	v1, err := st.GetTableMeta("db1", 100, 1)
	if err != nil || v1 == nil || v1.SchemaVer != 1 {
		t.Fatalf("expected schema_ver=1 preserved, got %+v err=%v", v1, err)
	}

	if err := st.ForceCompactAll(); err != nil {
		t.Fatal(err)
	}
	if !compacted || st.CompactionsTotal() != 1 {
		t.Fatalf("compaction hook/counter did not fire")
	}

	// DLQ lifecycle: append -> list -> get -> delete
	k1, err := st.AppendDLQ("db1", &model.QueueEvent{Op: model.OpInsert, Table: "t"}, "truncation", 3)
	if err != nil {
		t.Fatal(err)
	}
	k2, err := st.AppendDLQ("db1", &model.QueueEvent{Op: model.OpUpdate, Table: "t"}, "type mismatch", 1)
	if err != nil {
		t.Fatal(err)
	}
	list, total, err := st.ListDLQ("db1", 0, 10)
	if err != nil || total != 2 || len(list) != 2 {
		t.Fatalf("expected 2 DLQ entries, got len=%d total=%d err=%v", len(list), total, err)
	}
	got, err := st.GetDLQByKeys("db1", []string{k1})
	if err != nil || len(got) != 1 || got[0].Error != "truncation" {
		t.Fatalf("GetDLQByKeys failed: %+v err=%v", got, err)
	}
	delN, err := st.DeleteDLQByKeys("db1", []string{k1, k2})
	if err != nil || delN != 2 {
		t.Fatalf("DeleteDLQByKeys failed: del=%d err=%v", delN, err)
	}
	_, total, _ = st.ListDLQ("db1", 0, 10)
	if total != 0 {
		t.Fatalf("expected 0 DLQ entries after delete, got %d", total)
	}
}
