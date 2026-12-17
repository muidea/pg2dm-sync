package store

import (
	"fmt"
	"sync"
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

func TestStoreConcurrencyAtomicityAndNewHelpers(t *testing.T) {
	dir := t.TempDir()
	cfg := config.StorageConfig{
		DataDir:                  dir,
		MaxLocalQueueMB:          1024,
		PebbleCacheMB:            8,
		PebbleMemTableMB:         4,
		CompactDeleteThresholdMB: 64,
	}
	st, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}

	if err := st.SaveDBState(&model.DBState{
		DB:           "orders",
		Status:       model.StatePaused,
		SlotName:     "slot_orders",
		ConfirmedLSN: 100,
		AppliedLSN:   50,
	}); err != nil {
		t.Fatal(err)
	}

	// 1. Concurrent UpdateDBState + AppendTxEvents + AckQueueRange must never regress LSNs or clobber Status.
	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		for lsn := uint64(101); lsn <= 150; lsn++ {
			ev := &model.QueueEvent{Op: model.OpInsert, DB: "orders", Table: "t", CommitLSN: lsn}
			if err := st.AppendTxEvents("orders", lsn, lsn, []*model.QueueEvent{ev}); err != nil {
				t.Errorf("AppendTxEvents(%d): %v", lsn, err)
			}
		}
	}()
	go func() {
		defer wg.Done()
		for lsn := uint64(51); lsn <= 100; lsn++ {
			if err := st.AckQueueRange("orders", nil, nil, lsn, 0, nil); err != nil {
				t.Errorf("AckQueueRange(%d): %v", lsn, err)
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 40; i++ {
			if _, err := st.UpdateDBState("orders", func(s *model.DBState) {
				s.Status = model.StatePaused
				s.LastError = fmt.Sprintf("err-%d", i)
			}); err != nil {
				t.Errorf("UpdateDBState(%d): %v", i, err)
			}
		}
	}()
	wg.Wait()

	finalSt, err := st.GetDBState("orders")
	if err != nil || finalSt.ConfirmedLSN != 150 || finalSt.AppliedLSN != 100 || finalSt.Status != model.StatePaused {
		t.Fatalf("lost-update race detected: %+v err=%v", finalSt, err)
	}

	// 2. AppendTxEvents at same CommitLSN must NOT overwrite existing records.
	if err := st.AppendTxEvents("orders", 0x900, 0, []*model.QueueEvent{{Op: model.OpInsert, DB: "orders", Table: "t1"}}); err != nil {
		t.Fatal(err)
	}
	if err := st.AppendTxEvents("orders", 0x900, 0x900, []*model.QueueEvent{{Op: model.OpUpdate, DB: "orders", Table: "t2"}}); err != nil {
		t.Fatal(err)
	}
	recs, err := st.ReadQueueBatch("orders", 0x900, 200)
	if err != nil {
		t.Fatal(err)
	}
	seenTables := map[string]bool{}
	for _, r := range recs {
		if r.CommitLSN == 0x900 {
			seenTables[r.Event.Table] = true
		}
	}
	if !seenTables["t1"] || !seenTables["t2"] {
		t.Fatalf("same-LSN AppendTxEvents overwrote earlier records: seen=%+v", seenTables)
	}

	// 3. DeleteTxTmp must only remove target XID, leaving sibling XID untouched.
	_ = st.AppendTxTmpBatch("orders", 11, 1, []*model.QueueEvent{{Op: model.OpInsert, DB: "orders", XID: 11}})
	_ = st.AppendTxTmpBatch("orders", 22, 1, []*model.QueueEvent{{Op: model.OpInsert, DB: "orders", XID: 22}})
	if err := st.DeleteTxTmp("orders", 11); err != nil {
		t.Fatal(err)
	}
	if moved, err := st.PromoteTxTmpToQueue("orders", 11, 0x910, 0x910, 100); err != nil || moved != 0 {
		t.Fatalf("xid 11 should have been wiped, got moved=%d err=%v", moved, err)
	}
	if moved, err := st.PromoteTxTmpToQueue("orders", 22, 0x920, 0x920, 100); err != nil || moved != 1 {
		t.Fatalf("xid 22 must survive sibling abort, got moved=%d err=%v", moved, err)
	}

	// 4. NextChunkID persists monotonically across Close + Open + ResetDBData.
	id1, err := st.NextChunkID("orders")
	if err != nil || id1 != 1 {
		t.Fatalf("expected chunk id 1, got %d err=%v", id1, err)
	}
	id2, _ := st.NextChunkID("orders")
	if id2 != 2 {
		t.Fatalf("expected chunk id 2, got %d", id2)
	}
	_ = st.Close()

	st, err = Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	id3, _ := st.NextChunkID("orders")
	if id3 != 3 {
		t.Fatalf("expected persisted chunk id 3 after reopen, got %d", id3)
	}

	// 5. EnqueueReplayEvents works even when ConfirmedLSN==0 and repeated calls never overwrite.
	_ = st.ResetDBData("replay_db", "slot_r")
	if err := st.EnqueueReplayEvents("replay_db", []*model.QueueEvent{{Op: model.OpInsert, DB: "replay_db", Table: "r1"}}); err != nil {
		t.Fatal(err)
	}
	if err := st.EnqueueReplayEvents("replay_db", []*model.QueueEvent{{Op: model.OpUpdate, DB: "replay_db", Table: "r2"}}); err != nil {
		t.Fatal(err)
	}
	rSt, _ := st.GetDBState("replay_db")
	rBatch, _ := st.ReadQueueBatch("replay_db", rSt.ConfirmedLSN, 10)
	if len(rBatch) != 2 || rBatch[0].Event.Table != "r1" || rBatch[1].Event.Table != "r2" {
		t.Fatalf("EnqueueReplayEvents failed: len=%d", len(rBatch))
	}

	// 6. ListDBStates must ignore nested keys ending in "/state".
	if err := st.db.Set([]byte("meta/orders/backfill/foo/state"), []byte(`{"db":"bogus"}`), nil); err != nil {
		t.Fatal(err)
	}
	list, err := st.ListDBStates()
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range list {
		if s.DB == "bogus" {
			t.Fatalf("ListDBStates incorrectly matched nested key ending in /state")
		}
	}

	// ResetDBData clears queue while keeping monotonic NextChunkID.
	if err := st.ResetDBData("orders", "slot_orders_new"); err != nil {
		t.Fatal(err)
	}
	rst, _ := st.GetDBState("orders")
	if rst.Status != model.StateNew || rst.ConfirmedLSN != 0 || rst.AppliedLSN != 0 || st.LogicalQueueBytes("orders") != 0 {
		t.Fatalf("ResetDBData left stale state: %+v bytes=%d", rst, st.LogicalQueueBytes("orders"))
	}
	if id4, _ := st.NextChunkID("orders"); id4 != 4 {
		t.Fatalf("expected chunk id to remain monotonic after ResetDBData, got %d", id4)
	}
}
