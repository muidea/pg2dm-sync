package model

import (
	"bytes"
	"testing"
)

func TestProtobufCodecAllOpsAndTriState(t *testing.T) {
	events := []*QueueEvent{
		{
			Op:                 OpInsert,
			DB:                 "orders",
			TableOID:           16385,
			SchemaVer:          2,
			Schema:             "public",
			Table:              "t_order",
			XID:                42,
			CommitLSN:          0x123456789,
			TxEndLSN:           0x123456800,
			CommitTimeUnixNano: 1734420000000000000,
			NewCols: []ColValueData{
				{Name: "id", Kind: ColValue, Data: []byte("9007199254740993")},
				{Name: "empty_txt", Kind: ColValue, Data: []byte("")},
				{Name: "null_txt", Kind: ColKind(ColNull)},
				{Name: "payload", Kind: ColValue, Data: []byte{0xde, 0xad, 0xbe, 0xef}, Binary: true},
			},
		},
		{
			Op:        OpUpdate,
			DB:        "orders",
			TableOID:  16385,
			SchemaVer: 2,
			Schema:    "public",
			Table:     "t_order",
			CommitLSN: 0x123456900,
			OldCols: []ColValueData{
				{Name: "id", Kind: ColValue, Data: []byte("100")},
			},
			NewCols: []ColValueData{
				{Name: "id", Kind: ColValue, Data: []byte("100")},
				{Name: "big_doc", Kind: ColUnchangedToast},
				{Name: "status", Kind: ColValue, Data: []byte("PAID")},
			},
		},
		{
			Op:        OpDelete,
			DB:        "orders",
			TableOID:  16385,
			SchemaVer: 2,
			Schema:    "public",
			Table:     "t_order",
			CommitLSN: 0x123456a00,
			OldCols:   []ColValueData{{Name: "id", Kind: ColValue, Data: []byte("100")}},
		},
		{
			Op:        OpTruncate,
			DB:        "orders",
			TableOID:  16385,
			SchemaVer: 2,
			Schema:    "public",
			Table:     "t_order",
			CommitLSN: 0x123456b00,
		},
		{
			Op:        OpDDL,
			DB:        "orders",
			TableOID:  16385,
			SchemaVer: 3,
			Schema:    "public",
			Table:     "t_order",
			CommitLSN: 0x123456c00,
			DDL: &DDLEventPayload{
				Action: "ADD_COLUMN",
				SQLs:   []string{`ALTER TABLE "orders"."t_order" ADD COLUMN "note" CLOB`},
				NewMeta: &TableMeta{
					TableOID:  16385,
					SchemaVer: 3,
					Schema:    "public",
					Table:     "t_order",
					PKs:       []string{"id"},
				},
			},
		},
		{
			Op:        OpBackfillChunkBarrier,
			DB:        "orders",
			Schema:    "public",
			Table:     "t_order",
			CommitLSN: 0x123456d00,
			TxEndLSN:  0x123456d40,
			Barrier: &BarrierPayload{
				ChunkID:  7,
				Table:    "public.t_order",
				RowCount: 10000,
				ChunkMaxPK: []TypedPKValue{
					{Col: "tenant_id", PGOID: 23, PGType: "int4", TextVal: "10"},
					{Col: "id", PGOID: 20, PGType: "int8", TextVal: "9007199254740993"},
				},
			},
		},
	}

	for i, ev := range events {
		wire, err := MarshalQueueEvent(ev)
		if err != nil {
			t.Fatalf("MarshalQueueEvent[%d] error: %v", i, err)
		}
		got, err := UnmarshalQueueEvent(wire)
		if err != nil {
			t.Fatalf("UnmarshalQueueEvent[%d] error: %v", i, err)
		}
		if got.Op != ev.Op || got.DB != ev.DB || got.CommitLSN != ev.CommitLSN || got.SchemaVer != ev.SchemaVer {
			t.Fatalf("roundtrip header mismatch[%d]: got=%+v want=%+v", i, got, ev)
		}
		if ev.Op == OpInsert {
			if got.NewCols[1].Kind != ColValue || string(got.NewCols[1].Data) != "" {
				t.Fatalf("empty string col not preserved as ColValue: %+v", got.NewCols[1])
			}
			if got.NewCols[2].Kind != ColNull {
				t.Fatalf("null col not preserved: %+v", got.NewCols[2])
			}
			if !bytes.Equal(got.NewCols[3].Data, []byte{0xde, 0xad, 0xbe, 0xef}) || !got.NewCols[3].Binary {
				t.Fatalf("binary bytea col mismatch: %+v", got.NewCols[3])
			}
		}
		if ev.Op == OpUpdate && got.NewCols[1].Kind != ColUnchangedToast {
			t.Fatalf("UnchangedToast lost in roundtrip")
		}
		if ev.Op == OpDDL && (got.DDL == nil || got.DDL.NewMeta == nil || got.DDL.NewMeta.SchemaVer != 3) {
			t.Fatalf("DDL payload lost in roundtrip: %+v", got.DDL)
		}
		if ev.Op == OpBackfillChunkBarrier && (got.Barrier == nil || len(got.Barrier.ChunkMaxPK) != 2 || got.Barrier.ChunkMaxPK[1].TextVal != "9007199254740993") {
			t.Fatalf("Barrier payload mismatch: %+v", got.Barrier)
		}
	}
}

func TestCompareTypedPKAndStates(t *testing.T) {
	if len(AllWorkerStates) != 8 {
		t.Fatalf("expected 8 worker states, got %d", len(AllWorkerStates))
	}
	if StateStreamingWithBackfill.IsAlertState() || !StateSlotInvalidated.IsAlertState() {
		t.Fatalf("unexpected alert classification")
	}

	// Big int64 beyond float64 precision (2^53+1 vs 2^53+2) + composite tuple
	a := []TypedPKValue{
		{Col: "k1", PGOID: 23, PGType: "int4", TextVal: "9"},
		{Col: "k2", PGOID: 20, PGType: "int8", TextVal: "9007199254740993"},
	}
	b := []TypedPKValue{
		{Col: "k1", PGOID: 23, PGType: "int4", TextVal: "10"},
		{Col: "k2", PGOID: 20, PGType: "int8", TextVal: "9007199254740992"},
	}
	if CompareTypedPK(a, b) >= 0 {
		t.Fatalf("expected a < b lexicographically on integer pk")
	}
	c := []TypedPKValue{
		{Col: "k1", PGOID: 23, PGType: "int4", TextVal: "10"},
		{Col: "k2", PGOID: 20, PGType: "int8", TextVal: "9007199254740994"},
	}
	if CompareTypedPK(b, c) >= 0 {
		t.Fatalf("expected b < c on int64 > 2^53")
	}

	// Numeric exact comparison: 10.20 == 10.2 < 10.21
	n1 := []TypedPKValue{{Col: "amt", PGOID: 1700, PGType: "numeric", TextVal: "10.20"}}
	n2 := []TypedPKValue{{Col: "amt", PGOID: 1700, PGType: "numeric", TextVal: "10.2"}}
	n3 := []TypedPKValue{{Col: "amt", PGOID: 1700, PGType: "numeric", TextVal: "10.21"}}
	if CompareTypedPK(n1, n2) != 0 || CompareTypedPK(n1, n3) >= 0 {
		t.Fatalf("numeric compare failed")
	}
}
