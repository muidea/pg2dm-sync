package model

import (
	"encoding/json"
	"fmt"

	"google.golang.org/protobuf/encoding/protowire"
)

// Protobuf wire field numbers for QueueEvent (§3.4).
const (
	fnEvOp                 protowire.Number = 1
	fnEvDB                 protowire.Number = 2
	fnEvTableOID           protowire.Number = 3
	fnEvSchemaVer          protowire.Number = 4
	fnEvSchema             protowire.Number = 5
	fnEvTable              protowire.Number = 6
	fnEvXID                protowire.Number = 7
	fnEvCommitLSN          protowire.Number = 8
	fnEvTxEndLSN           protowire.Number = 9
	fnEvCommitTimeUnixNano protowire.Number = 10
	fnEvNewCols            protowire.Number = 11
	fnEvOldCols            protowire.Number = 12
	fnEvDDLJSON            protowire.Number = 13
	fnEvBarrier            protowire.Number = 14
)

const (
	fnColName   protowire.Number = 1
	fnColKind   protowire.Number = 2
	fnColData   protowire.Number = 3
	fnColBinary protowire.Number = 4
)

const (
	fnBarChunkID    protowire.Number = 1
	fnBarTable      protowire.Number = 2
	fnBarChunkMaxPK protowire.Number = 3
	fnBarRowCount   protowire.Number = 4
)

const (
	fnPKCol     protowire.Number = 1
	fnPKPGOID   protowire.Number = 2
	fnPKPGType  protowire.Number = 3
	fnPKTextVal protowire.Number = 4
)

// MarshalQueueEvent encodes a QueueEvent in standard Protobuf wire format without protoc.
func MarshalQueueEvent(ev *QueueEvent) ([]byte, error) {
	if ev == nil {
		return nil, fmt.Errorf("nil QueueEvent")
	}
	var b []byte
	b = appendVarintField(b, fnEvOp, uint64(ev.Op))
	b = appendStringField(b, fnEvDB, ev.DB)
	b = appendVarintField(b, fnEvTableOID, uint64(ev.TableOID))
	b = appendVarintField(b, fnEvSchemaVer, uint64(ev.SchemaVer))
	b = appendStringField(b, fnEvSchema, ev.Schema)
	b = appendStringField(b, fnEvTable, ev.Table)
	b = appendVarintField(b, fnEvXID, uint64(ev.XID))
	b = appendVarintField(b, fnEvCommitLSN, ev.CommitLSN)
	b = appendVarintField(b, fnEvTxEndLSN, ev.TxEndLSN)
	if ev.CommitTimeUnixNano != 0 {
		b = appendVarintField(b, fnEvCommitTimeUnixNano, uint64(ev.CommitTimeUnixNano))
	}
	for i := range ev.NewCols {
		sub := marshalColValue(&ev.NewCols[i])
		b = appendBytesField(b, fnEvNewCols, sub)
	}
	for i := range ev.OldCols {
		sub := marshalColValue(&ev.OldCols[i])
		b = appendBytesField(b, fnEvOldCols, sub)
	}
	if ev.DDL != nil {
		raw, err := json.Marshal(ev.DDL)
		if err != nil {
			return nil, fmt.Errorf("marshal ddl payload: %w", err)
		}
		b = appendBytesField(b, fnEvDDLJSON, raw)
	}
	if ev.Barrier != nil {
		b = appendBytesField(b, fnEvBarrier, marshalBarrier(ev.Barrier))
	}
	return b, nil
}

// UnmarshalQueueEvent decodes a Protobuf wire-formatted QueueEvent.
func UnmarshalQueueEvent(src []byte) (*QueueEvent, error) {
	ev := &QueueEvent{}
	for len(src) > 0 {
		num, typ, n := protowire.ConsumeTag(src)
		if n < 0 {
			return nil, protowire.ParseError(n)
		}
		src = src[n:]
		switch num {
		case fnEvOp:
			v, m, err := consumeVarint(typ, src)
			if err != nil {
				return nil, err
			}
			ev.Op = EventOp(v)
			src = src[m:]
		case fnEvDB:
			s, m, err := consumeBytes(typ, src)
			if err != nil {
				return nil, err
			}
			ev.DB = string(s)
			src = src[m:]
		case fnEvTableOID:
			v, m, err := consumeVarint(typ, src)
			if err != nil {
				return nil, err
			}
			ev.TableOID = uint32(v)
			src = src[m:]
		case fnEvSchemaVer:
			v, m, err := consumeVarint(typ, src)
			if err != nil {
				return nil, err
			}
			ev.SchemaVer = uint32(v)
			src = src[m:]
		case fnEvSchema:
			s, m, err := consumeBytes(typ, src)
			if err != nil {
				return nil, err
			}
			ev.Schema = string(s)
			src = src[m:]
		case fnEvTable:
			s, m, err := consumeBytes(typ, src)
			if err != nil {
				return nil, err
			}
			ev.Table = string(s)
			src = src[m:]
		case fnEvXID:
			v, m, err := consumeVarint(typ, src)
			if err != nil {
				return nil, err
			}
			ev.XID = uint32(v)
			src = src[m:]
		case fnEvCommitLSN:
			v, m, err := consumeVarint(typ, src)
			if err != nil {
				return nil, err
			}
			ev.CommitLSN = v
			src = src[m:]
		case fnEvTxEndLSN:
			v, m, err := consumeVarint(typ, src)
			if err != nil {
				return nil, err
			}
			ev.TxEndLSN = v
			src = src[m:]
		case fnEvCommitTimeUnixNano:
			v, m, err := consumeVarint(typ, src)
			if err != nil {
				return nil, err
			}
			ev.CommitTimeUnixNano = int64(v)
			src = src[m:]
		case fnEvNewCols:
			raw, m, err := consumeBytes(typ, src)
			if err != nil {
				return nil, err
			}
			col, err := unmarshalColValue(raw)
			if err != nil {
				return nil, err
			}
			ev.NewCols = append(ev.NewCols, col)
			src = src[m:]
		case fnEvOldCols:
			raw, m, err := consumeBytes(typ, src)
			if err != nil {
				return nil, err
			}
			col, err := unmarshalColValue(raw)
			if err != nil {
				return nil, err
			}
			ev.OldCols = append(ev.OldCols, col)
			src = src[m:]
		case fnEvDDLJSON:
			raw, m, err := consumeBytes(typ, src)
			if err != nil {
				return nil, err
			}
			var ddl DDLEventPayload
			if err := json.Unmarshal(raw, &ddl); err != nil {
				return nil, fmt.Errorf("unmarshal ddl payload: %w", err)
			}
			ev.DDL = &ddl
			src = src[m:]
		case fnEvBarrier:
			raw, m, err := consumeBytes(typ, src)
			if err != nil {
				return nil, err
			}
			bar, err := unmarshalBarrier(raw)
			if err != nil {
				return nil, err
			}
			ev.Barrier = bar
			src = src[m:]
		default:
			m := protowire.ConsumeFieldValue(num, typ, src)
			if m < 0 {
				return nil, protowire.ParseError(m)
			}
			src = src[m:]
		}
	}
	return ev, nil
}

func marshalColValue(c *ColValueData) []byte {
	var b []byte
	b = appendStringField(b, fnColName, c.Name)
	b = appendVarintField(b, fnColKind, uint64(c.Kind))
	if c.Kind == ColValue {
		// Always encode Data field when Kind == ColValue, even if empty string/slice.
		b = appendBytesField(b, fnColData, c.Data)
	}
	if c.Binary {
		b = appendVarintField(b, fnColBinary, 1)
	}
	return b
}

func unmarshalColValue(src []byte) (ColValueData, error) {
	var c ColValueData
	for len(src) > 0 {
		num, typ, n := protowire.ConsumeTag(src)
		if n < 0 {
			return c, protowire.ParseError(n)
		}
		src = src[n:]
		switch num {
		case fnColName:
			s, m, err := consumeBytes(typ, src)
			if err != nil {
				return c, err
			}
			c.Name = string(s)
			src = src[m:]
		case fnColKind:
			v, m, err := consumeVarint(typ, src)
			if err != nil {
				return c, err
			}
			c.Kind = ColKind(v)
			src = src[m:]
		case fnColData:
			raw, m, err := consumeBytes(typ, src)
			if err != nil {
				return c, err
			}
			c.Data = append([]byte(nil), raw...)
			src = src[m:]
		case fnColBinary:
			v, m, err := consumeVarint(typ, src)
			if err != nil {
				return c, err
			}
			c.Binary = v != 0
			src = src[m:]
		default:
			m := protowire.ConsumeFieldValue(num, typ, src)
			if m < 0 {
				return c, protowire.ParseError(m)
			}
			src = src[m:]
		}
	}
	if c.Kind == ColValue && c.Data == nil {
		c.Data = []byte{}
	}
	return c, nil
}

func marshalBarrier(bar *BarrierPayload) []byte {
	var b []byte
	b = appendVarintField(b, fnBarChunkID, bar.ChunkID)
	b = appendStringField(b, fnBarTable, bar.Table)
	for i := range bar.ChunkMaxPK {
		b = appendBytesField(b, fnBarChunkMaxPK, marshalTypedPK(&bar.ChunkMaxPK[i]))
	}
	b = appendVarintField(b, fnBarRowCount, uint64(bar.RowCount))
	return b
}

func unmarshalBarrier(src []byte) (*BarrierPayload, error) {
	bar := &BarrierPayload{}
	for len(src) > 0 {
		num, typ, n := protowire.ConsumeTag(src)
		if n < 0 {
			return nil, protowire.ParseError(n)
		}
		src = src[n:]
		switch num {
		case fnBarChunkID:
			v, m, err := consumeVarint(typ, src)
			if err != nil {
				return nil, err
			}
			bar.ChunkID = v
			src = src[m:]
		case fnBarTable:
			raw, m, err := consumeBytes(typ, src)
			if err != nil {
				return nil, err
			}
			bar.Table = string(raw)
			src = src[m:]
		case fnBarChunkMaxPK:
			raw, m, err := consumeBytes(typ, src)
			if err != nil {
				return nil, err
			}
			pk, err := unmarshalTypedPK(raw)
			if err != nil {
				return nil, err
			}
			bar.ChunkMaxPK = append(bar.ChunkMaxPK, pk)
			src = src[m:]
		case fnBarRowCount:
			v, m, err := consumeVarint(typ, src)
			if err != nil {
				return nil, err
			}
			bar.RowCount = int(v)
			src = src[m:]
		default:
			m := protowire.ConsumeFieldValue(num, typ, src)
			if m < 0 {
				return nil, protowire.ParseError(m)
			}
			src = src[m:]
		}
	}
	return bar, nil
}

func marshalTypedPK(pk *TypedPKValue) []byte {
	var b []byte
	b = appendStringField(b, fnPKCol, pk.Col)
	b = appendVarintField(b, fnPKPGOID, uint64(pk.PGOID))
	b = appendStringField(b, fnPKPGType, pk.PGType)
	b = appendStringField(b, fnPKTextVal, pk.TextVal)
	return b
}

func unmarshalTypedPK(src []byte) (TypedPKValue, error) {
	var pk TypedPKValue
	for len(src) > 0 {
		num, typ, n := protowire.ConsumeTag(src)
		if n < 0 {
			return pk, protowire.ParseError(n)
		}
		src = src[n:]
		switch num {
		case fnPKCol:
			raw, m, err := consumeBytes(typ, src)
			if err != nil {
				return pk, err
			}
			pk.Col = string(raw)
			src = src[m:]
		case fnPKPGOID:
			v, m, err := consumeVarint(typ, src)
			if err != nil {
				return pk, err
			}
			pk.PGOID = uint32(v)
			src = src[m:]
		case fnPKPGType:
			raw, m, err := consumeBytes(typ, src)
			if err != nil {
				return pk, err
			}
			pk.PGType = string(raw)
			src = src[m:]
		case fnPKTextVal:
			raw, m, err := consumeBytes(typ, src)
			if err != nil {
				return pk, err
			}
			pk.TextVal = string(raw)
			src = src[m:]
		default:
			m := protowire.ConsumeFieldValue(num, typ, src)
			if m < 0 {
				return pk, protowire.ParseError(m)
			}
			src = src[m:]
		}
	}
	return pk, nil
}

func appendVarintField(b []byte, num protowire.Number, v uint64) []byte {
	if v == 0 {
		return b
	}
	b = protowire.AppendTag(b, num, protowire.VarintType)
	return protowire.AppendVarint(b, v)
}

func appendStringField(b []byte, num protowire.Number, s string) []byte {
	if s == "" {
		return b
	}
	b = protowire.AppendTag(b, num, protowire.BytesType)
	return protowire.AppendString(b, s)
}

func appendBytesField(b []byte, num protowire.Number, v []byte) []byte {
	b = protowire.AppendTag(b, num, protowire.BytesType)
	return protowire.AppendBytes(b, v)
}

func consumeVarint(typ protowire.Type, src []byte) (uint64, int, error) {
	if typ != protowire.VarintType {
		return 0, 0, fmt.Errorf("unexpected wire type %d for varint", typ)
	}
	v, m := protowire.ConsumeVarint(src)
	if m < 0 {
		return 0, 0, protowire.ParseError(m)
	}
	return v, m, nil
}

func consumeBytes(typ protowire.Type, src []byte) ([]byte, int, error) {
	if typ != protowire.BytesType {
		return nil, 0, fmt.Errorf("unexpected wire type %d for bytes", typ)
	}
	v, m := protowire.ConsumeBytes(src)
	if m < 0 {
		return nil, 0, protowire.ParseError(m)
	}
	return v, m, nil
}
