// Package cdc implements pgoutput logical decoding with tri-state TOAST preservation,
// dual-threshold large transaction spilling, inline watermark barrier splicing, and heartbeat control.
package cdc

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/jackc/pglogrepl"

	"github.com/muidea/pg2dm-sync/internal/model"
)

// SignalAction represents a parsed control message from _pg2dm_signal.
type SignalAction struct {
	Type       string               `json:"type"` // OPEN_WINDOW | CLOSE_WINDOW | ABORT_WINDOW
	Table      string               `json:"table"`
	ChunkID    uint64               `json:"chunk_id"`
	ChunkMaxPK []model.TypedPKValue `json:"chunk_max_pk,omitempty"`
}

// DecodeTupleCols converts pgoutput TupleData into tri-state model.ColValueData slices,
// skipping generated columns and decoding PG hex bytea payloads (§3.3 / §4.2).
func DecodeTupleCols(rel *pglogrepl.RelationMessage, meta *model.TableMeta, tuple *pglogrepl.TupleData) ([]model.ColValueData, error) {
	if tuple == nil {
		return nil, nil
	}
	if rel != nil && len(tuple.Columns) != len(rel.Columns) {
		return nil, fmt.Errorf("tuple column count %d != relation column count %d", len(tuple.Columns), len(rel.Columns))
	}

	out := make([]model.ColValueData, 0, len(tuple.Columns))
	for i, tc := range tuple.Columns {
		var colName, pgType string
		var pgOID uint32
		var isGen bool
		if rel != nil {
			rc := rel.Columns[i]
			colName = rc.Name
			pgOID = rc.DataType
			if meta != nil {
				if cm, ok := meta.ColByName(rc.Name); ok {
					isGen = cm.IsGenerated
					pgType = cm.PGType
					if pgOID == 0 {
						pgOID = cm.PGOID
					}
				}
			}
		} else if meta != nil && i < len(meta.Cols) {
			colName = meta.Cols[i].Name
			isGen = meta.Cols[i].IsGenerated
			pgType = meta.Cols[i].PGType
			pgOID = meta.Cols[i].PGOID
		}
		if isGen {
			continue
		}

		var cv model.ColValueData
		cv.Name = colName
		switch tc.DataType {
		case 'n':
			cv.Kind = model.ColNull
		case 'u':
			cv.Kind = model.ColUnchangedToast
		case 'b':
			cv.Kind = model.ColValue
			cv.Binary = true
			cv.Data = append([]byte(nil), tc.Data...)
		case 't':
			cv.Kind = model.ColValue
			if strings.EqualFold(pgType, "bytea") || pgOID == 17 {
				raw, err := DecodePGByteaText(tc.Data)
				if err != nil {
					return nil, fmt.Errorf("decode bytea column %s: %w", colName, err)
				}
				cv.Data = raw
				cv.Binary = true
			} else {
				cv.Data = append([]byte(nil), tc.Data...)
			}
		default:
			return nil, fmt.Errorf("unknown tuple column data type %q on column %s", tc.DataType, colName)
		}
		out = append(out, cv)
	}
	return out, nil
}

// DecodePGByteaText converts PostgreSQL hex bytea text (\x...) into raw bytes.
func DecodePGByteaText(src []byte) ([]byte, error) {
	if len(src) >= 2 && src[0] == '\\' && (src[1] == 'x' || src[1] == 'X') {
		return hex.DecodeString(string(src[2:]))
	}
	return append([]byte(nil), src...), nil
}

// ParseSignalAction extracts a watermark SignalAction from decoded _pg2dm_signal columns.
func ParseSignalAction(cols []model.ColValueData) (*SignalAction, error) {
	var sigType, sigData string
	for _, c := range cols {
		if c.Kind != model.ColValue {
			continue
		}
		switch c.Name {
		case "type":
			sigType = string(c.Data)
		case "data":
			sigData = string(c.Data)
		}
	}
	if sigType == "" {
		return nil, fmt.Errorf("signal row missing type column")
	}
	var act SignalAction
	if sigData != "" {
		if err := json.Unmarshal([]byte(sigData), &act); err != nil {
			return nil, fmt.Errorf("unmarshal signal data: %w", err)
		}
	}
	act.Type = strings.ToUpper(strings.TrimSpace(act.Type))
	if act.Type == "" {
		act.Type = strings.ToUpper(strings.TrimSpace(sigType))
	}
	return &act, nil
}
