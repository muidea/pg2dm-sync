// Package model defines pg2dm-sync domain types, 8-state isomorphic worker FSM,
// tri-state TOAST columns, typed keyset cursors, and binary protobuf codecs.
package model

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"math/big"
	"strconv"
	"strings"
	"time"
)

// WorkerState represents the single authoritative 8-state DBWorker lifecycle enum
// shared across Pebble persistence, Admin API, and Prometheus metrics (§2.2 / §6.3).
type WorkerState string

const (
	StateNew                   WorkerState = "NEW"
	StateSnapshotCopy          WorkerState = "SNAPSHOT_COPY"
	StateStreamingWithBackfill WorkerState = "STREAMING_WITH_BACKFILL"
	StateStreaming             WorkerState = "STREAMING"
	StatePaused                WorkerState = "PAUSED"
	StateError                 WorkerState = "ERROR"
	StateSlotInvalidated       WorkerState = "SLOT_INVALIDATED"
	StateOrphaned              WorkerState = "ORPHANED"
)

// AllWorkerStates lists all 8 valid DBWorker states in canonical order.
var AllWorkerStates = []WorkerState{
	StateNew,
	StateSnapshotCopy,
	StateStreamingWithBackfill,
	StateStreaming,
	StatePaused,
	StateError,
	StateSlotInvalidated,
	StateOrphaned,
}

// IsAlertState reports whether the state represents an abnormal/paused condition.
func (s WorkerState) IsAlertState() bool {
	return s == StateError || s == StatePaused || s == StateSlotInvalidated
}

// ColKind preserves PostgreSQL pgoutput tri-state column semantics (§3.3).
type ColKind uint8

const (
	ColNull           ColKind = 0 // Explicit NULL ('n')
	ColValue          ColKind = 1 // Present value ('t' or 'b'), including empty string ""
	ColUnchangedToast ColKind = 2 // Unchanged TOASTed value ('u')
)

// ColValueData holds a decoded column payload in an event tuple.
type ColValueData struct {
	Name   string  `json:"name"`
	Kind   ColKind `json:"kind"`
	Data   []byte  `json:"data,omitempty"`
	Binary bool    `json:"binary,omitempty"`
}

// EventOp identifies the operation kind stored inside the unified Pebble queue (§3.4).
type EventOp uint8

const (
	OpInsert               EventOp = 1
	OpUpdate               EventOp = 2
	OpDelete               EventOp = 3
	OpTruncate             EventOp = 4
	OpDDL                  EventOp = 5
	OpBackfillChunkBarrier EventOp = 6
)

// String returns a human-readable op label used in metrics and logs.
func (op EventOp) String() string {
	switch op {
	case OpInsert:
		return "insert"
	case OpUpdate:
		return "update"
	case OpDelete:
		return "delete"
	case OpTruncate:
		return "truncate"
	case OpDDL:
		return "ddl"
	case OpBackfillChunkBarrier:
		return "barrier"
	default:
		return fmt.Sprintf("unknown(%d)", op)
	}
}

// TypedPKValue stores a primary/unique key column value together with PG type metadata
// so JSON persistence in Pebble never loses int64/numeric/timestamptz precision (§3.2).
type TypedPKValue struct {
	Col     string `json:"col"`
	PGOID   uint32 `json:"pg_oid"`
	PGType  string `json:"pg_type"`
	TextVal string `json:"text_val"`
}

// ColumnMeta captures PG column metadata paired with the resolved DM8 column definition.
type ColumnMeta struct {
	AttNum      int16  `json:"attnum"`
	Name        string `json:"name"`
	PGOID       uint32 `json:"pg_oid"`
	PGType      string `json:"pg_type"`
	TypeMod     int32  `json:"type_mod"`
	CharMaxLen  int    `json:"char_max_len,omitempty"`
	Precision   int    `json:"precision,omitempty"`
	Scale       int    `json:"scale,omitempty"`
	DMType      string `json:"dm_type"`
	Nullable    bool   `json:"nullable"`
	IsPK        bool   `json:"is_pk"`
	IsLOB       bool   `json:"is_lob"`
	IsGenerated bool   `json:"is_generated,omitempty"`
}

// IndexMeta captures a secondary index definition discovered on PostgreSQL.
type IndexMeta struct {
	Name       string   `json:"name"`
	Columns    []string `json:"columns"`
	Unique     bool     `json:"unique"`
	Method     string   `json:"method"`      // e.g. btree, gin, gist, brin
	Predicate  string   `json:"predicate"`   // non-empty for partial indexes
	Expression bool     `json:"expression"`  // true if index uses expressions
	Compatible bool     `json:"compatible"`  // true if safely executable on DM8
	SkipReason string   `json:"skip_reason,omitempty"`
}

// TableMeta is the versioned relation metadata stored in meta/{db}/rel/{oid_be32}/{ver_be32}.
type TableMeta struct {
	TableOID           uint32       `json:"table_oid"`
	SchemaVer          uint32       `json:"schema_ver"`
	Schema             string       `json:"schema"`
	Table              string       `json:"table"`
	DMSchema           string       `json:"dm_schema"`
	DMTable            string       `json:"dm_table"`
	Cols               []ColumnMeta `json:"cols"`
	PKs                []string     `json:"pks"`
	UniqueFallbackCols []string     `json:"unique_fallback_cols,omitempty"`
	ReplicaIdentity    string       `json:"replica_identity"` // d=default, f=full, n=nothing, i=index
	HasLOB             bool         `json:"has_lob"`
	DeferredIndexes    []IndexMeta  `json:"deferred_indexes,omitempty"`
}

// BackfillKeyCols returns PK columns if present, else the shortest UNIQUE NOT NULL key.
func (m *TableMeta) BackfillKeyCols() []string {
	if len(m.PKs) > 0 {
		return m.PKs
	}
	return m.UniqueFallbackCols
}

// ColByName returns column metadata by PG column name.
func (m *TableMeta) ColByName(name string) (ColumnMeta, bool) {
	for _, c := range m.Cols {
		if c.Name == name {
			return c, true
		}
	}
	return ColumnMeta{}, false
}

// DDLEventPayload carries queued schema evolution SQLs and the target TableMeta version.
type DDLEventPayload struct {
	Action  string     `json:"action"` // CREATE_TABLE | ADD_COLUMN | MODIFY_COLUMN | TRUNCATE_RESET
	SQLs    []string   `json:"sqls"`
	NewMeta *TableMeta `json:"new_meta,omitempty"`
}

// BarrierPayload marks an exact LSN position where a watermark backfill chunk splices into WAL.
type BarrierPayload struct {
	ChunkID    uint64         `json:"chunk_id"`
	Table      string         `json:"table"`
	ChunkMaxPK []TypedPKValue `json:"chunk_max_pk,omitempty"`
	RowCount   int            `json:"row_count"`
}

// QueueEvent is the unified record encoded in q/{db}/, tx_tmp/{db}/, and bf_chunk/{db}/.
type QueueEvent struct {
	Op                 EventOp         `json:"op"`
	DB                 string          `json:"db"`
	TableOID           uint32          `json:"table_oid"`
	SchemaVer          uint32          `json:"schema_ver"`
	Schema             string          `json:"schema"`
	Table              string          `json:"table"`
	XID                uint32          `json:"xid,omitempty"`
	CommitLSN          uint64          `json:"commit_lsn"`
	TxEndLSN           uint64          `json:"tx_end_lsn,omitempty"`
	CommitTimeUnixNano int64           `json:"commit_time_unix_nano,omitempty"`
	NewCols            []ColValueData  `json:"new_cols,omitempty"`
	OldCols            []ColValueData  `json:"old_cols,omitempty"`
	DDL                *DDLEventPayload `json:"ddl,omitempty"`
	Barrier            *BarrierPayload `json:"barrier,omitempty"`
}

// DBState persists per-database FSM status, normalized slot name, and dual LSN watermarks.
type DBState struct {
	DB           string      `json:"db"`
	Status       WorkerState `json:"status"`
	SlotName     string      `json:"slot_name"`
	ConfirmedLSN uint64      `json:"confirmed_lsn"`
	AppliedLSN   uint64      `json:"applied_lsn"`
	LastError    string      `json:"last_error,omitempty"`
	UpdatedAt    time.Time   `json:"updated_at"`
}

// BackfillTableState tracks per-table keyset watermark progress and deferred index state.
type BackfillTableState struct {
	Table           string         `json:"table"`
	Mode            string         `json:"mode"`
	PKCols          []string       `json:"pk_cols"`
	LastPK          []TypedPKValue `json:"last_pk,omitempty"`
	DoneChunks      uint64         `json:"done_chunks"`
	DoneRows        int64          `json:"done_rows"`
	EstTotalRows    int64          `json:"est_total_rows"`
	Done            bool           `json:"done"`
	DeferredIndexes []IndexMeta    `json:"deferred_indexes,omitempty"`
	IndexesBuilt    bool           `json:"indexes_built"`
	UpdatedAt       time.Time      `json:"updated_at"`
}

// DLQEntry stores an unrecoverable apply event for operator inspection, replay, or deletion.
type DLQEntry struct {
	Key        string      `json:"key"`
	DB         string      `json:"db"`
	Event      QueueEvent  `json:"event"`
	Error      string      `json:"error"`
	RetryCount int         `json:"retry_count"`
	FailedAt   time.Time   `json:"failed_at"`
}

// CompareTypedPK compares two typed primary key tuples lexicographically (-1, 0, +1).
func CompareTypedPK(a, b []TypedPKValue) int {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	for i := 0; i < n; i++ {
		if c := compareSingleTypedPK(a[i], b[i]); c != 0 {
			return c
		}
	}
	switch {
	case len(a) < len(b):
		return -1
	case len(a) > len(b):
		return 1
	default:
		return 0
	}
}

func compareSingleTypedPK(a, b TypedPKValue) int {
	pgType := strings.ToLower(a.PGType)
	switch {
	case a.PGOID == 21 || a.PGOID == 23 || a.PGOID == 20 || a.PGOID == 26 ||
		pgType == "int2" || pgType == "int4" || pgType == "int8" || pgType == "smallint" || pgType == "integer" || pgType == "bigint" || pgType == "oid":
		va, errA := strconv.ParseInt(a.TextVal, 10, 64)
		vb, errB := strconv.ParseInt(b.TextVal, 10, 64)
		if errA == nil && errB == nil {
			switch {
			case va < vb:
				return -1
			case va > vb:
				return 1
			default:
				return 0
			}
		}
	case a.PGOID == 1700 || pgType == "numeric" || pgType == "decimal":
		ra, okA := new(big.Rat).SetString(a.TextVal)
		rb, okB := new(big.Rat).SetString(b.TextVal)
		if okA && okB {
			return ra.Cmp(rb)
		}
	case a.PGOID == 700 || a.PGOID == 701 || pgType == "float4" || pgType == "float8" || pgType == "real" || pgType == "double precision":
		fa, errA := strconv.ParseFloat(a.TextVal, 64)
		fb, errB := strconv.ParseFloat(b.TextVal, 64)
		if errA == nil && errB == nil {
			switch {
			case fa < fb:
				return -1
			case fa > fb:
				return 1
			default:
				return 0
			}
		}
	case a.PGOID == 17 || pgType == "bytea":
		ba := decodePGHexBytes(a.TextVal)
		bb := decodePGHexBytes(b.TextVal)
		return bytes.Compare(ba, bb)
	case a.PGOID == 2950 || pgType == "uuid":
		return strings.Compare(strings.ToLower(a.TextVal), strings.ToLower(b.TextVal))
	case a.PGOID == 1184 || a.PGOID == 1114 || strings.HasPrefix(pgType, "timestamp"):
		ta, okA := parsePGTime(a.TextVal)
		tb, okB := parsePGTime(b.TextVal)
		if okA && okB {
			if ta.Before(tb) {
				return -1
			}
			if ta.After(tb) {
				return 1
			}
			return 0
		}
	}
	return strings.Compare(a.TextVal, b.TextVal)
}

func decodePGHexBytes(v string) []byte {
	if strings.HasPrefix(v, `\x`) || strings.HasPrefix(v, `\X`) {
		if raw, err := hex.DecodeString(v[2:]); err == nil {
			return raw
		}
	}
	return []byte(v)
}

var pgTimeLayouts = []string{
	time.RFC3339Nano,
	"2006-01-02 15:04:05.999999999Z07:00",
	"2006-01-02 15:04:05.999999999-07",
	"2006-01-02 15:04:05.999999999+00",
	"2006-01-02 15:04:05.999999999",
	"2006-01-02 15:04:05Z07:00",
	"2006-01-02 15:04:05-07",
	"2006-01-02 15:04:05",
}

func parsePGTime(v string) (time.Time, bool) {
	for _, layout := range pgTimeLayouts {
		if t, err := time.Parse(layout, v); err == nil {
			return t.UTC(), true
		}
	}
	return time.Time{}, false
}

// EstimateEventBytes approximates decoded memory footprint for spill budgeting (§3.3).
func EstimateEventBytes(ev *QueueEvent) int64 {
	if ev == nil {
		return 0
	}
	total := int64(96 + len(ev.DB) + len(ev.Schema) + len(ev.Table))
	for _, c := range ev.NewCols {
		total += int64(24 + len(c.Name) + len(c.Data))
	}
	for _, c := range ev.OldCols {
		total += int64(24 + len(c.Name) + len(c.Data))
	}
	return total
}
