// Package applier is the single authoritative target-writer for DM8 (§2.2 / §3.5).
// It consumes Pebble queue records <= confirmed_lsn, coalesces per-PK operations with
// strict TOAST inheritance, drives DM8 batch binding/CAST MERGE/ROWID+DBMS_LOB.COMPARE,
// and atomically acknowledges committed ranges alongside watermark backfill progress.
package applier

import (
	"encoding/hex"
	"fmt"
	"strings"

	"github.com/muidea/pg2dm-sync/internal/model"
)

// StepKind enumerates coalesced execution operations inside DM Applier.
type StepKind uint8

const (
	StepUpsert        StepKind = 1 // Full-row MERGE (or batch INSERT fallback)
	StepUpdatePartial StepKind = 2 // UPDATE setting only non-UnchangedToast cols (with 0-row fallback)
	StepUpdatePKInPlace StepKind = 3 // UPDATE changing PK when UnchangedToast is present (§3.5)
	StepDeleteKeyed   StepKind = 4 // Keyed DELETE
	StepInsertKeyless StepKind = 5
	StepUpdateKeyless StepKind = 6
	StepDeleteKeyless StepKind = 7
	StepTruncate      StepKind = 8
	StepDDL           StepKind = 9
	StepBarrier       StepKind = 10
)

// ApplyStep is a single execution unit produced by CoalesceRecords.
type ApplyStep struct {
	Kind      StepKind
	DB        string
	TableOID  uint32
	SchemaVer uint32
	Schema    string
	Table     string
	NewCols   []model.ColValueData
	OldCols   []model.ColValueData
	KeyCols   []string
	OldPK     []model.TypedPKValue
	NewPK     []model.TypedPKValue
	SourceEv  *model.QueueEvent
}

// StepGroup is a contiguous list of steps ending at a barrier or batch end.
type StepGroup struct {
	Steps      []ApplyStep
	BarrierEv  *model.QueueEvent // non-nil when this group ends with a hard barrier (OpDDL/OpTruncate/OpBackfillChunkBarrier)
}

// MetaLookup fetches versioned TableMeta for an event's (TableOID, SchemaVer).
type MetaLookup func(tableOID, schemaVer uint32) (*model.TableMeta, error)

// CoalesceEvents converts ordered queue events into barrier-delimited execution groups (§3.5).
// DML segments and hard barriers (OpDDL/OpTruncate/OpBackfillChunkBarrier) are emitted as separate groups
// so DML retries or DLQ handling stay isolated from barrier execution and acknowledgment.
func CoalesceEvents(events []*model.QueueEvent, preserveTxOrder bool, lookup MetaLookup) ([]StepGroup, error) {
	var groups []StepGroup
	var segment []*model.QueueEvent

	flushSegment := func(barrier *model.QueueEvent) error {
		if len(segment) > 0 {
			var steps []ApplyStep
			var err error
			if preserveTxOrder {
				steps, err = buildSequentialSteps(segment, lookup)
			} else {
				steps, err = buildCoalescedSteps(segment, lookup)
			}
			if err != nil {
				return err
			}
			if len(steps) > 0 {
				groups = append(groups, StepGroup{Steps: steps})
			}
			segment = nil
		}
		if barrier != nil {
			groups = append(groups, StepGroup{BarrierEv: barrier})
		}
		return nil
	}

	for _, ev := range events {
		switch ev.Op {
		case model.OpDDL, model.OpTruncate, model.OpBackfillChunkBarrier:
			if err := flushSegment(ev); err != nil {
				return nil, err
			}
		default:
			segment = append(segment, ev)
		}
	}
	if err := flushSegment(nil); err != nil {
		return nil, err
	}
	return groups, nil
}

func buildSequentialSteps(events []*model.QueueEvent, lookup MetaLookup) ([]ApplyStep, error) {
	var out []ApplyStep
	for _, ev := range events {
		meta, err := lookup(ev.TableOID, ev.SchemaVer)
		if err != nil {
			return nil, err
		}
		steps, err := expandEventToSteps(ev, meta)
		if err != nil {
			return nil, err
		}
		out = append(out, steps...)
	}
	return out, nil
}

func expandEventToSteps(ev *model.QueueEvent, meta *model.TableMeta) ([]ApplyStep, error) {
	keyCols := meta.BackfillKeyCols()
	if len(keyCols) == 0 {
		switch ev.Op {
		case model.OpInsert:
			return []ApplyStep{{Kind: StepInsertKeyless, DB: ev.DB, TableOID: ev.TableOID, SchemaVer: ev.SchemaVer, Schema: ev.Schema, Table: ev.Table, NewCols: ev.NewCols, SourceEv: ev}}, nil
		case model.OpUpdate:
			return []ApplyStep{{Kind: StepUpdateKeyless, DB: ev.DB, TableOID: ev.TableOID, SchemaVer: ev.SchemaVer, Schema: ev.Schema, Table: ev.Table, NewCols: ev.NewCols, OldCols: ev.OldCols, SourceEv: ev}}, nil
		case model.OpDelete:
			return []ApplyStep{{Kind: StepDeleteKeyless, DB: ev.DB, TableOID: ev.TableOID, SchemaVer: ev.SchemaVer, Schema: ev.Schema, Table: ev.Table, OldCols: ev.OldCols, SourceEv: ev}}, nil
		default:
			return nil, fmt.Errorf("unexpected op %v in DML segment", ev.Op)
		}
	}

	switch ev.Op {
	case model.OpInsert:
		pk, err := ExtractTypedPK(meta, keyCols, ev.NewCols)
		if err != nil {
			return nil, err
		}
		return []ApplyStep{{
			Kind: StepUpsert, DB: ev.DB, TableOID: ev.TableOID, SchemaVer: ev.SchemaVer, Schema: ev.Schema, Table: ev.Table,
			NewCols: ev.NewCols, KeyCols: keyCols, NewPK: pk, SourceEv: ev,
		}}, nil
	case model.OpDelete:
		pk, err := ExtractTypedPK(meta, keyCols, ev.OldCols)
		if err != nil {
			return nil, err
		}
		return []ApplyStep{{
			Kind: StepDeleteKeyed, DB: ev.DB, TableOID: ev.TableOID, SchemaVer: ev.SchemaVer, Schema: ev.Schema, Table: ev.Table,
			KeyCols: keyCols, OldPK: pk, SourceEv: ev,
		}}, nil
	case model.OpUpdate:
		newPK, err := ExtractTypedPK(meta, keyCols, ev.NewCols)
		if err != nil {
			return nil, err
		}
		oldPK := newPK
		if len(ev.OldCols) > 0 {
			if extracted, err := ExtractTypedPK(meta, keyCols, ev.OldCols); err == nil {
				oldPK = extracted
			}
		}
		hasUnchanged := HasUnchangedToast(ev.NewCols)
		if model.CompareTypedPK(oldPK, newPK) != 0 {
			if hasUnchanged {
				return []ApplyStep{{
					Kind: StepUpdatePKInPlace, DB: ev.DB, TableOID: ev.TableOID, SchemaVer: ev.SchemaVer, Schema: ev.Schema, Table: ev.Table,
					NewCols: ev.NewCols, KeyCols: keyCols, OldPK: oldPK, NewPK: newPK, SourceEv: ev,
				}}, nil
			}
			return []ApplyStep{
				{
					Kind: StepDeleteKeyed, DB: ev.DB, TableOID: ev.TableOID, SchemaVer: ev.SchemaVer, Schema: ev.Schema, Table: ev.Table,
					KeyCols: keyCols, OldPK: oldPK, SourceEv: ev,
				},
				{
					Kind: StepUpsert, DB: ev.DB, TableOID: ev.TableOID, SchemaVer: ev.SchemaVer, Schema: ev.Schema, Table: ev.Table,
					NewCols: ev.NewCols, KeyCols: keyCols, NewPK: newPK, SourceEv: ev,
				},
			}, nil
		}
		if hasUnchanged {
			return []ApplyStep{{
				Kind: StepUpdatePartial, DB: ev.DB, TableOID: ev.TableOID, SchemaVer: ev.SchemaVer, Schema: ev.Schema, Table: ev.Table,
				NewCols: ev.NewCols, KeyCols: keyCols, NewPK: newPK, SourceEv: ev,
			}}, nil
		}
		return []ApplyStep{{
			Kind: StepUpsert, DB: ev.DB, TableOID: ev.TableOID, SchemaVer: ev.SchemaVer, Schema: ev.Schema, Table: ev.Table,
			NewCols: ev.NewCols, KeyCols: keyCols, NewPK: newPK, SourceEv: ev,
		}}, nil
	default:
		return nil, fmt.Errorf("unexpected op %v in DML segment", ev.Op)
	}
}

type tableAccumulator struct {
	order   []string
	pending map[string]*ApplyStep
}

func buildCoalescedSteps(events []*model.QueueEvent, lookup MetaLookup) ([]ApplyStep, error) {
	var out []ApplyStep
	accMap := make(map[string]*tableAccumulator)

	flushTable := func(tblKey string) {
		acc, ok := accMap[tblKey]
		if !ok || len(acc.order) == 0 {
			return
		}
		for _, k := range acc.order {
			if st, exists := acc.pending[k]; exists {
				out = append(out, *st)
			}
		}
		acc.order = nil
		acc.pending = make(map[string]*ApplyStep)
	}

	getAcc := func(tblKey string) *tableAccumulator {
		acc, ok := accMap[tblKey]
		if !ok {
			acc = &tableAccumulator{pending: make(map[string]*ApplyStep)}
			accMap[tblKey] = acc
		}
		return acc
	}

	var tableOrder []string
	seenTable := make(map[string]bool)

	for _, ev := range events {
		meta, err := lookup(ev.TableOID, ev.SchemaVer)
		if err != nil {
			return nil, err
		}
		tblKey := fmt.Sprintf("%d:%d", ev.TableOID, ev.SchemaVer)
		if !seenTable[tblKey] {
			seenTable[tblKey] = true
			tableOrder = append(tableOrder, tblKey)
		}

		steps, err := expandEventToSteps(ev, meta)
		if err != nil {
			return nil, err
		}
		acc := getAcc(tblKey)

		for i := range steps {
			st := steps[i]
			switch st.Kind {
			case StepInsertKeyless, StepUpdateKeyless, StepDeleteKeyless:
				flushTable(tblKey)
				out = append(out, st)
			case StepUpdatePKInPlace:
				// Flush accumulated operations for this table before in-place PK rename so OldPK/NewPK order stays exact.
				flushTable(tblKey)
				out = append(out, st)
			case StepDeleteKeyed:
				pkKey := encodePKKey(st.OldPK)
				acc.order = moveKeyToEnd(acc.order, pkKey)
				copySt := st
				acc.pending[pkKey] = &copySt
			case StepUpsert:
				pkKey := encodePKKey(st.NewPK)
				acc.order = moveKeyToEnd(acc.order, pkKey)
				copySt := st
				acc.pending[pkKey] = &copySt
			case StepUpdatePartial:
				pkKey := encodePKKey(st.NewPK)
				prev, ok := acc.pending[pkKey]
				if !ok {
					acc.order = moveKeyToEnd(acc.order, pkKey)
					copySt := st
					acc.pending[pkKey] = &copySt
					continue
				}
				// Merge previous concrete columns (from INSERT or earlier UPDATE) into UnchangedToast slots (§3.5)!
				switch prev.Kind {
				case StepUpsert:
					prev.NewCols = MergeColsPreservingKnown(prev.NewCols, st.NewCols)
					prev.SourceEv = st.SourceEv
					acc.order = moveKeyToEnd(acc.order, pkKey)
				case StepUpdatePartial:
					prev.NewCols = MergeColsPreservingKnown(prev.NewCols, st.NewCols)
					prev.SourceEv = st.SourceEv
					if !HasUnchangedToast(prev.NewCols) {
						prev.Kind = StepUpsert
					}
					acc.order = moveKeyToEnd(acc.order, pkKey)
				default:
					// Preceded by StepDeleteKeyed -> flush delete, then emit StepUpdatePartial.
					flushTable(tblKey)
					acc.order = append(acc.order, pkKey)
					copySt := st
					acc.pending[pkKey] = &copySt
				}
			}
		}
	}

	for _, tblKey := range tableOrder {
		flushTable(tblKey)
	}
	return out, nil
}

// MergeColsPreservingKnown merges incoming columns onto prior known columns,
// inheriting prior concrete values wherever incoming has ColUnchangedToast (§3.5).
func MergeColsPreservingKnown(prior, incoming []model.ColValueData) []model.ColValueData {
	priorMap := make(map[string]model.ColValueData, len(prior))
	for _, c := range prior {
		priorMap[c.Name] = c
	}
	out := make([]model.ColValueData, len(incoming))
	for i, inc := range incoming {
		if inc.Kind == model.ColUnchangedToast {
			if prev, ok := priorMap[inc.Name]; ok && prev.Kind != model.ColUnchangedToast {
				out[i] = prev
				continue
			}
		}
		out[i] = inc
	}
	return out
}

// HasUnchangedToast reports whether any column in cols is ColUnchangedToast.
func HasUnchangedToast(cols []model.ColValueData) bool {
	for _, c := range cols {
		if c.Kind == model.ColUnchangedToast {
			return true
		}
	}
	return false
}

// ExtractTypedPK builds TypedPKValue slice matching keyCols order from tuple columns.
func ExtractTypedPK(meta *model.TableMeta, keyCols []string, cols []model.ColValueData) ([]model.TypedPKValue, error) {
	colValMap := make(map[string]model.ColValueData, len(cols))
	for _, c := range cols {
		colValMap[c.Name] = c
	}
	out := make([]model.TypedPKValue, len(keyCols))
	for i, k := range keyCols {
		cv, ok := colValMap[k]
		if !ok || cv.Kind != model.ColValue {
			return nil, fmt.Errorf("missing key column %q on %s.%s", k, meta.Schema, meta.Table)
		}
		cm, _ := meta.ColByName(k)
		txtVal := string(cv.Data)
		if cv.Binary {
			txtVal = `\x` + hex.EncodeToString(cv.Data)
		}
		out[i] = model.TypedPKValue{
			Col:     k,
			PGOID:   cm.PGOID,
			PGType:  cm.PGType,
			TextVal: txtVal,
		}
	}
	return out, nil
}

func moveKeyToEnd(order []string, key string) []string {
	for i, existing := range order {
		if existing == key {
			copy(order[i:], order[i+1:])
			order[len(order)-1] = key
			return order
		}
	}
	return append(order, key)
}

func encodePKKey(pk []model.TypedPKValue) string {
	var b strings.Builder
	for i, p := range pk {
		if i > 0 {
			b.WriteByte('|')
		}
		b.WriteString(p.Col)
		b.WriteByte('=')
		escaped := strings.ReplaceAll(p.TextVal, `\`, `\\`)
		escaped = strings.ReplaceAll(escaped, "|", `\|`)
		b.WriteString(escaped)
	}
	return b.String()
}
