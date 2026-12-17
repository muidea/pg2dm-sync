package cdc

import (
	"context"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pglogrepl"

	"github.com/muidea/pg2dm-sync/internal/config"
	"github.com/muidea/pg2dm-sync/internal/ddl"
	"github.com/muidea/pg2dm-sync/internal/model"
	"github.com/muidea/pg2dm-sync/internal/store"
)

// SchemaResolver looks up or refreshes TableMeta from PG catalog on unknown/changed relations.
type SchemaResolver func(ctx context.Context, oid uint32, schema, table string) (*model.TableMeta, error)

// WindowNotification is emitted to the Backfiller when a watermark window completes or aborts.
type WindowNotification struct {
	Table   string
	ChunkID uint64
	Spliced bool
	Reason  string
}

type txBuffer struct {
	xid          uint32
	events       []*model.QueueEvent
	memBytes     int64
	spilled      bool
	spillChunk   []*model.QueueEvent
	spillSeq     uint32
	signals      []SignalAction
	hasHeartbeat bool
	pendingMetas []*model.TableMeta
	prevMetas    map[uint32]*model.TableMeta
}

type activeWindow struct {
	table       string
	chunkID     uint64
	openLSN     uint64
	startedAt   time.Time
	events      []*model.QueueEvent
	aborted     bool
	abortReason string
}

// TxAssembler decodes pgoutput WAL messages into Pebble with:
//   - tri-state TOAST preservation
//   - dual-threshold large transaction spilling (count + decoded bytes)
//   - per-table inline watermark barrier splicing at CLOSE_WINDOW without blocking other tables
//   - atomic relation metadata + DDL queuing on commit
//   - safe Keepalive FlushPosition gating
type TxAssembler struct {
	dbName        string
	cfg           *config.Config
	dmParams      ddl.DMParams
	store         *store.PebbleStore
	resolver      SchemaResolver
	logger        *slog.Logger
	onWinNotify   func(WindowNotification)
	onPausedError func(reason string)

	mu              sync.Mutex
	inStream        bool
	currentXID      uint32
	activeTxs       map[uint32]*txBuffer
	relations       map[uint32]*pglogrepl.RelationMessage
	tableMetas      map[uint32]*model.TableMeta
	wins            map[string]*activeWindow
	pendingFlushLSN uint64
	nowFn           func() time.Time
}

// NewTxAssembler creates a single-DB WAL pipeline assembler.
func NewTxAssembler(
	dbName string,
	cfg *config.Config,
	dmParams ddl.DMParams,
	st *store.PebbleStore,
	resolver SchemaResolver,
	onWinNotify func(WindowNotification),
	onPausedError func(reason string),
	logger ...*slog.Logger,
) *TxAssembler {
	var lg *slog.Logger
	if len(logger) > 0 {
		lg = logger[0]
	}
	return &TxAssembler{
		dbName:        dbName,
		cfg:           cfg,
		dmParams:      dmParams,
		store:         st,
		resolver:      resolver,
		logger:        lg,
		onWinNotify:   onWinNotify,
		onPausedError: onPausedError,
		activeTxs:     make(map[uint32]*txBuffer),
		relations:     make(map[uint32]*pglogrepl.RelationMessage),
		tableMetas:    make(map[uint32]*model.TableMeta),
		wins:          make(map[string]*activeWindow),
		nowFn:         time.Now,
	}
}

// Reset clears in-flight transaction buffers and open watermark windows prior to stream reconnect.
func (a *TxAssembler) Reset() {
	a.mu.Lock()
	var notifs []WindowNotification
	for _, w := range a.wins {
		notifs = append(notifs, WindowNotification{
			Table:   w.table,
			ChunkID: w.chunkID,
			Spliced: false,
			Reason:  "stream_reset",
		})
	}
	for _, tx := range a.activeTxs {
		for oid, prev := range tx.prevMetas {
			if prev == nil {
				delete(a.tableMetas, oid)
			} else {
				a.tableMetas[oid] = prev
			}
		}
	}
	a.inStream = false
	a.currentXID = 0
	a.activeTxs = make(map[uint32]*txBuffer)
	a.wins = make(map[string]*activeWindow)
	a.mu.Unlock()
	a.notifyAll(notifs)
}

// ProcessWALData decodes raw pgoutput bytes and routes them through the transaction & watermark assembler.
// walEndLSN is the XLogData.WALStart / ServerWALEnd context for open_lsn tracking.
func (a *TxAssembler) ProcessWALData(ctx context.Context, walStart uint64, walData []byte) error {
	msg, err := pglogrepl.ParseV2(walData, a.inStream)
	if err != nil {
		return fmt.Errorf("parse pgoutput: %w", err)
	}

	switch m := msg.(type) {
	case *pglogrepl.BeginMessage:
		a.mu.Lock()
		a.currentXID = m.Xid
		a.getOrCreateTx(m.Xid)
		a.mu.Unlock()
	case *pglogrepl.StreamStartMessageV2:
		a.mu.Lock()
		a.inStream = true
		a.currentXID = m.Xid
		a.getOrCreateTx(m.Xid)
		a.mu.Unlock()
	case *pglogrepl.StreamStopMessageV2:
		a.mu.Lock()
		a.inStream = false
		a.mu.Unlock()
	case *pglogrepl.StreamAbortMessageV2:
		abortedTop := m.SubXid == 0 || m.SubXid == m.Xid
		a.mu.Lock()
		if abortedTop {
			if tx := a.activeTxs[m.Xid]; tx != nil {
				for oid, prev := range tx.prevMetas {
					if prev == nil {
						delete(a.tableMetas, oid)
					} else {
						a.tableMetas[oid] = prev
					}
				}
			}
			delete(a.activeTxs, m.Xid)
			if a.currentXID == m.Xid {
				a.currentXID = 0
			}
		}
		a.mu.Unlock()
		if abortedTop {
			return a.store.DeleteTxTmp(a.dbName, m.Xid)
		}
	case *pglogrepl.RelationMessage:
		return a.handleRelation(ctx, walStart, m)
	case *pglogrepl.RelationMessageV2:
		return a.handleRelation(ctx, walStart, &m.RelationMessage)
	case *pglogrepl.InsertMessage:
		return a.handleInsert(walStart, m)
	case *pglogrepl.InsertMessageV2:
		a.setStreamXIDIfSet(m.Xid)
		return a.handleInsert(walStart, &m.InsertMessage)
	case *pglogrepl.UpdateMessage:
		return a.handleUpdate(walStart, m)
	case *pglogrepl.UpdateMessageV2:
		a.setStreamXIDIfSet(m.Xid)
		return a.handleUpdate(walStart, &m.UpdateMessage)
	case *pglogrepl.DeleteMessage:
		return a.handleDelete(walStart, m)
	case *pglogrepl.DeleteMessageV2:
		a.setStreamXIDIfSet(m.Xid)
		return a.handleDelete(walStart, &m.DeleteMessage)
	case *pglogrepl.TruncateMessage:
		return a.handleTruncate(walStart, m)
	case *pglogrepl.TruncateMessageV2:
		a.setStreamXIDIfSet(m.Xid)
		return a.handleTruncate(walStart, &m.TruncateMessage)
	case *pglogrepl.CommitMessage:
		a.mu.Lock()
		xid := a.currentXID
		a.currentXID = 0
		a.mu.Unlock()
		return a.handleCommit(xid, uint64(m.CommitLSN), uint64(m.TransactionEndLSN), m.CommitTime)
	case *pglogrepl.StreamCommitMessageV2:
		return a.handleCommit(m.Xid, uint64(m.CommitLSN), uint64(m.TransactionEndLSN), m.CommitTime)
	}
	return nil
}

func (a *TxAssembler) setStreamXIDIfSet(xid uint32) {
	if xid == 0 {
		return
	}
	a.mu.Lock()
	a.currentXID = xid
	a.getOrCreateTx(xid)
	a.mu.Unlock()
}

func (a *TxAssembler) getOrCreateTx(xid uint32) *txBuffer {
	tx, ok := a.activeTxs[xid]
	if !ok {
		tx = &txBuffer{xid: xid}
		a.activeTxs[xid] = tx
	}
	return tx
}

func (a *TxAssembler) currentTxLocked() *txBuffer {
	return a.getOrCreateTx(a.currentXID)
}

func (a *TxAssembler) handleRelation(ctx context.Context, walLSN uint64, rel *pglogrepl.RelationMessage) error {
	a.mu.Lock()
	a.relations[rel.RelationID] = rel
	a.mu.Unlock()

	if rel.RelationName == a.cfg.SourcePG.HeartbeatTable || rel.RelationName == a.cfg.SourcePG.SignalTable {
		return nil
	}

	// Check cached or persisted metadata first.
	a.mu.Lock()
	existing := a.tableMetas[rel.RelationID]
	a.mu.Unlock()
	if existing == nil {
		var err error
		existing, err = a.store.GetLatestTableMeta(a.dbName, rel.RelationID)
		if err != nil {
			return err
		}
		if existing != nil {
			a.mu.Lock()
			a.tableMetas[rel.RelationID] = existing
			a.mu.Unlock()
		}
	}

	if existing == nil {
		if a.resolver == nil {
			return fmt.Errorf("missing metadata resolver for new relation %s.%s (oid=%d)", rel.Namespace, rel.RelationName, rel.RelationID)
		}
		meta, err := a.resolver(ctx, rel.RelationID, rel.Namespace, rel.RelationName)
		if err != nil {
			return err
		}
		createSQL, _, err := ddl.BuildCreateTableSQL(meta, a.dmParams, a.cfg.TargetDM.StrictNotNull, a.cfg.TargetDM.IdentifierCase)
		if err != nil {
			return err
		}
		schemaSQL := ddl.BuildCreateSchemaSQL(meta.DMSchema, a.cfg.TargetDM.IdentifierCase)
		ddlEv := &model.QueueEvent{
			Op:        model.OpDDL,
			DB:        a.dbName,
			TableOID:  meta.TableOID,
			SchemaVer: meta.SchemaVer,
			Schema:    meta.Schema,
			Table:     meta.Table,
			DDL: &model.DDLEventPayload{
				Action:  "CREATE_TABLE",
				SQLs:    []string{schemaSQL, createSQL},
				NewMeta: meta,
			},
		}
		a.mu.Lock()
		defer a.mu.Unlock()
		tx := a.currentTxLocked()
		if tx.prevMetas == nil {
			tx.prevMetas = make(map[uint32]*model.TableMeta)
		}
		if _, seen := tx.prevMetas[rel.RelationID]; !seen {
			tx.prevMetas[rel.RelationID] = nil
		}
		a.tableMetas[rel.RelationID] = meta
		tx.pendingMetas = append(tx.pendingMetas, meta)
		return a.addEventToTxLocked(ddlEv)
	}

	// Compare existing TableMeta against incoming RelationMessage for online schema evolution (§4.3).
	if relationMatchesMeta(rel, existing) {
		return nil
	}

	if a.resolver == nil {
		return fmt.Errorf("schema change detected on %s.%s without resolver", rel.Namespace, rel.RelationName)
	}
	newMeta, err := a.resolver(ctx, rel.RelationID, rel.Namespace, rel.RelationName)
	if err != nil {
		return err
	}
	newMeta.SchemaVer = existing.SchemaVer + 1
	diff := ddl.DetectSchemaDiff(existing, newMeta, a.dmParams, a.cfg.TargetDM.IdentifierCase)
	if diff.Blocked {
		if a.onPausedError != nil {
			a.onPausedError(diff.BlockReason)
		}
		return fmt.Errorf("blocked schema evolution: %s", diff.BlockReason)
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	tx := a.currentTxLocked()
	if tx.prevMetas == nil {
		tx.prevMetas = make(map[uint32]*model.TableMeta)
	}
	if _, seen := tx.prevMetas[rel.RelationID]; !seen {
		tx.prevMetas[rel.RelationID] = existing
	}
	a.tableMetas[rel.RelationID] = newMeta
	tx.pendingMetas = append(tx.pendingMetas, newMeta)
	if len(diff.SQLs) > 0 {
		ddlEv := &model.QueueEvent{
			Op:        model.OpDDL,
			DB:        a.dbName,
			TableOID:  newMeta.TableOID,
			SchemaVer: newMeta.SchemaVer,
			Schema:    newMeta.Schema,
			Table:     newMeta.Table,
			CommitLSN: walLSN,
			DDL: &model.DDLEventPayload{
				Action:  diff.Action,
				SQLs:    diff.SQLs,
				NewMeta: newMeta,
			},
		}
		return a.addEventToTxLocked(ddlEv)
	}
	return nil
}

func relationMatchesMeta(rel *pglogrepl.RelationMessage, meta *model.TableMeta) bool {
	if rel.Namespace != meta.Schema || rel.RelationName != meta.Table {
		return false
	}
	nonGen := 0
	for _, c := range meta.Cols {
		if !c.IsGenerated {
			nonGen++
		}
	}
	if len(rel.Columns) != nonGen {
		return false
	}
	idx := 0
	for _, c := range meta.Cols {
		if c.IsGenerated {
			continue
		}
		rc := rel.Columns[idx]
		if rc.Name != c.Name || rc.DataType != c.PGOID || rc.TypeModifier != c.TypeMod {
			return false
		}
		idx++
	}
	return true
}

func (a *TxAssembler) handleInsert(walLSN uint64, m *pglogrepl.InsertMessage) error {
	a.mu.Lock()
	rel := a.relations[m.RelationID]
	meta := a.tableMetas[m.RelationID]
	a.mu.Unlock()
	if rel == nil {
		return fmt.Errorf("insert for unknown relation id %d", m.RelationID)
	}
	cols, err := DecodeTupleCols(rel, meta, m.Tuple)
	if err != nil {
		return err
	}
	return a.routeRowEvent(rel, meta, walLSN, model.OpInsert, cols, nil)
}

func (a *TxAssembler) handleUpdate(walLSN uint64, m *pglogrepl.UpdateMessage) error {
	a.mu.Lock()
	rel := a.relations[m.RelationID]
	meta := a.tableMetas[m.RelationID]
	a.mu.Unlock()
	if rel == nil {
		return fmt.Errorf("update for unknown relation id %d", m.RelationID)
	}
	newCols, err := DecodeTupleCols(rel, meta, m.NewTuple)
	if err != nil {
		return err
	}
	oldCols, err := DecodeTupleCols(rel, meta, m.OldTuple)
	if err != nil {
		return err
	}
	return a.routeRowEvent(rel, meta, walLSN, model.OpUpdate, newCols, oldCols)
}

func (a *TxAssembler) handleDelete(walLSN uint64, m *pglogrepl.DeleteMessage) error {
	a.mu.Lock()
	rel := a.relations[m.RelationID]
	meta := a.tableMetas[m.RelationID]
	a.mu.Unlock()
	if rel == nil {
		return fmt.Errorf("delete for unknown relation id %d", m.RelationID)
	}
	oldCols, err := DecodeTupleCols(rel, meta, m.OldTuple)
	if err != nil {
		return err
	}
	return a.routeRowEvent(rel, meta, walLSN, model.OpDelete, nil, oldCols)
}

func (a *TxAssembler) handleTruncate(_ uint64, m *pglogrepl.TruncateMessage) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, relID := range m.RelationIDs {
		rel := a.relations[relID]
		meta := a.tableMetas[relID]
		if rel == nil {
			continue
		}
		if rel.RelationName == a.cfg.SourcePG.HeartbeatTable || rel.RelationName == a.cfg.SourcePG.SignalTable {
			continue
		}
		var schemaVer uint32 = 1
		if meta != nil {
			schemaVer = meta.SchemaVer
		}
		ev := &model.QueueEvent{
			Op:        model.OpTruncate,
			DB:        a.dbName,
			TableOID:  relID,
			SchemaVer: schemaVer,
			Schema:    rel.Namespace,
			Table:     rel.RelationName,
		}
		if err := a.addEventToTxLocked(ev); err != nil {
			return err
		}
	}
	return nil
}

func (a *TxAssembler) routeRowEvent(
	rel *pglogrepl.RelationMessage,
	meta *model.TableMeta,
	walLSN uint64,
	op model.EventOp,
	newCols, oldCols []model.ColValueData,
) error {
	if rel.RelationName == a.cfg.SourcePG.HeartbeatTable {
		a.mu.Lock()
		a.currentTxLocked().hasHeartbeat = true
		a.mu.Unlock()
		return nil
	}
	if rel.RelationName == a.cfg.SourcePG.SignalTable {
		if op == model.OpInsert || op == model.OpUpdate {
			sig, err := ParseSignalAction(newCols)
			if err != nil {
				return err
			}
			if a.logger != nil {
				a.logger.Debug("signal decoded", "db", a.dbName, "type", sig.Type, "table", sig.Table, "chunk_id", sig.ChunkID)
			}
			a.mu.Lock()
			tx := a.currentTxLocked()
			tx.signals = append(tx.signals, *sig)
			a.mu.Unlock()
		}
		return nil
	}

	var schemaVer uint32 = 1
	if meta != nil {
		schemaVer = meta.SchemaVer
	}
	ev := &model.QueueEvent{
		Op:        op,
		DB:        a.dbName,
		TableOID:  rel.RelationID,
		SchemaVer: schemaVer,
		Schema:    rel.Namespace,
		Table:     rel.RelationName,
		NewCols:   newCols,
		OldCols:   oldCols,
	}

	a.mu.Lock()
	defer a.mu.Unlock()
	return a.addEventToTxLocked(ev)
}

func (a *TxAssembler) addEventToTxLocked(ev *model.QueueEvent) error {
	tx := a.currentTxLocked()
	ev.XID = tx.xid

	if tx.spilled {
		tx.spillChunk = append(tx.spillChunk, ev)
		if len(tx.spillChunk) >= 256 {
			return a.flushSpillChunkLocked(tx)
		}
		return nil
	}

	tx.events = append(tx.events, ev)
	tx.memBytes += model.EstimateEventBytes(ev)

	if len(tx.events) >= a.cfg.Sync.LargeTxSpillThreshold || tx.memBytes >= a.cfg.Sync.LargeTxSpillBytes {
		tx.spilled = true
		tx.spillChunk = tx.events
		tx.events = nil
		tx.memBytes = 0
		return a.flushSpillChunkLocked(tx)
	}
	return nil
}

func (a *TxAssembler) flushSpillChunkLocked(tx *txBuffer) error {
	if len(tx.spillChunk) == 0 {
		return nil
	}
	startSeq := tx.spillSeq + 1
	if err := a.store.AppendTxTmpBatch(a.dbName, tx.xid, startSeq, tx.spillChunk); err != nil {
		return err
	}
	tx.spillSeq += uint32(len(tx.spillChunk))
	tx.spillChunk = nil
	return nil
}

func (a *TxAssembler) handleCommit(xid uint32, commitLSN, txEndLSN uint64, commitTime time.Time) error {
	a.mu.Lock()
	tx := a.activeTxs[xid]
	delete(a.activeTxs, xid)
	if a.currentXID == xid {
		a.currentXID = 0
	}
	if txEndLSN > a.pendingFlushLSN {
		a.pendingFlushLSN = txEndLSN
	}
	notifications, abortedEvents := a.expireTimedOutWindowsLocked()

	if tx == nil {
		// Empty/filtered transaction: flush expired windows and track confirmed_lsn safely if no window remains open.
		winOpen := len(a.wins) > 0
		confirmLSN := uint64(0)
		if !winOpen {
			confirmLSN = a.pendingFlushLSN
		}
		a.mu.Unlock()

		if len(abortedEvents) > 0 {
			if err := a.flushWindowEvents(abortedEvents); err != nil {
				return err
			}
		}
		if !winOpen && confirmLSN > 0 {
			if err := a.store.AppendTxEventsWithMetas(a.dbName, commitLSN, confirmLSN, nil, nil); err != nil {
				return err
			}
		}
		a.notifyAll(notifications)
		return nil
	}

	if a.logger != nil {
		a.logger.Debug("tx commit", "db", a.dbName, "xid", xid, "commit_lsn", pglogrepl.LSN(commitLSN).String(), "events", len(tx.events), "signals", len(tx.signals), "open_windows", len(a.wins))
	}
	for _, ev := range tx.events {
		ev.CommitLSN = commitLSN
		ev.TxEndLSN = txEndLSN
		ev.CommitTimeUnixNano = commitTime.UnixNano()
	}

	// Process spilled large transaction directly.
	if tx.spilled {
		// If watermark windows are active, abort them safely first so the spilled tx commits cleanly.
		if len(a.wins) > 0 {
			ns, evs := a.abortAllWindowsLocked("large_spilled_tx_during_window")
			notifications = append(notifications, ns...)
			abortedEvents = append(abortedEvents, evs...)
		}
		if err := a.flushSpillChunkLocked(tx); err != nil {
			a.mu.Unlock()
			return err
		}
		metas := tx.pendingMetas
		confirmLSN := a.pendingFlushLSN
		a.mu.Unlock()

		if len(abortedEvents) > 0 {
			if err := a.flushWindowEvents(abortedEvents); err != nil {
				return err
			}
		}
		if _, err := a.store.PromoteTxTmpToQueueWithMetas(a.dbName, tx.xid, commitLSN, confirmLSN, 5000, metas); err != nil {
			return err
		}
		a.notifyAll(notifications)
		return nil
	}

	// Handle signal actions committed in this transaction.
	var closeBarrier *model.QueueEvent
	var closeWinEvents []*model.QueueEvent
	var closeNotif *WindowNotification
	for _, sig := range tx.signals {
		switch sig.Type {
		case "OPEN_WINDOW":
			if prev, exists := a.wins[sig.Table]; exists {
				n, evs := a.removeWindowLocked(prev.table, "superseded_by_new_open_window")
				notifications = append(notifications, n)
				abortedEvents = append(abortedEvents, evs...)
			}
			a.wins[sig.Table] = &activeWindow{
				table:     sig.Table,
				chunkID:   sig.ChunkID,
				openLSN:   commitLSN,
				startedAt: a.nowFn(),
			}
		case "ABORT_WINDOW":
			if w, ok := a.wins[sig.Table]; ok && w.chunkID == sig.ChunkID {
				n, evs := a.removeWindowLocked(w.table, "explicit_abort_signal")
				notifications = append(notifications, n)
				abortedEvents = append(abortedEvents, evs...)
			}
		case "CLOSE_WINDOW":
			if w, ok := a.wins[sig.Table]; ok && !w.aborted && w.chunkID == sig.ChunkID {
				delete(a.wins, sig.Table)
				closeWinEvents = append(closeWinEvents, w.events...)
				closeBarrier = &model.QueueEvent{
					Op:                 model.OpBackfillChunkBarrier,
					DB:                 a.dbName,
					Schema:             splitSchema(sig.Table),
					Table:              splitTable(sig.Table),
					CommitLSN:          commitLSN,
					TxEndLSN:           txEndLSN,
					CommitTimeUnixNano: commitTime.UnixNano(),
					Barrier: &model.BarrierPayload{
						ChunkID:    sig.ChunkID,
						Table:      sig.Table,
						ChunkMaxPK: sig.ChunkMaxPK,
					},
				}
				cn := WindowNotification{Table: sig.Table, ChunkID: sig.ChunkID, Spliced: true}
				closeNotif = &cn
			}
		}
	}

	// While watermark windows are active, buffer matching table events per window
	// while writing other tables immediately without advancing confirmed_lsn beyond min(open_lsn) (§3.2).
	var otherEvents []*model.QueueEvent
	if len(a.wins) > 0 {
		for _, ev := range tx.events {
			fq := ev.Schema + "." + ev.Table
			if w, ok := a.wins[fq]; ok && !w.aborted {
				if ev.Op == model.OpTruncate || ev.Op == model.OpDDL {
					n, evs := a.removeWindowLocked(fq, "truncate_or_ddl_in_window")
					notifications = append(notifications, n)
					abortedEvents = append(abortedEvents, evs...)
					otherEvents = append(otherEvents, ev)
				} else {
					w.events = append(w.events, ev)
				}
			} else {
				otherEvents = append(otherEvents, ev)
			}
		}
	} else {
		otherEvents = tx.events
	}

	stillOpen := len(a.wins) > 0
	var confirmLSN uint64
	if !stillOpen {
		confirmLSN = a.pendingFlushLSN
	}
	metas := tx.pendingMetas
	hasHB := tx.hasHeartbeat
	sigCount := len(tx.signals)
	a.mu.Unlock()

	if len(abortedEvents) > 0 {
		if err := a.flushWindowEvents(abortedEvents); err != nil {
			return err
		}
	}

	if closeBarrier != nil {
		barrierConfirm := confirmLSN
		var barrierMetas []*model.TableMeta
		if len(otherEvents) > 0 {
			barrierConfirm = 0
		} else {
			barrierMetas = metas
		}
		if err := a.store.WriteWatermarkBarrierAndEventsWithMetas(a.dbName, commitLSN, barrierConfirm, closeBarrier, closeWinEvents, barrierMetas); err != nil {
			return err
		}
		if len(otherEvents) > 0 {
			if err := a.store.AppendTxEventsWithMetas(a.dbName, commitLSN+1, confirmLSN, otherEvents, metas); err != nil {
				return err
			}
		}
		if closeNotif != nil && a.onWinNotify != nil {
			a.onWinNotify(*closeNotif)
		}
		a.notifyAll(notifications)
		return nil
	}

	if len(otherEvents) > 0 {
		if err := a.store.AppendTxEventsWithMetas(a.dbName, commitLSN, confirmLSN, otherEvents, metas); err != nil {
			return err
		}
	} else if len(metas) > 0 || (!stillOpen && confirmLSN > 0 && (len(abortedEvents) > 0 || hasHB || sigCount > 0 || len(notifications) > 0)) {
		if err := a.store.AppendTxEventsWithMetas(a.dbName, commitLSN, confirmLSN, nil, metas); err != nil {
			return err
		}
	}

	a.notifyAll(notifications)
	return nil
}

func (a *TxAssembler) removeWindowLocked(table, reason string) (WindowNotification, []*model.QueueEvent) {
	w := a.wins[table]
	delete(a.wins, table)
	return WindowNotification{
		Table:   w.table,
		ChunkID: w.chunkID,
		Spliced: false,
		Reason:  reason,
	}, w.events
}

func (a *TxAssembler) abortAllWindowsLocked(reason string) ([]WindowNotification, []*model.QueueEvent) {
	tables := make([]string, 0, len(a.wins))
	for tbl := range a.wins {
		tables = append(tables, tbl)
	}
	sort.Strings(tables)
	var notifs []WindowNotification
	var events []*model.QueueEvent
	for _, tbl := range tables {
		n, evs := a.removeWindowLocked(tbl, reason)
		notifs = append(notifs, n)
		events = append(events, evs...)
	}
	return notifs, events
}

func (a *TxAssembler) expireTimedOutWindowsLocked() ([]WindowNotification, []*model.QueueEvent) {
	timeout := a.cfg.Sync.WindowTimeout.Duration
	if timeout <= 0 || len(a.wins) == 0 {
		return nil, nil
	}
	now := a.nowFn()
	var expired []string
	for tbl, w := range a.wins {
		if !w.aborted && now.Sub(w.startedAt) > timeout {
			expired = append(expired, tbl)
		}
	}
	if len(expired) == 0 {
		return nil, nil
	}
	sort.Strings(expired)
	var notifs []WindowNotification
	var events []*model.QueueEvent
	for _, tbl := range expired {
		n, evs := a.removeWindowLocked(tbl, "window_timeout")
		notifs = append(notifs, n)
		events = append(events, evs...)
	}
	return notifs, events
}

// flushWindowEvents persists buffered events of aborted windows grouped by original CommitLSN
// without advancing ConfirmedLSN (txEndLSN=0), preserving sequential non-overwriting queue keys.
func (a *TxAssembler) flushWindowEvents(events []*model.QueueEvent) error {
	if len(events) == 0 {
		return nil
	}
	sort.SliceStable(events, func(i, j int) bool {
		return events[i].CommitLSN < events[j].CommitLSN
	})
	var batch []*model.QueueEvent
	var curLSN uint64
	for _, ev := range events {
		if len(batch) > 0 && ev.CommitLSN != curLSN {
			if err := a.store.AppendTxEventsWithMetas(a.dbName, curLSN, 0, batch, nil); err != nil {
				return err
			}
			batch = nil
		}
		curLSN = ev.CommitLSN
		batch = append(batch, ev)
	}
	if len(batch) > 0 {
		return a.store.AppendTxEventsWithMetas(a.dbName, curLSN, 0, batch, nil)
	}
	return nil
}

func (a *TxAssembler) notifyAll(notifs []WindowNotification) {
	if a.onWinNotify == nil {
		return
	}
	for _, n := range notifs {
		a.onWinNotify(n)
	}
}

// SafeFlushLSN computes the safe FlushPosition to report on Keepalive (§2.3 / §3.3).
// It also sweeps timed-out windows on idle streams so ConfirmedLSN cannot stay stuck indefinitely.
func (a *TxAssembler) SafeFlushLSN(serverWALEnd uint64) uint64 {
	a.mu.Lock()
	expiredNotifs, expiredEvents := a.expireTimedOutWindowsLocked()
	hasActive := len(a.activeTxs) > 0 || len(a.wins) > 0
	pending := a.pendingFlushLSN
	a.mu.Unlock()

	if len(expiredEvents) > 0 {
		if err := a.flushWindowEvents(expiredEvents); err != nil {
			a.notifyAll(expiredNotifs)
			st, _ := a.store.GetDBState(a.dbName)
			if st != nil {
				return st.ConfirmedLSN
			}
			return 0
		}
	}
	a.notifyAll(expiredNotifs)

	st, err := a.store.GetDBState(a.dbName)
	var confirmed uint64
	if err == nil && st != nil {
		confirmed = st.ConfirmedLSN
	}
	if hasActive {
		return confirmed
	}
	target := serverWALEnd
	if pending > target {
		target = pending
	}
	if target > confirmed {
		if err := a.store.AppendTxEventsWithMetas(a.dbName, target, target, nil, nil); err != nil {
			return confirmed
		}
		return target
	}
	return confirmed
}

func splitSchema(fq string) string {
	if idx := strings.IndexByte(fq, '.'); idx >= 0 {
		return fq[:idx]
	}
	return "public"
}

func splitTable(fq string) string {
	if idx := strings.IndexByte(fq, '.'); idx >= 0 {
		return fq[idx+1:]
	}
	return fq
}
