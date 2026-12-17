package cdc

import (
	"context"
	"fmt"
	"log/slog"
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
//   - inline watermark barrier splicing at CLOSE_WINDOW without blocking other tables
//   - versioned relation metadata + DDL queuing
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
	win             *activeWindow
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
		nowFn:         time.Now,
	}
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
		a.mu.Lock()
		if m.SubXid == 0 || m.SubXid == m.Xid {
			delete(a.activeTxs, m.Xid)
		}
		a.mu.Unlock()
		if m.SubXid == 0 || m.SubXid == m.Xid {
			_, _ = a.store.RecoverQueueTail(a.dbName)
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
		if err := a.store.SaveTableMeta(a.dbName, meta); err != nil {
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
		a.tableMetas[rel.RelationID] = meta
		a.addEventToTxLocked(ddlEv)
		a.mu.Unlock()
		return nil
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
	if err := a.store.SaveTableMeta(a.dbName, newMeta); err != nil {
		return err
	}
	a.mu.Lock()
	a.tableMetas[rel.RelationID] = newMeta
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
		a.addEventToTxLocked(ddlEv)
	}
	a.mu.Unlock()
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
		a.addEventToTxLocked(ev)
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
			if sig.Type == "OPEN_WINDOW" && a.win == nil {
				a.win = &activeWindow{
					table:     sig.Table,
					chunkID:   sig.ChunkID,
					openLSN:   walLSN,
					startedAt: a.nowFn(),
				}
			}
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
	if tx == nil {
		// Empty/filtered transaction: still track confirmed_lsn safely if no window holds it back.
		a.pendingFlushLSN = txEndLSN
		winOpen := a.win != nil
		a.mu.Unlock()
		if !winOpen {
			return a.store.AppendTxEvents(a.dbName, commitLSN, txEndLSN, nil)
		}
		return nil
	}

	if a.logger != nil {
		a.logger.Debug("tx commit", "db", a.dbName, "xid", xid, "commit_lsn", pglogrepl.LSN(commitLSN).String(), "events", len(tx.events), "signals", len(tx.signals), "win_open", a.win != nil)
	}
	for _, ev := range tx.events {
		ev.CommitLSN = commitLSN
		ev.TxEndLSN = txEndLSN
		ev.CommitTimeUnixNano = commitTime.UnixNano()
	}

	// Process spilled large transaction directly.
	if tx.spilled {
		// If a watermark window is active, abort window safely first so the spilled tx commits cleanly.
		var notify *WindowNotification
		if a.win != nil {
			n := a.abortActiveWindowLocked("large_spilled_tx_during_window", 0)
			notify = &n
		}
		if err := a.flushSpillChunkLocked(tx); err != nil {
			a.mu.Unlock()
			return err
		}
		a.pendingFlushLSN = txEndLSN
		a.mu.Unlock()
		if notify != nil && a.onWinNotify != nil {
			a.onWinNotify(*notify)
		}
		_, err := a.store.PromoteTxTmpToQueue(a.dbName, tx.xid, commitLSN, txEndLSN, 5000)
		return err
	}

	// Check window signals and timeout.
	var notifications []WindowNotification
	if a.win != nil && !a.win.aborted && a.nowFn().Sub(a.win.startedAt) > a.cfg.Sync.WindowTimeout.Duration {
		notifications = append(notifications, a.abortActiveWindowLocked("window_timeout", 0))
	}

	// Handle signal actions committed in this transaction.
	for _, sig := range tx.signals {
		switch sig.Type {
		case "OPEN_WINDOW":
			if a.win == nil {
				a.win = &activeWindow{
					table:     sig.Table,
					chunkID:   sig.ChunkID,
					openLSN:   commitLSN,
					startedAt: a.nowFn(),
				}
			} else if a.win.chunkID == sig.ChunkID && a.win.openLSN == 0 {
				a.win.openLSN = commitLSN
			}
		case "ABORT_WINDOW":
			if a.win != nil && a.win.chunkID == sig.ChunkID {
				notifications = append(notifications, a.abortActiveWindowLocked("explicit_abort_signal", txEndLSN))
			}
		case "CLOSE_WINDOW":
			if a.win != nil && !a.win.aborted && a.win.table == sig.Table && a.win.chunkID == sig.ChunkID {
				barrier := &model.QueueEvent{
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
				winEvents := a.win.events
				a.win = nil
				a.pendingFlushLSN = txEndLSN
				otherEvents := tx.events
				a.mu.Unlock()

				if err := a.store.WriteWatermarkBarrierAndEvents(a.dbName, commitLSN, txEndLSN, barrier, winEvents); err != nil {
					return err
				}
				if len(otherEvents) > 0 {
					// Rare mixed tx: append remaining events right after.
					if err := a.store.AppendTxEvents(a.dbName, commitLSN+1, txEndLSN, otherEvents); err != nil {
						return err
					}
				}
				if a.onWinNotify != nil {
					a.onWinNotify(WindowNotification{Table: sig.Table, ChunkID: sig.ChunkID, Spliced: true})
				}
				return nil
			}
		}
	}

	// While a watermark window is active, hold back win.table events in win.events
	// while writing other tables immediately WITHOUT advancing confirmed_lsn beyond open_lsn (§3.2).
	if a.win != nil && !a.win.aborted {
		var winEvents, otherEvents []*model.QueueEvent
		abortNeeded := false
		for _, ev := range tx.events {
			fq := ev.Schema + "." + ev.Table
			if fq == a.win.table {
				if ev.Op == model.OpTruncate || ev.Op == model.OpDDL {
					abortNeeded = true
				}
				winEvents = append(winEvents, ev)
			} else {
				otherEvents = append(otherEvents, ev)
			}
		}
		if abortNeeded {
			notifications = append(notifications, a.abortActiveWindowLocked("truncate_or_ddl_in_window", txEndLSN))
			all := append(winEvents, otherEvents...)
			a.pendingFlushLSN = txEndLSN
			a.mu.Unlock()
			if err := a.store.AppendTxEvents(a.dbName, commitLSN, txEndLSN, all); err != nil {
				return err
			}
			for _, n := range notifications {
				if a.onWinNotify != nil {
					a.onWinNotify(n)
				}
			}
			return nil
		}

		a.win.events = append(a.win.events, winEvents...)
		a.pendingFlushLSN = txEndLSN
		a.mu.Unlock()

		if len(otherEvents) > 0 {
			// Write other tables' events immediately, holding confirmed_lsn (txEndLSN=0) until CLOSE_WINDOW.
			if err := a.store.AppendTxEvents(a.dbName, commitLSN, 0, otherEvents); err != nil {
				return err
			}
		}
		return nil
	}

	// Normal commit path (no active window).
	events := tx.events
	a.pendingFlushLSN = txEndLSN
	a.mu.Unlock()

	if len(events) > 0 || tx.hasHeartbeat || len(tx.signals) > 0 || len(notifications) > 0 {
		if err := a.store.AppendTxEvents(a.dbName, commitLSN, txEndLSN, events); err != nil {
			return err
		}
	}
	for _, n := range notifications {
		if a.onWinNotify != nil {
			a.onWinNotify(n)
		}
	}
	return nil
}

func (a *TxAssembler) abortActiveWindowLocked(reason string, txEndLSN uint64) WindowNotification {
	w := a.win
	a.win = nil
	n := WindowNotification{
		Table:   w.table,
		ChunkID: w.chunkID,
		Spliced: false,
		Reason:  reason,
	}
	// Group buffered window events by original CommitLSN and persist immediately.
	if len(w.events) > 0 {
		var batch []*model.QueueEvent
		var curLSN uint64
		for _, ev := range w.events {
			if len(batch) > 0 && ev.CommitLSN != curLSN {
				_ = a.store.AppendTxEvents(a.dbName, curLSN, batch[0].TxEndLSN, batch)
				batch = nil
			}
			curLSN = ev.CommitLSN
			batch = append(batch, ev)
		}
		if len(batch) > 0 {
			_ = a.store.AppendTxEvents(a.dbName, curLSN, batch[0].TxEndLSN, batch)
		}
	}
	if txEndLSN > 0 {
		_ = a.store.AppendTxEvents(a.dbName, txEndLSN, txEndLSN, nil)
	}
	return n
}

// SafeFlushLSN computes the safe FlushPosition to report on Keepalive (§2.3 / §3.3).
// When any active transaction or unclosed watermark window exists, ServerWALEnd is NOT acked.
func (a *TxAssembler) SafeFlushLSN(serverWALEnd uint64) uint64 {
	a.mu.Lock()
	defer a.mu.Unlock()

	st, err := a.store.GetDBState(a.dbName)
	var confirmed uint64
	if err == nil && st != nil {
		confirmed = st.ConfirmedLSN
	}
	if len(a.activeTxs) > 0 || a.win != nil {
		return confirmed
	}
	if serverWALEnd > confirmed {
		_ = a.store.AppendTxEvents(a.dbName, serverWALEnd, serverWALEnd, nil)
		return serverWALEnd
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
