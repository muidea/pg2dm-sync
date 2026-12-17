package store

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/pebble"

	"github.com/muidea/pg2dm-sync/internal/config"
	"github.com/muidea/pg2dm-sync/internal/model"
)

// QueueRecord pairs a raw Pebble key with its decoded QueueEvent.
type QueueRecord struct {
	Key       []byte
	CommitLSN uint64
	Seq       uint32
	RawBytes  int64
	Event     *model.QueueEvent
}

// BackfillAckUpdate describes atomic backfill progress committed alongside a barrier ack.
type BackfillAckUpdate struct {
	Table   string
	ChunkID uint64
	State   *model.BackfillTableState
}

// PebbleStore wraps cockroachdb/pebble with dual-LSN persistence, range deletion,
// automatic tombstone compaction, and crash tail recovery.
type PebbleStore struct {
	db                  *pebble.DB
	cfg                 config.StorageConfig
	mu                  sync.RWMutex
	logicalBytes        map[string]int64
	deletedSinceCompact atomic.Int64
	compactionsTotal    atomic.Int64
	dlqSeq              atomic.Uint32
	onCompact           func()
}

// Open initializes Pebble with explicit BlockCache and MemTable budgets (§1.2 / §6.1).
func Open(cfg config.StorageConfig) (*PebbleStore, error) {
	if err := os.MkdirAll(cfg.DataDir, 0o750); err != nil {
		return nil, fmt.Errorf("create pebble dir %s: %w", cfg.DataDir, err)
	}
	cacheBytes := cfg.PebbleCacheMB << 20
	if cacheBytes <= 0 {
		cacheBytes = 64 << 20
	}
	memTableBytes := uint64(cfg.PebbleMemTableMB) << 20
	if memTableBytes == 0 {
		memTableBytes = 32 << 20
	}
	cache := pebble.NewCache(cacheBytes)
	opts := &pebble.Options{
		Cache:                       cache,
		MemTableSize:                memTableBytes,
		MemTableStopWritesThreshold: 2,
	}
	db, err := pebble.Open(cfg.DataDir, opts)
	cache.Unref()
	if err != nil {
		return nil, fmt.Errorf("open pebble at %s: %w", cfg.DataDir, err)
	}

	s := &PebbleStore{
		db:           db,
		cfg:          cfg,
		logicalBytes: make(map[string]int64),
	}
	if err := s.rebuildLogicalQueueSizes(); err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

// Close flushes and closes the underlying Pebble instance.
func (s *PebbleStore) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

// SetOnCompact registers an optional callback invoked whenever a compaction runs.
func (s *PebbleStore) SetOnCompact(fn func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.onCompact = fn
}

func (s *PebbleStore) rebuildLogicalQueueSizes() error {
	pfx := []byte(prefixQueue)
	it, err := s.db.NewIter(&pebble.IterOptions{
		LowerBound: pfx,
		UpperBound: PrefixUpperBound(pfx),
	})
	if err != nil {
		return fmt.Errorf("scan initial queue sizes: %w", err)
	}
	defer it.Close()

	sizes := make(map[string]int64)
	for it.First(); it.Valid(); it.Next() {
		rest := bytes.TrimPrefix(it.Key(), pfx)
		slash := bytes.IndexByte(rest, '/')
		if slash <= 0 {
			continue
		}
		dbName := string(rest[:slash])
		val, err := it.ValueAndErr()
		if err != nil {
			return err
		}
		sizes[dbName] += int64(len(it.Key()) + len(val))
	}
	if err := it.Error(); err != nil {
		return err
	}
	s.mu.Lock()
	s.logicalBytes = sizes
	s.mu.Unlock()
	return nil
}

func (s *PebbleStore) addLogicalBytes(dbName string, delta int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v := s.logicalBytes[dbName] + delta
	if v < 0 {
		v = 0
	}
	s.logicalBytes[dbName] = v
}

func (s *PebbleStore) setLogicalBytes(dbName string, val int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if val <= 0 {
		delete(s.logicalBytes, dbName)
		return
	}
	s.logicalBytes[dbName] = val
}

// GetDBState reads meta/{db}/state; returns (nil, nil) if not found.
func (s *PebbleStore) GetDBState(dbName string) (*model.DBState, error) {
	val, closer, err := s.db.Get(DBStateKey(dbName))
	if errors.Is(err, pebble.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get db state %s: %w", dbName, err)
	}
	defer closer.Close()

	var st model.DBState
	if err := json.Unmarshal(val, &st); err != nil {
		return nil, fmt.Errorf("unmarshal db state %s: %w", dbName, err)
	}
	return &st, nil
}

// SaveDBState persists meta/{db}/state synchronously.
func (s *PebbleStore) SaveDBState(st *model.DBState) error {
	if st == nil {
		return fmt.Errorf("nil DBState")
	}
	copySt := *st
	copySt.UpdatedAt = time.Now().UTC()
	raw, err := json.Marshal(&copySt)
	if err != nil {
		return fmt.Errorf("marshal db state %s: %w", st.DB, err)
	}
	return s.db.Set(DBStateKey(st.DB), raw, pebble.Sync)
}

// ListDBStates returns all persisted database states.
func (s *PebbleStore) ListDBStates() ([]model.DBState, error) {
	pfx := MetaPrefix()
	it, err := s.db.NewIter(&pebble.IterOptions{
		LowerBound: pfx,
		UpperBound: PrefixUpperBound(pfx),
	})
	if err != nil {
		return nil, err
	}
	defer it.Close()

	var out []model.DBState
	for it.First(); it.Valid(); it.Next() {
		if !bytes.HasSuffix(it.Key(), []byte("/state")) {
			continue
		}
		val, err := it.ValueAndErr()
		if err != nil {
			return nil, err
		}
		var st model.DBState
		if err := json.Unmarshal(val, &st); err != nil {
			return nil, err
		}
		out = append(out, st)
	}
	return out, it.Error()
}

// SaveTableMeta persists a versioned relation schema snapshot in meta/{db}/rel/{oid}/{ver}.
func (s *PebbleStore) SaveTableMeta(dbName string, meta *model.TableMeta) error {
	if meta == nil {
		return fmt.Errorf("nil TableMeta")
	}
	raw, err := json.Marshal(meta)
	if err != nil {
		return err
	}
	return s.db.Set(RelMetaKey(dbName, meta.TableOID, meta.SchemaVer), raw, pebble.Sync)
}

// GetTableMeta fetches a specific versioned TableMeta; returns (nil, nil) if absent.
func (s *PebbleStore) GetTableMeta(dbName string, tableOID, schemaVer uint32) (*model.TableMeta, error) {
	val, closer, err := s.db.Get(RelMetaKey(dbName, tableOID, schemaVer))
	if errors.Is(err, pebble.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer closer.Close()

	var m model.TableMeta
	if err := json.Unmarshal(val, &m); err != nil {
		return nil, err
	}
	return &m, nil
}

// GetLatestTableMeta returns the highest schema_ver stored for tableOID.
func (s *PebbleStore) GetLatestTableMeta(dbName string, tableOID uint32) (*model.TableMeta, error) {
	pfx := RelMetaOIDPrefix(dbName, tableOID)
	it, err := s.db.NewIter(&pebble.IterOptions{
		LowerBound: pfx,
		UpperBound: PrefixUpperBound(pfx),
	})
	if err != nil {
		return nil, err
	}
	defer it.Close()

	if !it.Last() {
		return nil, it.Error()
	}
	val, err := it.ValueAndErr()
	if err != nil {
		return nil, err
	}
	var m model.TableMeta
	if err := json.Unmarshal(val, &m); err != nil {
		return nil, err
	}
	return &m, nil
}

// SaveBackfillState persists per-table typed keyset progress and deferred index metadata.
func (s *PebbleStore) SaveBackfillState(dbName string, st *model.BackfillTableState) error {
	if st == nil {
		return fmt.Errorf("nil BackfillTableState")
	}
	copySt := *st
	copySt.UpdatedAt = time.Now().UTC()
	raw, err := json.Marshal(&copySt)
	if err != nil {
		return err
	}
	return s.db.Set(BackfillStateKey(dbName, st.Table), raw, pebble.Sync)
}

// GetBackfillState reads per-table backfill state; returns (nil, nil) if not found.
func (s *PebbleStore) GetBackfillState(dbName, table string) (*model.BackfillTableState, error) {
	val, closer, err := s.db.Get(BackfillStateKey(dbName, table))
	if errors.Is(err, pebble.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer closer.Close()

	var st model.BackfillTableState
	if err := json.Unmarshal(val, &st); err != nil {
		return nil, err
	}
	return &st, nil
}

// ListBackfillStates lists all table backfill states for a database.
func (s *PebbleStore) ListBackfillStates(dbName string) ([]model.BackfillTableState, error) {
	pfx := BackfillStateDBPrefix(dbName)
	it, err := s.db.NewIter(&pebble.IterOptions{
		LowerBound: pfx,
		UpperBound: PrefixUpperBound(pfx),
	})
	if err != nil {
		return nil, err
	}
	defer it.Close()

	var out []model.BackfillTableState
	for it.First(); it.Valid(); it.Next() {
		val, err := it.ValueAndErr()
		if err != nil {
			return nil, err
		}
		var st model.BackfillTableState
		if err := json.Unmarshal(val, &st); err != nil {
			return nil, err
		}
		out = append(out, st)
	}
	return out, it.Error()
}

// WriteBackfillChunk persists a Keyset backfill chunk under bf_chunk/{db}/{table}/{chunkID}/.
func (s *PebbleStore) WriteBackfillChunk(dbName, table string, chunkID uint64, events []*model.QueueEvent) error {
	batch := s.db.NewBatch()
	defer batch.Close()

	for i, ev := range events {
		wire, err := model.MarshalQueueEvent(ev)
		if err != nil {
			return err
		}
		if err := batch.Set(BFChunkKey(dbName, table, chunkID, uint32(i+1)), wire, nil); err != nil {
			return err
		}
	}
	return batch.Commit(pebble.Sync)
}

// ReadBackfillChunk reads all ordered rows of a watermark chunk from bf_chunk/.
func (s *PebbleStore) ReadBackfillChunk(dbName, table string, chunkID uint64) ([]*model.QueueEvent, error) {
	pfx := BFChunkPrefix(dbName, table, chunkID)
	it, err := s.db.NewIter(&pebble.IterOptions{
		LowerBound: pfx,
		UpperBound: PrefixUpperBound(pfx),
	})
	if err != nil {
		return nil, err
	}
	defer it.Close()

	var out []*model.QueueEvent
	for it.First(); it.Valid(); it.Next() {
		val, err := it.ValueAndErr()
		if err != nil {
			return nil, err
		}
		ev, err := model.UnmarshalQueueEvent(val)
		if err != nil {
			return nil, err
		}
		out = append(out, ev)
	}
	return out, it.Error()
}

// DeleteBackfillChunk removes an aborted or superseded chunk from bf_chunk/.
func (s *PebbleStore) DeleteBackfillChunk(dbName, table string, chunkID uint64) error {
	pfx := BFChunkPrefix(dbName, table, chunkID)
	batch := s.db.NewBatch()
	defer batch.Close()
	if err := batch.DeleteRange(pfx, PrefixUpperBound(pfx), nil); err != nil {
		return err
	}
	return batch.Commit(pebble.Sync)
}

// ClearTableBackfillChunks deletes all pending chunks for a table (e.g. upon TRUNCATE).
func (s *PebbleStore) ClearTableBackfillChunks(dbName, table string) error {
	pfx := BFChunkTablePrefix(dbName, table)
	batch := s.db.NewBatch()
	defer batch.Close()
	if err := batch.DeleteRange(pfx, PrefixUpperBound(pfx), nil); err != nil {
		return err
	}
	return batch.Commit(pebble.Sync)
}

// AppendTxEvents atomically writes a committed transaction's events and advances confirmed_lsn.
func (s *PebbleStore) AppendTxEvents(dbName string, commitLSN, txEndLSN uint64, events []*model.QueueEvent) error {
	batch := s.db.NewBatch()
	defer batch.Close()

	var added int64
	for i, ev := range events {
		wire, err := model.MarshalQueueEvent(ev)
		if err != nil {
			return err
		}
		k := QueueKey(dbName, commitLSN, uint32(i+1))
		if err := batch.Set(k, wire, nil); err != nil {
			return err
		}
		added += int64(len(k) + len(wire))
	}
	if err := s.stageConfirmedLSN(batch, dbName, txEndLSN); err != nil {
		return err
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		return err
	}
	if added > 0 {
		s.addLogicalBytes(dbName, added)
	}
	return nil
}

// WriteWatermarkBarrierAndEvents atomically injects OpBackfillChunkBarrier (seq=0)
// followed by windowEvents (seq>=1) at closeLSN and advances confirmed_lsn to closeTxEndLSN (§3.2).
func (s *PebbleStore) WriteWatermarkBarrierAndEvents(
	dbName string,
	closeLSN, closeTxEndLSN uint64,
	barrier *model.QueueEvent,
	windowEvents []*model.QueueEvent,
) error {
	if barrier == nil {
		return fmt.Errorf("nil barrier event")
	}
	batch := s.db.NewBatch()
	defer batch.Close()

	var added int64
	bWire, err := model.MarshalQueueEvent(barrier)
	if err != nil {
		return err
	}
	bKey := QueueKey(dbName, closeLSN, 0)
	if err := batch.Set(bKey, bWire, nil); err != nil {
		return err
	}
	added += int64(len(bKey) + len(bWire))

	for i, ev := range windowEvents {
		wire, err := model.MarshalQueueEvent(ev)
		if err != nil {
			return err
		}
		k := QueueKey(dbName, closeLSN, uint32(i+1))
		if err := batch.Set(k, wire, nil); err != nil {
			return err
		}
		added += int64(len(k) + len(wire))
	}
	if err := s.stageConfirmedLSN(batch, dbName, closeTxEndLSN); err != nil {
		return err
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		return err
	}
	s.addLogicalBytes(dbName, added)
	return nil
}

// AppendTxTmpBatch spills a slice of an active large transaction to tx_tmp/{db}/{xid}/{seq}.
func (s *PebbleStore) AppendTxTmpBatch(dbName string, xid uint32, startSeq uint32, events []*model.QueueEvent) error {
	batch := s.db.NewBatch()
	defer batch.Close()

	for i, ev := range events {
		wire, err := model.MarshalQueueEvent(ev)
		if err != nil {
			return err
		}
		if err := batch.Set(TxTmpKey(dbName, xid, startSeq+uint32(i)), wire, nil); err != nil {
			return err
		}
	}
	return batch.Commit(pebble.Sync)
}

// PromoteTxTmpToQueue moves spilled events from tx_tmp to q/{db}/{commitLSN}/ in batches,
// advancing confirmed_lsn and deleting tx_tmp atomically only in the final batch (§3.3).
func (s *PebbleStore) PromoteTxTmpToQueue(dbName string, xid uint32, commitLSN, txEndLSN uint64, batchSize int) (int, error) {
	if batchSize <= 0 {
		batchSize = 5000
	}
	pfx := TxTmpXIDPrefix(dbName, xid)
	it, err := s.db.NewIter(&pebble.IterOptions{
		LowerBound: pfx,
		UpperBound: PrefixUpperBound(pfx),
	})
	if err != nil {
		return 0, err
	}
	defer it.Close()

	var total int
	var seq uint32
	for valid := it.First(); valid; {
		batch := s.db.NewBatch()
		var batchAdded int64
		count := 0
		for valid && count < batchSize {
			val, err := it.ValueAndErr()
			if err != nil {
				batch.Close()
				return total, err
			}
			seq++
			k := QueueKey(dbName, commitLSN, seq)
			if err := batch.Set(k, val, nil); err != nil {
				batch.Close()
				return total, err
			}
			batchAdded += int64(len(k) + len(val))
			total++
			count++
			valid = it.Next()
		}
		isFinal := !valid
		if isFinal {
			if err := batch.DeleteRange(pfx, PrefixUpperBound(pfx), nil); err != nil {
				batch.Close()
				return total, err
			}
			if err := s.stageConfirmedLSN(batch, dbName, txEndLSN); err != nil {
				batch.Close()
				return total, err
			}
		}
		if err := batch.Commit(pebble.Sync); err != nil {
			batch.Close()
			return total, err
		}
		batch.Close()
		s.addLogicalBytes(dbName, batchAdded)
	}
	if err := it.Error(); err != nil {
		return total, err
	}
	if total == 0 {
		// Empty spilled tx edge case: still clean prefix and advance confirmed_lsn.
		batch := s.db.NewBatch()
		defer batch.Close()
		if err := batch.DeleteRange(pfx, PrefixUpperBound(pfx), nil); err != nil {
			return 0, err
		}
		if err := s.stageConfirmedLSN(batch, dbName, txEndLSN); err != nil {
			return 0, err
		}
		if err := batch.Commit(pebble.Sync); err != nil {
			return 0, err
		}
	}
	return total, nil
}

// RecoverQueueTail cleans partial unconfirmed tail records (lsn > confirmed_lsn) and tx_tmp (§3.3).
func (s *PebbleStore) RecoverQueueTail(dbName string) (int, error) {
	st, err := s.GetDBState(dbName)
	if err != nil {
		return 0, err
	}
	var confirmed uint64
	if st != nil {
		confirmed = st.ConfirmedLSN
	}

	qPfx := QueueDBPrefix(dbName)
	it, err := s.db.NewIter(&pebble.IterOptions{
		LowerBound: qPfx,
		UpperBound: PrefixUpperBound(qPfx),
	})
	if err != nil {
		return 0, err
	}

	var firstUnconfirmed []byte
	var droppedCount int
	var keptBytes int64
	for it.First(); it.Valid(); it.Next() {
		lsn, _, err := ParseQueueKey(dbName, it.Key())
		if err != nil {
			it.Close()
			return 0, err
		}
		if lsn > confirmed {
			if firstUnconfirmed == nil {
				firstUnconfirmed = append([]byte(nil), it.Key()...)
			}
			droppedCount++
		} else {
			val, err := it.ValueAndErr()
			if err != nil {
				it.Close()
				return 0, err
			}
			keptBytes += int64(len(it.Key()) + len(val))
		}
	}
	iterErr := it.Error()
	it.Close()
	if iterErr != nil {
		return 0, iterErr
	}

	batch := s.db.NewBatch()
	defer batch.Close()
	if firstUnconfirmed != nil {
		if err := batch.DeleteRange(firstUnconfirmed, PrefixUpperBound(qPfx), nil); err != nil {
			return 0, err
		}
	}
	txPfx := TxTmpDBPrefix(dbName)
	if err := batch.DeleteRange(txPfx, PrefixUpperBound(txPfx), nil); err != nil {
		return 0, err
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		return 0, err
	}
	s.setLogicalBytes(dbName, keptBytes)
	return droppedCount, nil
}

// ReadQueueBatch reads up to limit events strictly bounded by key_lsn <= maxConfirmedLSN (§3.3 / §3.4).
func (s *PebbleStore) ReadQueueBatch(dbName string, maxConfirmedLSN uint64, limit int) ([]QueueRecord, error) {
	if limit <= 0 {
		limit = 500
	}
	pfx := QueueDBPrefix(dbName)
	it, err := s.db.NewIter(&pebble.IterOptions{
		LowerBound: pfx,
		UpperBound: PrefixUpperBound(pfx),
	})
	if err != nil {
		return nil, err
	}
	defer it.Close()

	var recs []QueueRecord
	for it.First(); it.Valid() && len(recs) < limit; it.Next() {
		lsn, seq, err := ParseQueueKey(dbName, it.Key())
		if err != nil {
			return nil, err
		}
		if lsn > maxConfirmedLSN {
			break
		}
		val, err := it.ValueAndErr()
		if err != nil {
			return nil, err
		}
		ev, err := model.UnmarshalQueueEvent(val)
		if err != nil {
			return nil, fmt.Errorf("unmarshal queue record lsn=%x seq=%d: %w", lsn, seq, err)
		}
		keyCopy := append([]byte(nil), it.Key()...)
		recs = append(recs, QueueRecord{
			Key:       keyCopy,
			CommitLSN: lsn,
			Seq:       seq,
			RawBytes:  int64(len(keyCopy) + len(val)),
			Event:     ev,
		})
	}
	return recs, it.Error()
}

// AckQueueRange atomically deletes [firstKey, lastKey] via DeleteRange, advances applied_lsn,
// optionally commits BackfillAckUpdate (deleting bf_chunk & saving BackfillTableState),
// and triggers range compaction when deleted bytes reach CompactDeleteThresholdMB (§2.3 / §3.5).
func (s *PebbleStore) AckQueueRange(
	dbName string,
	firstKey, lastKey []byte,
	appliedLSN uint64,
	droppedBytes int64,
	bfAck *BackfillAckUpdate,
) error {
	batch := s.db.NewBatch()
	defer batch.Close()

	if len(firstKey) > 0 && len(lastKey) > 0 {
		if err := batch.DeleteRange(firstKey, NextKey(lastKey), nil); err != nil {
			return err
		}
	}
	if err := s.stageAppliedLSN(batch, dbName, appliedLSN); err != nil {
		return err
	}
	if bfAck != nil {
		bfPfx := BFChunkPrefix(dbName, bfAck.Table, bfAck.ChunkID)
		if err := batch.DeleteRange(bfPfx, PrefixUpperBound(bfPfx), nil); err != nil {
			return err
		}
		if bfAck.State != nil {
			copySt := *bfAck.State
			copySt.UpdatedAt = time.Now().UTC()
			raw, err := json.Marshal(&copySt)
			if err != nil {
				return err
			}
			if err := batch.Set(BackfillStateKey(dbName, bfAck.Table), raw, nil); err != nil {
				return err
			}
		}
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		return err
	}

	if droppedBytes > 0 {
		s.addLogicalBytes(dbName, -droppedBytes)
		totalDel := s.deletedSinceCompact.Add(droppedBytes)
		thresh := s.cfg.CompactDeleteThresholdMB << 20
		if thresh > 0 && totalDel >= thresh {
			s.deletedSinceCompact.Store(0)
			_ = s.CompactQueue(dbName)
		}
	}
	return nil
}

// CompactQueue runs an explicit range compaction on q/{db}/ to reclaim tombstones.
func (s *PebbleStore) CompactQueue(dbName string) error {
	pfx := QueueDBPrefix(dbName)
	if err := s.db.Compact(pfx, PrefixUpperBound(pfx), false); err != nil {
		return err
	}
	s.compactionsTotal.Add(1)
	s.mu.RLock()
	cb := s.onCompact
	s.mu.RUnlock()
	if cb != nil {
		cb()
	}
	return nil
}

// ForceCompactAll compacts queue and temporary prefixes across all databases (§2.3).
func (s *PebbleStore) ForceCompactAll() error {
	for _, p := range [][]byte{[]byte(prefixQueue), []byte(prefixBFChunk), []byte(prefixTxTmp)} {
		if err := s.db.Compact(p, PrefixUpperBound(p), false); err != nil {
			return err
		}
	}
	s.compactionsTotal.Add(1)
	s.mu.RLock()
	cb := s.onCompact
	s.mu.RUnlock()
	if cb != nil {
		cb()
	}
	return nil
}

// CompactionsTotal returns the total explicit compactions performed.
func (s *PebbleStore) CompactionsTotal() int64 {
	return s.compactionsTotal.Load()
}

// DiskSpaceUsageBytes returns physical SST + WAL disk space reported by Pebble Metrics.
func (s *PebbleStore) DiskSpaceUsageBytes() uint64 {
	return s.db.Metrics().DiskSpaceUsage()
}

// LogicalQueueBytes returns estimated queued payload bytes for a single DB.
func (s *PebbleStore) LogicalQueueBytes(dbName string) int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.logicalBytes[dbName]
}

// TotalLogicalQueueBytes returns total logical queued bytes across all databases.
func (s *PebbleStore) TotalLogicalQueueBytes() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var sum int64
	for _, v := range s.logicalBytes {
		sum += v
	}
	return sum
}

// AppendDLQ records a failed apply event under dlq/{db}/{ts}/{seq} and returns its encoded key ID.
func (s *PebbleStore) AppendDLQ(dbName string, ev *model.QueueEvent, applyErr string, retryCount int) (string, error) {
	ts := uint64(time.Now().UTC().UnixNano())
	seq := s.dlqSeq.Add(1)
	k := DLQKey(dbName, ts, seq)
	encodedKey := base64.RawURLEncoding.EncodeToString(k)

	entry := model.DLQEntry{
		Key:        encodedKey,
		DB:         dbName,
		Error:      applyErr,
		RetryCount: retryCount,
		FailedAt:   time.Now().UTC(),
	}
	if ev != nil {
		entry.Event = *ev
	}
	raw, err := json.Marshal(&entry)
	if err != nil {
		return "", err
	}
	if err := s.db.Set(k, raw, pebble.Sync); err != nil {
		return "", err
	}
	return encodedKey, nil
}

// ListDLQ returns paginated DLQ entries for a database.
func (s *PebbleStore) ListDLQ(dbName string, offset, limit int) ([]model.DLQEntry, int, error) {
	if limit <= 0 {
		limit = 50
	}
	if offset < 0 {
		offset = 0
	}
	pfx := DLQDBPrefix(dbName)
	it, err := s.db.NewIter(&pebble.IterOptions{
		LowerBound: pfx,
		UpperBound: PrefixUpperBound(pfx),
	})
	if err != nil {
		return nil, 0, err
	}
	defer it.Close()

	var total int
	var out []model.DLQEntry
	for it.First(); it.Valid(); it.Next() {
		if total >= offset && len(out) < limit {
			val, err := it.ValueAndErr()
			if err != nil {
				return nil, 0, err
			}
			var entry model.DLQEntry
			if err := json.Unmarshal(val, &entry); err != nil {
				return nil, 0, err
			}
			if entry.Key == "" {
				entry.Key = base64.RawURLEncoding.EncodeToString(it.Key())
			}
			out = append(out, entry)
		}
		total++
	}
	return out, total, it.Error()
}

// GetDLQByKeys fetches specific DLQ entries by their encoded Key strings (or all if keys is empty).
func (s *PebbleStore) GetDLQByKeys(dbName string, keys []string) ([]model.DLQEntry, error) {
	if len(keys) == 0 {
		entries, _, err := s.ListDLQ(dbName, 0, 10000)
		return entries, err
	}
	pfx := DLQDBPrefix(dbName)
	var out []model.DLQEntry
	for _, encoded := range keys {
		rawKey, err := base64.RawURLEncoding.DecodeString(strings.TrimSpace(encoded))
		if err != nil || !bytes.HasPrefix(rawKey, pfx) {
			return nil, fmt.Errorf("invalid dlq key %q for db %s", encoded, dbName)
		}
		val, closer, err := s.db.Get(rawKey)
		if errors.Is(err, pebble.ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		var entry model.DLQEntry
		err = json.Unmarshal(val, &entry)
		closer.Close()
		if err != nil {
			return nil, err
		}
		entry.Key = encoded
		out = append(out, entry)
	}
	return out, nil
}

// DeleteDLQByKeys deletes the specified DLQ entries (or all for dbName when keys is empty).
func (s *PebbleStore) DeleteDLQByKeys(dbName string, keys []string) (int, error) {
	pfx := DLQDBPrefix(dbName)
	batch := s.db.NewBatch()
	defer batch.Close()

	if len(keys) == 0 {
		it, err := s.db.NewIter(&pebble.IterOptions{
			LowerBound: pfx,
			UpperBound: PrefixUpperBound(pfx),
		})
		if err != nil {
			return 0, err
		}
		count := 0
		for it.First(); it.Valid(); it.Next() {
			count++
		}
		iterErr := it.Error()
		it.Close()
		if iterErr != nil {
			return 0, iterErr
		}
		if err := batch.DeleteRange(pfx, PrefixUpperBound(pfx), nil); err != nil {
			return 0, err
		}
		return count, batch.Commit(pebble.Sync)
	}

	deleted := 0
	for _, encoded := range keys {
		rawKey, err := base64.RawURLEncoding.DecodeString(strings.TrimSpace(encoded))
		if err != nil || !bytes.HasPrefix(rawKey, pfx) {
			return 0, fmt.Errorf("invalid dlq key %q for db %s", encoded, dbName)
		}
		if err := batch.Delete(rawKey, nil); err != nil {
			return 0, err
		}
		deleted++
	}
	return deleted, batch.Commit(pebble.Sync)
}

func (s *PebbleStore) stageConfirmedLSN(batch *pebble.Batch, dbName string, txEndLSN uint64) error {
	if txEndLSN == 0 {
		return nil
	}
	st, err := s.GetDBState(dbName)
	if err != nil {
		return err
	}
	if st == nil {
		st = &model.DBState{DB: dbName, Status: model.StateNew}
	}
	if txEndLSN > st.ConfirmedLSN {
		st.ConfirmedLSN = txEndLSN
	}
	st.UpdatedAt = time.Now().UTC()
	raw, err := json.Marshal(st)
	if err != nil {
		return err
	}
	return batch.Set(DBStateKey(dbName), raw, nil)
}

func (s *PebbleStore) stageAppliedLSN(batch *pebble.Batch, dbName string, appliedLSN uint64) error {
	if appliedLSN == 0 {
		return nil
	}
	st, err := s.GetDBState(dbName)
	if err != nil {
		return err
	}
	if st == nil {
		st = &model.DBState{DB: dbName, Status: model.StateNew}
	}
	if appliedLSN > st.AppliedLSN {
		st.AppliedLSN = appliedLSN
	}
	st.UpdatedAt = time.Now().UTC()
	raw, err := json.Marshal(st)
	if err != nil {
		return err
	}
	return batch.Set(DBStateKey(dbName), raw, nil)
}
