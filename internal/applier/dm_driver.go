package applier

import (
	"container/list"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"sync"

	"gitee.com/chunanyong/dm"

	"github.com/muidea/pg2dm-sync/internal/config"
	"github.com/muidea/pg2dm-sync/internal/ddl"
	"github.com/muidea/pg2dm-sync/internal/model"
)

// BuildDMDSN constructs the pure-Go Dameng DSN with LobMode=1, timeouts, and SSL cert options (§3.5 / §6.1).
func BuildDMDSN(cfg config.TargetDMConfig) string {
	u := url.UserPassword(cfg.User, cfg.Password)
	q := url.Values{}
	lobMode := cfg.LOBMode
	if lobMode < 1 || lobMode > 2 {
		lobMode = 1
	}
	q.Set("LobMode", strconv.Itoa(lobMode))
	if ms := int(cfg.ConnectTimeout.Duration.Milliseconds()); ms > 0 {
		q.Set("connectTimeout", strconv.Itoa(ms))
	}
	if sec := int(cfg.ReadTimeout.Duration.Seconds()); sec > 0 {
		q.Set("socketTimeout", strconv.Itoa(sec))
	}
	if strings.TrimSpace(cfg.SSLFilesPath) != "" {
		q.Set("sslFilesPath", strings.TrimSpace(cfg.SSLFilesPath))
	}
	if strings.TrimSpace(cfg.SSLCertPath) != "" {
		q.Set("sslCertPath", strings.TrimSpace(cfg.SSLCertPath))
	}
	if strings.TrimSpace(cfg.SSLKeyPath) != "" {
		q.Set("sslKeyPath", strings.TrimSpace(cfg.SSLKeyPath))
	}
	return fmt.Sprintf("dm://%s@%s:%d?%s", u.String(), cfg.Host, cfg.Port, q.Encode())
}

// WrapDMArg converts a tri-state ColValueData into a DM8 Go driver bind value (§4.2).
func WrapDMArg(col model.ColumnMeta, cv model.ColValueData) any {
	if cv.Kind == model.ColNull {
		return nil
	}
	dt := strings.ToUpper(col.DMType)
	switch {
	case dt == "TINYINT" && (strings.EqualFold(col.PGType, "bool") || strings.EqualFold(col.PGType, "boolean")):
		s := strings.TrimSpace(strings.ToLower(string(cv.Data)))
		if s == "t" || s == "true" || s == "1" {
			return 1
		}
		return 0
	case dt == "BLOB":
		return dm.NewBlob(cv.Data)
	case dt == "CLOB":
		return dm.NewClob(string(cv.Data))
	default:
		return string(cv.Data)
	}
}

// WrapPKArg converts a TypedPKValue into a bind argument matching its column type.
func WrapPKArg(meta *model.TableMeta, pk model.TypedPKValue) any {
	cm, ok := meta.ColByName(pk.Col)
	if !ok {
		return pk.TextVal
	}
	return WrapDMArg(cm, model.ColValueData{Name: pk.Col, Kind: model.ColValue, Data: []byte(pk.TextVal)})
}

// IsDMUniqueConflict detects DM8 primary/unique constraint violations (-6602, etc.).
func IsDMUniqueConflict(err error) bool {
	if err == nil {
		return false
	}
	var dmErr *dm.DmError
	if errors.As(err, &dmErr) && dmErr.ErrCode == -6602 {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "-6602") ||
		strings.Contains(msg, "unique constraint") ||
		strings.Contains(msg, "唯一性约束")
}

// IsDMTransientError classifies network, timeout, and deadlock errors eligible for backoff retry (§5.2).
func IsDMTransientError(err error) bool {
	if err == nil {
		return false
	}
	var dmErr *dm.DmError
	if errors.As(err, &dmErr) {
		// Deadlock / lock timeout / communication errors in DM8
		switch dmErr.ErrCode {
		case -6407, -70028, -70019, -510, -511:
			return true
		}
	}
	msg := strings.ToLower(err.Error())
	for _, sub := range []string{"timeout", "connection", "broken pipe", "eof", "reset by peer", "deadlock", "lock wait", "锁超时"} {
		if strings.Contains(msg, sub) {
			return true
		}
	}
	return false
}

// StmtKey identifies a cached prepared statement bound to a dedicated connection & schema version (§3.5).
type StmtKey struct {
	TableOID  uint32
	SchemaVer uint32
	SQL       string
}

type stmtEntry struct {
	key  StmtKey
	stmt *sql.Stmt
}

// StmtLRU caches Prepared Statements for a single dedicated DM8 connection and invalidates on DDL.
type StmtLRU struct {
	capacity int
	mu       sync.Mutex
	ll       *list.List
	items    map[StmtKey]*list.Element
}

// NewStmtLRU creates an LRU statement cache bounded by capacity.
func NewStmtLRU(capacity int) *StmtLRU {
	if capacity <= 0 {
		capacity = 256
	}
	return &StmtLRU{
		capacity: capacity,
		ll:       list.New(),
		items:    make(map[StmtKey]*list.Element),
	}
}

// GetOrPrepare returns a cached statement on tx/conn or prepares and caches it.
// Note: for dedicated connection usage, statements are prepared on *sql.Conn so they stay valid across txs.
func (c *StmtLRU) GetOrPrepare(ctx context.Context, conn *sql.Conn, key StmtKey) (*sql.Stmt, error) {
	c.mu.Lock()
	if el, ok := c.items[key]; ok {
		c.ll.MoveToFront(el)
		stmt := el.Value.(*stmtEntry).stmt
		c.mu.Unlock()
		return stmt, nil
	}
	c.mu.Unlock()

	stmt, err := conn.PrepareContext(ctx, key.SQL)
	if err != nil {
		return nil, err
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.items[key]; ok {
		c.ll.MoveToFront(el)
		_ = stmt.Close()
		return el.Value.(*stmtEntry).stmt, nil
	}
	el := c.ll.PushFront(&stmtEntry{key: key, stmt: stmt})
	c.items[key] = el
	for c.ll.Len() > c.capacity {
		oldest := c.ll.Back()
		if oldest == nil {
			break
		}
		ent := oldest.Value.(*stmtEntry)
		c.ll.Remove(oldest)
		delete(c.items, ent.key)
		_ = ent.stmt.Close()
	}
	return stmt, nil
}

// InvalidateTable closes and evicts all cached statements belonging to tableOID upon DDL evolution (§3.5).
func (c *StmtLRU) InvalidateTable(tableOID uint32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for k, el := range c.items {
		if k.TableOID == tableOID {
			c.ll.Remove(el)
			delete(c.items, k)
			_ = el.Value.(*stmtEntry).stmt.Close()
		}
	}
}

// CloseAll closes all cached prepared statements.
func (c *StmtLRU) CloseAll() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for k, el := range c.items {
		_ = el.Value.(*stmtEntry).stmt.Close()
		delete(c.items, k)
	}
	c.ll.Init()
}

// TargetExecutor abstracts DM8 DML/DDL execution so Applier works identically against
// live Dameng DB8 (*DMTargetExecutor) and deterministic test doubles.
type TargetExecutor interface {
	ApplySteps(ctx context.Context, steps []ApplyStep, lookup MetaLookup) (partialZeroRows []ApplyStep, err error)
	ApplyBackfillChunk(ctx context.Context, meta *model.TableMeta, rows []*model.QueueEvent) error
	ExecDDL(ctx context.Context, tableOID uint32, sqls []string) error
	EnsureIndexOnline(ctx context.Context, meta *model.TableMeta, idx model.IndexMeta) error
	Close() error
}

type dmWorkerSlot struct {
	mu   sync.Mutex
	conn *sql.Conn
	lru  *StmtLRU
}

func (s *dmWorkerSlot) reset() {
	if s.lru != nil {
		s.lru.CloseAll()
		s.lru = nil
	}
	if s.conn != nil {
		_ = s.conn.Close()
		s.conn = nil
	}
}

func (s *dmWorkerSlot) ensure(ctx context.Context, db *sql.DB, cap int) (*sql.Conn, *StmtLRU, error) {
	if s.conn != nil && s.lru != nil {
		return s.conn, s.lru, nil
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, nil, err
	}
	s.conn = conn
	s.lru = NewStmtLRU(cap)
	return s.conn, s.lru, nil
}

// DMTargetExecutor implements TargetExecutor over gitee.com/chunanyong/dm with per-DB dedicated connections & DDL pool.
type DMTargetExecutor struct {
	db             *sql.DB
	identCase      string
	sslMode        string
	hasSSLPaths    bool
	mu             sync.Mutex
	workerSlots    map[string]*dmWorkerSlot
	cacheCap       int
	writeBatchSize int
}

// OpenDM opens a connection pool to Dameng DM8 with LobMode=1.
func OpenDM(cfg config.TargetDMConfig) (*DMTargetExecutor, error) {
	dsn := BuildDMDSN(cfg)
	db, err := sql.Open("dm", dsn)
	if err != nil {
		return nil, fmt.Errorf("open dm pool: %w", err)
	}
	db.SetMaxOpenConns(cfg.MaxOpenConns)
	db.SetMaxIdleConns(cfg.MaxIdleConns)
	hasSSL := strings.TrimSpace(cfg.SSLFilesPath) != "" ||
		(strings.TrimSpace(cfg.SSLCertPath) != "" && strings.TrimSpace(cfg.SSLKeyPath) != "")
	return &DMTargetExecutor{
		db:             db,
		identCase:      cfg.IdentifierCase,
		sslMode:        cfg.SSLMode,
		hasSSLPaths:    hasSSL,
		workerSlots:    make(map[string]*dmWorkerSlot),
		cacheCap:       cfg.StmtCacheSize,
		writeBatchSize: 3000,
	}, nil
}

// SetWriteBatchSize configures the per-transaction DM8 commit size for backfill chunks.
func (e *DMTargetExecutor) SetWriteBatchSize(n int) {
	if n > 0 {
		e.writeBatchSize = n
	}
}

// VerifySSLRequired verifies DM8 transport encryption when target_dm.ssl_mode="require" (§5.4).
func (e *DMTargetExecutor) VerifySSLRequired(ctx context.Context) error {
	if e.sslMode != "require" {
		return nil
	}
	var enabled int
	if err := e.db.QueryRowContext(ctx, `SELECT CAST(SF_GET_PARA_VALUE(2, 'ENABLE_ENCRYPT') AS INT) FROM DUAL`).Scan(&enabled); err != nil {
		if e.hasSSLPaths {
			return nil
		}
		return fmt.Errorf("target_dm.ssl_mode=require verification failed: %w", err)
	}
	if enabled <= 0 && !e.hasSSLPaths {
		return fmt.Errorf("target_dm.ssl_mode=require refused plaintext connection (DM8 ENABLE_ENCRYPT=%d and no ssl_files_path/ssl_cert_path configured)", enabled)
	}
	return nil
}

// DB exposes *sql.DB for DM parameter probing and reconciliation queries.
func (e *DMTargetExecutor) DB() *sql.DB { return e.db }

func (e *DMTargetExecutor) getWorkerSlot(workerKey string) *dmWorkerSlot {
	e.mu.Lock()
	defer e.mu.Unlock()
	slot, ok := e.workerSlots[workerKey]
	if !ok {
		slot = &dmWorkerSlot{}
		e.workerSlots[workerKey] = slot
	}
	return slot
}

func isConnBrokenError(err error) bool {
	return errors.Is(err, driver.ErrBadConn) || errors.Is(err, sql.ErrConnDone) || IsDMTransientError(err)
}

// Close closes dedicated connections, statement caches, and the pool.
func (e *DMTargetExecutor) Close() error {
	e.mu.Lock()
	slots := make([]*dmWorkerSlot, 0, len(e.workerSlots))
	for k, sl := range e.workerSlots {
		slots = append(slots, sl)
		delete(e.workerSlots, k)
	}
	e.mu.Unlock()

	for _, sl := range slots {
		sl.mu.Lock()
		sl.reset()
		sl.mu.Unlock()
	}
	if e.db != nil {
		return e.db.Close()
	}
	return nil
}

// ExecDDL executes DDL on an independent non-DML connection and invalidates stale prepared statements (§3.5).
func (e *DMTargetExecutor) ExecDDL(ctx context.Context, tableOID uint32, sqls []string) error {
	e.mu.Lock()
	slots := make([]*dmWorkerSlot, 0, len(e.workerSlots))
	for _, sl := range e.workerSlots {
		slots = append(slots, sl)
	}
	e.mu.Unlock()

	for _, sl := range slots {
		sl.mu.Lock()
		if sl.lru != nil {
			sl.lru.InvalidateTable(tableOID)
		}
		sl.mu.Unlock()
	}

	for _, q := range sqls {
		if strings.TrimSpace(q) == "" {
			continue
		}
		if _, err := e.db.ExecContext(ctx, q); err != nil {
			// Ignore benign "schema/object already exists" errors during idempotent startup.
			low := strings.ToLower(err.Error())
			if strings.HasPrefix(strings.ToUpper(strings.TrimSpace(q)), "CREATE SCHEMA") &&
				(strings.Contains(low, "exist") || strings.Contains(low, "已存在")) {
				continue
			}
			if strings.HasPrefix(strings.ToUpper(strings.TrimSpace(q)), "CREATE TABLE") &&
				(strings.Contains(low, "exist") || strings.Contains(low, "已存在")) {
				continue
			}
			return fmt.Errorf("exec ddl %q: %w", q, err)
		}
	}
	return nil
}

// EnsureIndexOnline idempotently creates a compatible B-Tree index via CREATE INDEX ... ONLINE (§3.2).
func (e *DMTargetExecutor) EnsureIndexOnline(ctx context.Context, meta *model.TableMeta, idx model.IndexMeta) error {
	var exists int
	schemaUpper := ddl.FormatIdent(meta.DMSchema, e.identCase)
	idxUpper := ddl.FormatIdent(idx.Name, e.identCase)
	_ = e.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM ALL_INDEXES WHERE OWNER = ? AND INDEX_NAME = ?`,
		schemaUpper, idxUpper,
	).Scan(&exists)
	if exists > 0 {
		return nil
	}
	q := ddl.BuildCreateIndexOnlineSQL(meta, idx, e.identCase)
	_, err := e.db.ExecContext(ctx, q)
	if err != nil {
		low := strings.ToLower(err.Error())
		if strings.Contains(low, "exist") || strings.Contains(low, "已存在") {
			return nil
		}
		return err
	}
	return nil
}

// ApplyBackfillChunk inserts a chunk in bounded write_batch_size transactions using 2D array binding ([][]any)
// or prepared INSERT on an isolated pooled connection, falling back to Insert-Only MERGE on partial PK conflict (§3.2 / §3.5).
func (e *DMTargetExecutor) ApplyBackfillChunk(ctx context.Context, meta *model.TableMeta, rows []*model.QueueEvent) error {
	if len(rows) == 0 {
		return nil
	}
	conn, err := e.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()

	lru := NewStmtLRU(max(16, e.cacheCap/4))
	defer lru.CloseAll()

	batchSz := e.writeBatchSize
	if batchSz <= 0 {
		batchSz = 3000
	}
	for start := 0; start < len(rows); start += batchSz {
		end := start + batchSz
		if end > len(rows) {
			end = len(rows)
		}
		if err := e.applyBackfillSubBatch(ctx, conn, lru, meta, rows[start:end]); err != nil {
			return err
		}
	}
	return nil
}

func (e *DMTargetExecutor) applyBackfillSubBatch(ctx context.Context, conn *sql.Conn, lru *StmtLRU, meta *model.TableMeta, rows []*model.QueueEvent) error {
	keyCols := meta.BackfillKeyCols()
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if err := e.tryBatchInsertChunk(ctx, conn, tx, lru, meta, rows); err == nil {
		return tx.Commit()
	} else if !IsDMUniqueConflict(err) {
		return err
	}

	// Conflict fallback: rollback & reapply via Insert-Only MERGE so newer WAL states are never overwritten (§3.2).
	_ = tx.Rollback()
	tx2, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx2.Rollback() }()
	for _, r := range rows {
		sqlStr, boundCols, colMetas, err := BuildMergeSQL(meta, r.NewCols, keyCols, e.identCase, true)
		if err != nil {
			return err
		}
		args := wrapColArgs(colMetas, boundCols)
		if _, err := tx2.ExecContext(ctx, sqlStr, args...); err != nil {
			return err
		}
	}
	return tx2.Commit()
}

func (e *DMTargetExecutor) tryBatchInsertChunk(
	ctx context.Context,
	conn *sql.Conn,
	tx *sql.Tx,
	lru *StmtLRU,
	meta *model.TableMeta,
	rows []*model.QueueEvent,
) error {
	if len(rows) == 0 {
		return nil
	}
	colNames := make([]string, len(rows[0].NewCols))
	colMetas := make([]model.ColumnMeta, len(rows[0].NewCols))
	for i, c := range rows[0].NewCols {
		colNames[i] = c.Name
		cm, ok := meta.ColByName(c.Name)
		if !ok {
			cm = model.ColumnMeta{Name: c.Name}
		}
		colMetas[i] = cm
	}

	// Non-LOB tables use DM driver [][]any native batch binding (§3.5).
	if !meta.HasLOB && len(colNames) > 1 && len(rows) > 1 {
		insertSQL := BuildSingleRowInsertSQL(meta, colNames, e.identCase)
		stmt, err := lru.GetOrPrepare(ctx, conn, StmtKey{TableOID: meta.TableOID, SchemaVer: meta.SchemaVer, SQL: insertSQL})
		if err == nil {
			batchMatrix := make([][]any, len(rows))
			for rIdx, r := range rows {
				rowArgs := make([]any, len(r.NewCols))
				for cIdx, cv := range r.NewCols {
					rowArgs[cIdx] = WrapDMArg(colMetas[cIdx], cv)
				}
				batchMatrix[rIdx] = rowArgs
			}
			execArgs := make([]any, len(colNames))
			execArgs[len(colNames)-1] = batchMatrix
			txStmt := tx.StmtContext(ctx, stmt)
			_, err := txStmt.ExecContext(ctx, execArgs...)
			_ = txStmt.Close()
			if err == nil {
				return nil
			}
			if IsDMUniqueConflict(err) {
				return err
			}
		}
	}

	// LOB tables or fallback: execute single-row prepared statement inside the single transaction.
	insertSQL := BuildSingleRowInsertSQL(meta, colNames, e.identCase)
	stmt, err := lru.GetOrPrepare(ctx, conn, StmtKey{TableOID: meta.TableOID, SchemaVer: meta.SchemaVer, SQL: insertSQL})
	if err != nil {
		return err
	}
	txStmt := tx.StmtContext(ctx, stmt)
	defer txStmt.Close()
	for _, r := range rows {
		args := wrapColArgs(colMetas, r.NewCols)
		if _, err := txStmt.ExecContext(ctx, args...); err != nil {
			return err
		}
	}
	return nil
}

// ApplySteps executes a DML step group inside a single per-DB DM8 transaction.
// Any StepUpdatePartial / StepUpdatePKInPlace affecting 0 rows is returned for UnchangedToast fallback handling.
func (e *DMTargetExecutor) ApplySteps(ctx context.Context, steps []ApplyStep, lookup MetaLookup) ([]ApplyStep, error) {
	if len(steps) == 0 {
		return nil, nil
	}
	workerKey := "applier"
	if steps[0].DB != "" {
		workerKey = "applier:" + steps[0].DB
	}
	slot := e.getWorkerSlot(workerKey)
	slot.mu.Lock()
	defer slot.mu.Unlock()

	conn, lru, err := slot.ensure(ctx, e.db, e.cacheCap)
	if err != nil {
		return nil, err
	}
	var connBroken bool
	defer func() {
		if connBroken {
			slot.reset()
		}
	}()

	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		if isConnBrokenError(err) {
			connBroken = true
		}
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	resetOnBroken := func(err error) error {
		if isConnBrokenError(err) {
			connBroken = true
		}
		return err
	}

	var zeroRowPartials []ApplyStep
	for i := 0; i < len(steps); i++ {
		st := steps[i]
		meta, err := lookup(st.TableOID, st.SchemaVer)
		if err != nil {
			return nil, err
		}
		switch st.Kind {
		case StepUpsert:
			sqlStr, boundCols, colMetas, err := BuildMergeSQL(meta, st.NewCols, st.KeyCols, e.identCase, false)
			if err != nil {
				return nil, err
			}
			stmt, err := lru.GetOrPrepare(ctx, conn, StmtKey{TableOID: st.TableOID, SchemaVer: st.SchemaVer, SQL: sqlStr})
			if err != nil {
				return nil, resetOnBroken(err)
			}
			if _, err := execTxStmt(ctx, tx, stmt, wrapColArgs(colMetas, boundCols)...); err != nil {
				return nil, resetOnBroken(err)
			}
		case StepUpdatePartial, StepUpdatePKInPlace:
			var newPK []model.TypedPKValue
			if st.Kind == StepUpdatePKInPlace {
				newPK = st.NewPK
			}
			wherePK := st.NewPK
			if len(st.OldPK) > 0 {
				wherePK = st.OldPK
			}
			sqlStr, setCols, setMetas, whereVals, err := BuildPartialUpdateSQL(meta, st.NewCols, wherePK, newPK, e.identCase)
			if err != nil {
				return nil, err
			}
			if sqlStr == "" {
				continue
			}
			stmt, err := lru.GetOrPrepare(ctx, conn, StmtKey{TableOID: st.TableOID, SchemaVer: st.SchemaVer, SQL: sqlStr})
			if err != nil {
				return nil, resetOnBroken(err)
			}
			args := wrapColArgs(setMetas, setCols)
			for _, p := range whereVals {
				args = append(args, WrapPKArg(meta, p))
			}
			res, err := execTxStmt(ctx, tx, stmt, args...)
			if err != nil {
				return nil, resetOnBroken(err)
			}
			if aff, err := res.RowsAffected(); err == nil && aff == 0 {
				zeroRowPartials = append(zeroRowPartials, st)
			}
		case StepDeleteKeyed:
			// Coalesce consecutive single-PK deletes on the same table into WHERE "id" IN (?, ?, ...).
			if len(st.KeyCols) == 1 && len(st.OldPK) == 1 {
				end := i + 1
				for end < len(steps) && (end-i) < 200 {
					nxt := steps[end]
					if nxt.Kind != StepDeleteKeyed || nxt.TableOID != st.TableOID || nxt.SchemaVer != st.SchemaVer ||
						len(nxt.KeyCols) != 1 || len(nxt.OldPK) != 1 {
						break
					}
					end++
				}
				if end-i > 1 {
					sqlStr := BuildSinglePKDeleteBatchSQL(meta, st.KeyCols[0], end-i, e.identCase)
					args := make([]any, 0, end-i)
					for k := i; k < end; k++ {
						args = append(args, WrapPKArg(meta, steps[k].OldPK[0]))
					}
					if _, err := tx.ExecContext(ctx, sqlStr, args...); err != nil {
						return nil, resetOnBroken(err)
					}
					i = end - 1
					continue
				}
			}
			sqlStr := BuildCompositePKDeleteSQL(meta, st.KeyCols, e.identCase)
			stmt, err := lru.GetOrPrepare(ctx, conn, StmtKey{TableOID: st.TableOID, SchemaVer: st.SchemaVer, SQL: sqlStr})
			if err != nil {
				return nil, resetOnBroken(err)
			}
			args := make([]any, len(st.OldPK))
			for k, p := range st.OldPK {
				args[k] = WrapPKArg(meta, p)
			}
			if _, err := execTxStmt(ctx, tx, stmt, args...); err != nil {
				return nil, resetOnBroken(err)
			}
		case StepInsertKeyless:
			colNames := make([]string, len(st.NewCols))
			colMetas := make([]model.ColumnMeta, len(st.NewCols))
			for k, c := range st.NewCols {
				colNames[k] = c.Name
				cm, _ := meta.ColByName(c.Name)
				colMetas[k] = cm
			}
			sqlStr := BuildSingleRowInsertSQL(meta, colNames, e.identCase)
			stmt, err := lru.GetOrPrepare(ctx, conn, StmtKey{TableOID: st.TableOID, SchemaVer: st.SchemaVer, SQL: sqlStr})
			if err != nil {
				return nil, resetOnBroken(err)
			}
			if _, err := execTxStmt(ctx, tx, stmt, wrapColArgs(colMetas, st.NewCols)...); err != nil {
				return nil, resetOnBroken(err)
			}
		case StepUpdateKeyless:
			sqlStr, boundCols, colMetas, err := BuildKeylessUpdateSQL(meta, st.NewCols, st.OldCols, e.identCase)
			if err != nil {
				return nil, err
			}
			if sqlStr == "" {
				continue
			}
			if _, err := tx.ExecContext(ctx, sqlStr, wrapColArgs(colMetas, boundCols)...); err != nil {
				return nil, resetOnBroken(err)
			}
		case StepDeleteKeyless:
			sqlStr, boundCols, colMetas, err := BuildKeylessDeleteSQL(meta, st.OldCols, e.identCase)
			if err != nil {
				return nil, err
			}
			if _, err := tx.ExecContext(ctx, sqlStr, wrapColArgs(colMetas, boundCols)...); err != nil {
				return nil, resetOnBroken(err)
			}
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, resetOnBroken(err)
	}
	return zeroRowPartials, nil
}

func execTxStmt(ctx context.Context, tx *sql.Tx, stmt *sql.Stmt, args ...any) (sql.Result, error) {
	txStmt := tx.StmtContext(ctx, stmt)
	defer txStmt.Close()
	return txStmt.ExecContext(ctx, args...)
}

func wrapColArgs(metas []model.ColumnMeta, cols []model.ColValueData) []any {
	args := make([]any, len(cols))
	for i, cv := range cols {
		var cm model.ColumnMeta
		if i < len(metas) {
			cm = metas[i]
		}
		args[i] = WrapDMArg(cm, cv)
	}
	return args
}
