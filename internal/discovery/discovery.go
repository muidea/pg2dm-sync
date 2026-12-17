// Package discovery handles PostgreSQL database discovery, normalized replication
// slot naming, publication double-mode management, and catalog inspection.
package discovery

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"regexp"
	"sort"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/muidea/pg2dm-sync/internal/ddl"
	"github.com/muidea/pg2dm-sync/internal/model"
)

const pgMaxSlotNameBytes = 63

// SanitizeSlotName constructs a valid PG replication slot name matching ^[a-z0-9_]{1,63}$ (§3.1).
// When characters are normalized/lowered or length exceeds 63 bytes, a short hash suffix is appended.
func SanitizeSlotName(prefix, dbName string) string {
	rawPrefix := sanitizeIdentASCII(prefix)
	if rawPrefix == "" {
		rawPrefix = "pg2dm_slot_"
	}
	lowerDB := strings.ToLower(dbName)
	cleanDB := sanitizeIdentASCII(lowerDB)
	replaced := cleanDB != dbName

	candidate := rawPrefix + cleanDB
	if !replaced && len(candidate) <= pgMaxSlotNameBytes {
		return candidate
	}
	sum := sha256.Sum256([]byte(dbName))
	suffix := "_" + hex.EncodeToString(sum[:4]) // 9 bytes
	maxBody := pgMaxSlotNameBytes - len(suffix)
	if maxBody < 1 {
		maxBody = 1
	}
	body := candidate
	if len(body) > maxBody {
		body = body[:maxBody]
	}
	body = strings.TrimRight(body, "_")
	if body == "" {
		body = "slot"
	}
	return body + suffix
}

func sanitizeIdentASCII(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'a' && c <= 'z':
			b.WriteByte(c)
		case c >= 'A' && c <= 'Z':
			b.WriteByte(c + ('a' - 'A'))
		case c >= '0' && c <= '9', c == '_':
			b.WriteByte(c)
		default:
			b.WriteByte('_')
		}
	}
	return b.String()
}

// FilterDatabases filters discovered databases against include/exclude regex rules (§3.1).
func FilterDatabases(allDBs []string, include, exclude []string) ([]string, error) {
	incRes, err := compileRegexes(include)
	if err != nil {
		return nil, fmt.Errorf("compile include_databases: %w", err)
	}
	excRes, err := compileRegexes(exclude)
	if err != nil {
		return nil, fmt.Errorf("compile exclude_databases: %w", err)
	}

	var out []string
	for _, db := range allDBs {
		if len(incRes) > 0 && !matchesAny(db, incRes) {
			continue
		}
		if matchesAny(db, excRes) {
			continue
		}
		out = append(out, db)
	}
	sort.Strings(out)
	return out, nil
}

func compileRegexes(patterns []string) ([]*regexp.Regexp, error) {
	res := make([]*regexp.Regexp, 0, len(patterns))
	for _, p := range patterns {
		re, err := regexp.Compile("^(" + p + ")$")
		if err != nil {
			return nil, err
		}
		res = append(res, re)
	}
	return res, nil
}

func matchesAny(s string, res []*regexp.Regexp) bool {
	for _, re := range res {
		if re.MatchString(s) {
			return true
		}
	}
	return false
}

// SnapshotActionForPG returns the version-appropriate CREATE_REPLICATION_SLOT snapshot clause (§3.2).
// PG 10-14 (<150000) use EXPORT_SNAPSHOT / NOEXPORT_SNAPSHOT; PG 15+ use (SNAPSHOT 'export'|'nothing').
func SnapshotActionForPG(pgVersionNum int, exportSnapshot bool) string {
	if pgVersionNum >= 150000 {
		if exportSnapshot {
			return "(SNAPSHOT 'export')"
		}
		return "(SNAPSHOT 'nothing')"
	}
	if exportSnapshot {
		return "EXPORT_SNAPSHOT"
	}
	return "NOEXPORT_SNAPSHOT"
}

// CreateSlotSQL returns the full streaming replication command string for logging/testing.
func CreateSlotSQL(slotName string, pgVersionNum int, exportSnapshot bool) string {
	return fmt.Sprintf("CREATE_REPLICATION_SLOT %s LOGICAL pgoutput %s", slotName, SnapshotActionForPG(pgVersionNum, exportSnapshot))
}

// BuildCreatePublicationSQL builds the CREATE PUBLICATION statement for PG <13 vs >=13 (§3.1).
func BuildCreatePublicationSQL(pubName, mode string, pgVersionNum int) string {
	qPub := quotePGIdent(pubName)
	if mode == "explicit_tables" {
		if pgVersionNum >= 130000 {
			return fmt.Sprintf("CREATE PUBLICATION %s WITH (publish = 'insert, update, delete, truncate', publish_via_partition_root = true)", qPub)
		}
		return fmt.Sprintf("CREATE PUBLICATION %s WITH (publish = 'insert, update, delete, truncate')", qPub)
	}
	if pgVersionNum >= 130000 {
		return fmt.Sprintf(
			"CREATE PUBLICATION %s FOR ALL TABLES WITH (publish = 'insert, update, delete, truncate', publish_via_partition_root = true)",
			qPub,
		)
	}
	return fmt.Sprintf(
		"CREATE PUBLICATION %s FOR ALL TABLES WITH (publish = 'insert, update, delete, truncate')",
		qPub,
	)
}

// BuildAddTablePublicationSQL builds ALTER PUBLICATION ADD TABLE for explicit_tables mode.
func BuildAddTablePublicationSQL(pubName, schema, table string) string {
	return fmt.Sprintf("ALTER PUBLICATION %s ADD TABLE %s.%s", quotePGIdent(pubName), quotePGIdent(schema), quotePGIdent(table))
}

func quotePGIdent(id string) string {
	return `"` + strings.ReplaceAll(id, `"`, `""`) + `"`
}

// TableInspectSummary captures table metadata plus discovery warnings (UNLOGGED, generated cols, etc.).
type TableInspectSummary struct {
	Meta            *model.TableMeta
	EstimatedRows   int64
	SkippedUnlogged []string
	GeneratedCols   []string
	Warnings        []string
}

// Inspector queries PostgreSQL system catalogs for databases, tables, metadata, and slot health.
type Inspector struct {
	pool *pgxpool.Pool
}

// NewInspector wraps a pgxpool.Pool connected to a PostgreSQL database.
func NewInspector(pool *pgxpool.Pool) *Inspector {
	return &Inspector{pool: pool}
}

// ListDatabases queries pg_database for active non-template databases (§3.1).
func (in *Inspector) ListDatabases(ctx context.Context) ([]string, error) {
	rows, err := in.pool.Query(ctx, `SELECT datname FROM pg_database WHERE datistemplate = false AND datallowconn = true ORDER BY datname`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var dbs []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		dbs = append(dbs, name)
	}
	return dbs, rows.Err()
}

// GetPGVersionNum returns server_version_num as an int (e.g., 170007 for PG 17.7).
func (in *Inspector) GetPGVersionNum(ctx context.Context) (int, error) {
	var ver int
	err := in.pool.QueryRow(ctx, `SELECT current_setting('server_version_num')::int`).Scan(&ver)
	return ver, err
}

// DatabaseSizeBytes returns pg_database_size(current_database()).
func (in *Inspector) DatabaseSizeBytes(ctx context.Context) (int64, error) {
	var sz int64
	err := in.pool.QueryRow(ctx, `SELECT pg_database_size(current_database())`).Scan(&sz)
	return sz, err
}

// SlotStatus represents PG replication slot liveness from pg_replication_slots.
type SlotStatus struct {
	Exists       bool
	Active       bool
	WALStatus    string // reserved | extended | unreserved | lost
	RestartLSN   string
	LagBytes     int64
}

// InspectSlotStatus queries pg_replication_slots for slot invalidation detection (§5.1).
func (in *Inspector) InspectSlotStatus(ctx context.Context, slotName string, pgVersionNum int) (SlotStatus, error) {
	var st SlotStatus
	var query string
	if pgVersionNum >= 130000 {
		query = `SELECT active, COALESCE(wal_status, 'unknown'), COALESCE(restart_lsn::text, ''),
			COALESCE(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint, 0)
			FROM pg_replication_slots WHERE slot_name = $1`
	} else {
		query = `SELECT active, 'unknown', COALESCE(restart_lsn::text, ''),
			COALESCE(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint, 0)
			FROM pg_replication_slots WHERE slot_name = $1`
	}
	err := in.pool.QueryRow(ctx, query, slotName).Scan(&st.Active, &st.WALStatus, &st.RestartLSN, &st.LagBytes)
	if err == pgx.ErrNoRows {
		return SlotStatus{Exists: false}, nil
	}
	if err != nil {
		return st, err
	}
	st.Exists = true
	return st, nil
}

// EligibleTableRow describes a base/partitioned table found in PG catalog.
type EligibleTableRow struct {
	OID           uint32
	Schema        string
	Table         string
	RelKind       string
	Persistence   string
	EstimatedRows int64
}

// DiscoverTables lists persistent syncable tables (skipping UNLOGGED, temp, foreign, materialized views,
// and child partitions when PG>=13 with publish_via_partition_root) (§3.1).
func (in *Inspector) DiscoverTables(ctx context.Context, pgVersionNum int, pubMode, heartbeatTbl, signalTbl string) (eligible []EligibleTableRow, unlogged []string, err error) {
	partFilter := ""
	if pgVersionNum >= 130000 {
		partFilter = "AND NOT c.relispartition"
	} else {
		// On PG <13 partitioned parent tables have relkind='p' and do not emit rows directly.
		partFilter = "AND c.relkind = 'r'"
	}
	query := fmt.Sprintf(`
		SELECT c.oid::bigint, n.nspname, c.relname, c.relkind::text, c.relpersistence::text,
		       GREATEST(c.reltuples::bigint, 0)
		FROM pg_class c
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname NOT IN ('pg_catalog', 'information_schema', 'pg_toast')
		  AND n.nspname NOT LIKE 'pg_temp_%%'
		  AND n.nspname NOT LIKE 'pg_toast_temp_%%'
		  AND c.relkind IN ('r', 'p')
		  AND c.relpersistence IN ('p', 'u')
		  %s
		ORDER BY n.nspname, c.relname`, partFilter)

	rows, err := in.pool.Query(ctx, query)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()

	for rows.Next() {
		var r EligibleTableRow
		var oid64 int64
		if err := rows.Scan(&oid64, &r.Schema, &r.Table, &r.RelKind, &r.Persistence, &r.EstimatedRows); err != nil {
			return nil, nil, err
		}
		r.OID = uint32(oid64)
		if r.Table == heartbeatTbl || r.Table == signalTbl {
			continue
		}
		if r.Persistence == "u" {
			unlogged = append(unlogged, r.Schema+"."+r.Table)
			continue
		}
		eligible = append(eligible, r)
	}
	return eligible, unlogged, rows.Err()
}

// InspectTableMeta queries pg_attribute, constraints, and indexes to build TableMeta v1.
func (in *Inspector) InspectTableMeta(
	ctx context.Context,
	dbName, schema, table string,
	oid uint32,
	pgVersionNum int,
	dmParams ddl.DMParams,
	mappingMode, identCase string,
	schemaMap map[string]string,
) (*TableInspectSummary, error) {
	dmSchema, err := ddl.ResolveSchemaName(dbName, schema, mappingMode, identCase, schemaMap)
	if err != nil {
		return nil, err
	}

	var relReplIdent string
	if err := in.pool.QueryRow(ctx, `SELECT relreplident::text FROM pg_class WHERE oid = $1`, int64(oid)).Scan(&relReplIdent); err != nil {
		return nil, fmt.Errorf("read relreplident for %s.%s: %w", schema, table, err)
	}

	// Columns query (PG 12+ has attgenerated)
	genExpr := "''"
	if pgVersionNum >= 120000 {
		genExpr = "a.attgenerated::text"
	}
	colSQL := fmt.Sprintf(`
		SELECT a.attnum, a.attname, a.atttypid::bigint,
		       t.typname, a.atttypmod, NOT a.attnotnull, %s,
		       COALESCE(information_schema._pg_char_max_length(a.atttypid, a.atttypmod), 0),
		       COALESCE(information_schema._pg_numeric_precision(a.atttypid, a.atttypmod), 0),
		       COALESCE(information_schema._pg_numeric_scale(a.atttypid, a.atttypmod), 0)
		FROM pg_attribute a
		JOIN pg_type t ON t.oid = a.atttypid
		WHERE a.attrelid = $1 AND a.attnum > 0 AND NOT a.attisdropped
		ORDER BY a.attnum`, genExpr)

	colRows, err := in.pool.Query(ctx, colSQL, int64(oid))
	if err != nil {
		return nil, fmt.Errorf("query columns for %s.%s: %w", schema, table, err)
	}
	defer colRows.Close()

	summary := &TableInspectSummary{}
	meta := &model.TableMeta{
		TableOID:        oid,
		SchemaVer:       1,
		Schema:          schema,
		Table:           table,
		DMSchema:        dmSchema,
		DMTable:         ddl.FormatIdent(table, identCase),
		ReplicaIdentity: relReplIdent,
	}

	for colRows.Next() {
		var c model.ColumnMeta
		var oid64 int64
		var attGen string
		if err := colRows.Scan(&c.AttNum, &c.Name, &oid64, &c.PGType, &c.TypeMod, &c.Nullable, &attGen, &c.CharMaxLen, &c.Precision, &c.Scale); err != nil {
			return nil, err
		}
		c.PGOID = uint32(oid64)
		c.IsGenerated = attGen != ""
		if c.IsGenerated && pgVersionNum < 180000 {
			summary.GeneratedCols = append(summary.GeneratedCols, c.Name)
		}
		c.DMType, c.IsLOB = ddl.MapPGTypeToDM(c.PGType, c.PGOID, c.CharMaxLen, c.Precision, c.Scale, dmParams)
		if c.IsLOB && !c.IsGenerated {
			meta.HasLOB = true
		}
		meta.Cols = append(meta.Cols, c)
	}
	if err := colRows.Err(); err != nil {
		return nil, err
	}

	// Primary key columns in key order
	pkRows, err := in.pool.Query(ctx, `
		SELECT a.attname
		FROM pg_index i
		JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord) ON true
		JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
		WHERE i.indrelid = $1 AND i.indisprimary
		ORDER BY k.ord`, int64(oid))
	if err != nil {
		return nil, fmt.Errorf("query primary key for %s.%s: %w", schema, table, err)
	}
	pkSet := make(map[string]bool)
	for pkRows.Next() {
		var pkCol string
		if err := pkRows.Scan(&pkCol); err != nil {
			pkRows.Close()
			return nil, err
		}
		meta.PKs = append(meta.PKs, pkCol)
		pkSet[pkCol] = true
	}
	pkRows.Close()
	for i := range meta.Cols {
		if pkSet[meta.Cols[i].Name] {
			meta.Cols[i].IsPK = true
		}
	}
	// Promote widest non-PK string columns to CLOB when row inline footprint exceeds 45% page limit (§4.2)
	// and keep TableMeta.HasLOB synchronized so DM Applier avoids 2D array binding on promoted LOB columns.
	adjustedCols, _ := ddl.AdjustTableForPageLimit(meta.Cols, dmParams)
	meta.Cols = adjustedCols
	meta.HasLOB = false
	for _, c := range meta.Cols {
		if c.IsLOB && !c.IsGenerated {
			meta.HasLOB = true
			break
		}
	}

	// Secondary indexes + UNIQUE NOT NULL fallback discovery (§3.2)
	idxRows, err := in.pool.Query(ctx, `
		SELECT ic.relname, am.amname, ix.indisunique,
		       COALESCE(pg_get_expr(ix.indpred, ix.indrelid), ''),
		       ix.indexprs IS NOT NULL,
		       ARRAY(
		           SELECT COALESCE(a.attname, '')
		           FROM unnest(ix.indkey) WITH ORDINALITY AS k(attnum, ord)
		           LEFT JOIN pg_attribute a ON a.attrelid = ix.indrelid AND a.attnum = k.attnum
		           ORDER BY k.ord
		       ),
		       (
		           SELECT BOOL_AND(COALESCE(a2.attnotnull, false))
		           FROM unnest(ix.indkey) AS k2(attnum)
		           LEFT JOIN pg_attribute a2 ON a2.attrelid = ix.indrelid AND a2.attnum = k2.attnum
		       )
		FROM pg_index ix
		JOIN pg_class ic ON ic.oid = ix.indexrelid
		JOIN pg_am am ON am.oid = ic.relam
		WHERE ix.indrelid = $1 AND NOT ix.indisprimary
		ORDER BY ic.relname`, int64(oid))
	if err != nil {
		return nil, fmt.Errorf("query indexes for %s.%s: %w", schema, table, err)
	}
	var allRawIndexes []model.IndexMeta
	var bestUniqueCols []string
	for idxRows.Next() {
		var idx model.IndexMeta
		var allNotNull *bool
		if err := idxRows.Scan(&idx.Name, &idx.Method, &idx.Unique, &idx.Predicate, &idx.Expression, &idx.Columns, &allNotNull); err != nil {
			idxRows.Close()
			return nil, err
		}
		allRawIndexes = append(allRawIndexes, idx)
		if len(meta.PKs) == 0 && idx.Unique && allNotNull != nil && *allNotNull && idx.Predicate == "" && !idx.Expression && len(idx.Columns) > 0 {
			if len(bestUniqueCols) == 0 || len(idx.Columns) < len(bestUniqueCols) {
				bestUniqueCols = append([]string(nil), idx.Columns...)
			}
		}
	}
	idxRows.Close()

	if len(meta.PKs) == 0 && len(bestUniqueCols) > 0 {
		meta.UniqueFallbackCols = bestUniqueCols
	}

	comp, skipped := ddl.FilterCompatibleIndexes(allRawIndexes)
	meta.DeferredIndexes = comp
	for _, sk := range skipped {
		summary.Warnings = append(summary.Warnings, fmt.Sprintf("skipped index %s on %s.%s: %s", sk.Name, schema, table, sk.SkipReason))
	}
	if len(meta.PKs) == 0 && relReplIdent != "f" {
		summary.Warnings = append(summary.Warnings, fmt.Sprintf("table %s.%s has no primary key and replica_identity=%q (REPLICA IDENTITY FULL recommended)", schema, table, relReplIdent))
	}
	summary.Meta = meta
	return summary, nil
}

// EnsurePublication creates the publication if absent, and in explicit_tables mode
// ensures all eligible tables (+ control tables) are added, returning newly added tables (§3.1).
func (in *Inspector) EnsurePublication(
	ctx context.Context,
	pubName, mode string,
	pgVersionNum int,
	tables []EligibleTableRow,
	heartbeatTbl, signalTbl string,
) (newlyAdded []string, err error) {
	var exists bool
	if err := in.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = $1)`, pubName).Scan(&exists); err != nil {
		return nil, err
	}
	if !exists {
		sql := BuildCreatePublicationSQL(pubName, mode, pgVersionNum)
		if _, err := in.pool.Exec(ctx, sql); err != nil {
			return nil, fmt.Errorf("create publication %s: %w", pubName, err)
		}
	}
	if mode != "explicit_tables" {
		return nil, nil
	}

	pubRows, err := in.pool.Query(ctx, `SELECT schemaname || '.' || tablename FROM pg_publication_tables WHERE pubname = $1`, pubName)
	if err != nil {
		return nil, err
	}
	existing := make(map[string]bool)
	for pubRows.Next() {
		var name string
		if err := pubRows.Scan(&name); err != nil {
			pubRows.Close()
			return nil, err
		}
		existing[name] = true
	}
	pubRows.Close()

	// Add control tables first if present in public
	for _, ctrl := range []string{heartbeatTbl, signalTbl} {
		fq := "public." + ctrl
		if !existing[fq] {
			var tblExists bool
			_ = in.pool.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL`, fq).Scan(&tblExists)
			if tblExists {
				_, _ = in.pool.Exec(ctx, BuildAddTablePublicationSQL(pubName, "public", ctrl))
			}
		}
	}

	for _, t := range tables {
		fq := t.Schema + "." + t.Table
		if existing[fq] {
			continue
		}
		// Return newly discovered table so caller creates DM table -> adds to pub -> backfills (§3.1)
		newlyAdded = append(newlyAdded, fq)
	}
	return newlyAdded, nil
}
