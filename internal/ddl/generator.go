package ddl

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"

	"github.com/muidea/pg2dm-sync/internal/model"
)

const dmMaxIdentBytes = 128

// FormatIdent applies preserve or upper case rule without quotes.
func FormatIdent(name, identCase string) string {
	if strings.EqualFold(identCase, "upper") {
		return strings.ToUpper(name)
	}
	return name
}

// QuoteIdent quotes a DM8 identifier with case policy and escapes double quotes.
func QuoteIdent(name, identCase string) string {
	id := FormatIdent(name, identCase)
	return `"` + strings.ReplaceAll(id, `"`, `""`) + `"`
}

// QualifiedTable returns `"SCHEMA"."TABLE"` according to identifier_case.
func QualifiedTable(meta *model.TableMeta, identCase string) string {
	return QuoteIdent(meta.DMSchema, identCase) + "." + QuoteIdent(meta.DMTable, identCase)
}

// ResolveSchemaName maps (pgDB, pgSchema) to a collision-free DM8 schema name within 128 bytes (§4.1).
// existingMap tracks dmSchema -> "pgDB\x00pgSchema" to catch cross-schema underscore ambiguity.
func ResolveSchemaName(pgDB, pgSchema, mappingMode, identCase string, existingMap map[string]string) (string, error) {
	canonicalSource := pgDB + "\x00" + pgSchema
	switch mappingMode {
	case "db_only":
		if pgSchema != "public" {
			return "", fmt.Errorf("schema_mapping_mode=db_only rejects non-public schema %s.%s to prevent table collision; use db_and_schema", pgDB, pgSchema)
		}
		return FormatIdent(pgDB, identCase), nil
	case "db_and_schema":
		base := FormatIdent(pgDB+"_"+pgSchema, identCase)
		key := strings.ToLower(base)
		collision := false
		if existingMap != nil {
			if owner, ok := existingMap[key]; ok && owner != canonicalSource {
				collision = true
			}
		}
		if len(base) <= dmMaxIdentBytes && !collision {
			if existingMap != nil {
				existingMap[key] = canonicalSource
			}
			return base, nil
		}
		sum := sha256.Sum256([]byte(canonicalSource))
		suffix := "_" + hex.EncodeToString(sum[:3]) // 7 bytes
		maxPrefix := dmMaxIdentBytes - len(suffix)
		prefix := base
		if len(prefix) > maxPrefix {
			prefix = prefix[:maxPrefix]
		}
		resolved := FormatIdent(prefix+suffix, identCase)
		if existingMap != nil {
			existingMap[strings.ToLower(resolved)] = canonicalSource
		}
		return resolved, nil
	default:
		return "", fmt.Errorf("unsupported schema_mapping_mode %q", mappingMode)
	}
}

// BuildCreateSchemaSQL builds an idempotent DM8 CREATE SCHEMA statement (caller catches exists error or uses SP).
func BuildCreateSchemaSQL(dmSchema, identCase string) string {
	return fmt.Sprintf("CREATE SCHEMA %s", QuoteIdent(dmSchema, identCase))
}

// BuildCreateTableSQL generates DM8 CREATE TABLE DDL with PK (or unique fallback),
// skipping generated columns and secondary indexes, and applying wide-row protection (§3.2 / §4.2).
func BuildCreateTableSQL(meta *model.TableMeta, params DMParams, strictNotNull bool, identCase string) (string, bool, error) {
	if meta == nil {
		return "", false, fmt.Errorf("nil TableMeta")
	}
	adjusted, useLongRow := AdjustTableForPageLimit(meta.Cols, params)
	pkSet := make(map[string]bool, len(meta.PKs))
	for _, pk := range meta.PKs {
		pkSet[pk] = true
	}

	var colDefs []string
	for _, c := range adjusted {
		if c.IsGenerated {
			continue
		}
		dmType := c.DMType
		if dmType == "" {
			dmType, _ = MapPGTypeToDM(c.PGType, c.PGOID, c.CharMaxLen, c.Precision, c.Scale, params)
		}
		isChar := strings.HasPrefix(strings.ToUpper(dmType), "VARCHAR") ||
			strings.HasPrefix(strings.ToUpper(dmType), "CHAR") ||
			strings.EqualFold(dmType, "CLOB")
		notNull := ""
		if !c.Nullable && (pkSet[c.Name] || strictNotNull || !isChar) {
			notNull = " NOT NULL"
		}
		colDefs = append(colDefs, fmt.Sprintf("    %s %s%s", QuoteIdent(c.Name, identCase), dmType, notNull))
	}

	if len(colDefs) == 0 {
		return "", false, fmt.Errorf("table %s.%s has no syncable non-generated columns", meta.Schema, meta.Table)
	}

	if len(meta.PKs) > 0 {
		pkCols := make([]string, len(meta.PKs))
		for i, pk := range meta.PKs {
			pkCols[i] = QuoteIdent(pk, identCase)
		}
		colDefs = append(colDefs, fmt.Sprintf("    PRIMARY KEY (%s)", strings.Join(pkCols, ", ")))
	} else if len(meta.UniqueFallbackCols) > 0 {
		uCols := make([]string, len(meta.UniqueFallbackCols))
		for i, u := range meta.UniqueFallbackCols {
			uCols[i] = QuoteIdent(u, identCase)
		}
		colDefs = append(colDefs, fmt.Sprintf("    UNIQUE (%s)", strings.Join(uCols, ", ")))
	}

	tbl := QualifiedTable(meta, identCase)
	suffix := ""
	if useLongRow {
		suffix = " STORAGE(USING LONG ROW)"
	}
	sql := fmt.Sprintf("CREATE TABLE %s (\n%s\n)%s", tbl, strings.Join(colDefs, ",\n"), suffix)
	return sql, useLongRow, nil
}

// FilterCompatibleIndexes separates DM8-compatible B-Tree indexes from PG-specific ones (§3.2).
func FilterCompatibleIndexes(raw []model.IndexMeta) (compatible, skipped []model.IndexMeta) {
	for _, idx := range raw {
		method := strings.ToLower(strings.TrimSpace(idx.Method))
		if method != "" && method != "btree" {
			idx.Compatible = false
			idx.SkipReason = fmt.Sprintf("unsupported index method %q (only btree supported on DM8)", idx.Method)
			skipped = append(skipped, idx)
			continue
		}
		if strings.TrimSpace(idx.Predicate) != "" {
			idx.Compatible = false
			idx.SkipReason = "partial index (WHERE predicate) not supported automatically on DM8"
			skipped = append(skipped, idx)
			continue
		}
		if idx.Expression {
			idx.Compatible = false
			idx.SkipReason = "expression index not supported automatically on DM8"
			skipped = append(skipped, idx)
			continue
		}
		if len(idx.Columns) == 0 {
			idx.Compatible = false
			idx.SkipReason = "index has no columns"
			skipped = append(skipped, idx)
			continue
		}
		idx.Compatible = true
		compatible = append(compatible, idx)
	}
	return compatible, skipped
}

// BuildCreateIndexOnlineSQL generates a non-blocking CREATE [UNIQUE] INDEX ... ONLINE statement (§3.2).
func BuildCreateIndexOnlineSQL(meta *model.TableMeta, idx model.IndexMeta, identCase string) string {
	uniq := ""
	if idx.Unique {
		uniq = "UNIQUE "
	}
	cols := make([]string, len(idx.Columns))
	for i, c := range idx.Columns {
		cols[i] = QuoteIdent(c, identCase)
	}
	return fmt.Sprintf(
		"CREATE %sINDEX %s ON %s (%s) ONLINE",
		uniq,
		QuoteIdent(idx.Name, identCase),
		QualifiedTable(meta, identCase),
		strings.Join(cols, ", "),
	)
}

// SchemaDiffResult summarizes online schema evolution SQLs or blocks unsafe DDL (§4.3).
type SchemaDiffResult struct {
	SQLs            []string
	Action          string // ADD_COLUMN | MODIFY_COLUMN | DROP_COLUMN_SKIP | BLOCKED | NOOP
	SkippedDropCols []string
	Blocked         bool
	BlockReason     string
}

// DetectSchemaDiff compares oldMeta and newMeta, generating safe DDL or flagging RENAME / incompatible changes.
func DetectSchemaDiff(oldMeta, newMeta *model.TableMeta, params DMParams, identCase string) SchemaDiffResult {
	if oldMeta == nil || newMeta == nil {
		return SchemaDiffResult{Action: "NOOP"}
	}
	if oldMeta.Schema != newMeta.Schema || oldMeta.Table != newMeta.Table {
		return SchemaDiffResult{
			Action:      "BLOCKED",
			Blocked:     true,
			BlockReason: fmt.Sprintf("RENAME TABLE detected (%s.%s -> %s.%s); manual confirmation required", oldMeta.Schema, oldMeta.Table, newMeta.Schema, newMeta.Table),
		}
	}

	oldByName := make(map[string]model.ColumnMeta, len(oldMeta.Cols))
	oldByAtt := make(map[int16]model.ColumnMeta, len(oldMeta.Cols))
	for _, c := range oldMeta.Cols {
		oldByName[c.Name] = c
		if c.AttNum > 0 {
			oldByAtt[c.AttNum] = c
		}
	}
	newByName := make(map[string]model.ColumnMeta, len(newMeta.Cols))
	for _, c := range newMeta.Cols {
		newByName[c.Name] = c
	}

	var res SchemaDiffResult
	tbl := QualifiedTable(newMeta, identCase)

	// 1. Detect RENAME COLUMN via AttNum or dropped+added positional match, plus additions and safe widenings.
	for idx, nc := range newMeta.Cols {
		if nc.IsGenerated {
			continue
		}
		if nc.AttNum > 0 {
			if oc, ok := oldByAtt[nc.AttNum]; ok && oc.Name != nc.Name {
				return SchemaDiffResult{
					Action:      "BLOCKED",
					Blocked:     true,
					BlockReason: fmt.Sprintf("RENAME COLUMN detected on %s.%s (attnum=%d: %q -> %q)", newMeta.Schema, newMeta.Table, nc.AttNum, oc.Name, nc.Name),
				}
			}
		}

		oc, exists := oldByName[nc.Name]
		if !exists {
			// Fallback heuristic when RelationMessage lacks attnum: same ordinal had a dropped column of compatible OID.
			if nc.AttNum == 0 && idx < len(oldMeta.Cols) {
				prevAtIdx := oldMeta.Cols[idx]
				if _, stillPresent := newByName[prevAtIdx.Name]; !stillPresent && prevAtIdx.PGOID == nc.PGOID {
					return SchemaDiffResult{
						Action:      "BLOCKED",
						Blocked:     true,
						BlockReason: fmt.Sprintf("possible RENAME COLUMN detected on %s.%s (%q -> %q)", newMeta.Schema, newMeta.Table, prevAtIdx.Name, nc.Name),
					}
				}
			}
			dmType := nc.DMType
			if dmType == "" {
				dmType, _ = MapPGTypeToDM(nc.PGType, nc.PGOID, nc.CharMaxLen, nc.Precision, nc.Scale, params)
			}
			res.SQLs = append(res.SQLs, fmt.Sprintf("ALTER TABLE %s ADD COLUMN %s %s", tbl, QuoteIdent(nc.Name, identCase), dmType))
			if res.Action == "" {
				res.Action = "ADD_COLUMN"
			}
			continue
		}

		oldDM := oc.DMType
		if oldDM == "" {
			oldDM, _ = MapPGTypeToDM(oc.PGType, oc.PGOID, oc.CharMaxLen, oc.Precision, oc.Scale, params)
		}
		newDM := nc.DMType
		if newDM == "" {
			newDM, _ = MapPGTypeToDM(nc.PGType, nc.PGOID, nc.CharMaxLen, nc.Precision, nc.Scale, params)
		}
		if oldDM != newDM {
			if isSafeWidening(oc, nc, oldDM, newDM) {
				res.SQLs = append(res.SQLs, fmt.Sprintf("ALTER TABLE %s MODIFY %s %s", tbl, QuoteIdent(nc.Name, identCase), newDM))
				res.Action = "MODIFY_COLUMN"
			} else {
				return SchemaDiffResult{
					Action:      "BLOCKED",
					Blocked:     true,
					BlockReason: fmt.Sprintf("incompatible column type change on %s.%s.%s (%s -> %s)", newMeta.Schema, newMeta.Table, nc.Name, oldDM, newDM),
				}
			}
		}
	}

	// 2. Dropped columns on PG are preserved on archive DM8 (§4.3).
	for _, oc := range oldMeta.Cols {
		if _, exists := newByName[oc.Name]; !exists {
			res.SkippedDropCols = append(res.SkippedDropCols, oc.Name)
			if res.Action == "" {
				res.Action = "DROP_COLUMN_SKIP"
			}
		}
	}
	if res.Action == "" {
		res.Action = "NOOP"
	}
	return res
}

func isSafeWidening(oc, nc model.ColumnMeta, oldDM, newDM string) bool {
	uOld := strings.ToUpper(oldDM)
	uNew := strings.ToUpper(newDM)
	// Integer widening: SMALLINT -> INT -> BIGINT
	rank := map[string]int{"SMALLINT": 1, "INT": 2, "BIGINT": 3}
	if r1, ok1 := rank[uOld]; ok1 {
		if r2, ok2 := rank[uNew]; ok2 && r2 > r1 {
			return true
		}
	}
	// Float widening: REAL -> DOUBLE
	if uOld == "REAL" && uNew == "DOUBLE" {
		return true
	}
	// VARCHAR/CHAR length expansion or promotion to CLOB
	if (strings.HasPrefix(uOld, "VARCHAR(") || strings.HasPrefix(uOld, "CHAR(")) &&
		(uNew == "CLOB" || (strings.HasPrefix(uNew, "VARCHAR(") && nc.CharMaxLen > oc.CharMaxLen)) {
		return true
	}
	return false
}
