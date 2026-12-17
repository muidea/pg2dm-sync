package applier

import (
	"fmt"
	"strings"

	"github.com/muidea/pg2dm-sync/internal/ddl"
	"github.com/muidea/pg2dm-sync/internal/model"
)

// DMCASTType maps a ColumnMeta's DMType into a valid DM8 CAST(? AS <TYPE>) expression (§3.5).
func DMCASTType(col model.ColumnMeta) string {
	dt := strings.TrimSpace(col.DMType)
	if dt == "" {
		return "VARCHAR(8188)"
	}
	return dt
}

// BuildMergeSQL builds a type-explicit MERGE INTO ... USING (SELECT CAST(? AS <TYPE>) ... FROM DUAL) (§3.5).
// When insertOnly is true or all columns are key columns, WHEN MATCHED is omitted.
func BuildMergeSQL(
	meta *model.TableMeta,
	cols []model.ColValueData,
	keyCols []string,
	identCase string,
	insertOnly bool,
) (sqlStr string, boundCols []model.ColValueData, colMetas []model.ColumnMeta, err error) {
	if len(cols) == 0 {
		return "", nil, nil, fmt.Errorf("empty columns for MERGE on %s.%s", meta.Schema, meta.Table)
	}
	keySet := make(map[string]bool, len(keyCols))
	for _, k := range keyCols {
		keySet[k] = true
	}

	var selectExprs, onExprs, updateExprs, insertCols, insertVals []string
	for _, cv := range cols {
		if cv.Kind == model.ColUnchangedToast {
			return "", nil, nil, fmt.Errorf("BuildMergeSQL called with UnchangedToast column %q on %s.%s", cv.Name, meta.Schema, meta.Table)
		}
		cm, ok := meta.ColByName(cv.Name)
		if !ok {
			cm = model.ColumnMeta{Name: cv.Name, DMType: "VARCHAR(8188)"}
		}
		qCol := ddl.QuoteIdent(cv.Name, identCase)
		selectExprs = append(selectExprs, fmt.Sprintf("CAST(? AS %s) AS %s", DMCASTType(cm), qCol))
		insertCols = append(insertCols, qCol)
		insertVals = append(insertVals, "s."+qCol)
		if keySet[cv.Name] {
			onExprs = append(onExprs, fmt.Sprintf("t.%s = s.%s", qCol, qCol))
		} else {
			updateExprs = append(updateExprs, fmt.Sprintf("t.%s = s.%s", qCol, qCol))
		}
		boundCols = append(boundCols, cv)
		colMetas = append(colMetas, cm)
	}
	if len(onExprs) == 0 {
		return "", nil, nil, fmt.Errorf("MERGE on %s.%s missing key columns", meta.Schema, meta.Table)
	}

	tbl := ddl.QualifiedTable(meta, identCase)
	var b strings.Builder
	fmt.Fprintf(&b, "MERGE INTO %s t\nUSING (SELECT %s FROM DUAL) s\nON (%s)",
		tbl, strings.Join(selectExprs, ", "), strings.Join(onExprs, " AND "))
	if !insertOnly && len(updateExprs) > 0 {
		fmt.Fprintf(&b, "\nWHEN MATCHED THEN UPDATE SET %s", strings.Join(updateExprs, ", "))
	}
	fmt.Fprintf(&b, "\nWHEN NOT MATCHED THEN INSERT (%s) VALUES (%s)",
		strings.Join(insertCols, ", "), strings.Join(insertVals, ", "))
	return b.String(), boundCols, colMetas, nil
}

// BuildSingleRowInsertSQL builds INSERT INTO "S"."T" ("c1",...) VALUES (?,...) for Prepared / [][]any batch binding.
func BuildSingleRowInsertSQL(meta *model.TableMeta, colNames []string, identCase string) string {
	cols := make([]string, len(colNames))
	placeholders := make([]string, len(colNames))
	for i, c := range colNames {
		cols[i] = ddl.QuoteIdent(c, identCase)
		placeholders[i] = "?"
	}
	return fmt.Sprintf("INSERT INTO %s (%s) VALUES (%s)",
		ddl.QualifiedTable(meta, identCase), strings.Join(cols, ", "), strings.Join(placeholders, ", "))
}

// BuildMultiRowInsertSQL builds multi-row INSERT INTO "S"."T" (...) VALUES (...),(...) for non-LOB batching (§3.5).
func BuildMultiRowInsertSQL(meta *model.TableMeta, colNames []string, rowCount int, identCase string) string {
	cols := make([]string, len(colNames))
	ph := make([]string, len(colNames))
	for i, c := range colNames {
		cols[i] = ddl.QuoteIdent(c, identCase)
		ph[i] = "?"
	}
	rowTuple := "(" + strings.Join(ph, ", ") + ")"
	tuples := make([]string, rowCount)
	for i := 0; i < rowCount; i++ {
		tuples[i] = rowTuple
	}
	return fmt.Sprintf("INSERT INTO %s (%s) VALUES %s",
		ddl.QualifiedTable(meta, identCase), strings.Join(cols, ", "), strings.Join(tuples, ", "))
}

// BuildPartialUpdateSQL updates only concrete non-UnchangedToast columns matching wherePK (§3.5).
// When newPK is non-empty (in-place PK update), key columns are included in SET as well.
func BuildPartialUpdateSQL(
	meta *model.TableMeta,
	cols []model.ColValueData,
	wherePK []model.TypedPKValue,
	newPK []model.TypedPKValue,
	identCase string,
) (sqlStr string, setCols []model.ColValueData, setMetas []model.ColumnMeta, whereVals []model.TypedPKValue, err error) {
	if len(wherePK) == 0 {
		return "", nil, nil, nil, fmt.Errorf("missing wherePK for partial update on %s.%s", meta.Schema, meta.Table)
	}
	pkSet := make(map[string]bool, len(wherePK))
	for _, p := range wherePK {
		pkSet[p.Col] = true
	}
	allowPKInSet := len(newPK) > 0

	var setClauses []string
	for _, cv := range cols {
		if cv.Kind == model.ColUnchangedToast {
			continue
		}
		if pkSet[cv.Name] && !allowPKInSet {
			continue
		}
		cm, ok := meta.ColByName(cv.Name)
		if !ok {
			cm = model.ColumnMeta{Name: cv.Name, DMType: "VARCHAR(8188)"}
		}
		setClauses = append(setClauses, fmt.Sprintf("%s = ?", ddl.QuoteIdent(cv.Name, identCase)))
		setCols = append(setCols, cv)
		setMetas = append(setMetas, cm)
	}
	if len(setClauses) == 0 {
		return "", nil, nil, nil, nil // No-op: only unchanged TOAST cols were touched
	}

	whereClauses := make([]string, len(wherePK))
	for i, p := range wherePK {
		whereClauses[i] = fmt.Sprintf("%s = ?", ddl.QuoteIdent(p.Col, identCase))
		whereVals = append(whereVals, p)
	}
	sqlStr = fmt.Sprintf("UPDATE %s SET %s WHERE %s",
		ddl.QualifiedTable(meta, identCase),
		strings.Join(setClauses, ", "),
		strings.Join(whereClauses, " AND "),
	)
	return sqlStr, setCols, setMetas, whereVals, nil
}

// BuildSinglePKDeleteBatchSQL generates DELETE FROM "S"."T" WHERE "id" IN (?, ?, ...) (§3.5).
func BuildSinglePKDeleteBatchSQL(meta *model.TableMeta, pkCol string, count int, identCase string) string {
	ph := make([]string, count)
	for i := range ph {
		ph[i] = "?"
	}
	return fmt.Sprintf("DELETE FROM %s WHERE %s IN (%s)",
		ddl.QualifiedTable(meta, identCase), ddl.QuoteIdent(pkCol, identCase), strings.Join(ph, ", "))
}

// BuildCompositePKDeleteSQL generates DELETE FROM "S"."T" WHERE "k1" = ? AND "k2" = ?.
func BuildCompositePKDeleteSQL(meta *model.TableMeta, keyCols []string, identCase string) string {
	parts := make([]string, len(keyCols))
	for i, k := range keyCols {
		parts[i] = fmt.Sprintf("%s = ?", ddl.QuoteIdent(k, identCase))
	}
	return fmt.Sprintf("DELETE FROM %s WHERE %s",
		ddl.QualifiedTable(meta, identCase), strings.Join(parts, " AND "))
}

// BuildKeylessWhereClause builds DM8-safe predicates using DBMS_LOB.COMPARE for LOB columns.
func BuildKeylessWhereClause(meta *model.TableMeta, oldCols []model.ColValueData, identCase string) (clause string, boundCols []model.ColValueData, colMetas []model.ColumnMeta, err error) {
	var parts []string
	for _, cv := range oldCols {
		if cv.Kind == model.ColUnchangedToast {
			continue
		}
		qCol := ddl.QuoteIdent(cv.Name, identCase)
		if cv.Kind == model.ColNull {
			parts = append(parts, qCol+" IS NULL")
			continue
		}
		cm, ok := meta.ColByName(cv.Name)
		if !ok {
			cm = model.ColumnMeta{Name: cv.Name}
		}
		if cm.IsLOB {
			parts = append(parts, fmt.Sprintf("DBMS_LOB.COMPARE(%s, ?) = 0", qCol))
		} else {
			parts = append(parts, qCol+" = ?")
		}
		boundCols = append(boundCols, cv)
		colMetas = append(colMetas, cm)
	}
	if len(parts) == 0 {
		return "", nil, nil, fmt.Errorf("keyless operation on %s.%s lacks OldTuple columns (enable REPLICA IDENTITY FULL)", meta.Schema, meta.Table)
	}
	return strings.Join(parts, " AND "), boundCols, colMetas, nil
}

// BuildKeylessDeleteSQL builds nested ROWID single-row DELETE avoiding DM8 ROWNUM pitfalls (§3.5).
func BuildKeylessDeleteSQL(meta *model.TableMeta, oldCols []model.ColValueData, identCase string) (sqlStr string, boundCols []model.ColValueData, colMetas []model.ColumnMeta, err error) {
	where, boundCols, colMetas, err := BuildKeylessWhereClause(meta, oldCols, identCase)
	if err != nil {
		return "", nil, nil, err
	}
	tbl := ddl.QualifiedTable(meta, identCase)
	sqlStr = fmt.Sprintf(
		"DELETE FROM %s WHERE ROWID IN (SELECT ROWID FROM (SELECT ROWID FROM %s WHERE %s) WHERE ROWNUM = 1)",
		tbl, tbl, where,
	)
	return sqlStr, boundCols, colMetas, nil
}

// BuildKeylessUpdateSQL builds nested ROWID single-row UPDATE with DBMS_LOB.COMPARE (§3.5).
func BuildKeylessUpdateSQL(
	meta *model.TableMeta,
	newCols, oldCols []model.ColValueData,
	identCase string,
) (sqlStr string, boundCols []model.ColValueData, colMetas []model.ColumnMeta, err error) {
	var setParts []string
	for _, cv := range newCols {
		if cv.Kind == model.ColUnchangedToast {
			continue
		}
		cm, ok := meta.ColByName(cv.Name)
		if !ok {
			cm = model.ColumnMeta{Name: cv.Name}
		}
		setParts = append(setParts, fmt.Sprintf("%s = ?", ddl.QuoteIdent(cv.Name, identCase)))
		boundCols = append(boundCols, cv)
		colMetas = append(colMetas, cm)
	}
	if len(setParts) == 0 {
		return "", nil, nil, nil
	}
	where, wCols, wMetas, err := BuildKeylessWhereClause(meta, oldCols, identCase)
	if err != nil {
		return "", nil, nil, err
	}
	boundCols = append(boundCols, wCols...)
	colMetas = append(colMetas, wMetas...)
	tbl := ddl.QualifiedTable(meta, identCase)
	sqlStr = fmt.Sprintf(
		"UPDATE %s SET %s WHERE ROWID IN (SELECT ROWID FROM (SELECT ROWID FROM %s WHERE %s) WHERE ROWNUM = 1)",
		tbl, strings.Join(setParts, ", "), tbl, where,
	)
	return sqlStr, boundCols, colMetas, nil
}

// BuildTruncateSQL generates DM8 TRUNCATE TABLE statement.
func BuildTruncateSQL(meta *model.TableMeta, identCase string) string {
	return "TRUNCATE TABLE " + ddl.QualifiedTable(meta, identCase)
}
