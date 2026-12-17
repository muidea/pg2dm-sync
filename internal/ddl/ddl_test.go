package ddl

import (
	"strings"
	"testing"

	"github.com/muidea/pg2dm-sync/internal/model"
)

func TestTypeMappingAndWideRowProtection(t *testing.T) {
	utf8Char := DMParams{LengthInChar: 1, CompatibleMode: 0, PageSizeBytes: 8192, Unicode: 1}
	utf8Byte := DMParams{LengthInChar: 0, CompatibleMode: 0, PageSizeBytes: 8192, Unicode: 1}

	// LENGTH_IN_CHAR=1 boundary at 2000 chars vs >2000 -> CLOB
	if dt, lob := MapPGTypeToDM("varchar", 1043, 2000, 0, 0, utf8Char); dt != "VARCHAR(2000)" || lob {
		t.Fatalf("unexpected varchar(2000) under char mode: %s lob=%v", dt, lob)
	}
	if dt, lob := MapPGTypeToDM("varchar", 1043, 2001, 0, 0, utf8Char); dt != "CLOB" || !lob {
		t.Fatalf("expected CLOB for varchar(2001) under UTF-8 LENGTH_IN_CHAR=1, got %s lob=%v", dt, lob)
	}

	// LENGTH_IN_CHAR=0 boundary: 2047*4=8188 vs 2048 -> CLOB
	if dt, lob := MapPGTypeToDM("varchar", 1043, 2047, 0, 0, utf8Byte); dt != "VARCHAR(8188)" || lob {
		t.Fatalf("expected VARCHAR(8188) for varchar(2047) byte mode, got %s", dt)
	}
	if dt, lob := MapPGTypeToDM("varchar", 1043, 2048, 0, 0, utf8Byte); dt != "CLOB" || !lob {
		t.Fatalf("expected CLOB for varchar(2048) byte mode, got %s", dt)
	}

	// Unbounded varchar & unparameterized numeric
	if dt, lob := MapPGTypeToDM("varchar", 1043, 0, 0, 0, utf8Char); dt != "CLOB" || !lob {
		t.Fatalf("expected CLOB for unbounded varchar, got %s", dt)
	}
	if dt, _ := MapPGTypeToDM("numeric", 1700, 0, 0, 0, utf8Char); dt != "NUMBER" {
		t.Fatalf("expected NUMBER for unbounded numeric, got %s", dt)
	}
	if dt, lob := MapPGTypeToDM("_int4", 1007, 0, 0, 0, utf8Char); dt != "CLOB" || !lob {
		t.Fatalf("expected CLOB for array type, got %s", dt)
	}

	// Wide table promotion (>45% of 8192 = 3686 bytes)
	meta := &model.TableMeta{
		Schema:  "public",
		Table:   "wide_tbl",
		DMSchema: "orders",
		DMTable: "wide_tbl",
		PKs:     []string{"id"},
		Cols: []model.ColumnMeta{
			{Name: "id", PGType: "int8", DMType: "BIGINT", IsPK: true},
			{Name: "c1", PGType: "varchar", CharMaxLen: 1000, DMType: "VARCHAR(1000)"},
			{Name: "c2", PGType: "varchar", CharMaxLen: 1000, DMType: "VARCHAR(1000)"},
			{Name: "gen", PGType: "text", DMType: "CLOB", IsGenerated: true},
		},
	}
	sqlStr, longRow, err := BuildCreateTableSQL(meta, utf8Char, false, "preserve")
	if err != nil {
		t.Fatal(err)
	}
	if !longRow || !strings.Contains(sqlStr, "STORAGE(USING LONG ROW)") || !strings.Contains(sqlStr, `"c1" CLOB`) {
		t.Fatalf("wide table protection not triggered properly:\n%s", sqlStr)
	}
	if strings.Contains(sqlStr, `"gen"`) {
		t.Fatalf("generated column should be omitted from DDL:\n%s", sqlStr)
	}
}

func TestSchemaCollisionAndDiffEvolution(t *testing.T) {
	seen := make(map[string]string)
	if _, err := ResolveSchemaName("orders", "billing", "db_only", "preserve", seen); err == nil {
		t.Fatalf("expected db_only to reject non-public schema")
	}
	s1, err := ResolveSchemaName("a_b", "c", "db_and_schema", "preserve", seen)
	if err != nil || s1 != "a_b_c" {
		t.Fatalf("unexpected s1: %s err=%v", s1, err)
	}
	s2, err := ResolveSchemaName("a", "b_c", "db_and_schema", "preserve", seen)
	if err != nil || s2 == s1 {
		t.Fatalf("expected collision disambiguation for a+b_c vs a_b+c, got s1=%s s2=%s err=%v", s1, s2, err)
	}

	params := DefaultDMParams()
	oldMeta := &model.TableMeta{
		Schema: "public", Table: "t", DMSchema: "orders", DMTable: "t",
		Cols: []model.ColumnMeta{
			{AttNum: 1, Name: "id", PGOID: 23, PGType: "int4", DMType: "INT"},
			{AttNum: 2, Name: "title", PGOID: 1043, PGType: "varchar", CharMaxLen: 20, DMType: "VARCHAR(80)"},
		},
	}

	// Safe widen + add column
	widenMeta := &model.TableMeta{
		Schema: "public", Table: "t", DMSchema: "orders", DMTable: "t",
		Cols: []model.ColumnMeta{
			{AttNum: 1, Name: "id", PGOID: 20, PGType: "int8", DMType: "BIGINT"},
			{AttNum: 2, Name: "title", PGOID: 1043, PGType: "varchar", CharMaxLen: 200, DMType: "VARCHAR(800)"},
			{AttNum: 3, Name: "note", PGOID: 25, PGType: "text", DMType: "CLOB"},
		},
	}
	diff := DetectSchemaDiff(oldMeta, widenMeta, params, "preserve")
	if diff.Blocked || len(diff.SQLs) != 3 {
		t.Fatalf("expected safe widen + add column, got %+v", diff)
	}

	// RENAME COLUMN detection
	renameMeta := &model.TableMeta{
		Schema: "public", Table: "t", DMSchema: "orders", DMTable: "t",
		Cols: []model.ColumnMeta{
			{AttNum: 1, Name: "id", PGOID: 23, PGType: "int4", DMType: "INT"},
			{AttNum: 2, Name: "subject", PGOID: 1043, PGType: "varchar", CharMaxLen: 20, DMType: "VARCHAR(80)"},
		},
	}
	renDiff := DetectSchemaDiff(oldMeta, renameMeta, params, "preserve")
	if !renDiff.Blocked || !strings.Contains(renDiff.BlockReason, "RENAME COLUMN") {
		t.Fatalf("expected RENAME COLUMN block, got %+v", renDiff)
	}

	// Index compatibility filter
	comp, skip := FilterCompatibleIndexes([]model.IndexMeta{
		{Name: "idx_ok", Columns: []string{"title"}, Method: "btree"},
		{Name: "idx_gin", Columns: []string{"doc"}, Method: "gin"},
		{Name: "idx_partial", Columns: []string{"title"}, Method: "btree", Predicate: "title IS NOT NULL"},
		{Name: "idx_expr", Columns: []string{"lower(title)"}, Method: "btree", Expression: true},
	})
	if len(comp) != 1 || len(skip) != 3 {
		t.Fatalf("unexpected index filter: comp=%d skip=%d", len(comp), len(skip))
	}
	idxSQL := BuildCreateIndexOnlineSQL(oldMeta, comp[0], "preserve")
	if !strings.Contains(idxSQL, "ONLINE") {
		t.Fatalf("missing ONLINE in index SQL: %s", idxSQL)
	}

	// COMPATIBLE_MODE=2 char PK warning
	warn := CheckCharPKCompatWarning(&model.TableMeta{
		Schema: "public", Table: "t", PKs: []string{"code"},
		Cols: []model.ColumnMeta{{Name: "code", PGType: "varchar"}},
	}, DMParams{CompatibleMode: 2})
	if warn == "" {
		t.Fatalf("expected char PK warning when COMPATIBLE_MODE=2")
	}
}
