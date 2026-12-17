package ddl

import (
	"fmt"
	"strings"

	"github.com/muidea/pg2dm-sync/internal/model"
)

const dmMaxVarcharPhysicalBytes = 8188

// MapPGTypeToDM translates a PostgreSQL type into a compatible Dameng DM8 column type (§4.2).
// It enforces DM8's 8188-byte physical limit on VARCHAR/CHAR regardless of LENGTH_IN_CHAR.
func MapPGTypeToDM(pgType string, pgOID uint32, charMaxLen, precision, scale int, params DMParams) (dmType string, isLOB bool) {
	t := strings.ToLower(strings.TrimSpace(pgType))
	// Strip schema qualification or precision suffixes if present.
	if idx := strings.IndexByte(t, '('); idx >= 0 {
		t = strings.TrimSpace(t[:idx])
	}
	t = strings.TrimPrefix(t, "pg_catalog.")

	// Arrays in PG start with '_' in pg_type.typname or end with '[]'.
	if strings.HasPrefix(t, "_") || strings.HasSuffix(t, "[]") {
		return "CLOB", true
	}

	switch t {
	case "smallint", "int2", "smallserial":
		return "SMALLINT", false
	case "integer", "int", "int4", "serial":
		return "INT", false
	case "bigint", "int8", "bigserial", "oid":
		return "BIGINT", false
	case "real", "float4":
		return "REAL", false
	case "double precision", "float8":
		return "DOUBLE", false
	case "numeric", "decimal":
		if precision > 0 {
			if precision > 38 {
				precision = 38
			}
			if scale < 0 {
				scale = 0
			}
			if scale > precision {
				scale = precision
			}
			return fmt.Sprintf("DECIMAL(%d,%d)", precision, scale), false
		}
		return "NUMBER", false
	case "varchar", "character varying", "nvarchar", "citext":
		return mapCharType("VARCHAR", charMaxLen, params)
	case "char", "character", "bpchar":
		return mapCharType("CHAR", charMaxLen, params)
	case "text", "xml", "json", "jsonb", "tsvector":
		return "CLOB", true
	case "boolean", "bool":
		return "TINYINT", false
	case "date":
		return "DATE", false
	case "time", "time without time zone":
		return "TIME(6)", false
	case "timetz", "time with time zone":
		return "VARCHAR(32)", false
	case "timestamp", "timestamp without time zone":
		return "TIMESTAMP(6)", false
	case "timestamptz", "timestamp with time zone":
		return "TIMESTAMP(6) WITH TIME ZONE", false
	case "bytea":
		return "BLOB", true
	case "uuid":
		return "VARCHAR(36)", false
	case "inet", "cidr", "macaddr", "macaddr8":
		return "VARCHAR(64)", false
	case "interval", "money", "tsquery", "bit", "varbit", "bit varying":
		if (t == "bit" || t == "varbit" || t == "bit varying") && charMaxLen > 128 {
			if charMaxLen > 2000 {
				return "CLOB", true
			}
			return fmt.Sprintf("VARCHAR(%d)", charMaxLen), false
		}
		return "VARCHAR(128)", false
	default:
		// Enums, ranges, geometric, and custom user types serialize safely as text/CLOB.
		if pgOID == 114 || pgOID == 3802 || pgOID == 25 || pgOID == 142 {
			return "CLOB", true
		}
		return "CLOB", true
	}
}

func mapCharType(base string, charMaxLen int, params DMParams) (string, bool) {
	if charMaxLen <= 0 {
		// Unbounded PG varchar -> CLOB (§4.2)
		return "CLOB", true
	}
	bytesPerChar := 4
	if params.Unicode == 0 {
		bytesPerChar = 2
	}
	if params.LengthInChar == 1 {
		safeChars := 2000
		if bytesPerChar == 2 {
			safeChars = 4000
		}
		if charMaxLen > safeChars {
			return "CLOB", true
		}
		return fmt.Sprintf("%s(%d)", base, charMaxLen), false
	}
	// LENGTH_IN_CHAR == 0 (byte semantics)
	maxChars := dmMaxVarcharPhysicalBytes / bytesPerChar
	if charMaxLen > maxChars {
		return "CLOB", true
	}
	return fmt.Sprintf("%s(%d)", base, charMaxLen*bytesPerChar), false
}

// EstimateInlineBytes approximates the DM8 row storage footprint of a column type.
func EstimateInlineBytes(dmType string, params DMParams) int {
	u := strings.ToUpper(strings.TrimSpace(dmType))
	switch {
	case u == "CLOB" || u == "BLOB" || u == "TEXT":
		return 64 // inline LOB locator pointer
	case u == "TINYINT" || u == "SMALLINT":
		return 2
	case u == "INT":
		return 4
	case u == "BIGINT" || u == "REAL" || u == "DOUBLE" || u == "DATE":
		return 8
	case strings.HasPrefix(u, "TIME"), strings.HasPrefix(u, "TIMESTAMP"):
		return 16
	case strings.HasPrefix(u, "DECIMAL") || u == "NUMBER":
		return 24
	case strings.HasPrefix(u, "VARCHAR(") || strings.HasPrefix(u, "CHAR("):
		l := strings.IndexByte(u, '(')
		r := strings.IndexByte(u, ')')
		if l >= 0 && r > l {
			var n int
			_, _ = fmt.Sscanf(u[l+1:r], "%d", &n)
			if params.LengthInChar == 1 {
				bpc := 4
				if params.Unicode == 0 {
					bpc = 2
				}
				return n * bpc
			}
			return n
		}
		return 256
	default:
		return 128
	}
}

// AdjustTableForPageLimit promotes the widest non-PK string columns to CLOB when the
// estimated inline row size exceeds 45% of DM8 PAGE_SIZE (§4.2).
func AdjustTableForPageLimit(cols []model.ColumnMeta, params DMParams) (adjusted []model.ColumnMeta, useLongRow bool) {
	pageSize := params.PageSizeBytes
	if pageSize <= 0 {
		pageSize = 8192
	}
	threshold := int(float64(pageSize) * 0.45)

	adjusted = make([]model.ColumnMeta, len(cols))
	copy(adjusted, cols)

	total := 0
	for _, c := range adjusted {
		if c.IsGenerated {
			continue
		}
		total += EstimateInlineBytes(c.DMType, params)
	}
	if total <= threshold {
		return adjusted, false
	}

	useLongRow = true
	for total > threshold {
		widestIdx := -1
		widestBytes := 0
		for i, c := range adjusted {
			if c.IsGenerated || c.IsPK || c.IsLOB {
				continue
			}
			u := strings.ToUpper(c.DMType)
			if !strings.HasPrefix(u, "VARCHAR(") && !strings.HasPrefix(u, "CHAR(") {
				continue
			}
			b := EstimateInlineBytes(c.DMType, params)
			if b > widestBytes {
				widestBytes = b
				widestIdx = i
			}
		}
		if widestIdx < 0 || widestBytes <= 64 {
			break
		}
		adjusted[widestIdx].DMType = "CLOB"
		adjusted[widestIdx].IsLOB = true
		total -= widestBytes - 64
	}
	return adjusted, useLongRow
}
