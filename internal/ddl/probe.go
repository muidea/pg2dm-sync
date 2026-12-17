// Package ddl handles Dameng DM8 parameter probing, PostgreSQL-to-DM8 type mapping,
// wide-row protection, namespace collision resolution, and safe online schema evolution.
package ddl

import (
	"context"
	"fmt"
	"strings"

	"github.com/muidea/pg2dm-sync/internal/model"
)

// DMParams holds Dameng DM8 instance initialization parameters probed at startup (§4.2).
type DMParams struct {
	LengthInChar   int // 0=bytes, 1=chars
	CompatibleMode int // 0=native DM, 2=Oracle compatibility ('' -> NULL)
	PageSizeBytes  int // typically 8192, 16384, or 32768
	Unicode        int // 1=UTF-8 (max 4 bytes/char), 0=GB18030/GBK (max 2 bytes/char)
}

// DefaultDMParams returns conservative UTF-8 byte-semantic defaults when probing is mocked.
func DefaultDMParams() DMParams {
	return DMParams{
		LengthInChar:   0,
		CompatibleMode: 0,
		PageSizeBytes:  8192,
		Unicode:        1,
	}
}

// RowScanner abstracts *sql.Row for testable DM8 probing.
type RowScanner interface {
	Scan(dest ...any) error
}

// QueryRunner abstracts *sql.DB for DM8 probing.
type QueryRunner interface {
	QueryRowContext(ctx context.Context, query string, args ...any) RowScanner
}

// ProbeDM queries SF_GET_PARA_VALUE, PAGE(), and UNICODE(), falling back to V$DM_INI if needed (§4.2).
func ProbeDM(ctx context.Context, q QueryRunner) (DMParams, error) {
	p := DefaultDMParams()
	const fnQuery = `SELECT
		CAST(SF_GET_PARA_VALUE(2, 'LENGTH_IN_CHAR') AS INT),
		CAST(SF_GET_PARA_VALUE(2, 'COMPATIBLE_MODE') AS INT),
		CAST(PAGE() AS INT),
		CAST(UNICODE() AS INT)
	FROM DUAL`
	if err := q.QueryRowContext(ctx, fnQuery).Scan(&p.LengthInChar, &p.CompatibleMode, &p.PageSizeBytes, &p.Unicode); err == nil {
		if p.PageSizeBytes <= 0 {
			p.PageSizeBytes = 8192
		}
		return p, nil
	}

	const iniQuery = `SELECT
		MAX(CASE WHEN PARA_NAME = 'LENGTH_IN_CHAR' THEN CAST(PARA_VALUE AS INT) END),
		MAX(CASE WHEN PARA_NAME = 'COMPATIBLE_MODE' THEN CAST(PARA_VALUE AS INT) END),
		CAST(PAGE() AS INT),
		CAST(UNICODE() AS INT)
	FROM V$DM_INI
	WHERE PARA_NAME IN ('LENGTH_IN_CHAR', 'COMPATIBLE_MODE')`
	if err := q.QueryRowContext(ctx, iniQuery).Scan(&p.LengthInChar, &p.CompatibleMode, &p.PageSizeBytes, &p.Unicode); err != nil {
		return p, fmt.Errorf("probe DM8 parameters failed via SF_GET_PARA_VALUE and V$DM_INI: %w", err)
	}
	if p.PageSizeBytes <= 0 {
		p.PageSizeBytes = 8192
	}
	return p, nil
}

// CheckCharPKCompatWarning warns when DM8 runs in Oracle mode ('' becomes NULL) and PG has string PKs (§4.3).
func CheckCharPKCompatWarning(meta *model.TableMeta, params DMParams) string {
	if params.CompatibleMode != 2 || meta == nil {
		return ""
	}
	for _, pk := range meta.PKs {
		col, ok := meta.ColByName(pk)
		if !ok {
			continue
		}
		t := strings.ToLower(col.PGType)
		if strings.Contains(t, "char") || t == "text" || t == "citext" {
			return fmt.Sprintf(
				"CRITICAL COMPATIBILITY WARNING: target DM8 COMPATIBLE_MODE=2 treats '' as NULL, "+
					"which will fail on empty-string primary key %s.%s(%s); COMPATIBLE_MODE=0 is strongly recommended",
				meta.Schema, meta.Table, pk,
			)
		}
	}
	return ""
}
