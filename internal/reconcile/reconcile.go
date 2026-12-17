// Package reconcile implements lag-gated, unified-UTC freeze-window reconciliation
// with Go-side cross-database canonicalization and ghost-row cleanup for single-table resync (§5.3).
package reconcile

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"sort"
	"strings"
	"sync"
	"time"

	"gitee.com/chunanyong/dm"
	"github.com/robfig/cron/v3"

	"github.com/muidea/pg2dm-sync/internal/config"
	"github.com/muidea/pg2dm-sync/internal/model"
)

// SourceTargetPair abstracts a single database's PG vs DM8 read queries for reconciliation.
type SourceTargetPair interface {
	DatabaseName() string
	CurrentLagSeconds() float64
	ListTables(ctx context.Context) ([]*model.TableMeta, error)
	CountRows(ctx context.Context, meta *model.TableMeta, timeCol string, cutoffUTC *time.Time) (int64, error)
	FetchSampleRows(ctx context.Context, meta *model.TableMeta, timeCol string, cutoffUTC *time.Time, limit int) (pgRows, dmRows [][]any, err error)
	DMCompatibleMode() int
}

// Reconciler schedules periodic freeze-window consistency verification (§5.3).
type Reconciler struct {
	cfg          config.ReconcileConfig
	pairs        func() []SourceTargetPair
	onMismatches func(db string, count int)
	logger       *slog.Logger
	nowFn        func() time.Time
	recheckDelay time.Duration
	cronSched    *cron.Cron
}

// NewReconciler constructs a freeze-window reconciler.
func NewReconciler(
	cfg config.ReconcileConfig,
	pairs func() []SourceTargetPair,
	onMismatches func(db string, count int),
	logger *slog.Logger,
) *Reconciler {
	return &Reconciler{
		cfg:          cfg,
		pairs:        pairs,
		onMismatches: onMismatches,
		logger:       logger,
		nowFn:        time.Now,
		recheckDelay: 10 * time.Minute,
	}
}

// Start begins scheduled cron execution until Stop is called.
func (r *Reconciler) Start(ctx context.Context) error {
	if !r.cfg.Enabled {
		return nil
	}
	c := cron.New()
	_, err := c.AddFunc(r.cfg.Cron, func() {
		r.RunOnce(ctx)
	})
	if err != nil {
		return err
	}
	r.cronSched = c
	c.Start()
	return nil
}

// Stop halts the cron scheduler gracefully.
func (r *Reconciler) Stop() {
	if r.cronSched != nil {
		ctx := r.cronSched.Stop()
		<-ctx.Done()
	}
}

// RunOnce runs a single reconciliation pass across all active databases under the concurrency cap.
func (r *Reconciler) RunOnce(ctx context.Context) map[string]int {
	results := make(map[string]int)
	if r.pairs == nil {
		return results
	}
	all := r.pairs()
	sem := make(chan struct{}, max(1, r.cfg.Concurrency))
	var mu sync.Mutex
	var wg sync.WaitGroup

	for _, pair := range all {
		pair := pair
		if ctx.Err() != nil {
			break
		}
		lag := pair.CurrentLagSeconds()
		if lag >= r.cfg.FreezeWindow.Duration.Seconds()/2 {
			if r.logger != nil {
				r.logger.Info("skipping reconcile due to replication lag gate",
					"db", pair.DatabaseName(), "lag_s", lag, "freeze_window", r.cfg.FreezeWindow.Duration)
			}
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				return
			}
			mismatches := r.reconcileDB(ctx, pair)
			mu.Lock()
			results[pair.DatabaseName()] = mismatches
			mu.Unlock()
			if r.onMismatches != nil {
				r.onMismatches(pair.DatabaseName(), mismatches)
			}
		}()
	}
	wg.Wait()
	return results
}

func (r *Reconciler) reconcileDB(ctx context.Context, pair SourceTargetPair) int {
	tables, err := pair.ListTables(ctx)
	if err != nil {
		if r.logger != nil {
			r.logger.Warn("reconcile list tables failed", "db", pair.DatabaseName(), "error", err)
		}
		return 0
	}
	cutoffUTC := r.nowFn().UTC().Add(-r.cfg.FreezeWindow.Duration)
	mismatches := 0
	for _, meta := range tables {
		if ctx.Err() != nil {
			break
		}
		fq := pair.DatabaseName() + "." + meta.Schema + "." + meta.Table
		timeCol := r.cfg.TableTimeColumns[fq]
		if timeCol == "" {
			timeCol = r.cfg.TableTimeColumns[meta.Schema+"."+meta.Table]
		}
		ok, err := r.verifyTable(ctx, pair, meta, timeCol, cutoffUTC)
		if err != nil {
			if r.logger != nil {
				r.logger.Warn("reconcile table check failed", "table", fq, "error", err)
			}
			continue
		}
		if !ok {
			mismatches++
			if r.logger != nil {
				r.logger.Error("reconcile mismatch confirmed", "db", pair.DatabaseName(), "table", meta.Schema+"."+meta.Table)
			}
		}
	}
	return mismatches
}

func (r *Reconciler) verifyTable(ctx context.Context, pair SourceTargetPair, meta *model.TableMeta, timeCol string, cutoffUTC time.Time) (bool, error) {
	if timeCol != "" {
		pgCnt, err := pair.CountRows(ctx, meta, timeCol, &cutoffUTC)
		if err != nil {
			return true, err
		}
		// Target check uses exact same Go-supplied cutoffUTC constant.
		dmCnt, err := pair.CountRows(ctx, meta, "DM:"+timeCol, &cutoffUTC)
		if err != nil {
			return true, err
		}
		if pgCnt != dmCnt {
			return false, nil
		}
		pgRows, dmRows, err := pair.FetchSampleRows(ctx, meta, timeCol, &cutoffUTC, 500)
		if err != nil {
			return true, err
		}
		compat := pair.DMCompatibleMode()
		return RowsDigest(pgRows, meta, compat) == RowsDigest(dmRows, meta, compat), nil
	}

	// Tables without a timestamp column: compare full COUNT(*) and recheck once after delay if mismatched (§5.3).
	pgCnt, err := pair.CountRows(ctx, meta, "", nil)
	if err != nil {
		return true, err
	}
	dmCnt, err := pair.CountRows(ctx, meta, "DM:", nil)
	if err != nil {
		return true, err
	}
	if pgCnt == dmCnt {
		return true, nil
	}

	t := time.NewTimer(r.recheckDelay)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return true, ctx.Err()
	case <-t.C:
	}

	pgCnt2, err := pair.CountRows(ctx, meta, "", nil)
	if err != nil {
		return true, err
	}
	dmCnt2, err := pair.CountRows(ctx, meta, "DM:", nil)
	if err != nil {
		return true, err
	}
	return pgCnt2 == dmCnt2, nil
}

// CanonicalizeValue normalizes PG and DM8 values into a deterministic cross-DB representation (§5.3).
func CanonicalizeValue(val any, pgType string, dmCompatMode int) string {
	val = unwrapDriverLOB(val)
	if val == nil {
		return "<NULL>"
	}

	var s string
	var byteSlice []byte
	var isBytes bool
	switch v := val.(type) {
	case []byte:
		byteSlice = v
		isBytes = true
		s = strings.TrimSpace(string(v))
	case [16]byte:
		if strings.EqualFold(pgType, "uuid") {
			s = fmt.Sprintf("%08x-%04x-%04x-%04x-%012x", v[0:4], v[4:6], v[6:8], v[8:10], v[10:16])
		} else {
			s = strings.TrimSpace(string(v[:]))
		}
	default:
		s = strings.TrimSpace(fmt.Sprint(val))
	}

	if dmCompatMode == 2 && s == "" {
		return "<NULL>"
	}
	pt := strings.ToLower(pgType)
	switch {
	case pt == "bool" || pt == "boolean":
		low := strings.ToLower(s)
		if low == "1" || low == "t" || low == "true" {
			return "bool:1"
		}
		return "bool:0"
	case pt == "numeric" || pt == "decimal":
		if r, ok := new(big.Rat).SetString(s); ok {
			return "num:" + r.RatString()
		}
	case pt == "uuid":
		return "uuid:" + strings.ToLower(s)
	case strings.HasPrefix(pt, "timestamp"):
		if tVal, ok := val.(time.Time); ok {
			return "ts:" + fmt.Sprintf("%d", tVal.UTC().UnixMicro())
		}
		for _, layout := range []string{
			time.RFC3339Nano,
			"2006-01-02 15:04:05.999999999Z07:00",
			"2006-01-02 15:04:05.999999999-07",
			"2006-01-02 15:04:05.999999999+00",
			"2006-01-02 15:04:05.999999Z07:00",
			"2006-01-02 15:04:05.999999",
			"2006-01-02 15:04:05Z07:00",
			"2006-01-02 15:04:05",
		} {
			if parsed, err := time.Parse(layout, s); err == nil {
				return "ts:" + fmt.Sprintf("%d", parsed.UTC().UnixMicro())
			}
		}
	case pt == "bytea":
		if isBytes {
			return "hex:" + hex.EncodeToString(byteSlice)
		}
		if strings.HasPrefix(s, `\x`) || strings.HasPrefix(s, `\X`) {
			if dec, err := hex.DecodeString(s[2:]); err == nil {
				return "hex:" + hex.EncodeToString(dec)
			}
		}
	}
	return "v:" + s
}

func unwrapDriverLOB(val any) any {
	switch v := val.(type) {
	case nil:
		return nil
	case *dm.DmClob:
		if v == nil || !v.Valid {
			return nil
		}
		n, err := v.GetLength()
		if err != nil || n == 0 {
			return ""
		}
		txt, err := v.ReadString(1, int(n))
		if err != nil && !errors.Is(err, io.EOF) {
			return ""
		}
		return txt
	case dm.DmClob:
		c := v
		return unwrapDriverLOB(&c)
	case *dm.DmBlob:
		if v == nil || !v.Valid {
			return nil
		}
		n, err := v.GetLength()
		if err != nil || n == 0 {
			return []byte{}
		}
		buf := make([]byte, int(n))
		k, err := v.ReadAt(1, buf)
		if err != nil && !errors.Is(err, io.EOF) {
			return []byte{}
		}
		return buf[:k]
	case dm.DmBlob:
		b := v
		return unwrapDriverLOB(&b)
	default:
		return val
	}
}

// RowsDigest computes a sorted SHA-256 checksum over canonicalized rows across PG and DM8,
// filtering out PG generated columns so column indexes remain aligned.
func RowsDigest(rows [][]any, meta *model.TableMeta, dmCompatMode int) string {
	var nonGenCols []model.ColumnMeta
	if meta != nil {
		nonGenCols = make([]model.ColumnMeta, 0, len(meta.Cols))
		for _, c := range meta.Cols {
			if !c.IsGenerated {
				nonGenCols = append(nonGenCols, c)
			}
		}
	}
	lines := make([]string, len(rows))
	for i, row := range rows {
		parts := make([]string, len(row))
		for cIdx, v := range row {
			pgType := ""
			if cIdx < len(nonGenCols) {
				pgType = nonGenCols[cIdx].PGType
			}
			parts[cIdx] = CanonicalizeValue(v, pgType, dmCompatMode)
		}
		lines[i] = strings.Join(parts, "\x1f")
	}
	sort.Strings(lines)
	h := sha256.Sum256([]byte(strings.Join(lines, "\n")))
	return hex.EncodeToString(h[:])
}

// DiffExtraTargetPKs returns target PK tuples absent from sourcePKs within a resync keyset range
// so single-table resync cleans ghost rows on DM8 without downtime (§5.3).
func DiffExtraTargetPKs(sourcePKs, targetPKs [][]model.TypedPKValue) [][]model.TypedPKValue {
	srcSet := make(map[string]bool, len(sourcePKs))
	for _, pk := range sourcePKs {
		srcSet[pkSignature(pk)] = true
	}
	var extras [][]model.TypedPKValue
	for _, pk := range targetPKs {
		if !srcSet[pkSignature(pk)] {
			extras = append(extras, pk)
		}
	}
	return extras
}

func pkSignature(pk []model.TypedPKValue) string {
	parts := make([]string, len(pk))
	for i, p := range pk {
		parts[i] = p.Col + "=" + p.TextVal
	}
	return strings.Join(parts, "|")
}
