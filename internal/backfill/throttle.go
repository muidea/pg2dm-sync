// Package backfill implements dual-mode initial loading:
//   - Mode A: PG export_snapshot concurrent COPY with disconnect recovery
//   - Mode B: Keyset watermark inline-barrier chunking (PK or UNIQUE NOT NULL fallback, never ctid)
//     with timezone-aware schedules, dual token-bucket throttling, and LoadGuard backoff.
package backfill

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/time/rate"

	"github.com/muidea/pg2dm-sync/internal/config"
)

type minuteRange struct {
	startMin int
	endMin   int
}

func (r minuteRange) contains(minOfDay int) bool {
	if r.startMin < r.endMin {
		return minOfDay >= r.startMin && minOfDay < r.endMin
	}
	// Cross-midnight window e.g. 22:00-06:00
	return minOfDay >= r.startMin || minOfDay < r.endMin
}

// WindowScheduler evaluates whether backfill is currently inside a configured full-speed window (§3.2).
type WindowScheduler struct {
	loc    *time.Location
	ranges []minuteRange
}

// NewWindowScheduler builds a scheduler from backfill.windows and windows_timezone.
func NewWindowScheduler(tz string, windows []string) (*WindowScheduler, error) {
	loc := time.UTC
	if tz != "" {
		l, err := time.LoadLocation(tz)
		if err != nil {
			return nil, err
		}
		loc = l
	}
	ranges := make([]minuteRange, 0, len(windows))
	for _, w := range windows {
		s, e, err := config.ParseWindowRange(w)
		if err != nil {
			return nil, err
		}
		ranges = append(ranges, minuteRange{startMin: s, endMin: e})
	}
	return &WindowScheduler{loc: loc, ranges: ranges}, nil
}

// InFullWindow returns true if no windows are configured or now falls inside any window.
func (ws *WindowScheduler) InFullWindow(now time.Time) bool {
	if ws == nil || len(ws.ranges) == 0 {
		return true
	}
	local := now.In(ws.loc)
	minOfDay := local.Hour()*60 + local.Minute()
	for _, r := range ws.ranges {
		if r.contains(minOfDay) {
			return true
		}
	}
	return false
}

// DualRateLimiter enforces both MB/s and rows/s limits with live Admin API updates (§3.2 / §6.2).
type DualRateLimiter struct {
	mu           sync.Mutex
	maxMBPerSec  float64
	offMBPerSec  float64
	maxRowsPerS  float64
	manualPaused atomic.Bool
	scheduler    *WindowScheduler
	byteLim      *rate.Limiter
	rowLim       *rate.Limiter
}

// NewDualRateLimiter builds dual token buckets synchronized with the window scheduler.
func NewDualRateLimiter(cfg config.BackfillConfig, scheduler *WindowScheduler) *DualRateLimiter {
	d := &DualRateLimiter{
		maxMBPerSec: cfg.MaxMBPerSec,
		offMBPerSec: cfg.OffWindowMBPerSec,
		maxRowsPerS: cfg.MaxRowsPerSec,
		scheduler:   scheduler,
	}
	d.rebuildLimitersLocked(true)
	return d
}

func (d *DualRateLimiter) rebuildLimitersLocked(inWindow bool) {
	mb := d.maxMBPerSec
	if !inWindow {
		mb = d.offMBPerSec
	}
	bytesPerSec := mb * 1024 * 1024
	if bytesPerSec <= 0 {
		d.byteLim = nil
	} else {
		burst := int(bytesPerSec)
		if burst < 65536 {
			burst = 65536
		}
		if burst > 64<<20 {
			burst = 64 << 20
		}
		d.byteLim = rate.NewLimiter(rate.Limit(bytesPerSec), burst)
	}

	if d.maxRowsPerS <= 0 {
		d.rowLim = nil
	} else {
		rBurst := int(d.maxRowsPerS)
		if rBurst < 1000 {
			rBurst = 1000
		}
		d.rowLim = rate.NewLimiter(rate.Limit(d.maxRowsPerS), rBurst)
	}
}

// Update dynamically adjusts throughput limits or pause state at runtime (§6.2).
func (d *DualRateLimiter) Update(maxMBPerSec, maxRowsPerSec *float64, paused *bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if maxMBPerSec != nil && *maxMBPerSec > 0 {
		d.maxMBPerSec = *maxMBPerSec
	}
	if maxRowsPerSec != nil && *maxRowsPerSec > 0 {
		d.maxRowsPerS = *maxRowsPerSec
	}
	if paused != nil {
		d.manualPaused.Store(*paused)
	}
	inWin := d.scheduler == nil || d.scheduler.InFullWindow(time.Now())
	d.rebuildLimitersLocked(inWin)
}

// Snapshot returns current rate limits and pause status for monitoring/API.
func (d *DualRateLimiter) Snapshot() (maxMB, maxRows float64, paused bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.maxMBPerSec, d.maxRowsPerS, d.manualPaused.Load()
}

// WaitChunk blocks until paused state clears, an active window allows throughput, and both token buckets permit (rows, bytes).
func (d *DualRateLimiter) WaitChunk(ctx context.Context, rows int, chunkBytes int) error {
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if d.manualPaused.Load() {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(500 * time.Millisecond):
				continue
			}
		}

		inWin := d.scheduler == nil || d.scheduler.InFullWindow(time.Now())
		d.mu.Lock()
		d.rebuildLimitersLocked(inWin)
		bLim := d.byteLim
		rLim := d.rowLim
		d.mu.Unlock()

		if bLim == nil {
			// Outside full window with off_window_mb_per_sec=0 -> pause backfill until window opens.
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Second):
				continue
			}
		}
		if rows > 0 && rLim != nil {
			waitN := rows
			if waitN > rLim.Burst() {
				waitN = rLim.Burst()
			}
			if err := rLim.WaitN(ctx, waitN); err != nil {
				return err
			}
		}
		if chunkBytes > 0 {
			waitB := chunkBytes
			if waitB > bLim.Burst() {
				waitB = bLim.Burst()
			}
			if err := bLim.WaitN(ctx, waitB); err != nil {
				return err
			}
		}
		return nil
	}
}

// LoadGuard computes adaptive sleep backoff from source PG active connections and slot lag (§3.2).
type LoadGuard struct {
	cfg config.LoadGuardConfig

	mu             sync.Mutex
	consecutiveHit int
}

// NewLoadGuard constructs a source health backoff calculator.
func NewLoadGuard(cfg config.LoadGuardConfig) *LoadGuard {
	return &LoadGuard{cfg: cfg}
}

// Evaluate computes the required sleep backoff and whether backfill is throttled.
func (g *LoadGuard) Evaluate(activePGConns int, slotLagMB int64) (sleep time.Duration, throttled bool) {
	if !g.cfg.Enabled {
		return 0, false
	}
	overConns := g.cfg.MaxPGActiveConns > 0 && activePGConns > g.cfg.MaxPGActiveConns
	overLag := g.cfg.MaxSlotLagMB > 0 && slotLagMB > g.cfg.MaxSlotLagMB

	g.mu.Lock()
	defer g.mu.Unlock()
	if !overConns && !overLag {
		g.consecutiveHit = 0
		return 0, false
	}
	g.consecutiveHit++
	backoff := 500 * time.Millisecond
	for i := 1; i < g.consecutiveHit && i < 6; i++ {
		backoff *= 2
	}
	maxSleep := g.cfg.MaxSleepInterval.Duration
	if maxSleep <= 0 {
		maxSleep = 3 * time.Second
	}
	if backoff > maxSleep {
		backoff = maxSleep
	}
	return backoff, true
}
