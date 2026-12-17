package config

import (
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestLoadExampleConfig(t *testing.T) {
	t.Setenv("PG2DM_ADMIN_TOKEN", "tok-test-secret-123")
	t.Setenv("PG_SYNC_PASSWORD", "pg-secret-456")
	t.Setenv("DM_ARCHIVE_PASSWORD", "dm-secret-789")

	path := filepath.Join("..", "..", "configs", "config.example.yaml")
	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load(%s) failed: %v", path, err)
	}

	if cfg.Server.AdminToken != "tok-test-secret-123" {
		t.Fatalf("unexpected admin token: %q", cfg.Server.AdminToken)
	}
	if cfg.SourcePG.Password != "pg-secret-456" || cfg.TargetDM.Password != "dm-secret-789" {
		t.Fatalf("env var expansion failed")
	}
	if cfg.TargetDM.LOBMode != 1 || cfg.Sync.LargeTxSpillBytes != 67108864 {
		t.Fatalf("unexpected DM/sync config: lob=%d spill=%d", cfg.TargetDM.LOBMode, cfg.Sync.LargeTxSpillBytes)
	}
	if cfg.Backfill.MaxRowsPerSec != 30000 || cfg.Backfill.LoadGuard.MaxSlotLagMB != 5120 {
		t.Fatalf("unexpected backfill config: rows=%v lag=%d", cfg.Backfill.MaxRowsPerSec, cfg.Backfill.LoadGuard.MaxSlotLagMB)
	}
	if cfg.Storage.PebbleCacheMB != 64 || cfg.Storage.CompactDeleteThresholdMB != 256 {
		t.Fatalf("unexpected storage config: %+v", cfg.Storage)
	}
	if cfg.Reconcile.TableTimeColumns["orders.public.t_order"] != "updated_at" {
		t.Fatalf("unexpected table_time_columns: %+v", cfg.Reconcile.TableTimeColumns)
	}

	// Ensure regex '$' in exclude_databases isn't accidentally mangled by env expansion.
	summary := cfg.RedactedSummary()
	if summary["source_pg_pass"] != "***REDACTED***" || summary["admin_token"] != "***REDACTED***" {
		t.Fatalf("secret not redacted in summary: %+v", summary)
	}
	redacted := RedactText("connect failed with pg-secret-456 and tok-test-secret-123", cfg.SourcePG.Password, cfg.Server.AdminToken)
	if strings.Contains(redacted, "pg-secret-456") || strings.Contains(redacted, "tok-test-secret-123") {
		t.Fatalf("RedactText leaked secret: %s", redacted)
	}
}

func TestValidationAndWindowParsing(t *testing.T) {
	t.Setenv("PG2DM_ADMIN_TOKEN", "ok-token")

	raw := `
server:
  admin_addr: "127.0.0.1:9090"
  admin_token: "${PG2DM_ADMIN_TOKEN}"
source_pg:
  host: "127.0.0.1"
  user: "repl"
target_dm:
  host: "127.0.0.1"
  user: "ARCH"
backfill:
  windows_timezone: "UTC"
  windows: ["22:00-06:00"]
`
	cfg, err := ParseBytes([]byte(raw))
	if err != nil {
		t.Fatalf("ParseBytes valid config failed: %v", err)
	}
	if cfg.Sync.WindowTimeout.Duration != 30*time.Second {
		t.Fatalf("expected default window_timeout=30s, got %v", cfg.Sync.WindowTimeout)
	}

	s, e, err := ParseWindowRange("22:00-06:00")
	if err != nil || s != 1320 || e != 360 {
		t.Fatalf("unexpected ParseWindowRange result: %d, %d, %v", s, e, err)
	}

	badYAML := strings.ReplaceAll(raw, `"22:00-06:00"`, `"25:00-06:00"`)
	if _, err := ParseBytes([]byte(badYAML)); err == nil {
		t.Fatalf("expected error for invalid window hour")
	}

	missingToken := strings.ReplaceAll(raw, "${PG2DM_ADMIN_TOKEN}", "")
	if _, err := ParseBytes([]byte(missingToken)); err == nil {
		t.Fatalf("expected error for empty admin_token")
	}
}
