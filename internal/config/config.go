// Package config loads, expands, validates, and redacts pg2dm-sync configuration.
package config

import (
	"fmt"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/robfig/cron/v3"
	"gopkg.in/yaml.v3"
)

var bracedEnvRe = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}`)

// Duration wraps time.Duration for readable YAML parsing and serialization.
type Duration struct {
	time.Duration
}

// UnmarshalYAML parses a Go duration string from YAML.
func (d *Duration) UnmarshalYAML(value *yaml.Node) error {
	var raw string
	if err := value.Decode(&raw); err != nil {
		return err
	}
	raw = strings.TrimSpace(raw)
	if raw == "" {
		d.Duration = 0
		return nil
	}
	parsed, err := time.ParseDuration(raw)
	if err != nil {
		return fmt.Errorf("invalid duration %q: %w", raw, err)
	}
	d.Duration = parsed
	return nil
}

// MarshalYAML formats the duration back into a YAML string.
func (d Duration) MarshalYAML() (any, error) {
	return d.Duration.String(), nil
}

// Config is the top-level pg2dm-sync configuration matching §6.1.
type Config struct {
	Server    ServerConfig    `yaml:"server"`
	SourcePG  SourcePGConfig  `yaml:"source_pg"`
	TargetDM  TargetDMConfig  `yaml:"target_dm"`
	Sync      SyncConfig      `yaml:"sync"`
	Backfill  BackfillConfig  `yaml:"backfill"`
	Storage   StorageConfig   `yaml:"storage"`
	Reconcile ReconcileConfig `yaml:"reconcile"`
}

// ServerConfig configures the Admin HTTP endpoint and structured logging.
type ServerConfig struct {
	AdminAddr         string `yaml:"admin_addr"`
	AdminToken        string `yaml:"admin_token"`
	LogLevel          string `yaml:"log_level"`
	DebugLogRowValues bool   `yaml:"debug_log_row_values"`
}

// SourcePGConfig configures PostgreSQL discovery, replication, and control tables.
type SourcePGConfig struct {
	Host                    string   `yaml:"host"`
	Port                    int      `yaml:"port"`
	User                    string   `yaml:"user"`
	Password                string   `yaml:"password"`
	SSLMode                 string   `yaml:"ssl_mode"`
	DiscoveryInterval       Duration `yaml:"discovery_interval"`
	IncludeDatabases        []string `yaml:"include_databases"`
	ExcludeDatabases        []string `yaml:"exclude_databases"`
	PublicationMode         string   `yaml:"publication_mode"`
	PublicationName         string   `yaml:"publication_name"`
	SlotPrefix              string   `yaml:"slot_prefix"`
	HeartbeatInterval       Duration `yaml:"heartbeat_interval"`
	HeartbeatTable          string   `yaml:"heartbeat_table"`
	SignalTable             string   `yaml:"signal_table"`
	AutoSetReplicaIdentity  bool     `yaml:"auto_set_replica_identity"`
}

// TargetDMConfig configures the remote Dameng DM8 connection pool and SQL dialect options.
type TargetDMConfig struct {
	Host              string   `yaml:"host"`
	Port              int      `yaml:"port"`
	User              string   `yaml:"user"`
	Password          string   `yaml:"password"`
	SSLMode           string   `yaml:"ssl_mode"`
	SSLFilesPath      string   `yaml:"ssl_files_path"`
	SSLCertPath       string   `yaml:"ssl_cert_path"`
	SSLKeyPath        string   `yaml:"ssl_key_path"`
	ConnectTimeout    Duration `yaml:"connect_timeout"`
	ReadTimeout       Duration `yaml:"read_timeout"`
	LOBMode           int      `yaml:"lob_mode"`
	MaxOpenConns      int      `yaml:"max_open_conns"`
	MaxIdleConns      int      `yaml:"max_idle_conns"`
	SchemaMappingMode string   `yaml:"schema_mapping_mode"`
	IdentifierCase    string   `yaml:"identifier_case"`
	StrictNotNull     bool     `yaml:"strict_not_null"`
	StmtCacheSize     int      `yaml:"stmt_cache_size"`
}

// SyncConfig configures batching, spill thresholds, and error handling for CDC apply.
type SyncConfig struct {
	BatchSize              int      `yaml:"batch_size"`
	BatchFlushInterval     Duration `yaml:"batch_flush_interval"`
	PreserveTxOrder        bool     `yaml:"preserve_tx_order"`
	LargeTxSpillThreshold  int      `yaml:"large_tx_spill_threshold"`
	LargeTxSpillBytes      int64    `yaml:"large_tx_spill_bytes"`
	WindowTimeout          Duration `yaml:"window_timeout"`
	OnApplyError           string   `yaml:"on_apply_error"`
}

// BackfillConfig configures snapshot vs watermark backfill, throttling, and windows.
type BackfillConfig struct {
	Mode                   string          `yaml:"mode"`
	AutoWatermarkDBGB      int             `yaml:"auto_watermark_db_gb"`
	AutoWatermarkTableRows int64           `yaml:"auto_watermark_table_rows"`
	ChunkSize              int             `yaml:"chunk_size"`
	WriteBatchSize         int             `yaml:"write_batch_size"`
	MaxConcurrentTables    int             `yaml:"max_concurrent_tables"`
	MaxMBPerSec            float64         `yaml:"max_mb_per_sec"`
	MaxRowsPerSec          float64         `yaml:"max_rows_per_sec"`
	DeferSecondaryIndexes  bool            `yaml:"defer_secondary_indexes"`
	WindowsTimezone        string          `yaml:"windows_timezone"`
	Windows                []string        `yaml:"windows"`
	OffWindowMBPerSec      float64         `yaml:"off_window_mb_per_sec"`
	LoadGuard              LoadGuardConfig `yaml:"load_guard"`
}

// LoadGuardConfig configures source PostgreSQL load monitoring and exponential backoff.
type LoadGuardConfig struct {
	Enabled          bool     `yaml:"enabled"`
	SampleInterval   Duration `yaml:"sample_interval"`
	MaxPGActiveConns int      `yaml:"max_pg_active_conns"`
	MaxSlotLagMB     int64    `yaml:"max_slot_lag_mb"`
	MaxSleepInterval Duration `yaml:"max_sleep_interval"`
}

// StorageConfig configures embedded Pebble memory budgets and compaction thresholds.
type StorageConfig struct {
	DataDir                  string `yaml:"data_dir"`
	MaxLocalQueueMB          int64  `yaml:"max_local_queue_mb"`
	PebbleCacheMB            int64  `yaml:"pebble_cache_mb"`
	PebbleMemTableMB         int64  `yaml:"pebble_memtable_mb"`
	CompactDeleteThresholdMB int64  `yaml:"compact_delete_threshold_mb"`
}

// ReconcileConfig configures scheduled freeze-window reconciliation.
type ReconcileConfig struct {
	Enabled          bool              `yaml:"enabled"`
	Cron             string            `yaml:"cron"`
	Concurrency      int               `yaml:"concurrency"`
	FreezeWindow     Duration          `yaml:"freeze_window"`
	TableTimeColumns map[string]string `yaml:"table_time_columns"`
}

// DefaultConfig returns a Config populated with production-safe defaults from §6.1.
func DefaultConfig() *Config {
	return &Config{
		Server: ServerConfig{
			AdminAddr: "127.0.0.1:9090",
			LogLevel:  "info",
		},
		SourcePG: SourcePGConfig{
			Port:              5432,
			SSLMode:           "require",
			DiscoveryInterval: Duration{60 * time.Second},
			ExcludeDatabases:  []string{"postgres"},
			PublicationMode:   "for_all_tables",
			PublicationName:   "pg2dm_pub",
			SlotPrefix:        "pg2dm_slot_",
			HeartbeatInterval: Duration{60 * time.Second},
			HeartbeatTable:    "_pg2dm_heartbeat",
			SignalTable:       "_pg2dm_signal",
		},
		TargetDM: TargetDMConfig{
			Port:              5236,
			SSLMode:           "disable",
			ConnectTimeout:    Duration{10 * time.Second},
			ReadTimeout:       Duration{60 * time.Second},
			LOBMode:           1,
			MaxOpenConns:      32,
			MaxIdleConns:      8,
			SchemaMappingMode: "db_only",
			IdentifierCase:    "preserve",
			StmtCacheSize:     256,
		},
		Sync: SyncConfig{
			BatchSize:             500,
			BatchFlushInterval:    Duration{300 * time.Millisecond},
			LargeTxSpillThreshold: 50000,
			LargeTxSpillBytes:     64 * 1024 * 1024,
			WindowTimeout:         Duration{30 * time.Second},
			OnApplyError:          "pause_db",
		},
		Backfill: BackfillConfig{
			Mode:                   "auto",
			AutoWatermarkDBGB:      50,
			AutoWatermarkTableRows: 10000000,
			ChunkSize:              10000,
			WriteBatchSize:         3000,
			MaxConcurrentTables:    3,
			MaxMBPerSec:            30,
			MaxRowsPerSec:          30000,
			DeferSecondaryIndexes:  true,
			WindowsTimezone:        "Asia/Shanghai",
			OffWindowMBPerSec:      5,
			LoadGuard: LoadGuardConfig{
				Enabled:          true,
				SampleInterval:   Duration{5 * time.Second},
				MaxPGActiveConns: 40,
				MaxSlotLagMB:     5120,
				MaxSleepInterval: Duration{3 * time.Second},
			},
		},
		Storage: StorageConfig{
			DataDir:                  "/var/lib/pg2dm-sync/pebble",
			MaxLocalQueueMB:          10240,
			PebbleCacheMB:            64,
			PebbleMemTableMB:         32,
			CompactDeleteThresholdMB: 256,
		},
		Reconcile: ReconcileConfig{
			Enabled:      true,
			Cron:         "0 3 * * *",
			Concurrency:  2,
			FreezeWindow: Duration{10 * time.Minute},
		},
	}
}

// Load reads a YAML file, expands ${ENV_VAR} references, applies defaults, and validates.
func Load(path string) (*Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config %s: %w", path, err)
	}
	return ParseBytes(raw)
}

// ParseBytes parses raw YAML bytes, expands ${ENV_VAR}, applies defaults, and validates.
func ParseBytes(raw []byte) (*Config, error) {
	cfg := DefaultConfig()
	if err := yaml.Unmarshal(raw, cfg); err != nil {
		return nil, fmt.Errorf("unmarshal yaml: %w", err)
	}
	expandConfigEnv(cfg)
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return cfg, nil
}

func expandConfigEnv(cfg *Config) {
	cfg.Server.AdminToken = expandBracedEnv(cfg.Server.AdminToken)
	cfg.SourcePG.Host = expandBracedEnv(cfg.SourcePG.Host)
	cfg.SourcePG.User = expandBracedEnv(cfg.SourcePG.User)
	cfg.SourcePG.Password = expandBracedEnv(cfg.SourcePG.Password)
	cfg.TargetDM.Host = expandBracedEnv(cfg.TargetDM.Host)
	cfg.TargetDM.User = expandBracedEnv(cfg.TargetDM.User)
	cfg.TargetDM.Password = expandBracedEnv(cfg.TargetDM.Password)
	cfg.TargetDM.SSLFilesPath = expandBracedEnv(cfg.TargetDM.SSLFilesPath)
	cfg.TargetDM.SSLCertPath = expandBracedEnv(cfg.TargetDM.SSLCertPath)
	cfg.TargetDM.SSLKeyPath = expandBracedEnv(cfg.TargetDM.SSLKeyPath)
	cfg.Storage.DataDir = expandBracedEnv(cfg.Storage.DataDir)
}

func expandBracedEnv(s string) string {
	if !strings.Contains(s, "${") {
		return s
	}
	return bracedEnvRe.ReplaceAllStringFunc(s, func(match string) string {
		name := match[2 : len(match)-1]
		return os.Getenv(name)
	})
}

// Validate checks every constraint across all configuration sections.
func (c *Config) Validate() error {
	if err := c.validateServer(); err != nil {
		return err
	}
	if err := c.validateSourcePG(); err != nil {
		return err
	}
	if err := c.validateTargetDM(); err != nil {
		return err
	}
	if err := c.validateSyncAndStorage(); err != nil {
		return err
	}
	if err := c.validateBackfill(); err != nil {
		return err
	}
	return c.validateReconcile()
}

func (c *Config) validateServer() error {
	if strings.TrimSpace(c.Server.AdminAddr) == "" {
		return fmt.Errorf("server.admin_addr must not be empty")
	}
	if strings.TrimSpace(c.Server.AdminToken) == "" {
		return fmt.Errorf("server.admin_token must not be empty")
	}
	switch strings.ToLower(c.Server.LogLevel) {
	case "debug", "info", "warn", "error":
	default:
		return fmt.Errorf("invalid server.log_level %q", c.Server.LogLevel)
	}
	return nil
}

func (c *Config) validateSourcePG() error {
	if c.SourcePG.Host == "" || c.SourcePG.User == "" {
		return fmt.Errorf("source_pg.host and source_pg.user are required")
	}
	if c.SourcePG.Port <= 0 || c.SourcePG.Port > 65535 {
		return fmt.Errorf("invalid source_pg.port %d", c.SourcePG.Port)
	}
	switch c.SourcePG.PublicationMode {
	case "for_all_tables", "explicit_tables":
	default:
		return fmt.Errorf("invalid source_pg.publication_mode %q", c.SourcePG.PublicationMode)
	}
	if c.SourcePG.PublicationName == "" || c.SourcePG.SlotPrefix == "" {
		return fmt.Errorf("source_pg.publication_name and slot_prefix are required")
	}
	if c.SourcePG.HeartbeatTable == "" || c.SourcePG.SignalTable == "" {
		return fmt.Errorf("source_pg.heartbeat_table and signal_table are required")
	}
	if c.SourcePG.DiscoveryInterval.Duration <= 0 || c.SourcePG.HeartbeatInterval.Duration <= 0 {
		return fmt.Errorf("source_pg intervals must be positive")
	}
	for _, pat := range c.SourcePG.IncludeDatabases {
		if _, err := regexp.Compile(pat); err != nil {
			return fmt.Errorf("invalid source_pg.include_databases regex %q: %w", pat, err)
		}
	}
	for _, pat := range c.SourcePG.ExcludeDatabases {
		if _, err := regexp.Compile(pat); err != nil {
			return fmt.Errorf("invalid source_pg.exclude_databases regex %q: %w", pat, err)
		}
	}
	return nil
}

func (c *Config) validateTargetDM() error {
	if c.TargetDM.Host == "" || c.TargetDM.User == "" {
		return fmt.Errorf("target_dm.host and target_dm.user are required")
	}
	if c.TargetDM.Port <= 0 || c.TargetDM.Port > 65535 {
		return fmt.Errorf("invalid target_dm.port %d", c.TargetDM.Port)
	}
	switch c.TargetDM.SSLMode {
	case "disable", "require":
	default:
		return fmt.Errorf("invalid target_dm.ssl_mode %q", c.TargetDM.SSLMode)
	}
	switch c.TargetDM.SchemaMappingMode {
	case "db_only", "db_and_schema":
	default:
		return fmt.Errorf("invalid target_dm.schema_mapping_mode %q", c.TargetDM.SchemaMappingMode)
	}
	switch c.TargetDM.IdentifierCase {
	case "preserve", "upper":
	default:
		return fmt.Errorf("invalid target_dm.identifier_case %q", c.TargetDM.IdentifierCase)
	}
	if c.TargetDM.MaxOpenConns <= 0 || c.TargetDM.MaxIdleConns < 0 || c.TargetDM.StmtCacheSize <= 0 {
		return fmt.Errorf("target_dm pool/cache limits must be positive")
	}
	if c.TargetDM.ConnectTimeout.Duration <= 0 || c.TargetDM.ReadTimeout.Duration <= 0 {
		return fmt.Errorf("target_dm timeouts must be positive")
	}
	return nil
}

func (c *Config) validateSyncAndStorage() error {
	if c.Sync.BatchSize <= 0 || c.Sync.BatchFlushInterval.Duration <= 0 {
		return fmt.Errorf("sync batch settings must be positive")
	}
	if c.Sync.LargeTxSpillThreshold <= 0 || c.Sync.LargeTxSpillBytes <= 0 || c.Sync.WindowTimeout.Duration <= 0 {
		return fmt.Errorf("sync spill thresholds and window_timeout must be positive")
	}
	switch c.Sync.OnApplyError {
	case "pause_db", "dlq":
	default:
		return fmt.Errorf("invalid sync.on_apply_error %q", c.Sync.OnApplyError)
	}
	if strings.TrimSpace(c.Storage.DataDir) == "" {
		return fmt.Errorf("storage.data_dir must not be empty")
	}
	if c.Storage.MaxLocalQueueMB <= 0 || c.Storage.PebbleCacheMB <= 0 ||
		c.Storage.PebbleMemTableMB <= 0 || c.Storage.CompactDeleteThresholdMB <= 0 {
		return fmt.Errorf("storage size limits must be positive")
	}
	return nil
}

func (c *Config) validateBackfill() error {
	switch c.Backfill.Mode {
	case "auto", "export_snapshot", "incremental_watermark":
	default:
		return fmt.Errorf("invalid backfill.mode %q", c.Backfill.Mode)
	}
	if c.Backfill.ChunkSize <= 0 || c.Backfill.WriteBatchSize <= 0 || c.Backfill.MaxConcurrentTables <= 0 {
		return fmt.Errorf("backfill sizes and concurrency must be positive")
	}
	if c.Backfill.MaxMBPerSec <= 0 || c.Backfill.MaxRowsPerSec <= 0 || c.Backfill.OffWindowMBPerSec < 0 {
		return fmt.Errorf("backfill rate limits invalid")
	}
	if _, err := time.LoadLocation(c.Backfill.WindowsTimezone); err != nil {
		return fmt.Errorf("invalid backfill.windows_timezone %q: %w", c.Backfill.WindowsTimezone, err)
	}
	for _, w := range c.Backfill.Windows {
		if _, _, err := ParseWindowRange(w); err != nil {
			return fmt.Errorf("invalid backfill window %q: %w", w, err)
		}
	}
	if c.Backfill.LoadGuard.Enabled {
		if c.Backfill.LoadGuard.SampleInterval.Duration <= 0 ||
			c.Backfill.LoadGuard.MaxPGActiveConns <= 0 ||
			c.Backfill.LoadGuard.MaxSlotLagMB <= 0 ||
			c.Backfill.LoadGuard.MaxSleepInterval.Duration <= 0 {
			return fmt.Errorf("backfill.load_guard settings must be positive")
		}
	}
	return nil
}

func (c *Config) validateReconcile() error {
	if !c.Reconcile.Enabled {
		return nil
	}
	if _, err := cron.ParseStandard(c.Reconcile.Cron); err != nil {
		return fmt.Errorf("invalid reconcile.cron %q: %w", c.Reconcile.Cron, err)
	}
	if c.Reconcile.Concurrency <= 0 || c.Reconcile.FreezeWindow.Duration <= 0 {
		return fmt.Errorf("reconcile.concurrency and freeze_window must be positive")
	}
	return nil
}

// ParseWindowRange parses an "HH:MM-HH:MM" window into start/end minutes from midnight.
func ParseWindowRange(spec string) (startMin, endMin int, err error) {
	parts := strings.Split(strings.TrimSpace(spec), "-")
	if len(parts) != 2 {
		return 0, 0, fmt.Errorf("expected HH:MM-HH:MM")
	}
	s, err := parseClockMin(parts[0])
	if err != nil {
		return 0, 0, err
	}
	e, err := parseClockMin(parts[1])
	if err != nil {
		return 0, 0, err
	}
	if s == e {
		return 0, 0, fmt.Errorf("start and end cannot be identical")
	}
	return s, e, nil
}

func parseClockMin(hhmm string) (int, error) {
	parts := strings.Split(strings.TrimSpace(hhmm), ":")
	if len(parts) != 2 {
		return 0, fmt.Errorf("expected HH:MM, got %q", hhmm)
	}
	h, err := strconv.Atoi(parts[0])
	if err != nil || h < 0 || h > 23 {
		return 0, fmt.Errorf("invalid hour in %q", hhmm)
	}
	m, err := strconv.Atoi(parts[1])
	if err != nil || m < 0 || m > 59 {
		return 0, fmt.Errorf("invalid minute in %q", hhmm)
	}
	return h*60 + m, nil
}

// MaskSecret obscures sensitive values for logs and diagnostic output.
func MaskSecret(s string) string {
	if s == "" {
		return ""
	}
	return "***REDACTED***"
}

// RedactText strips known secrets from arbitrary error strings before logging.
func RedactText(text string, secrets ...string) string {
	out := text
	for _, sec := range secrets {
		if len(sec) > 0 {
			out = strings.ReplaceAll(out, sec, "***REDACTED***")
		}
	}
	return out
}

// RedactedSummary returns a safe diagnostic snapshot with secrets masked.
func (c *Config) RedactedSummary() map[string]any {
	return map[string]any{
		"admin_addr":      c.Server.AdminAddr,
		"admin_token":     MaskSecret(c.Server.AdminToken),
		"source_pg_host":  c.SourcePG.Host,
		"source_pg_port":  c.SourcePG.Port,
		"source_pg_user":  c.SourcePG.User,
		"source_pg_pass":  MaskSecret(c.SourcePG.Password),
		"target_dm_host":  c.TargetDM.Host,
		"target_dm_port":  c.TargetDM.Port,
		"target_dm_user":  c.TargetDM.User,
		"target_dm_pass":  MaskSecret(c.TargetDM.Password),
		"backfill_mode":   c.Backfill.Mode,
		"storage_dir":     c.Storage.DataDir,
		"pebble_cache_mb": c.Storage.PebbleCacheMB,
	}
}
