package admin

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/muidea/pg2dm-sync/internal/model"
)

const maxAdminBodyBytes int64 = 1 << 20

// DatabaseStatusDTO describes a managed database's runtime status for GET /api/v1/databases.
type DatabaseStatusDTO struct {
	DB               string            `json:"db"`
	Status           model.WorkerState `json:"status"`
	SlotName         string            `json:"slot_name"`
	ConfirmedLSN     string            `json:"confirmed_lsn"`
	AppliedLSN       string            `json:"applied_lsn"`
	LagSeconds       float64           `json:"lag_seconds"`
	LogicalQueueBytes int64            `json:"logical_queue_bytes"`
	LastError        string            `json:"last_error,omitempty"`
}

// ThrottleRequest carries runtime backfill rate updates (§6.2).
type ThrottleRequest struct {
	MaxMBPerSec   *float64 `json:"max_mb_per_sec,omitempty"`
	MaxRowsPerSec *float64 `json:"max_rows_per_sec,omitempty"`
	Paused        *bool    `json:"paused,omitempty"`
}

// ConfirmRequest gates destructive/heavy resync endpoints (§6.2).
type ConfirmRequest struct {
	Confirm bool `json:"confirm"`
}

// DLQKeysRequest specifies keys for DLQ replay/delete (empty = all for DB).
type DLQKeysRequest struct {
	Keys []string `json:"keys,omitempty"`
}

// Controller is implemented by Control Plane to handle operational API requests.
type Controller interface {
	IsHealthy() error
	ListDatabaseStatuses() ([]DatabaseStatusDTO, uint64, int64, error)
	GetBackfillProgress(db string) ([]model.BackfillTableState, error)
	UpdateBackfillThrottle(db string, req ThrottleRequest) error
	PauseDB(db string) error
	ResumeDB(db string) error
	ResyncDB(ctx context.Context, db string) error
	ResyncTable(ctx context.Context, db, table string) error
	ListDLQ(db string, offset, limit int) ([]model.DLQEntry, int, error)
	ReplayDLQ(ctx context.Context, db string, keys []string) (int, error)
	DeleteDLQ(db string, keys []string) (int, error)
}

// Server wraps the Bearer-authenticated Admin HTTP server (§5.4 / §6.2).
type Server struct {
	addr    string
	token   string
	ctrl    Controller
	metrics *Metrics
	logger  *slog.Logger
	httpSrv *http.Server
}

// NewServer constructs the Admin HTTP server with Go 1.22+ ServeMux routing.
func NewServer(addr, token string, ctrl Controller, metrics *Metrics, logger *slog.Logger) *Server {
	s := &Server{
		addr:    addr,
		token:   token,
		ctrl:    ctrl,
		metrics: metrics,
		logger:  logger,
	}
	s.httpSrv = &http.Server{
		Addr:              addr,
		Handler:           s.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      60 * time.Second,
		IdleTimeout:       120 * time.Second,
	}
	return s
}

// Handler builds the HTTP router for server execution and unit testing.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealthz)
	if s.metrics != nil {
		mux.Handle("GET /metrics", s.requireAuth(promhttp.HandlerFor(s.metrics.Registry, promhttp.HandlerOpts{})))
	}
	mux.Handle("GET /api/v1/databases", s.requireAuth(http.HandlerFunc(s.handleListDatabases)))
	mux.Handle("GET /api/v1/databases/{db}/backfill", s.requireAuth(http.HandlerFunc(s.handleGetBackfill)))
	mux.Handle("POST /api/v1/databases/{db}/backfill/throttle", s.requireAuth(http.HandlerFunc(s.handleThrottle)))
	mux.Handle("POST /api/v1/databases/{db}/pause", s.requireAuth(http.HandlerFunc(s.handlePause)))
	mux.Handle("POST /api/v1/databases/{db}/resume", s.requireAuth(http.HandlerFunc(s.handleResume)))
	mux.Handle("POST /api/v1/databases/{db}/resync", s.requireAuth(http.HandlerFunc(s.handleResyncDB)))
	mux.Handle("POST /api/v1/databases/{db}/tables/{table}/resync", s.requireAuth(http.HandlerFunc(s.handleResyncTable)))
	mux.Handle("GET /api/v1/databases/{db}/dlq", s.requireAuth(http.HandlerFunc(s.handleListDLQ)))
	mux.Handle("POST /api/v1/databases/{db}/dlq/replay", s.requireAuth(http.HandlerFunc(s.handleReplayDLQ)))
	mux.Handle("DELETE /api/v1/databases/{db}/dlq", s.requireAuth(http.HandlerFunc(s.handleDeleteDLQ)))
	return mux
}

// Start begins listening until Shutdown is called.
func (s *Server) Start() error {
	return s.httpSrv.ListenAndServe()
}

// Shutdown gracefully stops the HTTP server.
func (s *Server) Shutdown(ctx context.Context) error {
	if s.httpSrv == nil {
		return nil
	}
	return s.httpSrv.Shutdown(ctx)
}

func (s *Server) requireAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		const prefix = "Bearer "
		if !strings.HasPrefix(auth, prefix) {
			writeJSONError(w, http.StatusUnauthorized, "missing bearer token")
			return
		}
		got := strings.TrimPrefix(auth, prefix)
		if subtle.ConstantTimeCompare([]byte(got), []byte(s.token)) != 1 {
			writeJSONError(w, http.StatusUnauthorized, "invalid bearer token")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	if err := s.ctrl.IsHealthy(); err != nil {
		writeJSONError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) handleListDatabases(w http.ResponseWriter, _ *http.Request) {
	dbs, phys, logical, err := s.ctrl.ListDatabaseStatuses()
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"databases":                  dbs,
		"local_queue_physical_bytes": phys,
		"local_queue_logical_bytes":  logical,
	})
}

func (s *Server) handleGetBackfill(w http.ResponseWriter, r *http.Request) {
	db := r.PathValue("db")
	states, err := s.ctrl.GetBackfillProgress(db)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"db": db, "tables": states})
}

func (s *Server) handleThrottle(w http.ResponseWriter, r *http.Request) {
	db := r.PathValue("db")
	var req ThrottleRequest
	if err := decodeLimitedJSON(w, r, &req, false); err != nil {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("invalid body: %v", err))
		return
	}
	if err := s.ctrl.UpdateBackfillThrottle(db, req); err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	s.auditLog("backfill_throttle", db, "", r.RemoteAddr)
	writeJSON(w, http.StatusOK, map[string]string{"status": "updated"})
}

func (s *Server) handlePause(w http.ResponseWriter, r *http.Request) {
	db := r.PathValue("db")
	if err := s.ctrl.PauseDB(db); err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	s.auditLog("pause_db", db, "", r.RemoteAddr)
	writeJSON(w, http.StatusOK, map[string]string{"status": "paused"})
}

func (s *Server) handleResume(w http.ResponseWriter, r *http.Request) {
	db := r.PathValue("db")
	if err := s.ctrl.ResumeDB(db); err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	s.auditLog("resume_db", db, "", r.RemoteAddr)
	writeJSON(w, http.StatusOK, map[string]string{"status": "resumed"})
}

func (s *Server) handleResyncDB(w http.ResponseWriter, r *http.Request) {
	db := r.PathValue("db")
	var req ConfirmRequest
	if err := decodeLimitedJSON(w, r, &req, false); err != nil || !req.Confirm {
		writeJSONError(w, http.StatusBadRequest, `high-risk resync requires {"confirm": true}`)
		return
	}
	if err := s.ctrl.ResyncDB(r.Context(), db); err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.auditLog("resync_db", db, "", r.RemoteAddr)
	writeJSON(w, http.StatusAccepted, map[string]string{"status": "resync_started"})
}

func (s *Server) handleResyncTable(w http.ResponseWriter, r *http.Request) {
	db := r.PathValue("db")
	tbl := r.PathValue("table")
	var req ConfirmRequest
	if err := decodeLimitedJSON(w, r, &req, false); err != nil || !req.Confirm {
		writeJSONError(w, http.StatusBadRequest, `high-risk table resync requires {"confirm": true}`)
		return
	}
	if err := s.ctrl.ResyncTable(r.Context(), db, tbl); err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.auditLog("resync_table", db, tbl, r.RemoteAddr)
	writeJSON(w, http.StatusAccepted, map[string]string{"status": "table_resync_started"})
}

func (s *Server) handleListDLQ(w http.ResponseWriter, r *http.Request) {
	db := r.PathValue("db")
	offset, _ := strconv.Atoi(r.URL.Query().Get("offset"))
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	entries, total, err := s.ctrl.ListDLQ(db, offset, limit)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"db": db, "total": total, "entries": entries})
}

func (s *Server) handleReplayDLQ(w http.ResponseWriter, r *http.Request) {
	db := r.PathValue("db")
	var req DLQKeysRequest
	if err := decodeLimitedJSON(w, r, &req, true); err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	n, err := s.ctrl.ReplayDLQ(r.Context(), db, req.Keys)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.auditLog("replay_dlq", db, fmt.Sprintf("count=%d", n), r.RemoteAddr)
	writeJSON(w, http.StatusOK, map[string]any{"replayed": n})
}

func (s *Server) handleDeleteDLQ(w http.ResponseWriter, r *http.Request) {
	db := r.PathValue("db")
	var req DLQKeysRequest
	if err := decodeLimitedJSON(w, r, &req, true); err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	n, err := s.ctrl.DeleteDLQ(db, req.Keys)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.auditLog("delete_dlq", db, fmt.Sprintf("count=%d", n), r.RemoteAddr)
	writeJSON(w, http.StatusOK, map[string]any{"deleted": n})
}

func decodeLimitedJSON(w http.ResponseWriter, r *http.Request, dst any, allowEmpty bool) error {
	if r.Body == nil {
		if allowEmpty {
			return nil
		}
		return io.EOF
	}
	limited := http.MaxBytesReader(w, r.Body, maxAdminBodyBytes)
	err := json.NewDecoder(limited).Decode(dst)
	if errors.Is(err, io.EOF) && allowEmpty {
		return nil
	}
	return err
}

func (s *Server) auditLog(action, db, detail, remoteAddr string) {
	if s.logger != nil {
		s.logger.Info("admin_audit", "action", action, "db", db, "detail", detail, "remote_addr", remoteAddr)
	}
}

func writeJSON(w http.ResponseWriter, code int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeJSONError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}
