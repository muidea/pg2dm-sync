package admin

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/muidea/pg2dm-sync/internal/model"
)

type fakeCtrl struct {
	pausedDB     string
	replayed     int
	replayedKeys []string
	deleted      int
	deletedKeys  []string
	resynced     string
	resyncedTbl  string
	throttledReq ThrottleRequest
}

func (f *fakeCtrl) IsHealthy() error { return nil }
func (f *fakeCtrl) ListDatabaseStatuses() ([]DatabaseStatusDTO, uint64, int64, error) {
	return []DatabaseStatusDTO{{DB: "orders", Status: model.StateStreamingWithBackfill, SlotName: "pg2dm_slot_orders"}}, 4096, 512, nil
}
func (f *fakeCtrl) GetBackfillProgress(_ string) ([]model.BackfillTableState, error) {
	return []model.BackfillTableState{{Table: "public.t1", DoneChunks: 3}}, nil
}
func (f *fakeCtrl) UpdateBackfillThrottle(_ string, req ThrottleRequest) error {
	f.throttledReq = req
	return nil
}
func (f *fakeCtrl) PauseDB(db string) error  { f.pausedDB = db; return nil }
func (f *fakeCtrl) ResumeDB(_ string) error  { return nil }
func (f *fakeCtrl) ResyncDB(_ context.Context, db string) error { f.resynced = db; return nil }
func (f *fakeCtrl) ResyncTable(_ context.Context, db, table string) error {
	f.resynced = db
	f.resyncedTbl = table
	return nil
}
func (f *fakeCtrl) ListDLQ(_ string, _, _ int) ([]model.DLQEntry, int, error) {
	return []model.DLQEntry{{Key: "k1", Error: "err"}}, 1, nil
}
func (f *fakeCtrl) ReplayDLQ(_ context.Context, _ string, keys []string) (int, error) {
	f.replayed++
	f.replayedKeys = append([]string(nil), keys...)
	return 1, nil
}
func (f *fakeCtrl) DeleteDLQ(_ string, keys []string) (int, error) {
	f.deleted++
	f.deletedKeys = append([]string(nil), keys...)
	return 1, nil
}

func TestAdminAuthMetricsAndEndpoints(t *testing.T) {
	metrics := NewMetrics()
	metrics.SetWorkerState("orders", model.StateStreamingWithBackfill)
	metrics.PebbleCompactionsTotal.Inc()

	ctrl := &fakeCtrl{}
	srv := NewServer("127.0.0.1:0", "secret-token", ctrl, metrics, nil)
	h := srv.Handler()

	// 1. /healthz unauthenticated OK
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("/healthz expected 200, got %d", rec.Code)
	}

	// 2. Protected route without token -> 401
	req = httptest.NewRequest(http.MethodGet, "/api/v1/databases", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without Bearer token, got %d", rec.Code)
	}

	// 3. /metrics with valid Bearer token contains pg2dm_worker_state
	req = httptest.NewRequest(http.MethodGet, "/metrics", nil)
	req.Header.Set("Authorization", "Bearer secret-token")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `pg2dm_worker_state{db="orders",state="STREAMING_WITH_BACKFILL"} 1`) {
		t.Fatalf("/metrics unexpected response code=%d body=%s", rec.Code, rec.Body.String())
	}

	// 4. Resync without confirm=true -> 400; with confirm=true -> 202
	req = httptest.NewRequest(http.MethodPost, "/api/v1/databases/orders/resync", bytes.NewBufferString(`{"confirm":false}`))
	req.Header.Set("Authorization", "Bearer secret-token")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 without confirm=true, got %d", rec.Code)
	}

	req = httptest.NewRequest(http.MethodPost, "/api/v1/databases/orders/tables/public.t1/resync", bytes.NewBufferString(`{"confirm":true}`))
	req.Header.Set("Authorization", "Bearer secret-token")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted || ctrl.resyncedTbl != "public.t1" {
		t.Fatalf("expected 202 for table resync, got %d tbl=%s", rec.Code, ctrl.resyncedTbl)
	}

	// 5. DLQ replay & delete
	req = httptest.NewRequest(http.MethodPost, "/api/v1/databases/orders/dlq/replay", bytes.NewBufferString(`{"keys":["k1"]}`))
	req.Header.Set("Authorization", "Bearer secret-token")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || ctrl.replayed != 1 {
		t.Fatalf("expected 200 on dlq replay, got %d", rec.Code)
	}

	req = httptest.NewRequest(http.MethodDelete, "/api/v1/databases/orders/dlq", nil)
	req.Header.Set("Authorization", "Bearer secret-token")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var delResp map[string]int
	_ = json.Unmarshal(rec.Body.Bytes(), &delResp)
	if rec.Code != http.StatusOK || delResp["deleted"] != 1 {
		t.Fatalf("expected 200 on dlq delete, got %d body=%s", rec.Code, rec.Body.String())
	}

	// 6. Chunked transfer encoding (ContentLength = -1) MUST parse keys instead of deleting all DLQ!
	req = httptest.NewRequest(http.MethodDelete, "/api/v1/databases/orders/dlq", bytes.NewBufferString(`{"keys":["k1"]}`))
	req.ContentLength = -1
	req.Header.Set("Authorization", "Bearer secret-token")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || len(ctrl.deletedKeys) != 1 || ctrl.deletedKeys[0] != "k1" {
		t.Fatalf("chunked DELETE /dlq dropped keys filter! code=%d keys=%v", rec.Code, ctrl.deletedKeys)
	}

	req = httptest.NewRequest(http.MethodPost, "/api/v1/databases/orders/dlq/replay", bytes.NewBufferString(`{"keys":["k2"]}`))
	req.ContentLength = -1
	req.Header.Set("Authorization", "Bearer secret-token")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || len(ctrl.replayedKeys) != 1 || ctrl.replayedKeys[0] != "k2" {
		t.Fatalf("chunked POST /dlq/replay dropped keys filter! code=%d keys=%v", rec.Code, ctrl.replayedKeys)
	}
}
