package control

import (
	"context"
	"sync"
	"testing"
)

func TestControlPlaneWorkerCtxAndStoppingGuard(t *testing.T) {
	baseCtx, baseCancel := context.WithCancel(context.Background())
	baseCancel() // Simulate cancelled discovery/HTTP context.

	cp := &ControlPlane{
		workers: make(map[string]*dbWorker),
		baseCtx: baseCtx,
	}

	wCtx := cp.getWorkerCtx()
	if wCtx == nil || wCtx.Err() != nil {
		t.Fatalf("expected active workerCtx independent of cancelled baseCtx, got %v", wCtx)
	}

	// Once shuttingDown is set, ensureWorker must not register or launch new workers.
	cp.mu.Lock()
	cp.shuttingDown = true
	cp.mu.Unlock()
	cp.ensureWorker(context.Background(), "new_db")
	if len(cp.workers) != 0 {
		t.Fatalf("expected no workers registered after shuttingDown, got %d", len(cp.workers))
	}

	// Cancelling workerCancel ends workerCtx cleanly.
	cp.mu.RLock()
	cancelFn := cp.workerCancel
	cp.mu.RUnlock()
	cancelFn()
	if wCtx.Err() == nil {
		t.Fatalf("expected workerCtx to be cancelled after workerCancel()")
	}

	// Verify addWG + stopping prevents concurrent WaitGroup.Add/Wait races.
	w := &dbWorker{dbName: "app_db", cp: cp}
	var launchWG sync.WaitGroup
	for i := 0; i < 8; i++ {
		launchWG.Add(1)
		go func() {
			defer launchWG.Done()
			if w.addWG(&w.bfWG, 1) {
				w.bfWG.Done()
			}
		}()
	}

	w.mu.Lock()
	w.stopping = true
	w.mu.Unlock()
	w.bfWG.Wait()
	launchWG.Wait()

	if w.addWG(&w.bfWG, 1) {
		t.Fatalf("expected addWG to reject increments after stopping=true")
	}
}
