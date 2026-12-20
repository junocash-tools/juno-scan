package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/Abdullah1738/juno-scan/internal/scanner"
	"github.com/Abdullah1738/juno-scan/internal/store"
	sdkjunocashd "github.com/Abdullah1738/juno-sdk-go/junocashd"
)

// outageRPC is a fake junocashd for a store tip at height 10. While down it
// rotates through daemon warmup (-28), HTTP 503 and dropped connections.
type outageRPC struct {
	mu        sync.Mutex
	down      bool
	downCalls int
	tipHash   string
	// catchingUp models junocashd restarted after an unclean stop: it answers
	// RPC at height 5 while it reconnects blocks 6..10 already on disk.
	catchingUp     bool
	catchUpCalls   int
	chainInfoCalls int
}

func (f *outageRPC) setCatchingUp(catchingUp bool) {
	f.mu.Lock()
	f.catchingUp = catchingUp
	f.mu.Unlock()
}

func (f *outageRPC) setDown(down bool) {
	f.mu.Lock()
	f.down = down
	f.mu.Unlock()
}

func (f *outageRPC) serve(w http.ResponseWriter, r *http.Request) {
	var request struct {
		ID     json.RawMessage `json:"id"`
		Method string          `json:"method"`
	}
	if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	f.mu.Lock()
	down := f.down
	failure := f.downCalls % 3
	if down {
		f.downCalls++
	}
	catchingUp := f.catchingUp
	if catchingUp && request.Method == "getblockcount" {
		f.catchUpCalls++
	}
	if request.Method == "getblockchaininfo" {
		f.chainInfoCalls++
	}
	f.mu.Unlock()
	if down {
		switch failure {
		case 0:
			w.WriteHeader(http.StatusInternalServerError)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": request.ID, "result": nil, "error": map[string]any{"code": -28, "message": "Loading block index..."}})
		case 1:
			http.Error(w, "Work queue depth exceeded", http.StatusServiceUnavailable)
		default:
			if conn, _, err := w.(http.Hijacker).Hijack(); err == nil {
				_ = conn.Close()
			}
		}
		return
	}

	var result any
	switch request.Method {
	case "getblockcount":
		result = int64(10)
		if catchingUp {
			result = int64(5)
		}
	case "getblockchaininfo":
		blocks := int64(10)
		if catchingUp {
			blocks = 5
		}
		result = map[string]any{"chain": "regtest", "blocks": blocks, "headers": int64(10), "initial_block_download_complete": true}
	case "getchaintips":
		result = []map[string]any{
			{"height": int64(10), "hash": f.tipHash, "branchlen": 5, "status": "valid-fork"},
			{"height": int64(5), "hash": "active-5", "branchlen": 0, "status": "active"},
		}
	case "getblockhash":
		result = f.tipHash
	case "getrawmempool":
		result = []string{}
	default:
		http.Error(w, "unexpected method "+request.Method, http.StatusBadRequest)
		return
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"id": request.ID, "result": result, "error": nil})
}

func TestRPCOutageDegradesReadinessAndRecoversWithSameEventEpoch(t *testing.T) {
	ctx := context.Background()
	st := openNoteStatusAPIStore(t)
	defer st.Close()

	tipHash := txidForTest('e')
	if err := st.UpsertWalletBirthday(ctx, "hot", "ufvk-hot", 0); err != nil {
		t.Fatal(err)
	}
	if err := st.WithTx(ctx, func(tx store.Tx) error {
		if err := tx.InsertBlock(ctx, store.Block{Height: 10, Hash: tipHash}); err != nil {
			return err
		}
		position := int64(0)
		_, err := tx.InsertNote(ctx, store.Note{WalletID: "hot", TxID: txidForTest('a'), ActionIndex: 0, Height: 1, ValueZat: 100, NoteNullifier: txidForTest('1'), Position: &position})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	progress, _, err := st.WalletBackfillStatus(ctx, "hot")
	if err != nil {
		t.Fatal(err)
	}
	progress.NextHeight, progress.TargetHeight, progress.State = 11, 10, "complete"
	if err := st.SetWalletBackfillProgress(ctx, progress); err != nil {
		t.Fatal(err)
	}

	fake := &outageRPC{tipHash: tipHash}
	rpcServer := httptest.NewServer(http.HandlerFunc(fake.serve))
	defer rpcServer.Close()

	sc, err := scanner.New(st, sdkjunocashd.New(rpcServer.URL, "", ""), "jregtest", 10*time.Millisecond, 100, "")
	if err != nil {
		t.Fatal(err)
	}
	// Wired exactly as cmd/juno-scan/main.go wires the scanner into the API.
	server, err := New(st,
		WithRuntimeStatus("regtest", "jregtest", 100, 2, func() (int64, bool) {
			status := sc.Status()
			return status.NodeHeight, status.NodeHeightKnown
		}),
		WithMempoolRefreshStatus(func() MempoolRefreshStatus {
			refresh := sc.Status().MempoolRefresh
			return MempoolRefreshStatus{
				Ready:      refresh.Ready,
				EventEpoch: refresh.EventEpoch,
				Height:     refresh.Height,
				Hash:       refresh.Hash,
			}
		}),
	)
	if err != nil {
		t.Fatal(err)
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	runDone := make(chan error, 1)
	go func() { runDone <- sc.Run(runCtx) }()

	health := func() map[string]any {
		t.Helper()
		rr := httptest.NewRecorder()
		server.Handler().ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/v1/health", nil))
		if rr.Code != http.StatusOK {
			t.Fatalf("health status=%d body=%s", rr.Code, rr.Body.String())
		}
		var body map[string]any
		if err := json.Unmarshal(rr.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		return body
	}
	waitForHealth := func(ready bool) map[string]any {
		t.Helper()
		deadline := time.Now().Add(15 * time.Second)
		for {
			select {
			case err := <-runDone:
				t.Fatalf("scanner exited during outage test: %v", err)
			default:
			}
			body := health()
			if body["ready"] == ready {
				return body
			}
			if time.Now().After(deadline) {
				t.Fatalf("health never reached ready=%v: %v", ready, body)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	noteStatus := func() int {
		t.Helper()
		payload, _ := json.Marshal(apiWalletNoteStatusRequest{NoteIDs: []string{txidForTest('a') + ":0"}})
		req := httptest.NewRequest(http.MethodPost, "/v1/wallets/hot/notes/status", bytes.NewReader(payload))
		req.Header.Set("Content-Type", "application/json")
		rr := httptest.NewRecorder()
		server.Handler().ServeHTTP(rr, req)
		return rr.Code
	}
	assertReady := func(body map[string]any) {
		t.Helper()
		if body["status"] != "ok" || body["pending_spends_ready"] != true || body["node_height"] != float64(10) || body["scanner_lag"] != float64(0) {
			t.Fatalf("ready health=%v", body)
		}
		if code := noteStatus(); code != http.StatusOK {
			t.Fatalf("notes/status=%d want 200", code)
		}
	}

	before := waitForHealth(true)
	assertReady(before)
	epoch, _ := before["event_epoch"].(string)
	if len(epoch) != store.EventEpochHexLength {
		t.Fatalf("event_epoch=%v", before["event_epoch"])
	}

	fake.setDown(true)
	degraded := waitForHealth(false)
	// Let the scanner cycle through warmup, 503 and dropped-connection failures.
	time.Sleep(300 * time.Millisecond)
	for _, body := range []map[string]any{degraded, health()} {
		if body["status"] != "degraded" || body["ready"] != false || body["pending_spends_ready"] != false {
			t.Fatalf("outage health=%v", body)
		}
		if _, ok := body["node_height"]; ok {
			t.Fatalf("outage health reported stale node_height: %v", body)
		}
		if _, ok := body["scanner_lag"]; ok {
			t.Fatalf("outage health reported stale scanner_lag: %v", body)
		}
		if body["event_epoch"] != epoch {
			t.Fatalf("outage event_epoch=%v want %s", body["event_epoch"], epoch)
		}
	}
	if code := noteStatus(); code != http.StatusServiceUnavailable {
		t.Fatalf("notes/status during outage=%d want 503", code)
	}
	fake.mu.Lock()
	downCalls := fake.downCalls
	fake.mu.Unlock()
	if downCalls < 3 {
		t.Fatalf("scanner made %d RPC calls during outage; want warmup, 503 and EOF exercised", downCalls)
	}

	fake.setDown(false)
	after := waitForHealth(true)
	assertReady(after)
	if after["event_epoch"] != epoch {
		t.Fatalf("event_epoch rotated across junocashd outage: before=%s after=%v", epoch, after["event_epoch"])
	}

	cancel()
	select {
	case err := <-runDone:
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("scanner run=%v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("scanner did not stop after cancel")
	}
}

// TestNodeCatchUpAfterRestartFailsClosedWithoutRollback: junocashd restarted
// after an unclean stop answers below the scanner tip while it reconnects
// blocks already on disk. Health and note status must fail closed, and the
// scanner must not roll back (no DepositOrphaned/DepositUnconfirmed events).
func TestNodeCatchUpAfterRestartFailsClosedWithoutRollback(t *testing.T) {
	ctx := context.Background()
	st := openNoteStatusAPIStore(t)
	defer st.Close()

	tipHash := txidForTest('e')
	noteTxID := txidForTest('a')
	if err := st.UpsertWalletBirthday(ctx, "hot", "ufvk-hot", 0); err != nil {
		t.Fatal(err)
	}
	if err := st.WithTx(ctx, func(tx store.Tx) error {
		if err := tx.InsertBlock(ctx, store.Block{Height: 10, Hash: tipHash}); err != nil {
			return err
		}
		position := int64(0)
		_, err := tx.InsertNote(ctx, store.Note{WalletID: "hot", TxID: noteTxID, ActionIndex: 0, Height: 8, ValueZat: 100, NoteNullifier: txidForTest('1'), Position: &position})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	progress, _, err := st.WalletBackfillStatus(ctx, "hot")
	if err != nil {
		t.Fatal(err)
	}
	progress.NextHeight, progress.TargetHeight, progress.State = 11, 10, "complete"
	if err := st.SetWalletBackfillProgress(ctx, progress); err != nil {
		t.Fatal(err)
	}
	epoch, err := st.EventEpoch(ctx)
	if err != nil {
		t.Fatal(err)
	}

	fake := &outageRPC{tipHash: tipHash}
	rpcServer := httptest.NewServer(http.HandlerFunc(fake.serve))
	defer rpcServer.Close()
	sc, err := scanner.New(st, sdkjunocashd.New(rpcServer.URL, "", ""), "jregtest", 10*time.Millisecond, 100, "")
	if err != nil {
		t.Fatal(err)
	}
	server, err := New(st,
		WithRuntimeStatus("regtest", "jregtest", 100, 2, func() (int64, bool) {
			status := sc.Status()
			return status.NodeHeight, status.NodeHeightKnown
		}),
		WithMempoolRefreshStatus(func() MempoolRefreshStatus {
			refresh := sc.Status().MempoolRefresh
			return MempoolRefreshStatus{Ready: refresh.Ready, EventEpoch: refresh.EventEpoch, Height: refresh.Height, Hash: refresh.Hash}
		}),
	)
	if err != nil {
		t.Fatal(err)
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	runDone := make(chan error, 1)
	go func() { runDone <- sc.Run(runCtx) }()

	health := func() map[string]any {
		t.Helper()
		rr := httptest.NewRecorder()
		server.Handler().ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/v1/health", nil))
		if rr.Code != http.StatusOK {
			t.Fatalf("health status=%d body=%s", rr.Code, rr.Body.String())
		}
		var body map[string]any
		if err := json.Unmarshal(rr.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		return body
	}
	waitForHealth := func(ready bool) map[string]any {
		t.Helper()
		deadline := time.Now().Add(15 * time.Second)
		for {
			select {
			case err := <-runDone:
				t.Fatalf("scanner exited: %v", err)
			default:
			}
			body := health()
			if body["ready"] == ready {
				return body
			}
			if time.Now().After(deadline) {
				t.Fatalf("health never reached ready=%v: %v", ready, body)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	noteStatus := func() int {
		t.Helper()
		payload, _ := json.Marshal(apiWalletNoteStatusRequest{NoteIDs: []string{noteTxID + ":0"}})
		req := httptest.NewRequest(http.MethodPost, "/v1/wallets/hot/notes/status", bytes.NewReader(payload))
		req.Header.Set("Content-Type", "application/json")
		rr := httptest.NewRecorder()
		server.Handler().ServeHTTP(rr, req)
		return rr.Code
	}
	assertNoRollback := func() {
		t.Helper()
		tip, ok, err := st.Tip(ctx)
		if err != nil || !ok || tip.Height != 10 || tip.Hash != tipHash {
			t.Fatalf("store tip=%+v ok=%v err=%v want 10/%s", tip, ok, err, tipHash)
		}
		evs, _, err := st.ListWalletEvents(ctx, "hot", 0, 100, store.EventFilter{})
		if err != nil {
			t.Fatal(err)
		}
		if len(evs) != 0 {
			t.Fatalf("wallet events=%+v want none", evs)
		}
		if after, err := st.EventEpoch(ctx); err != nil || after != epoch {
			t.Fatalf("event_epoch=%q err=%v want %q", after, err, epoch)
		}
	}

	before := waitForHealth(true)
	if before["node_height"] != float64(10) || noteStatus() != http.StatusOK {
		t.Fatalf("initial health=%v", before)
	}

	fake.setCatchingUp(true)
	waitForHealth(false)
	deadline := time.Now().Add(15 * time.Second)
	for {
		fake.mu.Lock()
		calls := fake.catchUpCalls
		fake.mu.Unlock()
		if calls >= 3 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("scanner polled the catching-up node %d times", calls)
		}
		time.Sleep(10 * time.Millisecond)
	}
	body := health()
	if body["status"] != "degraded" || body["ready"] != false || body["pending_spends_ready"] != false || body["event_epoch"] != epoch {
		t.Fatalf("catch-up health=%v", body)
	}
	if _, ok := body["node_height"]; ok {
		t.Fatalf("catch-up health reported node_height below the scanner tip: %v", body)
	}
	if code := noteStatus(); code != http.StatusServiceUnavailable {
		t.Fatalf("notes/status during catch-up=%d want 503", code)
	}
	assertNoRollback()

	fake.setCatchingUp(false)
	after := waitForHealth(true)
	if after["status"] != "ok" || after["node_height"] != float64(10) || after["event_epoch"] != epoch {
		t.Fatalf("recovered health=%v", after)
	}
	if code := noteStatus(); code != http.StatusOK {
		t.Fatalf("notes/status after catch-up=%d want 200", code)
	}
	assertNoRollback()
	fake.mu.Lock()
	chainInfoCalls := fake.chainInfoCalls
	fake.mu.Unlock()
	if chainInfoCalls == 0 {
		t.Fatal("catch-up guard never queried getblockchaininfo")
	}

	cancel()
	select {
	case err := <-runDone:
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("scanner run=%v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("scanner did not stop after cancel")
	}
}
