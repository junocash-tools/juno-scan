package scanner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/Abdullah1738/juno-scan/internal/store"
	"github.com/Abdullah1738/juno-scan/internal/store/rocksdb"
	sdkjunocashd "github.com/Abdullah1738/juno-sdk-go/junocashd"
)

func TestRPCCallErrorPreservesMessageAndChain(t *testing.T) {
	cause := &sdkjunocashd.RPCError{Code: -28, Message: "Loading block index..."}
	err := wrapRPCError(cause, "scanner: getrawtransaction(%s)", "ab")
	if got, want := err.Error(), "scanner: getrawtransaction(ab): junocashd: rpc error -28: Loading block index..."; got != want {
		t.Fatalf("Error()=%q want %q", got, want)
	}
	var rpcErr *sdkjunocashd.RPCError
	if !errors.As(err, &rpcErr) || rpcErr != cause {
		t.Fatalf("errors.As lost the RPC cause: %v", err)
	}
	if !sdkjunocashd.IsRPCErrorCode(err, -28) {
		t.Fatalf("IsRPCErrorCode lost the RPC cause: %v", err)
	}
	outer := fmt.Errorf("outer: %w", err)
	var callErr *rpcCallError
	if !errors.As(outer, &callErr) || callErr.err != cause {
		t.Fatalf("errors.As(rpcCallError) failed through wrapping: %v", outer)
	}
}

func TestIsTransientRPCErrorClassification(t *testing.T) {
	live := context.Background()
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	expired, cancelExpired := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancelExpired()

	rpc := func(cause error) error { return wrapRPCError(cause, "scanner: getblockcount") }
	httpErr := func(code int) error {
		return &sdkjunocashd.HTTPError{StatusCode: code, Status: fmt.Sprintf("%d %s", code, http.StatusText(code))}
	}
	urlErr := func(cause error) error {
		return fmt.Errorf("junocashd: request: %w", &url.Error{Op: "Post", URL: "http://127.0.0.1:8232", Err: cause})
	}
	dialErr := func(errno syscall.Errno) error {
		return &net.OpError{Op: "dial", Net: "tcp", Err: &os.SyscallError{Syscall: "connect", Err: errno}}
	}
	cases := []struct {
		name string
		ctx  context.Context
		err  error
		want bool
	}{
		// Transient: daemon warmup, retryable HTTP, transport I/O.
		{"rpc -28 warmup", live, rpc(&sdkjunocashd.RPCError{Code: -28, Message: "Loading block index..."}), true},
		{"rpc -28 rewinding", live, rpc(&sdkjunocashd.RPCError{Code: -28, Message: "Rewinding blocks..."}), true},
		{"http 500", live, rpc(httpErr(500)), true},
		{"http 502", live, rpc(httpErr(502)), true},
		{"http 503 work queue", live, rpc(httpErr(503)), true},
		{"http 504", live, rpc(httpErr(504)), true},
		{"http 429", live, rpc(httpErr(429)), true},
		{"dial connection refused", live, rpc(urlErr(dialErr(syscall.ECONNREFUSED))), true},
		{"read connection reset", live, rpc(urlErr(&net.OpError{Op: "read", Net: "tcp", Err: &os.SyscallError{Syscall: "read", Err: syscall.ECONNRESET}})), true},
		{"bare ECONNREFUSED", live, rpc(syscall.ECONNREFUSED), true},
		{"bare ECONNRESET", live, rpc(syscall.ECONNRESET), true},
		{"bare EPIPE", live, rpc(syscall.EPIPE), true},
		{"bare ETIMEDOUT", live, rpc(syscall.ETIMEDOUT), true},
		{"server closed connection EOF", live, rpc(urlErr(io.EOF)), true},
		{"truncated response body", live, rpc(fmt.Errorf("junocashd: read response: %w", io.ErrUnexpectedEOF)), true},
		{"dns error", live, rpc(urlErr(&net.OpError{Op: "dial", Net: "tcp", Err: &net.DNSError{Err: "no such host", Name: "junocashd", IsNotFound: true}})), true},
		{"child timeout with live parent", live, rpc(urlErr(context.DeadlineExceeded)), true},
		{"bare child deadline with live parent", live, rpc(context.DeadlineExceeded), true},
		{"wrapped again by caller", live, fmt.Errorf("scan: %w", rpc(httpErr(503))), true},

		// Fatal: shutdown.
		{"parent canceled with transient cause", canceled, rpc(urlErr(dialErr(syscall.ECONNREFUSED))), false},
		{"parent canceled with warmup", canceled, rpc(&sdkjunocashd.RPCError{Code: -28}), false},
		{"parent deadline expired", expired, rpc(urlErr(context.DeadlineExceeded)), false},
		{"canceled cause with live parent", live, rpc(urlErr(context.Canceled)), false},

		// Fatal: store/DB errors are never wrapped as RPC calls.
		{"store dial refused", live, fmt.Errorf("postgres: %w", dialErr(syscall.ECONNREFUSED)), false},
		{"store net.OpError", live, &net.OpError{Op: "read", Net: "tcp", Err: io.EOF}, false},
		{"store EOF", live, fmt.Errorf("mysql: %w", io.EOF), false},
		{"store timeout", live, fmt.Errorf("scanner: update pending spends: %w", context.DeadlineExceeded), false},
		{"store ECONNRESET", live, fmt.Errorf("pgx: %w", syscall.ECONNRESET), false},

		// Fatal: non-retryable HTTP.
		{"http 400", live, rpc(httpErr(400)), false},
		{"http 401 bad credentials", live, rpc(httpErr(401)), false},
		{"http 403 forbidden", live, rpc(httpErr(403)), false},
		{"http 404 wrong endpoint", live, rpc(httpErr(404)), false},

		// Fatal: non-warmup RPC errors.
		{"rpc -1", live, rpc(&sdkjunocashd.RPCError{Code: -1, Message: "boom"}), false},
		{"rpc -5", live, rpc(&sdkjunocashd.RPCError{Code: -5, Message: "No such mempool transaction"}), false},
		{"rpc -8", live, rpc(&sdkjunocashd.RPCError{Code: -8, Message: "Block height out of range"}), false},
		{"rpc -32601", live, rpc(&sdkjunocashd.RPCError{Code: -32601, Message: "Method not found"}), false},
		{"rpc -32602", live, rpc(&sdkjunocashd.RPCError{Code: -32602, Message: "Invalid params"}), false},

		// Fatal: configuration and integrity.
		{"unsupported url scheme", live, rpc(urlErr(errors.New(`unsupported protocol scheme "ftp"`))), false},
		{"malformed url", live, rpc(fmt.Errorf("junocashd: new request: %w", &url.Error{Op: "parse", URL: "http://::1:8232", Err: errors.New("invalid port")})), false},
		{"malformed json", live, rpc(fmt.Errorf("junocashd: unmarshal response: %w", &json.SyntaxError{Offset: 1})), false},
		{"unexpected block height", live, errors.New("scanner: daemon returned unexpected height: got 3 want 4"), false},
		{"duplicate nullifier", live, errors.New("scanner: getrawtransaction(ab) returned duplicate Orchard nullifier cd"), false},
		{"nil", live, nil, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := isTransientRPCError(tc.ctx, tc.err); got != tc.want {
				t.Fatalf("isTransientRPCError(%v)=%v want %v", tc.err, got, tc.want)
			}
		})
	}
}

// TestIsTransientRPCErrorRealTransport classifies errors produced by the real
// juno-sdk-go client and net/http stack rather than hand-built values.
func TestIsTransientRPCErrorRealTransport(t *testing.T) {
	ctx := context.Background()
	classify := func(t *testing.T, cli *sdkjunocashd.Client) (error, bool) {
		t.Helper()
		_, err := cli.GetBlockCount(ctx)
		if err == nil {
			t.Fatal("expected RPC error")
		}
		wrapped := wrapRPCError(err, "scanner: getblockcount")
		return wrapped, isTransientRPCError(ctx, wrapped)
	}

	t.Run("connection refused", func(t *testing.T) {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		addr := listener.Addr().String()
		_ = listener.Close()
		if err, transient := classify(t, sdkjunocashd.New("http://"+addr, "", "")); !transient {
			t.Fatalf("connection refused not transient: %v", err)
		}
	})
	t.Run("server closes connection", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			conn, _, err := w.(http.Hijacker).Hijack()
			if err == nil {
				_ = conn.Close()
			}
		}))
		defer srv.Close()
		if err, transient := classify(t, sdkjunocashd.New(srv.URL, "", "")); !transient {
			t.Fatalf("closed connection not transient: %v", err)
		}
	})
	t.Run("http client timeout", func(t *testing.T) {
		release := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			select {
			case <-release:
			case <-r.Context().Done():
			}
		}))
		defer srv.Close()
		defer close(release)
		cli := sdkjunocashd.New(srv.URL, "", "", sdkjunocashd.WithHTTPClient(&http.Client{Timeout: 50 * time.Millisecond}))
		if err, transient := classify(t, cli); !transient {
			t.Fatalf("client timeout not transient: %v", err)
		}
	})
	t.Run("rpc warmup over http 500", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"result":null,"error":{"code":-28,"message":"Loading block index..."},"id":1}`))
		}))
		defer srv.Close()
		if err, transient := classify(t, sdkjunocashd.New(srv.URL, "", "")); !transient {
			t.Fatalf("warmup not transient: %v", err)
		}
	})
	t.Run("http 503 without rpc body", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "Work queue depth exceeded", http.StatusServiceUnavailable)
		}))
		defer srv.Close()
		if err, transient := classify(t, sdkjunocashd.New(srv.URL, "", "")); !transient {
			t.Fatalf("503 not transient: %v", err)
		}
	})
	t.Run("http 401 is fatal", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusUnauthorized)
		}))
		defer srv.Close()
		if err, transient := classify(t, sdkjunocashd.New(srv.URL, "", "")); transient {
			t.Fatalf("401 classified transient: %v", err)
		}
	})
	t.Run("rpc -32601 is fatal", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"result":null,"error":{"code":-32601,"message":"Method not found"},"id":1}`))
		}))
		defer srv.Close()
		if err, transient := classify(t, sdkjunocashd.New(srv.URL, "", "")); transient {
			t.Fatalf("-32601 classified transient: %v", err)
		}
	})
	t.Run("malformed json is fatal", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(`{"result":`))
		}))
		defer srv.Close()
		if err, transient := classify(t, sdkjunocashd.New(srv.URL, "", "")); transient {
			t.Fatalf("malformed json classified transient: %v", err)
		}
	})
	t.Run("unsupported scheme is fatal", func(t *testing.T) {
		if err, transient := classify(t, sdkjunocashd.New("ftp://127.0.0.1:8232", "", "")); transient {
			t.Fatalf("unsupported scheme classified transient: %v", err)
		}
	})
	t.Run("parent canceled during refused dial is fatal", func(t *testing.T) {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		addr := listener.Addr().String()
		_ = listener.Close()
		parent, cancel := context.WithCancel(context.Background())
		_, callErr := sdkjunocashd.New("http://"+addr, "", "").GetBlockCount(parent)
		cancel()
		if callErr == nil {
			t.Fatal("expected RPC error")
		}
		if isTransientRPCError(parent, wrapRPCError(callErr, "scanner: getblockcount")) {
			t.Fatalf("canceled parent classified transient: %v", callErr)
		}
	})
}

func TestNextRPCRetryBackoffIsBounded(t *testing.T) {
	sc := &Scanner{pollInterval: 2 * time.Second}
	initial, maxBackoff := sc.rpcRetryBackoffBounds()
	if initial != 250*time.Millisecond || maxBackoff != 5*time.Second {
		t.Fatalf("defaults initial=%s max=%s", initial, maxBackoff)
	}
	var got []time.Duration
	for d, i := initial, 0; i < 8; i++ {
		got = append(got, d)
		d = nextRPCRetryBackoff(d, maxBackoff)
	}
	if fmt.Sprint(got) != "[250ms 500ms 1s 2s 4s 5s 5s 5s]" {
		t.Fatalf("backoff sequence=%v", got)
	}
	if initial, _ := (&Scanner{pollInterval: 100 * time.Millisecond}).rpcRetryBackoffBounds(); initial != 100*time.Millisecond {
		t.Fatalf("short poll interval initial=%s want 100ms", initial)
	}
}

// retryRPC is a fake junocashd whose getblockcount answers are scripted per
// call; getblockhash and getrawmempool always succeed for a store tip at 10.
type retryRPC struct {
	mu         sync.Mutex
	plan       []string // per getblockcount call: "ok", "warmup", "503", "eof", "401", "rpc-1"
	calls      int
	callTimes  []time.Time
	fallback   string
	chainHash  string
	chainCount int64
}

func newRetryRPC(t *testing.T, fallback string, plan ...string) (*retryRPC, *httptest.Server) {
	t.Helper()
	fake := &retryRPC{plan: plan, fallback: fallback, chainHash: "hash-10", chainCount: 10}
	srv := httptest.NewServer(http.HandlerFunc(fake.serve))
	t.Cleanup(srv.Close)
	return fake, srv
}

func (f *retryRPC) setFallback(mode string) {
	f.mu.Lock()
	f.fallback = mode
	f.mu.Unlock()
}

func (f *retryRPC) blockCountCalls() []time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]time.Time(nil), f.callTimes...)
}

func (f *retryRPC) serve(w http.ResponseWriter, r *http.Request) {
	var request struct {
		ID     json.RawMessage `json:"id"`
		Method string          `json:"method"`
	}
	if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	mode := "ok"
	f.mu.Lock()
	if request.Method == "getblockcount" {
		mode = f.fallback
		if f.calls < len(f.plan) {
			mode = f.plan[f.calls]
		}
		f.calls++
		f.callTimes = append(f.callTimes, time.Now())
	}
	f.mu.Unlock()

	switch mode {
	case "warmup":
		w.WriteHeader(http.StatusInternalServerError)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": request.ID, "result": nil, "error": map[string]any{"code": -28, "message": "Loading block index..."}})
		return
	case "503":
		http.Error(w, "Work queue depth exceeded", http.StatusServiceUnavailable)
		return
	case "eof":
		if conn, _, err := w.(http.Hijacker).Hijack(); err == nil {
			_ = conn.Close()
		}
		return
	case "401":
		w.WriteHeader(http.StatusUnauthorized)
		return
	case "rpc-1":
		w.WriteHeader(http.StatusInternalServerError)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": request.ID, "result": nil, "error": map[string]any{"code": -1, "message": "boom"}})
		return
	}

	var result any
	switch request.Method {
	case "getblockcount":
		result = f.chainCount
	case "getblockhash":
		result = f.chainHash
	case "getrawmempool":
		result = []string{}
	default:
		http.Error(w, "unexpected method "+request.Method, http.StatusBadRequest)
		return
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"id": request.ID, "result": result, "error": nil})
}

type retryLog struct {
	mu       sync.Mutex
	lines    []string
	statuses []Status
	sc       *Scanner
	notify   chan string
}

func (l *retryLog) logf(format string, args ...any) {
	line := fmt.Sprintf(format, args...)
	l.mu.Lock()
	l.lines = append(l.lines, line)
	if l.sc != nil {
		l.statuses = append(l.statuses, l.sc.Status())
	}
	l.mu.Unlock()
	select {
	case l.notify <- line:
	default:
	}
}

func (l *retryLog) snapshot() ([]string, []Status) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.lines...), append([]Status(nil), l.statuses...)
}

func openRetryStore(t *testing.T) *rocksdb.Store {
	t.Helper()
	ctx := context.Background()
	st, err := rocksdb.Open(filepath.Join(t.TempDir(), "retry.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	if err := st.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := st.WithTx(ctx, func(tx store.Tx) error {
		return tx.InsertBlock(ctx, store.Block{Height: 10, Hash: "hash-10"})
	}); err != nil {
		t.Fatal(err)
	}
	return st
}

func newRetryScanner(t *testing.T, st store.Store, rpcURL string, poll, initial, maxBackoff time.Duration) (*Scanner, *retryLog) {
	t.Helper()
	sc, err := New(st, sdkjunocashd.New(rpcURL, "", ""), "jregtest", poll, 100, "")
	if err != nil {
		t.Fatal(err)
	}
	logs := &retryLog{sc: sc, notify: make(chan string, 64)}
	sc.retryInitialBackoff = initial
	sc.retryMaxBackoff = maxBackoff
	sc.retryLogf = logs.logf
	return sc, logs
}

func waitForLogLine(t *testing.T, logs *retryLog, contains string) {
	t.Helper()
	deadline := time.After(10 * time.Second)
	for {
		lines, _ := logs.snapshot()
		for _, line := range lines {
			if strings.Contains(line, contains) {
				return
			}
		}
		select {
		case <-logs.notify:
		case <-time.After(10 * time.Millisecond):
		case <-deadline:
			t.Fatalf("timed out waiting for log %q; logs=%q", contains, lines)
		}
	}
}

func startRun(ctx context.Context, sc *Scanner, zmqNotify <-chan struct{}) <-chan error {
	done := make(chan error, 1)
	go func() { done <- sc.run(ctx, zmqNotify) }()
	return done
}

func assertStopsPromptly(t *testing.T, cancel context.CancelFunc, done <-chan error) {
	t.Helper()
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("run returned %v want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("run did not exit promptly after cancel")
	}
}

func TestRunRetriesTransientRPCWithBoundedBackoffAndResets(t *testing.T) {
	st := openRetryStore(t)
	fake, srv := newRetryRPC(t, "ok", "warmup", "503", "eof", "warmup", "ok", "503", "ok")
	sc, logs := newRetryScanner(t, st, srv.URL, 30*time.Millisecond, 10*time.Millisecond, 40*time.Millisecond)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := startRun(ctx, sc, nil)

	waitForLogLine(t, logs, "recovered after 1 transient failure(s)")
	lines, statuses := logs.snapshot()
	want := []string{
		"consecutive=1, retry_in=10ms",
		"consecutive=2, retry_in=20ms",
		"consecutive=3, retry_in=40ms",
		"consecutive=4, retry_in=40ms",
		"recovered after 4 transient failure(s)",
		"consecutive=1, retry_in=10ms",
		"recovered after 1 transient failure(s)",
	}
	if len(lines) != len(want) {
		t.Fatalf("logs=%q", lines)
	}
	for i := range want {
		if !strings.Contains(lines[i], want[i]) {
			t.Fatalf("log[%d]=%q want contains %q; logs=%q", i, lines[i], want[i], lines)
		}
		if strings.Contains(want[i], "retry_in") {
			if !strings.Contains(lines[i], "scanner: transient junocashd rpc failure") || !strings.Contains(lines[i], "scanner: getblockcount") {
				t.Fatalf("failure log missing context: %q", lines[i])
			}
			if statuses[i].NodeHeightKnown || statuses[i].MempoolRefresh.Ready {
				t.Fatalf("readiness not cleared during outage at log %d: %+v", i, statuses[i])
			}
		}
	}

	calls := fake.blockCountCalls()
	minGaps := []time.Duration{10, 20, 40, 40}
	for i, gap := range minGaps {
		if got := calls[i+1].Sub(calls[i]); got < gap*time.Millisecond {
			t.Fatalf("retry %d gap=%s want >= %s", i+1, got, gap*time.Millisecond)
		}
	}

	status := sc.Status()
	if !status.NodeHeightKnown || status.NodeHeight != 10 || !status.MempoolRefresh.Ready || status.MempoolRefresh.Height != 10 {
		t.Fatalf("status after recovery=%+v", status)
	}
	assertStopsPromptly(t, cancel, done)
}

func TestRunBackoffIgnoresBufferedZMQAndTicker(t *testing.T) {
	st := openRetryStore(t)
	fake, srv := newRetryRPC(t, "ok", "warmup", "ok")
	// A 1ms poll interval and a constantly refilled ZMQ channel must not cut
	// the 200ms backoff short.
	sc, logs := newRetryScanner(t, st, srv.URL, time.Millisecond, 200*time.Millisecond, time.Second)

	zmq := make(chan struct{}, 1)
	zmq <- struct{}{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	feederDone := make(chan struct{})
	go func() {
		defer close(feederDone)
		for ctx.Err() == nil {
			select {
			case zmq <- struct{}{}:
			case <-ctx.Done():
			case <-time.After(time.Millisecond):
			}
		}
	}()
	done := startRun(ctx, sc, zmq)

	waitForLogLine(t, logs, "recovered after 1 transient failure(s)")
	calls := fake.blockCountCalls()
	if len(calls) < 2 {
		t.Fatalf("getblockcount calls=%d", len(calls))
	}
	if gap := calls[1].Sub(calls[0]); gap < 200*time.Millisecond {
		t.Fatalf("backoff woke early after %s", gap)
	}
	assertStopsPromptly(t, cancel, done)
	<-feederDone
}

func TestRunExitsPromptlyOnCancelDuringBackoff(t *testing.T) {
	st := openRetryStore(t)
	_, srv := newRetryRPC(t, "warmup")
	sc, logs := newRetryScanner(t, st, srv.URL, time.Millisecond, time.Hour, time.Hour)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := startRun(ctx, sc, nil)
	waitForLogLine(t, logs, "retry_in=1h0m0s")
	assertStopsPromptly(t, cancel, done)
}

func TestRunFailsFastOnFatalRPCErrors(t *testing.T) {
	for _, mode := range []string{"401", "rpc-1"} {
		t.Run(mode, func(t *testing.T) {
			st := openRetryStore(t)
			fake, srv := newRetryRPC(t, mode)
			sc, logs := newRetryScanner(t, st, srv.URL, time.Millisecond, time.Millisecond, time.Millisecond)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			select {
			case err := <-startRun(ctx, sc, nil):
				if err == nil || !strings.Contains(err.Error(), "scanner: getblockcount") {
					t.Fatalf("err=%v", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("fatal RPC error was retried")
			}
			if calls := len(fake.blockCountCalls()); calls != 1 {
				t.Fatalf("getblockcount calls=%d want 1", calls)
			}
			if lines, _ := logs.snapshot(); len(lines) != 0 {
				t.Fatalf("fatal error logged as transient: %q", lines)
			}
		})
	}
}

// failingTipStore fails Tip with a network-shaped store error, emulating a
// Postgres/MySQL connection loss.
type failingTipStore struct {
	store.Store
	err error
}

func (s *failingTipStore) Tip(context.Context) (store.BlockTip, bool, error) {
	return store.BlockTip{}, false, s.err
}

func TestRunFailsFastOnNetworkShapedStoreErrors(t *testing.T) {
	storeErrs := map[string]error{
		"op refused": &net.OpError{Op: "dial", Net: "tcp", Err: &os.SyscallError{Syscall: "connect", Err: syscall.ECONNREFUSED}},
		"eof":        fmt.Errorf("mysql: %w", io.EOF),
		"timeout":    fmt.Errorf("pgx: %w", context.DeadlineExceeded),
	}
	for name, storeErr := range storeErrs {
		t.Run(name, func(t *testing.T) {
			base := openRetryStore(t)
			st := &failingTipStore{Store: base, err: storeErr}
			fake, srv := newRetryRPC(t, "ok")
			sc, logs := newRetryScanner(t, st, srv.URL, time.Millisecond, time.Millisecond, time.Millisecond)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			select {
			case err := <-startRun(ctx, sc, nil):
				if !errors.Is(err, storeErr) {
					t.Fatalf("err=%v want store error", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("store error was retried")
			}
			if calls := len(fake.blockCountCalls()); calls != 0 {
				t.Fatalf("getblockcount calls=%d want 0", calls)
			}
			if lines, _ := logs.snapshot(); len(lines) != 0 {
				t.Fatalf("store error logged as transient: %q", lines)
			}
		})
	}
}

func TestRunClearsReadinessDuringOutageAndRecovers(t *testing.T) {
	st := openRetryStore(t)
	fake, srv := newRetryRPC(t, "ok")
	sc, logs := newRetryScanner(t, st, srv.URL, 5*time.Millisecond, 5*time.Millisecond, 20*time.Millisecond)
	epoch, err := st.EventEpoch(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := startRun(ctx, sc, nil)

	waitForStatus := func(want bool) Status {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			status := sc.Status()
			if status.NodeHeightKnown == want && status.MempoolRefresh.Ready == want {
				return status
			}
			time.Sleep(5 * time.Millisecond)
		}
		t.Fatalf("status never reached ready=%v: %+v", want, sc.Status())
		return Status{}
	}

	if status := waitForStatus(true); status.MempoolRefresh.EventEpoch != epoch {
		t.Fatalf("initial refresh epoch=%q want %q", status.MempoolRefresh.EventEpoch, epoch)
	}
	fake.setFallback("eof")
	waitForStatus(false)
	waitForLogLine(t, logs, "consecutive=2")
	fake.setFallback("ok")
	status := waitForStatus(true)
	if status.MempoolRefresh.EventEpoch != epoch || status.NodeHeight != 10 {
		t.Fatalf("recovered status=%+v want epoch %q", status, epoch)
	}
	if after, err := st.EventEpoch(context.Background()); err != nil || after != epoch {
		t.Fatalf("event epoch rotated: %q err=%v", after, err)
	}
	waitForLogLine(t, logs, "recovered after")
	assertStopsPromptly(t, cancel, done)
}
