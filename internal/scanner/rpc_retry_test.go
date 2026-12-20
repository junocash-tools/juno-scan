package scanner

import (
	"context"
	"crypto/tls"
	"crypto/x509"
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
		{"invalid port", live, rpc(urlErr(&net.OpError{Op: "dial", Net: "tcp", Err: &net.AddrError{Err: "invalid port", Addr: "127.0.0.1:99999"}})), false},
		{"missing port", live, rpc(urlErr(&net.OpError{Op: "dial", Net: "tcp", Err: &net.AddrError{Err: "missing port in address", Addr: "127.0.0.1"}})), false},
		{"invalid addr", live, rpc(urlErr(&net.OpError{Op: "dial", Net: "tcp", Err: net.InvalidAddrError("invalid address")})), false},
		{"unknown network", live, rpc(urlErr(&net.OpError{Op: "dial", Net: "tcpx", Err: net.UnknownNetworkError("tcpx")})), false},
		{"parse error", live, rpc(urlErr(&net.OpError{Op: "dial", Net: "tcp", Err: &net.ParseError{Type: "IP address", Text: "999.1.1.1"}})), false},
		{"proxyconnect untrusted cert", live, rpc(urlErr(&net.OpError{Op: "proxyconnect", Net: "tcp", Err: &tls.CertificateVerificationError{Err: x509.UnknownAuthorityError{}}})), false},
		{"proxyconnect record header", live, rpc(urlErr(&net.OpError{Op: "proxyconnect", Net: "tcp", Err: tls.RecordHeaderError{Msg: "first record does not look like a TLS handshake"}})), false},
		{"x509 unknown authority", live, rpc(urlErr(&net.OpError{Op: "proxyconnect", Net: "tcp", Err: x509.UnknownAuthorityError{}})), false},
		{"x509 certificate invalid", live, rpc(urlErr(&net.OpError{Op: "proxyconnect", Net: "tcp", Err: x509.CertificateInvalidError{Reason: x509.Expired}})), false},
		{"x509 hostname", live, rpc(urlErr(&net.OpError{Op: "proxyconnect", Net: "tcp", Err: x509.HostnameError{Certificate: &x509.Certificate{}, Host: "junocashd"}})), false},
		{"x509 system roots", live, rpc(urlErr(&net.OpError{Op: "proxyconnect", Net: "tcp", Err: x509.SystemRootsError{}})), false},
		{"x509 insecure algorithm", live, rpc(urlErr(&net.OpError{Op: "proxyconnect", Net: "tcp", Err: x509.InsecureAlgorithmError(x509.MD5WithRSA)})), false},
		{"x509 critical extension", live, rpc(urlErr(&net.OpError{Op: "proxyconnect", Net: "tcp", Err: x509.UnhandledCriticalExtension{}})), false},
		{"dns not found stays transient", live, rpc(urlErr(&net.OpError{Op: "dial", Net: "tcp", Err: &net.DNSError{Err: "no such host", Name: "junocashd", IsNotFound: true}})), true},
		{"dns temporary stays transient", live, rpc(urlErr(&net.OpError{Op: "dial", Net: "tcp", Err: &net.DNSError{Err: "server misbehaving", Name: "junocashd", IsTemporary: true}})), true},
		{"node catching up", live, wrapRPCError(&nodeCatchingUpError{reason: "initial block download"}, "scanner: node behind scanner tip"), true},
		{"node catching up with canceled parent", canceled, wrapRPCError(&nodeCatchingUpError{reason: "initial block download"}, "scanner: node behind scanner tip"), false},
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
	t.Run("invalid port is fatal", func(t *testing.T) {
		err, transient := classify(t, sdkjunocashd.New("http://127.0.0.1:99999", "", ""))
		var addrErr *net.AddrError
		if !errors.As(err, &addrErr) {
			t.Fatalf("expected *net.AddrError in chain: %v", err)
		}
		if transient {
			t.Fatalf("invalid port classified transient: %v", err)
		}
	})
	t.Run("untrusted tls certificate is fatal", func(t *testing.T) {
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
		defer srv.Close()
		if err, transient := classify(t, sdkjunocashd.New(srv.URL, "", "")); transient {
			t.Fatalf("untrusted certificate classified transient: %v", err)
		}
	})
	t.Run("untrusted tls proxy certificate is fatal", func(t *testing.T) {
		// A TLS failure talking to an HTTPS proxy arrives inside a
		// *net.OpError ("proxyconnect"), which implements net.Error.
		proxy := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
		defer proxy.Close()
		proxyURL, err := url.Parse(proxy.URL)
		if err != nil {
			t.Fatal(err)
		}
		cli := sdkjunocashd.New("http://junocashd.test:8232", "", "", sdkjunocashd.WithHTTPClient(&http.Client{
			Transport: &http.Transport{Proxy: http.ProxyURL(proxyURL)},
		}))
		err, transient := classify(t, cli)
		var opErr *net.OpError
		var certErr *tls.CertificateVerificationError
		if !errors.As(err, &opErr) || !errors.As(err, &certErr) {
			t.Fatalf("expected proxyconnect *net.OpError with certificate error: %v", err)
		}
		if transient {
			t.Fatalf("proxy certificate failure classified transient: %v", err)
		}
	})
	t.Run("tls record header error is fatal", func(t *testing.T) {
		// An https URL pointed at a plain-TCP service that answers with
		// non-TLS, non-HTTP bytes yields tls.RecordHeaderError; via a proxy
		// it is wrapped in a *net.OpError.
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer listener.Close()
		go func() {
			for {
				conn, err := listener.Accept()
				if err != nil {
					return
				}
				go func() {
					defer conn.Close()
					// Wait for the ClientHello so the reply is not lost to a
					// connection reset, then keep the socket open until the
					// client gives up.
					_, _ = conn.Read(make([]byte, 1))
					_, _ = conn.Write([]byte("not a tls server\r\n"))
					_, _ = io.Copy(io.Discard, conn)
				}()
			}
		}()
		direct := sdkjunocashd.New("https://"+listener.Addr().String(), "", "")
		err, transient := classify(t, direct)
		var recordErr tls.RecordHeaderError
		if !errors.As(err, &recordErr) {
			t.Fatalf("expected tls.RecordHeaderError: %v", err)
		}
		if transient {
			t.Fatalf("record header error classified transient: %v", err)
		}

		proxyURL := &url.URL{Scheme: "https", Host: listener.Addr().String()}
		viaProxy := sdkjunocashd.New("http://junocashd.test:8232", "", "", sdkjunocashd.WithHTTPClient(&http.Client{
			Transport: &http.Transport{Proxy: http.ProxyURL(proxyURL)},
		}))
		err, transient = classify(t, viaProxy)
		var opErr *net.OpError
		if !errors.As(err, &recordErr) || !errors.As(err, &opErr) {
			t.Fatalf("expected proxyconnect *net.OpError with tls.RecordHeaderError: %v", err)
		}
		if transient {
			t.Fatalf("proxy record header error classified transient: %v", err)
		}
	})
	t.Run("https against plain http server is fatal", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
		defer srv.Close()
		if err, transient := classify(t, sdkjunocashd.New(strings.Replace(srv.URL, "http://", "https://", 1), "", "")); transient {
			t.Fatalf("scheme mismatch classified transient: %v", err)
		}
	})
	t.Run("dns not found stays transient", func(t *testing.T) {
		// A Docker Compose service name stops resolving (NXDOMAIN) while its
		// container is stopped or recreated.
		cli := sdkjunocashd.New("http://junocashd:8232", "", "", sdkjunocashd.WithHTTPClient(&http.Client{
			Transport: &http.Transport{DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
				return nil, &net.OpError{Op: "dial", Net: network, Err: &net.DNSError{Err: "no such host", Name: "junocashd", IsNotFound: true}}
			}},
		}))
		err, transient := classify(t, cli)
		var dnsErr *net.DNSError
		if !errors.As(err, &dnsErr) || !dnsErr.IsNotFound {
			t.Fatalf("expected NXDOMAIN *net.DNSError: %v", err)
		}
		if !transient {
			t.Fatalf("NXDOMAIN classified fatal: %v", err)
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

// catchUpRPC is a fake junocashd for a scanner whose store holds hash-0 ..
// hash-10. Its active chain is hash-0 .. hash-<count>; getblockchaininfo and
// getchaintips are scripted so a test can model IBD, -reindex, an unclean
// restart replaying blocks from disk, or invalidateblock.
type catchUpRPC struct {
	mu sync.Mutex
	// countPlan overrides getblockcount per call; afterwards count is used.
	countPlan []int64
	count     int64
	info      map[string]any
	tips      []map[string]any
	calls     map[string]int
}

func newCatchUpRPC(t *testing.T, count int64) (*catchUpRPC, *httptest.Server) {
	t.Helper()
	fake := &catchUpRPC{count: count, calls: make(map[string]int)}
	fake.setSynced(count)
	srv := httptest.NewServer(http.HandlerFunc(fake.serve))
	t.Cleanup(srv.Close)
	return fake, srv
}

func catchUpIBDComplete(complete bool) *bool { return &complete }

// setNode sets the node's active height, best header and IBD flag. A nil
// ibdComplete omits initial_block_download_complete.
func (f *catchUpRPC) setNode(count, headers int64, ibdComplete *bool, tips ...map[string]any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.countPlan = nil
	f.count = count
	f.info = map[string]any{"chain": "regtest", "blocks": count, "headers": headers}
	if ibdComplete != nil {
		f.info["initial_block_download_complete"] = *ibdComplete
	}
	f.tips = append([]map[string]any{{"height": count, "hash": fmt.Sprintf("hash-%d", count), "branchlen": 0, "status": "active"}}, tips...)
}

// setNodeLegacy reports only the older "initialblockdownload" flag.
func (f *catchUpRPC) setNodeLegacy(count, headers int64, ibd bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.countPlan = nil
	f.count = count
	f.info = map[string]any{"chain": "regtest", "blocks": count, "headers": headers, "initialblockdownload": ibd}
	f.tips = []map[string]any{{"height": count, "hash": fmt.Sprintf("hash-%d", count), "branchlen": 0, "status": "active"}}
}

func (f *catchUpRPC) setSynced(count int64) {
	f.setNode(count, count, catchUpIBDComplete(true))
}

func (f *catchUpRPC) callCount(method string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[method]
}

func (f *catchUpRPC) resetCalls() {
	f.mu.Lock()
	f.calls = make(map[string]int)
	f.mu.Unlock()
}

func (f *catchUpRPC) serve(w http.ResponseWriter, r *http.Request) {
	var request struct {
		ID     json.RawMessage   `json:"id"`
		Method string            `json:"method"`
		Params []json.RawMessage `json:"params"`
	}
	if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	f.mu.Lock()
	f.calls[request.Method]++
	var result any
	rpcError := any(nil)
	switch request.Method {
	case "getblockcount":
		result = f.count
		if len(f.countPlan) > 0 {
			result = f.countPlan[0]
			f.countPlan = f.countPlan[1:]
		}
	case "getblockchaininfo":
		result = f.info
	case "getchaintips":
		result = f.tips
	case "getblockhash":
		var height int64
		if len(request.Params) != 1 || json.Unmarshal(request.Params[0], &height) != nil {
			f.mu.Unlock()
			http.Error(w, "bad getblockhash params", http.StatusBadRequest)
			return
		}
		if height < 0 || height > f.count {
			rpcError = map[string]any{"code": -8, "message": "Block height out of range"}
		} else {
			result = fmt.Sprintf("hash-%d", height)
		}
	case "getrawmempool":
		result = []string{}
	default:
		f.mu.Unlock()
		http.Error(w, "unexpected method "+request.Method, http.StatusBadRequest)
		return
	}
	f.mu.Unlock()
	if rpcError != nil {
		w.WriteHeader(http.StatusInternalServerError)
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"id": request.ID, "result": result, "error": rpcError})
}

// rollbackCountingStore records every RollbackToHeight call.
type rollbackCountingStore struct {
	store.Store
	mu        sync.Mutex
	rollbacks []int64
}

func (s *rollbackCountingStore) RollbackToHeight(ctx context.Context, height int64) error {
	s.mu.Lock()
	s.rollbacks = append(s.rollbacks, height)
	s.mu.Unlock()
	return s.Store.RollbackToHeight(ctx, height)
}

func (s *rollbackCountingStore) rollbackHeights() []int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]int64(nil), s.rollbacks...)
}

// openCatchUpStore holds blocks hash-0 .. hash-10 and a confirmed deposit at
// height 9 for wallet "hot", so a rollback below 9 emits DepositOrphaned.
func openCatchUpStore(t *testing.T) *rollbackCountingStore {
	t.Helper()
	ctx := context.Background()
	hashes := make([]string, 11)
	for i := range hashes {
		hashes[i] = fmt.Sprintf("hash-%d", i)
	}
	base := openReorgStore(t, hashes...)
	if err := base.(*rocksdb.Store).UpsertWalletBirthday(ctx, "hot", "ufvk-hot", 0); err != nil {
		t.Fatal(err)
	}
	if err := base.WithTx(ctx, func(tx store.Tx) error {
		position := int64(0)
		_, err := tx.InsertNote(ctx, store.Note{
			WalletID:      "hot",
			TxID:          strings.Repeat("a", 64),
			ActionIndex:   0,
			Height:        9,
			ValueZat:      100,
			NoteNullifier: strings.Repeat("1", 64),
			Position:      &position,
		})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return &rollbackCountingStore{Store: base}
}

func walletEventKinds(t *testing.T, st store.Store) []string {
	t.Helper()
	evs, _, err := st.ListWalletEvents(context.Background(), "hot", 0, 1000, store.EventFilter{})
	if err != nil {
		t.Fatal(err)
	}
	kinds := make([]string, 0, len(evs))
	for _, ev := range evs {
		kinds = append(kinds, ev.Kind)
	}
	return kinds
}

func assertNoRollback(t *testing.T, st *rollbackCountingStore, epoch string) {
	t.Helper()
	if got := st.rollbackHeights(); len(got) != 0 {
		t.Fatalf("RollbackToHeight called with %v; want no rollback", got)
	}
	if tip := mustStoreTip(t, st); tip.Height != 10 || tip.Hash != "hash-10" {
		t.Fatalf("store tip=%+v want 10/hash-10", tip)
	}
	if kinds := walletEventKinds(t, st); len(kinds) != 0 {
		t.Fatalf("wallet events=%v want none (no orphan/unconfirmed events)", kinds)
	}
	if after, err := st.EventEpoch(context.Background()); err != nil || after != epoch {
		t.Fatalf("event epoch=%q err=%v want %q", after, err, epoch)
	}
}

func waitForScannerStatus(t *testing.T, sc *Scanner, ready bool) Status {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		status := sc.Status()
		if status.NodeHeightKnown == ready && status.MempoolRefresh.Ready == ready {
			return status
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("status never reached ready=%v: %+v", ready, sc.Status())
	return Status{}
}

// TestRunNodeCatchingUpRetriesWithoutRollback covers junocashd coming back
// below the scanner tip while it still connects blocks it already has: the
// scanner must fail closed and back off, never roll back, and resume cleanly
// once the node reaches the tip again.
func TestRunNodeCatchingUpRetriesWithoutRollback(t *testing.T) {
	cases := []struct {
		name     string
		set      func(f *catchUpRPC)
		wantLog  string
		wantTips bool
	}{
		{
			name:    "initial block download",
			set:     func(f *catchUpRPC) { f.setNode(7, 7, catchUpIBDComplete(false)) },
			wantLog: "initial block download",
		},
		{
			name:    "initial block download with headers ahead",
			set:     func(f *catchUpRPC) { f.setNode(7, 10, catchUpIBDComplete(false)) },
			wantLog: "initial block download",
		},
		{
			name:    "legacy initialblockdownload flag",
			set:     func(f *catchUpRPC) { f.setNodeLegacy(7, 7, true) },
			wantLog: "initial block download",
		},
		{
			name: "unclean restart valid-fork tip",
			set: func(f *catchUpRPC) {
				f.setNode(7, 10, catchUpIBDComplete(true), map[string]any{"height": 10, "hash": "hash-10", "branchlen": 3, "status": "valid-fork"})
			},
			wantLog:  "valid-fork tip at height 10",
			wantTips: true,
		},
		{
			name: "unclean restart valid-headers tip",
			set: func(f *catchUpRPC) {
				f.setNode(7, 10, catchUpIBDComplete(true), map[string]any{"height": 10, "hash": "hash-10", "branchlen": 3, "status": "valid-headers"})
			},
			wantLog:  "valid-headers tip at height 10",
			wantTips: true,
		},
		{
			name: "headers-only tip beside an invalid one",
			set: func(f *catchUpRPC) {
				f.setNode(7, 12, catchUpIBDComplete(true),
					map[string]any{"height": 9, "hash": "stale-9", "branchlen": 2, "status": "invalid"},
					map[string]any{"height": 12, "hash": "hash-12", "branchlen": 5, "status": "headers-only"})
			},
			wantLog:  "headers-only tip at height 12",
			wantTips: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			st := openCatchUpStore(t)
			epoch, err := st.EventEpoch(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			fake, srv := newCatchUpRPC(t, 10)
			sc, logs := newRetryScanner(t, st, srv.URL, 5*time.Millisecond, 5*time.Millisecond, 20*time.Millisecond)

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := startRun(ctx, sc, nil)

			waitForScannerStatus(t, sc, true)
			// Normal polling at the tip makes no extra RPC calls.
			if n := fake.callCount("getblockchaininfo") + fake.callCount("getchaintips"); n != 0 {
				t.Fatalf("catch-up RPCs called %d times while at tip", n)
			}

			tc.set(fake)
			waitForScannerStatus(t, sc, false)
			waitForLogLine(t, logs, "consecutive=3")
			lines, statuses := logs.snapshot()
			for i, line := range lines {
				if !strings.Contains(line, "scanner: transient junocashd rpc failure") || !strings.Contains(line, "junocashd is catching up") || !strings.Contains(line, tc.wantLog) {
					t.Fatalf("log[%d]=%q want catching-up failure containing %q", i, line, tc.wantLog)
				}
				if statuses[i].NodeHeightKnown || statuses[i].MempoolRefresh.Ready {
					t.Fatalf("readiness not cleared at log %d: %+v", i, statuses[i])
				}
			}
			if gotTips := fake.callCount("getchaintips") > 0; gotTips != tc.wantTips {
				t.Fatalf("getchaintips called=%v want %v", gotTips, tc.wantTips)
			}
			assertNoRollback(t, st, epoch)

			// The node finishes replaying its blocks: scanning resumes at the
			// same tip with no rollback.
			fake.setSynced(10)
			status := waitForScannerStatus(t, sc, true)
			if status.NodeHeight != 10 || status.MempoolRefresh.Height != 10 || status.MempoolRefresh.EventEpoch != epoch {
				t.Fatalf("recovered status=%+v", status)
			}
			waitForLogLine(t, logs, "recovered after")
			assertNoRollback(t, st, epoch)
			assertStopsPromptly(t, cancel, done)
		})
	}
}

// TestScanOnceRollsBackWhenNodeChainIsShorter keeps genuine rollbacks, such
// as after invalidateblock (where junocash keeps the invalidated block as its
// best header, so headers > blocks with only invalid tips above blocks).
func TestScanOnceRollsBackWhenNodeChainIsShorter(t *testing.T) {
	cases := []struct {
		name     string
		set      func(f *catchUpRPC)
		wantTips bool
	}{
		{
			name: "invalidateblock leaves invalid tip above blocks",
			set: func(f *catchUpRPC) {
				f.setNode(7, 10, catchUpIBDComplete(true), map[string]any{"height": 8, "hash": "hash-8", "branchlen": 1, "status": "invalid"})
			},
			wantTips: true,
		},
		{
			name: "only invalid tips above blocks",
			set: func(f *catchUpRPC) {
				f.setNode(7, 10, catchUpIBDComplete(true),
					map[string]any{"height": 8, "hash": "hash-8", "branchlen": 1, "status": "invalid"},
					map[string]any{"height": 10, "hash": "other-10", "branchlen": 3, "status": "invalid"},
					map[string]any{"height": 6, "hash": "old-6", "branchlen": 1, "status": "valid-fork"})
			},
			wantTips: true,
		},
		{
			name: "headers equal blocks",
			set:  func(f *catchUpRPC) { f.setNode(7, 7, catchUpIBDComplete(true)) },
		},
		{
			name: "legacy initialblockdownload false",
			set:  func(f *catchUpRPC) { f.setNodeLegacy(7, 7, false) },
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			st := openCatchUpStore(t)
			fake, srv := newCatchUpRPC(t, 10)
			sc, _ := newRetryScanner(t, st, srv.URL, time.Millisecond, time.Millisecond, time.Millisecond)
			tc.set(fake)

			if err := sc.scanOnce(context.Background()); err != nil {
				t.Fatalf("scanOnce err=%v", err)
			}
			if got := st.rollbackHeights(); fmt.Sprint(got) != "[7]" {
				t.Fatalf("rollbacks=%v want [7]", got)
			}
			if tip := mustStoreTip(t, st); tip.Height != 7 || tip.Hash != "hash-7" {
				t.Fatalf("tip after rollback=%+v", tip)
			}
			kinds := walletEventKinds(t, st)
			if !strings.Contains(fmt.Sprint(kinds), "DepositOrphaned") {
				t.Fatalf("rollback events=%v want DepositOrphaned for the height-9 deposit", kinds)
			}
			if gotTips := fake.callCount("getchaintips") > 0; gotTips != tc.wantTips {
				t.Fatalf("getchaintips called=%v want %v", gotTips, tc.wantTips)
			}
			if status := sc.Status(); !status.NodeHeightKnown || status.NodeHeight != 7 {
				t.Fatalf("status after rollback=%+v", status)
			}
		})
	}
}

// TestScanOnceNodeCaughtUpMidPollDoesNotRollBack covers getblockcount
// answering below the tip while getblockchaininfo already sees the node at
// the tip: scanOnce reads the tip again instead of rolling back.
func TestScanOnceNodeCaughtUpMidPollDoesNotRollBack(t *testing.T) {
	st := openCatchUpStore(t)
	epoch, err := st.EventEpoch(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	fake, srv := newCatchUpRPC(t, 10)
	sc, _ := newRetryScanner(t, st, srv.URL, time.Millisecond, time.Millisecond, time.Millisecond)
	fake.mu.Lock()
	fake.countPlan = []int64{7}
	fake.mu.Unlock()

	if err := sc.scanOnce(context.Background()); err != nil {
		t.Fatalf("scanOnce err=%v", err)
	}
	if got := fake.callCount("getblockcount"); got != 2 {
		t.Fatalf("getblockcount calls=%d want 2", got)
	}
	if got := fake.callCount("getchaintips"); got != 0 {
		t.Fatalf("getchaintips calls=%d want 0", got)
	}
	if status := sc.Status(); !status.NodeHeightKnown || status.NodeHeight != 10 || !status.MempoolRefresh.Ready {
		t.Fatalf("status=%+v", status)
	}
	assertNoRollback(t, st, epoch)

	t.Run("persistent mismatch is transient", func(t *testing.T) {
		fake.resetCalls()
		fake.mu.Lock()
		fake.countPlan = []int64{7, 7, 7}
		fake.mu.Unlock()
		err := sc.scanOnce(context.Background())
		if !isTransientRPCError(context.Background(), err) || !strings.Contains(err.Error(), "getblockcount still behind getblockchaininfo") {
			t.Fatalf("scanOnce err=%v want transient catching-up error", err)
		}
		if got := fake.callCount("getblockcount"); got != 2 {
			t.Fatalf("getblockcount calls=%d want 2", got)
		}
		assertNoRollback(t, st, epoch)
	})

	t.Run("node connecting blocks between calls is transient", func(t *testing.T) {
		fake.resetCalls()
		fake.setNode(8, 8, catchUpIBDComplete(true))
		fake.mu.Lock()
		fake.countPlan = []int64{7}
		fake.mu.Unlock()
		err := sc.scanOnce(context.Background())
		if !isTransientRPCError(context.Background(), err) || !strings.Contains(err.Error(), "active chain moved") {
			t.Fatalf("scanOnce err=%v want transient catching-up error", err)
		}
		if got := fake.callCount("getchaintips"); got != 0 {
			t.Fatalf("getchaintips calls=%d want 0", got)
		}
		assertNoRollback(t, st, epoch)
	})
}

func TestNodeCatchingUpRPCErrorsAreClassified(t *testing.T) {
	st := openCatchUpStore(t)
	epoch, err := st.EventEpoch(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		method    string
		code      int
		transient bool
	}{
		{"getblockchaininfo", -28, true},
		{"getchaintips", -28, true},
		{"getblockchaininfo", -32601, false},
	} {
		t.Run(fmt.Sprintf("%s %d", tc.method, tc.code), func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var request struct {
					ID     json.RawMessage `json:"id"`
					Method string          `json:"method"`
				}
				_ = json.NewDecoder(r.Body).Decode(&request)
				switch request.Method {
				case tc.method:
					w.WriteHeader(http.StatusInternalServerError)
					_ = json.NewEncoder(w).Encode(map[string]any{"id": request.ID, "result": nil, "error": map[string]any{"code": tc.code, "message": "scripted"}})
				case "getblockcount":
					_ = json.NewEncoder(w).Encode(map[string]any{"id": request.ID, "result": 7, "error": nil})
				case "getblockchaininfo":
					_ = json.NewEncoder(w).Encode(map[string]any{"id": request.ID, "result": map[string]any{"blocks": 7, "headers": 10, "initial_block_download_complete": true}, "error": nil})
				default:
					http.Error(w, "unexpected method "+request.Method, http.StatusBadRequest)
				}
			}))
			defer srv.Close()
			sc, _ := newRetryScanner(t, st, srv.URL, time.Millisecond, time.Millisecond, time.Millisecond)
			err := sc.scanOnce(context.Background())
			if err == nil || !strings.Contains(err.Error(), "scanner: "+tc.method) {
				t.Fatalf("scanOnce err=%v", err)
			}
			if got := isTransientRPCError(context.Background(), err); got != tc.transient {
				t.Fatalf("transient=%v want %v: %v", got, tc.transient, err)
			}
			assertNoRollback(t, st, epoch)
		})
	}
}
