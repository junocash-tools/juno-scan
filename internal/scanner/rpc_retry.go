package scanner

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"syscall"
	"time"

	sdkjunocashd "github.com/Abdullah1738/juno-sdk-go/junocashd"
)

const (
	// rpcInWarmupCode is junocashd's RPC_IN_WARMUP: the daemon is up but still
	// loading its block index, verifying blocks or activating the best chain.
	rpcInWarmupCode = -28

	defaultRPCRetryInitialBackoff = 250 * time.Millisecond
	defaultRPCRetryMaxBackoff     = 5 * time.Second
)

// rpcCallError marks an error as having come from a junocashd RPC call made by
// the scanner. Only errors carrying this marker can ever be retried, so store,
// integrity and FFI failures stay fatal even when their cause looks like a
// network error (for example a Postgres connection refused).
type rpcCallError struct {
	op  string
	err error
}

func (e *rpcCallError) Error() string {
	return e.op + ": " + e.err.Error()
}

func (e *rpcCallError) Unwrap() error {
	return e.err
}

// wrapRPCError formats the scanner's operation prefix exactly like the
// previous fmt.Errorf("<op>: %w", err) call sites did.
func wrapRPCError(err error, format string, args ...any) error {
	return &rpcCallError{op: fmt.Sprintf(format, args...), err: err}
}

// isTransientRPCError reports whether a scanOnce failure should be retried
// without exiting Scanner.Run. It is deliberately strict: the parent context
// must still be live, the error must originate from a scanner RPC call, and
// the cause must be daemon warmup, a retryable HTTP status, or a transport
// I/O failure.
func isTransientRPCError(ctx context.Context, err error) bool {
	if err == nil || ctx.Err() != nil {
		return false
	}
	var callErr *rpcCallError
	if !errors.As(err, &callErr) {
		return false
	}
	return isTransientRPCCause(callErr.err)
}

func isTransientRPCCause(err error) bool {
	if err == nil {
		return false
	}

	var rpcErr *sdkjunocashd.RPCError
	if errors.As(err, &rpcErr) {
		return rpcErr.Code == rpcInWarmupCode
	}
	var httpErr *sdkjunocashd.HTTPError
	if errors.As(err, &httpErr) {
		return httpErr.Temporary()
	}

	if errors.Is(err, context.Canceled) {
		return false
	}
	for _, target := range []error{
		io.EOF,
		io.ErrUnexpectedEOF,
		syscall.ECONNREFUSED,
		syscall.ECONNRESET,
		syscall.EPIPE,
		syscall.ETIMEDOUT,
		// A per-call or HTTP client timeout; the parent context is checked
		// separately by isTransientRPCError.
		context.DeadlineExceeded,
	} {
		if errors.Is(err, target) {
			return true
		}
	}
	return hasTransportNetError(err)
}

// hasTransportNetError looks for a net.Error in err's chain, skipping
// *url.Error wrappers: *url.Error itself implements net.Error, so a bare
// errors.As would treat configuration failures such as an unsupported URL
// scheme as transport failures.
func hasTransportNetError(err error) bool {
	if err == nil {
		return false
	}
	if _, isURLError := err.(*url.Error); !isURLError {
		if _, isNetError := err.(net.Error); isNetError {
			return true
		}
	}
	switch unwrapper := err.(type) {
	case interface{ Unwrap() error }:
		return hasTransportNetError(unwrapper.Unwrap())
	case interface{ Unwrap() []error }:
		for _, inner := range unwrapper.Unwrap() {
			if hasTransportNetError(inner) {
				return true
			}
		}
	}
	return false
}

func (s *Scanner) rpcRetryBackoffBounds() (time.Duration, time.Duration) {
	initial := s.retryInitialBackoff
	if initial <= 0 {
		initial = defaultRPCRetryInitialBackoff
		if s.pollInterval > 0 && s.pollInterval < initial {
			initial = s.pollInterval
		}
	}
	maxBackoff := s.retryMaxBackoff
	if maxBackoff <= 0 {
		maxBackoff = defaultRPCRetryMaxBackoff
	}
	if maxBackoff < initial {
		maxBackoff = initial
	}
	return initial, maxBackoff
}

func nextRPCRetryBackoff(current, maxBackoff time.Duration) time.Duration {
	if current >= maxBackoff/2 {
		return maxBackoff
	}
	return current * 2
}

// clearRPCReadiness drops node-derived readiness while junocashd is
// unreachable, so /v1/health and note status reads fail closed instead of
// reporting a stale node height or mempool refresh.
func (s *Scanner) clearRPCReadiness() {
	s.statusMu.Lock()
	s.nodeHeightKnown = false
	s.mempoolRefresh = MempoolRefreshStatus{}
	s.statusMu.Unlock()
}
