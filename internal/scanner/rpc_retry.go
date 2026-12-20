package scanner

import (
	"context"
	"crypto/tls"
	"crypto/x509"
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

	var catchingUp *nodeCatchingUpError
	if errors.As(err, &catchingUp) {
		return true
	}

	if errors.Is(err, context.Canceled) {
		return false
	}
	// Address/port and TLS/x509 failures are configuration problems; retrying
	// them would leave the scanner degraded forever. They can surface inside a
	// *net.OpError (for example "invalid port" or a proxyconnect TLS failure),
	// so reject them before the net.Error check.
	if hasPermanentConfigError(err) {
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

// hasPermanentConfigError reports whether err's chain holds an address or
// TLS/certificate error that retrying cannot fix. *net.DNSError is
// deliberately not listed: a name that does not resolve while a container is
// stopped or recreated (NXDOMAIN) comes back once it is up again.
func hasPermanentConfigError(err error) bool {
	var (
		addrErr         *net.AddrError
		invalidAddrErr  net.InvalidAddrError
		unknownNetErr   net.UnknownNetworkError
		parseErr        *net.ParseError
		certVerifyErr   *tls.CertificateVerificationError
		recordHeaderErr tls.RecordHeaderError
		unknownAuthErr  x509.UnknownAuthorityError
		certInvalidErr  x509.CertificateInvalidError
		hostnameErr     x509.HostnameError
		systemRootsErr  x509.SystemRootsError
		insecureAlgErr  x509.InsecureAlgorithmError
		criticalExtErr  x509.UnhandledCriticalExtension
	)
	return errors.As(err, &addrErr) ||
		errors.As(err, &invalidAddrErr) ||
		errors.As(err, &unknownNetErr) ||
		errors.As(err, &parseErr) ||
		errors.As(err, &certVerifyErr) ||
		errors.As(err, &recordHeaderErr) ||
		errors.As(err, &unknownAuthErr) ||
		errors.As(err, &certInvalidErr) ||
		errors.As(err, &hostnameErr) ||
		errors.As(err, &systemRootsErr) ||
		errors.As(err, &insecureAlgErr) ||
		errors.As(err, &criticalExtErr)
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

// nodeCatchingUpError reports that junocashd is below the scanner tip because
// it is still connecting blocks it already has (initial block download,
// -reindex, or replaying blocks after an unclean stop), not because the
// scanner's blocks were invalidated. It is transient: Scanner.run clears
// readiness and backs off instead of rolling back.
type nodeCatchingUpError struct {
	reason        string
	scannerHeight int64
	nodeHeight    int64
	blocks        int64
	headers       int64
}

func (e *nodeCatchingUpError) Error() string {
	return fmt.Sprintf("junocashd is catching up (%s): scanner_height=%d node_height=%d blocks=%d headers=%d",
		e.reason, e.scannerHeight, e.nodeHeight, e.blocks, e.headers)
}

// nodeBlockchainInfo reads getblockchaininfo directly: junocashd reports
// "initial_block_download_complete" (true once IBD is over), which the
// juno-sdk-go BlockchainInfo type does not decode.
type nodeBlockchainInfo struct {
	Blocks                       int64 `json:"blocks"`
	Headers                      int64 `json:"headers"`
	InitialBlockDownloadComplete *bool `json:"initial_block_download_complete"`
	InitialBlockDownload         *bool `json:"initialblockdownload"`
}

func (info nodeBlockchainInfo) inInitialBlockDownload() bool {
	if info.InitialBlockDownloadComplete != nil {
		return !*info.InitialBlockDownloadComplete
	}
	return info.InitialBlockDownload != nil && *info.InitialBlockDownload
}

type nodeChainTip struct {
	Height int64  `json:"height"`
	Hash   string `json:"hash"`
	Status string `json:"status"`
}

// nodeBehindScannerAction is what scanOnce does when getblockcount is below
// the scanner tip.
type nodeBehindScannerAction int

const (
	// nodeBehindReconcile: the node's chain really is shorter (for example
	// after invalidateblock); reconcile and roll back.
	nodeBehindReconcile nodeBehindScannerAction = iota
	// nodeBehindRecheck: the node reached the scanner tip between
	// getblockcount and getblockchaininfo; read the tip again.
	nodeBehindRecheck
)

// checkNodeBehindScanner runs only when getblockcount (chainHeight) is below
// the scanner tip. It tells a node that is still connecting blocks it already
// has apart from one whose chain was invalidated, so restarts, -reindex and
// IBD never look like a deep reorg. In junocash, invalidateblock does not
// lower the best header, so headers > blocks alone is not enough: the tips
// above the active chain must all be marked invalid for a rollback.
func (s *Scanner) checkNodeBehindScanner(ctx context.Context, scannerHeight, chainHeight int64) (nodeBehindScannerAction, error) {
	var info nodeBlockchainInfo
	if err := s.rpc.Call(ctx, "getblockchaininfo", nil, &info); err != nil {
		return 0, wrapRPCError(err, "scanner: getblockchaininfo")
	}
	catchingUp := func(reason string) error {
		return wrapRPCError(&nodeCatchingUpError{
			reason:        reason,
			scannerHeight: scannerHeight,
			nodeHeight:    chainHeight,
			blocks:        info.Blocks,
			headers:       info.Headers,
		}, "scanner: node behind scanner tip")
	}

	if info.inInitialBlockDownload() {
		return 0, catchingUp("initial block download")
	}
	if info.Blocks >= scannerHeight {
		return nodeBehindRecheck, nil
	}
	if info.Blocks != chainHeight {
		// The active chain moved between getblockcount and
		// getblockchaininfo; never roll back on a height that is already stale.
		return 0, catchingUp("active chain moved")
	}
	if info.Headers <= info.Blocks {
		return nodeBehindReconcile, nil
	}

	var tips []nodeChainTip
	if err := s.rpc.Call(ctx, "getchaintips", nil, &tips); err != nil {
		return 0, wrapRPCError(err, "scanner: getchaintips")
	}
	for _, tip := range tips {
		if tip.Height > info.Blocks && tip.Status != "invalid" {
			return 0, catchingUp(fmt.Sprintf("%s tip at height %d", tip.Status, tip.Height))
		}
	}
	return nodeBehindReconcile, nil
}
