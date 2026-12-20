//go:build e2e && docker

package e2e_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// restartNode is a dedicated regtest junocashd container with a fixed host
// port binding, so `docker stop` / `docker start` restarts the daemon on the
// same RPC endpoint with its chain data intact (the restart reloads the block
// index and passes through RPC warmup, -28).
type restartNode struct {
	name    string
	rpcURL  string
	rpcUser string
	rpcPass string
}

func startRestartNode(t *testing.T, ctx context.Context) *restartNode {
	t.Helper()
	image := strings.TrimSpace(os.Getenv("JUNO_TEST_JUNOCASHD_IMAGE"))
	if image == "" {
		t.Fatal("JUNO_TEST_JUNOCASHD_IMAGE is required (run via make test-e2e-docker)")
	}
	suffix := make([]byte, 6)
	if _, err := rand.Read(suffix); err != nil {
		t.Fatal(err)
	}
	n := &restartNode{
		name:    "juno-scan-rpc-restart-" + hex.EncodeToString(suffix),
		rpcUser: "rpcuser",
		rpcPass: hex.EncodeToString(suffix),
	}
	rpcPort := mustFreePort(t)
	n.rpcURL = fmt.Sprintf("http://127.0.0.1:%d", rpcPort)

	mustRun(t, exec.CommandContext(ctx, "docker", "run", "-d",
		"--name", n.name,
		"--platform", "linux/amd64",
		"-p", fmt.Sprintf("%d:8232", rpcPort),
		image,
		"-regtest",
		"-server=1",
		"-txindex=1",
		"-daemon=0",
		"-listen=0",
		"-printtoconsole=1",
		"-datadir=/data",
		"-rpcbind=0.0.0.0",
		"-rpcallowip=0.0.0.0/0",
		"-rpcport=8232",
		"-rpcuser="+n.rpcUser,
		"-rpcpassword="+n.rpcPass,
	))
	t.Cleanup(func() {
		if t.Failed() {
			if out, err := exec.Command("docker", "logs", "--tail", "80", n.name).CombinedOutput(); err == nil {
				t.Logf("junocashd logs (tail):\n%s", out)
			}
		}
		_ = exec.Command("docker", "rm", "-f", "-v", n.name).Run()
	})
	n.waitRPCReady(t, ctx)
	return n
}

func (n *restartNode) cli(ctx context.Context, args ...string) *exec.Cmd {
	base := []string{
		"exec", n.name, "junocash-cli",
		"-regtest",
		"-datadir=/data",
		"-rpcuser=" + n.rpcUser,
		"-rpcpassword=" + n.rpcPass,
		"-rpcport=8232",
	}
	return exec.CommandContext(ctx, "docker", append(base, args...)...)
}

func (n *restartNode) waitRPCReady(t *testing.T, ctx context.Context) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Minute)
	for time.Now().Before(deadline) {
		if err := n.cli(ctx, "getblockchaininfo").Run(); err == nil {
			return
		}
		time.Sleep(250 * time.Millisecond)
	}
	t.Fatalf("junocashd %s RPC not ready", n.name)
}

func (n *restartNode) blockCount(t *testing.T, ctx context.Context) int64 {
	t.Helper()
	out := strings.TrimSpace(string(mustRun(t, n.cli(ctx, "getblockcount"))))
	height, err := strconv.ParseInt(out, 10, 64)
	if err != nil {
		t.Fatalf("getblockcount parse: %v (%q)", err, out)
	}
	return height
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type restartHealth struct {
	Status             string `json:"status"`
	Ready              bool   `json:"ready"`
	PendingSpendsReady bool   `json:"pending_spends_ready"`
	EventEpoch         string `json:"event_epoch"`
	ScannedHeight      *int64 `json:"scanned_height"`
	NodeHeight         *int64 `json:"node_height"`
	ScannerLag         *int64 `json:"scanner_lag"`
	raw                string
}

func getRestartHealth(t *testing.T, ctx context.Context, baseURL string) (restartHealth, bool) {
	t.Helper()
	client := &http.Client{Timeout: 3 * time.Second}
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/v1/health", nil)
	resp, err := client.Do(req)
	if err != nil {
		return restartHealth{}, false
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("health status=%d body=%s", resp.StatusCode, body)
	}
	var health restartHealth
	if err := json.Unmarshal(body, &health); err != nil {
		t.Fatalf("decode health: %v body=%s", err, body)
	}
	health.raw = string(body)
	return health, true
}

func noteStatusCode(t *testing.T, ctx context.Context, baseURL, walletID string, noteIDs []string) int {
	t.Helper()
	body, _ := json.Marshal(map[string]any{"note_ids": noteIDs})
	client := &http.Client{Timeout: 10 * time.Second}
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/v1/wallets/"+walletID+"/notes/status", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("POST notes/status: %v", err)
	}
	_ = resp.Body.Close()
	return resp.StatusCode
}

func TestE2E_ScannerSurvivesJunocashdRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
	defer cancel()

	node := startRestartNode(t, ctx)
	// Some chain history makes the restart reload a real block index.
	mustRun(t, node.cli(ctx, "generate", "101"))

	var acc struct {
		Account int `json:"account"`
	}
	mustRunJSON(t, node.cli(ctx, "z_getnewaccount"), &acc)
	var addrResp struct {
		Address string `json:"address"`
	}
	mustRunJSON(t, node.cli(ctx, "z_getaddressforaccount", fmt.Sprint(acc.Account)), &addrResp)
	ufvk := strings.TrimSpace(string(mustRun(t, node.cli(ctx, "z_exportviewingkey", addrResp.Address))))
	if addrResp.Address == "" || ufvk == "" {
		t.Fatalf("missing address/ufvk: %q %q", addrResp.Address, ufvk)
	}
	uaHRP := strings.SplitN(addrResp.Address, "1", 2)[0]

	port := mustFreePort(t)
	baseURL := fmt.Sprintf("http://127.0.0.1:%d", port)
	bin := filepath.Join("..", "..", "bin", "juno-scan")
	if _, err := os.Stat(bin); err != nil {
		t.Fatalf("missing binary: %v", err)
	}
	scanLogs := &syncBuffer{}
	cmd := exec.CommandContext(ctx, bin,
		"-listen", fmt.Sprintf("127.0.0.1:%d", port),
		"-db-driver", "rocksdb",
		"-db-path", filepath.Join(t.TempDir(), "db"),
		"-rpc-url", node.rpcURL,
		"-rpc-user", node.rpcUser,
		"-rpc-pass", node.rpcPass,
		"-ua-hrp", uaHRP,
		"-poll-interval", "100ms",
		"-confirmations", "1",
	)
	var output io.Writer = scanLogs
	if os.Getenv("JUNO_TEST_LOG") != "" {
		output = io.MultiWriter(scanLogs, os.Stdout)
	}
	cmd.Stdout = output
	cmd.Stderr = output
	if err := cmd.Start(); err != nil {
		t.Fatalf("start juno-scan: %v", err)
	}
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	defer func() {
		_ = cmd.Process.Kill()
		if t.Failed() {
			t.Logf("juno-scan logs:\n%s", scanLogs.String())
		}
	}()
	assertAlive := func(phase string) {
		t.Helper()
		select {
		case err := <-exited:
			t.Fatalf("juno-scan exited during %s: %v\nlogs:\n%s", phase, err, scanLogs.String())
		default:
		}
	}
	waitHealth := func(phase string, timeout time.Duration, accept func(restartHealth) bool) restartHealth {
		t.Helper()
		deadline := time.Now().Add(timeout)
		var last restartHealth
		for time.Now().Before(deadline) {
			assertAlive(phase)
			if health, ok := getRestartHealth(t, ctx, baseURL); ok {
				last = health
				if accept(health) {
					return health
				}
			}
			time.Sleep(100 * time.Millisecond)
		}
		t.Fatalf("%s: health condition not met within %s; last=%s", phase, timeout, last.raw)
		return restartHealth{}
	}
	readyAt := func(height int64) func(restartHealth) bool {
		return func(h restartHealth) bool {
			return h.Ready && h.Status == "ok" && h.PendingSpendsReady &&
				h.ScannedHeight != nil && *h.ScannedHeight == height &&
				h.NodeHeight != nil && *h.NodeHeight == height
		}
	}

	mustWaitHTTP(t, ctx, baseURL+"/v1/health")
	mustUpsertWallet(t, baseURL, "hot", ufvk)
	backfillBody, _ := json.Marshal(map[string]any{"from_height": 0, "batch_size": 10_000})
	bfResp, err := http.Post(baseURL+"/v1/wallets/hot/backfill", "application/json", bytes.NewReader(backfillBody))
	if err != nil {
		t.Fatalf("POST backfill: %v", err)
	}
	_ = bfResp.Body.Close()
	if bfResp.StatusCode != http.StatusOK {
		t.Fatalf("POST backfill status=%d", bfResp.StatusCode)
	}

	height := node.blockCount(t, ctx)
	before := waitHealth("initial sync", 3*time.Minute, readyAt(height))
	epoch := before.EventEpoch
	if len(epoch) != 64 {
		t.Fatalf("event_epoch=%q", epoch)
	}
	probeNote := []string{strings.Repeat("f", 64) + ":0"}
	if code := noteStatusCode(t, ctx, baseURL, "hot", probeNote); code != http.StatusOK {
		t.Fatalf("notes/status before restart=%d want 200", code)
	}

	// Stop junocashd: juno-scan must stay alive and fail closed.
	mustRun(t, exec.CommandContext(ctx, "docker", "stop", "-t", "30", node.name))
	degraded := waitHealth("junocashd down", time.Minute, func(h restartHealth) bool {
		return !h.Ready && h.Status == "degraded" && !h.PendingSpendsReady && h.NodeHeight == nil && h.ScannerLag == nil
	})
	if degraded.EventEpoch != epoch {
		t.Fatalf("event_epoch changed while node down: %q want %q", degraded.EventEpoch, epoch)
	}
	if code := noteStatusCode(t, ctx, baseURL, "hot", probeNote); code != http.StatusServiceUnavailable {
		t.Fatalf("notes/status while node down=%d want 503", code)
	}
	// Stay down long enough for several refused retries.
	time.Sleep(3 * time.Second)
	assertAlive("junocashd down")
	if h, ok := getRestartHealth(t, ctx, baseURL); !ok || h.Ready || h.Status != "degraded" || h.NodeHeight != nil {
		t.Fatalf("health while node down=%s", h.raw)
	}

	// Restart junocashd on the same endpoint with the same chain data.
	mustRun(t, exec.CommandContext(ctx, "docker", "start", node.name))
	recovered := waitHealth("junocashd restarted", 3*time.Minute, readyAt(height))
	if recovered.EventEpoch != epoch {
		t.Fatalf("event_epoch rotated across junocashd restart: %q want %q", recovered.EventEpoch, epoch)
	}
	if code := noteStatusCode(t, ctx, baseURL, "hot", probeNote); code != http.StatusOK {
		t.Fatalf("notes/status after restart=%d want 200", code)
	}

	// A block mined after the restart is scanned by the same process.
	node.waitRPCReady(t, ctx)
	mustRun(t, node.cli(ctx, "generate", "1"))
	newHeight := node.blockCount(t, ctx)
	if newHeight != height+1 {
		t.Fatalf("new height=%d want %d", newHeight, height+1)
	}
	after := waitHealth("post-restart block", 2*time.Minute, readyAt(newHeight))
	if after.EventEpoch != epoch {
		t.Fatalf("event_epoch rotated after post-restart block: %q want %q", after.EventEpoch, epoch)
	}
	assertAlive("post-restart block")

	logs := scanLogs.String()
	if !strings.Contains(logs, "scanner: transient junocashd rpc failure") {
		t.Fatalf("juno-scan did not log transient RPC failures:\n%s", logs)
	}
	if !strings.Contains(logs, "connection refused") {
		t.Fatalf("juno-scan did not observe a real connection refused during restart:\n%s", logs)
	}
	if !strings.Contains(logs, "scanner: junocashd rpc recovered after") {
		t.Fatalf("juno-scan did not log RPC recovery:\n%s", logs)
	}
	t.Logf("observed during restart: rpc_warmup_-28=%t http_503=%t eof=%t",
		strings.Contains(logs, "rpc error -28"),
		strings.Contains(logs, "http 503"),
		strings.Contains(logs, "EOF"))
}
