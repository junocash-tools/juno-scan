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
// port binding and a named data volume, so `docker stop`/`docker kill` and
// `docker start` (or a recreated container, for -reindex) bring the daemon
// back on the same RPC endpoint with its chain data intact.
type restartNode struct {
	name    string
	volume  string
	image   string
	rpcPort int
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
		image:   image,
		rpcUser: "rpcuser",
		rpcPass: hex.EncodeToString(suffix),
	}
	n.volume = n.name + "-data"
	n.rpcPort = mustFreePort(t)
	n.rpcURL = fmt.Sprintf("http://127.0.0.1:%d", n.rpcPort)

	t.Cleanup(func() {
		if t.Failed() {
			if out, err := exec.Command("docker", "logs", "--tail", "80", n.name).CombinedOutput(); err == nil {
				t.Logf("junocashd logs (tail):\n%s", out)
			}
		}
		_ = exec.Command("docker", "rm", "-f", "-v", n.name).Run()
		_ = exec.Command("docker", "volume", "rm", "-f", n.volume).Run()
	})
	n.run(t, ctx)
	n.waitRPCReady(t, ctx)
	return n
}

// run creates and starts the container on the node's volume and port.
func (n *restartNode) run(t *testing.T, ctx context.Context, extraArgs ...string) {
	t.Helper()
	args := []string{"run", "-d",
		"--name", n.name,
		"--platform", "linux/amd64",
		"-p", fmt.Sprintf("%d:8232", n.rpcPort),
		"-v", n.volume + ":/data",
		n.image,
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
		"-rpcuser=" + n.rpcUser,
		"-rpcpassword=" + n.rpcPass,
	}
	mustRun(t, exec.CommandContext(ctx, "docker", append(args, extraArgs...)...))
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

// restartScanner is a juno-scan process pointed at a restartNode.
type restartScanner struct {
	t       *testing.T
	ctx     context.Context
	baseURL string
	logs    *syncBuffer
	cmd     *exec.Cmd
	exited  chan error
}

func startRestartScanner(t *testing.T, ctx context.Context, node *restartNode, uaHRP, confirmations string) *restartScanner {
	t.Helper()
	port := mustFreePort(t)
	sc := &restartScanner{
		t:       t,
		ctx:     ctx,
		baseURL: fmt.Sprintf("http://127.0.0.1:%d", port),
		logs:    &syncBuffer{},
		exited:  make(chan error, 1),
	}
	bin := filepath.Join("..", "..", "bin", "juno-scan")
	if _, err := os.Stat(bin); err != nil {
		t.Fatalf("missing binary: %v", err)
	}
	sc.cmd = exec.CommandContext(ctx, bin,
		"-listen", fmt.Sprintf("127.0.0.1:%d", port),
		"-db-driver", "rocksdb",
		"-db-path", filepath.Join(t.TempDir(), "db"),
		"-rpc-url", node.rpcURL,
		"-rpc-user", node.rpcUser,
		"-rpc-pass", node.rpcPass,
		"-ua-hrp", uaHRP,
		"-poll-interval", "100ms",
		"-confirmations", confirmations,
	)
	var output io.Writer = sc.logs
	if os.Getenv("JUNO_TEST_LOG") != "" {
		output = io.MultiWriter(sc.logs, os.Stdout)
	}
	sc.cmd.Stdout = output
	sc.cmd.Stderr = output
	if err := sc.cmd.Start(); err != nil {
		t.Fatalf("start juno-scan: %v", err)
	}
	go func() { sc.exited <- sc.cmd.Wait() }()
	t.Cleanup(func() {
		_ = sc.cmd.Process.Kill()
		if t.Failed() {
			t.Logf("juno-scan logs:\n%s", sc.logs.String())
		}
	})
	mustWaitHTTP(t, ctx, sc.baseURL+"/v1/health")
	return sc
}

// assertAlive fails if the juno-scan process (started once, so one PID for
// the whole test) has exited: a crash loop would show up here.
func (sc *restartScanner) assertAlive(phase string) {
	sc.t.Helper()
	select {
	case err := <-sc.exited:
		sc.t.Fatalf("juno-scan (pid %d) exited during %s: %v\nlogs:\n%s", sc.cmd.Process.Pid, phase, err, sc.logs.String())
	default:
	}
}

func (sc *restartScanner) waitHealth(phase string, timeout time.Duration, accept func(restartHealth) bool) restartHealth {
	sc.t.Helper()
	deadline := time.Now().Add(timeout)
	var last restartHealth
	for time.Now().Before(deadline) {
		sc.assertAlive(phase)
		if health, ok := getRestartHealth(sc.t, sc.ctx, sc.baseURL); ok {
			last = health
			if accept(health) {
				return health
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	sc.t.Fatalf("%s: health condition not met within %s; last=%s", phase, timeout, last.raw)
	return restartHealth{}
}

func readyAt(height int64) func(restartHealth) bool {
	return func(h restartHealth) bool {
		return h.Ready && h.Status == "ok" && h.PendingSpendsReady &&
			h.ScannedHeight != nil && *h.ScannedHeight == height &&
			h.NodeHeight != nil && *h.NodeHeight == height
	}
}

func failedClosed(h restartHealth) bool {
	return !h.Ready && h.Status == "degraded" && !h.PendingSpendsReady && h.NodeHeight == nil && h.ScannerLag == nil
}

// restartWallet creates a node wallet account and returns its unified
// address, UFVK and UA HRP.
func restartWallet(t *testing.T, ctx context.Context, node *restartNode) (string, string, string) {
	t.Helper()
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
	return addrResp.Address, ufvk, strings.SplitN(addrResp.Address, "1", 2)[0]
}

func (sc *restartScanner) registerWallet(ufvk string) {
	sc.t.Helper()
	mustUpsertWallet(sc.t, sc.baseURL, "hot", ufvk)
	backfillBody, _ := json.Marshal(map[string]any{"from_height": 0, "batch_size": 10_000})
	bfResp, err := http.Post(sc.baseURL+"/v1/wallets/hot/backfill", "application/json", bytes.NewReader(backfillBody))
	if err != nil {
		sc.t.Fatalf("POST backfill: %v", err)
	}
	_ = bfResp.Body.Close()
	if bfResp.StatusCode != http.StatusOK {
		sc.t.Fatalf("POST backfill status=%d", bfResp.StatusCode)
	}
}

// depositAndConfirm shields coinbase to addr, mines it and one confirmation,
// and waits until juno-scan reports the deposit as confirmed and ready.
// It returns the confirmed deposit's note id and the chain height.
func depositAndConfirm(t *testing.T, ctx context.Context, node *restartNode, sc *restartScanner, addr string) (string, int64) {
	t.Helper()
	var utxos []struct {
		Address string `json:"address"`
	}
	mustRunJSON(t, node.cli(ctx, "listunspent", "1", "9999999"), &utxos)
	if len(utxos) == 0 || utxos[0].Address == "" {
		t.Fatal("no coinbase utxos")
	}
	out := mustRun(t, node.cli(ctx, "z_shieldcoinbase", utxos[0].Address, addr))
	var shield struct {
		OpID string `json:"opid"`
	}
	if err := json.Unmarshal(out, &shield); err != nil || shield.OpID == "" {
		t.Fatalf("z_shieldcoinbase: %v %s", err, out)
	}
	deadline := time.Now().Add(3 * time.Minute)
	for {
		var res []struct {
			Status string `json:"status"`
			Error  *struct {
				Message string `json:"message"`
			} `json:"error,omitempty"`
		}
		mustRunJSON(t, node.cli(ctx, "z_getoperationstatus", `["`+shield.OpID+`"]`), &res)
		if len(res) > 0 && res[0].Status == "success" {
			break
		}
		if len(res) > 0 && res[0].Status == "failed" {
			t.Fatalf("shield operation failed: %+v", res[0].Error)
		}
		if time.Now().After(deadline) {
			t.Fatalf("shield operation %s did not finish", shield.OpID)
		}
		time.Sleep(200 * time.Millisecond)
	}
	mustRun(t, node.cli(ctx, "generate", "2"))
	mustWaitForEventKind(t, ctx, sc.baseURL, "hot", "DepositEvent")
	mustWaitForEventKind(t, ctx, sc.baseURL, "hot", "DepositConfirmed")

	height := node.blockCount(t, ctx)
	sc.waitHealth("deposit confirmed", 2*time.Minute, readyAt(height))
	notes := mustGetNotes(t, ctx, sc.baseURL, "hot", false, "incoming")
	if len(notes) == 0 {
		t.Fatal("deposit note missing")
	}
	return fmt.Sprintf("%s:%d", notes[0].TxID, notes[0].ActionIndex), height
}

// assertNoRollbackEvents fails on any orphan/unconfirmed event, or a reorg
// log line, i.e. a rollback of blocks the node still has.
func assertNoRollbackEvents(t *testing.T, ctx context.Context, sc *restartScanner, wantEvents []apiEvent) {
	t.Helper()
	events := mustGetEvents(t, ctx, sc.baseURL, "hot", nil)
	for _, ev := range events {
		switch ev.Kind {
		case "DepositOrphaned", "DepositUnconfirmed", "SpendOrphaned", "SpendUnconfirmed", "OutgoingOutputOrphaned", "OutgoingOutputUnconfirmed":
			t.Fatalf("false rollback event %s at height %d; events=%+v", ev.Kind, ev.Height, events)
		}
	}
	if len(events) < len(wantEvents) {
		t.Fatalf("events shrank: got %+v want prefix %+v", events, wantEvents)
	}
	for i := range wantEvents {
		if events[i] != wantEvents[i] {
			t.Fatalf("event %d changed: got %+v want %+v", i, events[i], wantEvents[i])
		}
	}
	if logs := sc.logs.String(); strings.Contains(logs, "reorg detected") {
		t.Fatalf("juno-scan rolled back blocks the node still has:\n%s", logs)
	}
}

func assertNoteStatus(t *testing.T, ctx context.Context, sc *restartScanner, noteID string, want int) {
	t.Helper()
	if code := noteStatusCode(t, ctx, sc.baseURL, "hot", []string{noteID}); code != want {
		t.Fatalf("notes/status=%d want %d", code, want)
	}
}

func TestE2E_ScannerSurvivesJunocashdRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
	defer cancel()

	node := startRestartNode(t, ctx)
	// Some chain history makes the restart reload a real block index.
	mustRun(t, node.cli(ctx, "generate", "101"))
	_, ufvk, uaHRP := restartWallet(t, ctx, node)

	sc := startRestartScanner(t, ctx, node, uaHRP, "1")
	sc.registerWallet(ufvk)

	height := node.blockCount(t, ctx)
	before := sc.waitHealth("initial sync", 3*time.Minute, readyAt(height))
	epoch := before.EventEpoch
	if len(epoch) != 64 {
		t.Fatalf("event_epoch=%q", epoch)
	}
	probeNote := strings.Repeat("f", 64) + ":0"
	assertNoteStatus(t, ctx, sc, probeNote, http.StatusOK)

	// Stop junocashd: juno-scan must stay alive and fail closed.
	mustRun(t, exec.CommandContext(ctx, "docker", "stop", "-t", "30", node.name))
	degraded := sc.waitHealth("junocashd down", time.Minute, failedClosed)
	if degraded.EventEpoch != epoch {
		t.Fatalf("event_epoch changed while node down: %q want %q", degraded.EventEpoch, epoch)
	}
	assertNoteStatus(t, ctx, sc, probeNote, http.StatusServiceUnavailable)
	// Stay down long enough for several refused retries.
	time.Sleep(3 * time.Second)
	sc.assertAlive("junocashd down")
	if h, ok := getRestartHealth(t, ctx, sc.baseURL); !ok || h.Ready || h.Status != "degraded" || h.NodeHeight != nil {
		t.Fatalf("health while node down=%s", h.raw)
	}

	// Restart junocashd on the same endpoint with the same chain data.
	mustRun(t, exec.CommandContext(ctx, "docker", "start", node.name))
	recovered := sc.waitHealth("junocashd restarted", 3*time.Minute, readyAt(height))
	if recovered.EventEpoch != epoch {
		t.Fatalf("event_epoch rotated across junocashd restart: %q want %q", recovered.EventEpoch, epoch)
	}
	assertNoteStatus(t, ctx, sc, probeNote, http.StatusOK)

	// A block mined after the restart is scanned by the same process.
	node.waitRPCReady(t, ctx)
	mustRun(t, node.cli(ctx, "generate", "1"))
	newHeight := node.blockCount(t, ctx)
	if newHeight != height+1 {
		t.Fatalf("new height=%d want %d", newHeight, height+1)
	}
	after := sc.waitHealth("post-restart block", 2*time.Minute, readyAt(newHeight))
	if after.EventEpoch != epoch {
		t.Fatalf("event_epoch rotated after post-restart block: %q want %q", after.EventEpoch, epoch)
	}
	sc.assertAlive("post-restart block")

	logs := sc.logs.String()
	if !strings.Contains(logs, "scanner: transient junocashd rpc failure") {
		t.Fatalf("juno-scan did not log transient RPC failures:\n%s", logs)
	}
	if !strings.Contains(logs, "connection refused") {
		t.Fatalf("juno-scan did not observe a real connection refused during restart:\n%s", logs)
	}
	if !strings.Contains(logs, "scanner: junocashd rpc recovered after") {
		t.Fatalf("juno-scan did not log RPC recovery:\n%s", logs)
	}
	if strings.Contains(logs, "reorg detected") {
		t.Fatalf("juno-scan rolled back across a clean restart:\n%s", logs)
	}
	t.Logf("observed during restart: rpc_warmup_-28=%t http_503=%t eof=%t",
		strings.Contains(logs, "rpc error -28"),
		strings.Contains(logs, "http 503"),
		strings.Contains(logs, "EOF"))
}

// TestE2E_ScannerSurvivesJunocashdKill SIGKILLs junocashd (no shutdown
// flush) while juno-scan holds a scanned, confirmed deposit.
func TestE2E_ScannerSurvivesJunocashdKill(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()

	node := startRestartNode(t, ctx)
	mustRun(t, node.cli(ctx, "generate", "101"))
	addr, ufvk, uaHRP := restartWallet(t, ctx, node)

	sc := startRestartScanner(t, ctx, node, uaHRP, "2")
	sc.registerWallet(ufvk)
	sc.waitHealth("initial sync", 3*time.Minute, readyAt(node.blockCount(t, ctx)))
	noteID, height := depositAndConfirm(t, ctx, node, sc, addr)
	before := sc.waitHealth("before kill", time.Minute, readyAt(height))
	epoch := before.EventEpoch
	eventsBefore := mustGetEvents(t, ctx, sc.baseURL, "hot", nil)
	assertNoteStatus(t, ctx, sc, noteID, http.StatusOK)

	// junocashd skips block-index writes for its first hour and flushes
	// coins only daily, so a SIGKILL now would make it come back at genesis:
	// the node really would have lost those blocks and a rollback would be
	// correct. gettxoutsetinfo forces a full flush first, so the kill tests
	// what it should: an unclean stop of a node that still has every block.
	mustRun(t, node.cli(ctx, "gettxoutsetinfo"))
	mustRun(t, exec.CommandContext(ctx, "docker", "kill", "--signal", "KILL", node.name))

	degraded := sc.waitHealth("junocashd killed", time.Minute, failedClosed)
	if degraded.EventEpoch != epoch {
		t.Fatalf("event_epoch changed while node down: %q want %q", degraded.EventEpoch, epoch)
	}
	assertNoteStatus(t, ctx, sc, noteID, http.StatusServiceUnavailable)
	time.Sleep(3 * time.Second)
	sc.assertAlive("junocashd killed")
	if h, ok := getRestartHealth(t, ctx, sc.baseURL); !ok || !failedClosed(h) {
		t.Fatalf("health while node killed=%s", h.raw)
	}

	mustRun(t, exec.CommandContext(ctx, "docker", "start", node.name))
	node.waitRPCReady(t, ctx)
	if got := node.blockCount(t, ctx); got != height {
		t.Fatalf("junocashd came back at height %d after flush+kill, want %d", got, height)
	}
	recovered := sc.waitHealth("junocashd restarted after kill", 3*time.Minute, readyAt(height))
	if recovered.EventEpoch != epoch {
		t.Fatalf("event_epoch rotated across junocashd kill: %q want %q", recovered.EventEpoch, epoch)
	}
	assertNoteStatus(t, ctx, sc, noteID, http.StatusOK)
	assertNoRollbackEvents(t, ctx, sc, eventsBefore)

	mustRun(t, node.cli(ctx, "generate", "1"))
	after := sc.waitHealth("post-kill block", 2*time.Minute, readyAt(height+1))
	if after.EventEpoch != epoch {
		t.Fatalf("event_epoch rotated after post-kill block: %q want %q", after.EventEpoch, epoch)
	}
	sc.assertAlive("post-kill block")
	assertNoRollbackEvents(t, ctx, sc, eventsBefore)

	logs := sc.logs.String()
	if !strings.Contains(logs, "scanner: transient junocashd rpc failure") || !strings.Contains(logs, "scanner: junocashd rpc recovered after") {
		t.Fatalf("juno-scan did not log transient failure and recovery:\n%s", logs)
	}
	t.Logf("observed during kill: connection_refused=%t rpc_warmup_-28=%t catching_up=%t",
		strings.Contains(logs, "connection refused"),
		strings.Contains(logs, "rpc error -28"),
		strings.Contains(logs, "junocashd is catching up"))
}

// TestE2E_ScannerDoesNotRollBackDuringJunocashdReindex restarts junocashd
// with -reindex on the same data: it answers RPC from genesis while it
// re-imports its block files, so getblockcount sits below the scanner tip
// with the same hashes. juno-scan must treat that as catching up, not as a
// deep reorg.
func TestE2E_ScannerDoesNotRollBackDuringJunocashdReindex(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()

	node := startRestartNode(t, ctx)
	mustRun(t, node.cli(ctx, "generate", "101"))
	addr, ufvk, uaHRP := restartWallet(t, ctx, node)

	sc := startRestartScanner(t, ctx, node, uaHRP, "2")
	sc.registerWallet(ufvk)
	sc.waitHealth("initial sync", 3*time.Minute, readyAt(node.blockCount(t, ctx)))
	noteID, height := depositAndConfirm(t, ctx, node, sc, addr)
	before := sc.waitHealth("before reindex", time.Minute, readyAt(height))
	epoch := before.EventEpoch
	eventsBefore := mustGetEvents(t, ctx, sc.baseURL, "hot", nil)

	mustRun(t, exec.CommandContext(ctx, "docker", "stop", "-t", "30", node.name))
	sc.waitHealth("junocashd stopped", time.Minute, failedClosed)
	mustRun(t, exec.CommandContext(ctx, "docker", "rm", node.name))
	node.run(t, ctx, "-reindex")

	// Sample the node while it re-imports, so the log shows whether the
	// scanner saw it below its tip.
	sawBehind := false
	deadline := time.Now().Add(3 * time.Minute)
	for time.Now().Before(deadline) {
		sc.assertAlive("junocashd reindex")
		if out, err := node.cli(ctx, "getblockcount").Output(); err == nil {
			if count, err := strconv.ParseInt(strings.TrimSpace(string(out)), 10, 64); err == nil {
				if count < height {
					sawBehind = true
				} else {
					break
				}
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	recovered := sc.waitHealth("junocashd reindexed", 3*time.Minute, readyAt(height))
	if recovered.EventEpoch != epoch {
		t.Fatalf("event_epoch rotated across junocashd reindex: %q want %q", recovered.EventEpoch, epoch)
	}
	assertNoteStatus(t, ctx, sc, noteID, http.StatusOK)
	assertNoRollbackEvents(t, ctx, sc, eventsBefore)

	mustRun(t, node.cli(ctx, "generate", "1"))
	sc.waitHealth("post-reindex block", 2*time.Minute, readyAt(height+1))
	sc.assertAlive("post-reindex block")
	assertNoRollbackEvents(t, ctx, sc, eventsBefore)

	logs := sc.logs.String()
	t.Logf("observed during reindex: node_below_tip=%t catching_up=%t initial_block_download=%t rpc_warmup_-28=%t",
		sawBehind,
		strings.Contains(logs, "junocashd is catching up"),
		strings.Contains(logs, "initial block download"),
		strings.Contains(logs, "rpc error -28"))
}
