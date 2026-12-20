# Changelog

## v1.5.2 (unreleased)

- Keep the scanner running across transient `junocashd` outages and restarts. `Scanner.Run` now retries `scanOnce` with bounded exponential backoff (250 ms, or the poll interval if shorter, doubling to a 5 s cap) when an RPC call fails with daemon warmup (`-28`), HTTP `429`/`5xx`, or a transport failure (connection refused/reset, broken pipe, EOF, DNS, per-call timeout). Backoff waits only on its timer and shutdown, never on ZMQ `hashblock` notifications or the poll ticker. Each failure and the first recovery are logged.
- Everything else still stops the scanner: shutdown, all store/DB errors (including network-shaped Postgres/MySQL failures), HTTP `400`/`401`/`403`/`404`, non-warmup RPC errors, malformed RPC URLs, and data-integrity or FFI errors.
- Fail closed during an outage: on a transient RPC failure the scanner clears its known node height and mempool refresh, so `GET /v1/health` reports `status: "degraded"`, `ready: false`, `pending_spends_ready: false` without stale `node_height`/`scanner_lag`, and `POST /v1/wallets/{id}/notes/status` returns `503`. Both recover on the first successful scan. `event_epoch` does not rotate on `junocashd` restarts; it still rotates once per `juno-scan` process start.
- No migrations, API/CLI changes or `juno-sdk-go` changes.

## v1.5.1 (2026-12-14)

- Require Go 1.26.12 (`go 1.26.12` in `go.mod`; release image builder `golang:1.26.12-bookworm`). Official `golang:*` images run with `GOTOOLCHAIN=local`, so downstream source builds need a Go 1.26.12+ builder image.
- Go 1.25/1.26 runtime defaults now apply through the `go` line: container-aware `GOMAXPROCS`, no SHA-1 signatures in TLS 1.2 (`tlssha1=0`), hybrid ML-KEM key shares (`tlssecpmlkem=1`) and strict colon checks in `http`/`https` URLs (`urlstrictcolons`), so a malformed `-rpc-url` such as `http://::1:8232` is rejected.
- macOS release binaries now target macOS 12 or later (`MACOSX_DEPLOYMENT_TARGET=12.0`), the minimum for Go 1.25+.
- Upgrade dependencies with security fixes: `github.com/jackc/pgx/v5` v5.13.0, `golang.org/x/text` v0.45.0, `github.com/rabbitmq/amqp091-go` v1.17.0 and `github.com/klauspost/compress` v1.21.0.
- PostgreSQL behaviour changes for operators (`pgx/v5` 5.8 to 5.13):
  - DSNs are parsed exactly like libpq: userinfo ends at the first `@`, a backslash escapes the next character in keyword/value strings, the last duplicate parameter wins, multi-host ports are positional, and IPv6 hosts must be bracketed. Pass passwords through `PGPASSWORD` or percent-encode them.
  - `SCRAM-SHA-256-PLUS` is used over TLS under the default `channel_binding=prefer`.
  - `sslcert` and `sslkey` are re-read on every TLS handshake, so the files must stay readable while the scanner runs.
  - Default files such as `~/.pgpass` resolve through `$HOME`.

## v1.5.0 (2026-07-21)

- Add durable wallet identity, birthday, backfill progress, address-balance, outgoing-output, subtree-root, and recovery contracts for exchange operation.
- Fence backfill against canonical-chain races, preserve contiguous generation-guarded progress, and recover multi-wallet outgoing transactions correctly.
- Harden event cursors, restart/reset epochs, live-tip readiness, RocksDB recovery, and PostgreSQL/MySQL upgrade paths.
- Pin release container bases and consume `juno-sdk-go` v1.4.0 deposit-origin contracts.

## v1.4.5 (2026-03-28)

- Fix scanner shutdown ordering so Pebble closes only after scanner and publisher goroutines exit.
- Add RocksDB-backed integration coverage for graceful shutdown during active scanning.

## v1.4.1 (2026-02-10)

- Add multi-daemon docker integration coverage for mempool spend expiry across disconnect/reconnect + sync.
- Add a reusable `junocashd` docker node harness for multi-daemon integration tests.
- Increase docker integration/e2e test timeouts to reduce flakiness on slower hosts.

## v1.4.0 (2026-02-10)

- Persist tx expiry height for mempool spends and use it to keep pending spends sticky until mined or expired.
- Add `OutgoingOutputExpired` event kind with `status.state="expired"` and `payload.expiry_height`.
- Expose `pending_spent_expiry_height` on the notes API.
- Add Postgres/MySQL migrations for:
  - `notes.pending_spent_expiry_height`
  - `outgoing_outputs.tx_expiry_height`
  - `outgoing_outputs.expired_at`
- Add docker integration + e2e coverage for deterministic expiry behavior.
