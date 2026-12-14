# juno-scan

Watch-only scanner/indexer for Juno Cash Orchard activity.

Designed for exchange/custody integrations where recipient/value data are encrypted on-chain:

- scans blocks using UFVKs (trial decryption), not plaintext address matching
- tracks notes + nullifiers (shielded “UTXO set”) per `wallet_id`
- emits deposit/spend/outgoing output events (including confirmation + reorg lifecycle)
- exposes an HTTP API for wallets, notes, events, and Orchard witnesses
- optionally publishes events to a broker (Kafka/NATS/RabbitMQ) via an outbox loop

## Requirements

- `junocashd` RPC access (recommended: run with `-txindex=1`)
- Storage backend (Postgres, RocksDB/Pebble, optional MySQL)
- Go 1.26.12+ and Rust (build/runtime uses CGO + the Rust `juno_scan` library)

## Quickstart

Build the scanner binary (builds the Rust library first):

- `make build` (outputs `bin/juno-scan`)

Run with Postgres:

- `bin/juno-scan -rpc-url http://127.0.0.1:8232 -rpc-user <user> -rpc-pass <pass> -db-dsn <postgres-dsn> -ua-hrp <j|jregtest>`

Register wallets (UFVKs) before scanning if you need full history:

```sh
curl -sS -X POST http://127.0.0.1:8080/v1/wallets \
  -H 'content-type: application/json' \
  -d '{"wallet_id":"exchange-hot-001","ufvk":"<ufvk>"}'
```

Wallets added after the scanner has already advanced past a height are only detected going forward until you backfill them.
`wallet_id` and UFVK form an immutable one-to-one identity. Reusing a UFVK under another ID, changing an ID's UFVK, or increasing a stored birthday is rejected. An earlier birthday is allowed and safely resets backfill progress. Wallet and backfill responses expose `ufvk_fingerprint` as SHA-256 of the trimmed UFVK (64 lowercase hex characters).
To backfill a wallet in an existing database, call:

```sh
curl -sS -X POST http://127.0.0.1:8080/v1/wallets/exchange-hot-001/backfill \
  -H 'content-type: application/json' \
  -d '{"from_height":0,"batch_size":10000}'
```

The response includes `next_height`; repeat calls starting from `next_height` until you reach the scanned tip (or omit `to_height` to default to the current scanned tip). You can also restart from a fresh database to rescan everything.

Fetch events / notes:

```sh
curl -sS "http://127.0.0.1:8080/v1/wallets/exchange-hot-001/events"
curl -sS "http://127.0.0.1:8080/v1/wallets/exchange-hot-001/notes"           # unspent only (default)
curl -sS "http://127.0.0.1:8080/v1/wallets/exchange-hot-001/notes?spent=true" # include spent
curl -sS "http://127.0.0.1:8080/v1/wallets/exchange-hot-001/notes?min_value_zat=50000&limit=500" # filter + page size
curl -sS "http://127.0.0.1:8080/v1/wallets/exchange-hot-001/notes/summary?min_confirmations=100&min_note_zat=100001&max_notes=100000"
curl -sS -X POST "http://127.0.0.1:8080/v1/wallets/exchange-hot-001/notes/status" \
  -H 'content-type: application/json' \
  -d '{"note_ids":["<64-lowercase-hex-txid>:0"]}'
```

Note: when a note’s nullifier is observed in the node mempool, the note will include `pending_spent_txid` / `pending_spent_at` and (when known) `pending_spent_expiry_height`.
Pending spends are *sticky*: if a spend disappears from the mempool before it is mined, the note remains pending until the spend is mined or the chain height passes a known `pending_spent_expiry_height`. A pending spend with no known expiry remains reserved indefinitely rather than being reported as spendable.
The notes endpoint returns incoming notes plus mined outgoing notes recovered via OVK. Each note object includes `direction` (`incoming` or `outgoing`) and `memo_hex`; when no memo is stored it is returned as `null`. Outgoing notes include `ovk_scope` / `recipient_scope` when available, and `spent` filtering applies only to incoming notes.
When additional pages exist, the notes response includes `next_cursor`; pass it back as `cursor` to continue.

The note-summary endpoint returns one atomic store aggregate for incoming unspent notes. Buckets are mutually exclusive in this order: pending spend, immature, witness unavailable, below the requested minimum, then spendable. It returns `422` instead of truncating when the inventory exceeds `max_notes`.
RocksDB schema v5 builds a transactionally maintained wallet-unspent index during migration. The one-time v4 upgrade scans existing notes and fails closed on inconsistent note indexes; normal summary requests examine at most `max_notes + 1` unspent candidates rather than lifetime spent history.

The private note-status endpoint reconciles 1–200 source note IDs without scanning wallet history. A source note ID is the creating transaction ID and Orchard action index from an incoming `/notes` item, formatted exactly as `<64 lowercase hex txid>:<uint32 decimal>` with no leading zeroes. The request is strict JSON: unknown fields, duplicates, non-canonical IDs, trailing JSON, and bodies over 32 KiB are rejected.

Example response:

```json
{
  "wallet_id": "exchange-hot-001",
  "event_epoch": "<64 lowercase hex>",
  "as_of_scanner_height": 12345,
  "as_of_scanner_hash": "<block hash>",
  "statuses": [
    {
      "note_id": "<source txid>:0",
      "state": "pending",
      "source_height": 12000,
      "value_zat": 500000,
      "pending_spent_txid": "<spending txid>",
      "pending_spent_at": "2026-07-22T12:00:00Z",
      "pending_spent_expiry_height": 12360
    }
  ]
}
```

Results preserve request order. `unknown` contains only `note_id` and `state` and must be treated as fail-closed, never as spendable. `unspent` adds `source_height` and `value_zat`. `pending` also identifies the observed mempool spend and its first-seen time, plus expiry height when known. `spent` identifies the mined spending transaction and height, plus `spent_confirmed_height` once confirmed. Pending marks are sticky until the spend mines or the scanner advances past its known expiry; after expiry without mining the note becomes `unspent` again.

Use this endpoint after a builder/broadcaster timeout or service restart to reconcile local note reservations. Keep `pending` and `unknown` notes reserved, finalize `spent` notes as consumed, and release an `unspent` reservation only after your own broadcast/expiry policy says the attempt is abandoned. Each response is one storage snapshot bound to both `event_epoch` and the scanner tip. The endpoint returns `503` until a complete pending-spend refresh has succeeded for that exact epoch and tip. Retry the complete idempotent request on HTTP `409`; treat `503` as unavailable and do not change reservations. Keep this endpoint on the private service network and enable bearer authentication (preferably behind mTLS) in production.

Every health and event-page response includes `event_epoch`, exactly 64 lowercase hexadecimal characters. Bind persisted event cursors to this value. It rotates once on every scanner process start and after a destructive event-journal reset or repair. Discard old cursors and restart consumption whenever it changes.
The events API rejects a cursor above the wallet's durable event maximum with HTTP `409`; verify `event_epoch` and reset the cursor.
Health reports `pending_spends_ready`; it is `true` only after a successful pending-spend refresh for the exact current `event_epoch` and scanned tip. Keep the gateway unavailable while it is `false`. Health also reports `confirmations`; gateways should fail readiness when it differs from their configured default.

If you configured `-api-bearer-token`, include `-H 'Authorization: Bearer <token>'` in all requests.

## Configuration

All configuration can be provided via flags or environment variables.
Durations use Go’s `time.ParseDuration` format (e.g. `500ms`, `2s`, `1m`).

| Flag | Env var | Default | Notes |
| --- | --- | --- | --- |
| `-listen` | `JUNO_SCAN_LISTEN` | `127.0.0.1:8080` | HTTP listen address |
| `-api-bearer-token` | `JUNO_SCAN_API_BEARER_TOKEN` | _(empty)_ | Optional bearer token required for all HTTP API requests (`Authorization: Bearer ...`). Not recommended as primary auth; prefer a private connection between services with mTLS at the proxy/load balancer. |
| `-rpc-url` | `JUNO_SCAN_RPC_URL` | `http://127.0.0.1:8232` | `junocashd` RPC URL |
| `-rpc-user` | `JUNO_SCAN_RPC_USER` | _(empty)_ | `junocashd` RPC username |
| `-rpc-pass` | `JUNO_SCAN_RPC_PASS` | _(empty)_ | `junocashd` RPC password |
| `-ua-hrp` | `JUNO_SCAN_UA_HRP` | `j` | Unified Address HRP (`j`, `jtest`, `jregtest`, …) |
| `-network` | `JUNO_SCAN_NETWORK` or `JUNO_NETWORK` | `auto` | `mainnet`, `testnet`, or `regtest`; derives the UA HRP when it is omitted and fails on explicit mismatch |
| `-poll-interval` | `JUNO_SCAN_POLL_INTERVAL` | `2s` | Used when ZMQ is not enabled |
| `-zmq-hashblock` | `JUNO_SCAN_ZMQ_HASHBLOCK` | _(empty)_ | `tcp://host:port` to receive `hashblock` notifications |
| `-confirmations` | `JUNO_SCAN_CONFIRMATIONS` | `100` | Confirmations required for `*Confirmed` events |
| `-max-ready-lag` | `JUNO_SCAN_MAX_READY_LAG` | `2` | Maximum node-to-scanner block lag reported as ready |
| `-shard-cache-enabled` | `JUNO_SCAN_SHARD_CACHE_ENABLED` | `true` | Enable versioned 4,096-leaf Orchard shard-root cache backfill |
| `-shard-cache-batch` | `JUNO_SCAN_SHARD_CACHE_BATCH` | `1` | Maximum roots computed per background pass (1-64) |
| `-shard-cache-poll` | `JUNO_SCAN_SHARD_CACHE_POLL` | `5s` | Background cache poll interval |
| `-shard-cache-yield` | `JUNO_SCAN_SHARD_CACHE_YIELD` | `25ms` | Yield between root computations |
| `-witness-mode` | `JUNO_SCAN_WITNESS_MODE` | `auto` | `auto`, `shard`, `subtree`, or `legacy`; forced modes are intended for verification and rollback |
| `-db-driver` | `JUNO_SCAN_DB_DRIVER` | `postgres` | `postgres`, `rocksdb`, `mysql` |
| `-db-dsn` | `JUNO_SCAN_DB_DSN` | _(empty)_ | DSN for Postgres/MySQL (preferred over `-db-url`) |
| `-db-url` | `JUNO_SCAN_DB_URL` | `postgres://localhost:5432/junoscan?sslmode=disable` | Deprecated alias for `-db-dsn` |
| `-db-schema` | `JUNO_SCAN_DB_SCHEMA` | _(empty)_ | Postgres schema; sets `search_path` (optional) |
| `-db-path` | `JUNO_SCAN_DB_PATH` | _(empty)_ | Required when `-db-driver=rocksdb` |
| `-broker-driver` | `JUNO_SCAN_BROKER_DRIVER` | `none` | `none`, `kafka`, `nats`, `rabbitmq` |
| `-broker-url` | `JUNO_SCAN_BROKER_URL` | _(empty)_ | Required when `-broker-driver != none` |
| `-broker-topic` | `JUNO_SCAN_BROKER_TOPIC` | `juno.scan.events` | Kafka topic / NATS subject / RabbitMQ queue |
| `-broker-poll-interval` | `JUNO_SCAN_BROKER_POLL_INTERVAL` | `500ms` | Outbox polling interval |
| `-broker-batch-size` | `JUNO_SCAN_BROKER_BATCH_SIZE` | `1000` | Outbox max events per batch (max 5000) |

## Block notifications (ZMQ)

By default `juno-scan` polls `junocashd` for new blocks using `-poll-interval`.

To reduce scan latency, you can configure `junocashd` to publish ZMQ block notifications and point `juno-scan` at it:

- `junocashd -zmqpubhashblock=tcp://0.0.0.0:28332 ...`
- `bin/juno-scan -zmq-hashblock tcp://127.0.0.1:28332 ...`

When `-zmq-hashblock` is set, `juno-scan` triggers scans from `hashblock` notifications.

## Storage adapters

### Postgres (default)

- Driver: `postgres` (built-in)
- Configure with `-db-dsn` and optional `-db-schema`.
- On startup, `juno-scan` runs migrations automatically.

Example:

- `bin/juno-scan -db-driver postgres -db-dsn "postgres://user:pass@127.0.0.1:5432/junoscan?sslmode=disable" ...`

### Embedded RocksDB (Pebble)

- Driver: `rocksdb` (built-in, backed by Pebble)
- Configure with `-db-path` (a directory path)

Example:

- `bin/juno-scan -db-driver rocksdb -db-path ./data/juno-scan.db ...`

### MySQL

MySQL support is behind build tags.

Build:

- `go build -tags=mysql -o bin/juno-scan ./cmd/juno-scan`

Run:

- `bin/juno-scan -db-driver mysql -db-dsn "<mysql-dsn>" ...`

## Broker publishing (optional)

`juno-scan` can publish wallet events to a broker using an outbox loop:

- events are always written to storage first
- the publisher advances a per-wallet cursor only after successful publish
- delivery is at-least-once (consumers should handle duplicates)

### Broker drivers

Broker drivers are behind build tags; if you enable a driver without building it in, startup fails with a clear error.

Build examples:

- Kafka: `go build -tags=kafka -o bin/juno-scan ./cmd/juno-scan`
- NATS: `go build -tags=nats -o bin/juno-scan ./cmd/juno-scan`
- RabbitMQ: `go build -tags=rabbitmq -o bin/juno-scan ./cmd/juno-scan`
- Multiple: `go build -tags='kafka,nats,rabbitmq,mysql' -o bin/juno-scan ./cmd/juno-scan`

URL formats:

- Kafka: `-broker-url "127.0.0.1:9092,127.0.0.1:9093"` (comma-separated brokers)
- NATS: `-broker-url "nats://127.0.0.1:4222"`
- RabbitMQ: `-broker-url "amqp://user:pass@127.0.0.1:5672/"`

Published message format:

```json
{
  "version": "v1",
  "kind": "DepositConfirmed",
  "wallet_id": "exchange-hot-001",
  "height": 123,
  "payload": { "...": "..." }
}
```

The broker message key is derived from `payload.txid` when present (falls back to `wallet_id`).

## HTTP API

- `GET /v1/health` → scanner status + scanned tip (if any)
- `GET /v1/wallets` → list wallets
- `POST /v1/wallets` → upsert wallet `{wallet_id, ufvk}`
- `GET /v1/wallets/{wallet_id}/events?cursor=<id>&limit=<n>[&block_height=<h>][&kind=<k>][&txid=<txid>]` → wallet event stream (default limit: 100, max: 1000)
- `GET /v1/wallets/{wallet_id}/addresses/{address}/balance?min_confirmations=<n>` → address balance under that registered UFVK (`0` includes every mined unspent note)
- `POST /v1/wallets/{wallet_id}/backfill` → backfill wallet history (incremental)
- `GET /v1/wallets/{wallet_id}/notes[?spent=true][&direction=incoming|outgoing|all][&min_value_zat=<zat>][&limit=<n>][&cursor=<c>]` → paged incoming/outgoing note list (default direction: `all`; mined outgoing only; incoming notes are unspent-only by default; limit: 1000, max: 1000)
- `GET /v1/wallets/{wallet_id}/notes/summary[?min_confirmations=<n>][&min_note_zat=<zat>][&max_notes=<n>]` → atomic aggregate note liquidity bound to `as_of_scanner_height` and `as_of_scanner_hash` (default max: 100000; maximum: 1000000; no partial result)
- `POST /v1/wallets/{wallet_id}/notes/status` → strict, ordered batch reconciliation for 1–200 canonical source note IDs (`unknown`, `unspent`, `pending`, or `spent`)
- `POST /v1/orchard/witness` → compute Orchard witnesses for commitment positions

HTTP API authentication (optional):

- If `-api-bearer-token` is set, clients must send `Authorization: Bearer <token>` on all requests. This is a convenience mechanism for internal service-to-service auth; prefer a private network and mTLS on the proxy/load balancer.

HTTP API stability:

- Endpoints are versioned under `/v1`. Breaking changes must be introduced under a new path version.
- OpenAPI: `api/openapi.yaml`
- Error responses are currently `text/plain` via `http.Error` (status code + message). Treat non-2xx as failure; do not parse error bodies as JSON.

`/v1/orchard/witness` request:

```json
{
  "anchor_height": 123,
  "positions": [0, 5, 10]
}
```

If `anchor_height` is omitted, the current scanned tip height is used.
Witness reads verify the canonical anchor before and after computation; retry HTTP `409` responses after a reorg.

## Events

Events are available via `GET /v1/wallets/{wallet_id}/events` (and optionally via the broker outbox).
Payload shapes are documented in `docs/events.md`.

Deposit lifecycle:

- `DepositEvent`: a note was detected in a scanned block.
- `DepositConfirmed`: the note reached the configured confirmation threshold.
- `DepositOrphaned`: the original block was orphaned due to a reorg.
- `DepositUnconfirmed`: a previously-confirmed deposit fell below the confirmation threshold after rollback.

Deposit payloads always include `origin: "external"`. If a transaction spends any note owned by any registered UFVK, all incoming notes from that transaction are retained for balances but are ineligible for every `Deposit*` lifecycle event. This covers withdrawal change and transfers between exchange wallets. The gateway must separately require an exact match to an allocated customer address.

Spend lifecycle:

- `SpendEvent`
- `SpendConfirmed`
- `SpendOrphaned`
- `SpendUnconfirmed`

Outgoing output lifecycle:

- `OutgoingOutputEvent` (mempool or mined)
- `OutgoingOutputConfirmed`
- `OutgoingOutputOrphaned`
- `OutgoingOutputUnconfirmed`
- `OutgoingOutputExpired`

The confirmation threshold defaults to `100` and can be configured via `-confirmations` / `JUNO_SCAN_CONFIRMATIONS`.

Debug/audit querying:

- `block_height` filters `GET /v1/wallets/{wallet_id}/events` to events emitted at a specific height. This is not recommended for normal consumption because chain reorgs can change event heights; prefer cursor-based consumption and handle `*Orphaned` / `*Unconfirmed`.
- `kind` filters to one or more event kinds (repeat `kind=` or pass a comma-separated list).
- `txid` filters to events where `payload.txid` matches the given txid.

## Development

Prereqs:

- Go 1.26.12+
- Rust (for `rust/scan`)
- Docker (for `make test-docker`)

Commands:

- Unit tests: `make test-unit`
- Full local suite (Rust + unit + integration + e2e): `make test`
- Docker suite (regtest + DBs + brokers): `make test-docker`
