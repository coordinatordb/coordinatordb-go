<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/coordinatordb/coordinatordb/main/.github/assets/logo-dark.png">
    <source media="(prefers-color-scheme: light)" srcset="https://raw.githubusercontent.com/coordinatordb/coordinatordb/main/.github/assets/logo-light.png">
    <img alt="CoordinatorDB" src="https://raw.githubusercontent.com/coordinatordb/coordinatordb/main/.github/assets/logo-light.png" width="442">
  </picture>
</p>

<h3 align="center">
  Go Client &amp; <code>database/sql</code> Driver for CoordinatorDB
</h3>

<p align="center">
  <a href="https://github.com/coordinatordb/coordinatordb-go/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/coordinatordb/coordinatordb-go/ci.yml?style=flat-square&label=build" alt="Build Status"></a>
  <a href="https://pkg.go.dev/github.com/coordinatordb/coordinatordb-go"><img src="https://pkg.go.dev/badge/github.com/coordinatordb/coordinatordb-go.svg" alt="Go Reference"></a>
  <a href="https://coordinatordb.com/docs/clients/go"><img src="https://img.shields.io/badge/docs-coordinatordb.com-0A66C2?style=flat-square" alt="Documentation"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Elastic%202.0-0A66C2?style=flat-square" alt="Elastic License 2.0"></a>
</p>

The Go client and `database/sql` driver for CoordinatorDB. It uses only the Go standard library (Go 1.21+) and connects over CoordinatorDB's [HTTP SQL API](https://coordinatordb.com/docs/server/http-api).

## Features

- **Zero external dependencies**: built on `net/http`, `database/sql/driver`, and `crypto/tls`.
- **Typed native API and generics**: `Options`, `Auth`, `TLSOptions` (custom CA and mTLS), `RetryPolicy`, all 22 `Format*` constants, all 145 `ErrCode*` constants, and `QueryAll[T]` / `QueryOne[T]` / `CollectRows[T]` / `Null[T]` over `Querier` (`*Client`, `*Session`, `*Tx`).
- **O(1)-memory streaming**: lazy TSV row streaming (`tsv_with_column_names_and_types`), streaming `PrepareBatch` over `io.Pipe` to avoid `TOO_MANY_PARTS` on `MergeColumns` tables, and `Export` / `InsertReader` for Parquet, Arrow IPC, JSON Lines, CSV, XLSX, and other formats.
- **Stateful HTTP sessions and MVCC transactions**: `NewSession`, `BeginTx`, `Tx`, and `database/sql` `BeginTx` with `REPEATABLE READ` Snapshot Isolation, read-your-own-writes, savepoints, `BEGIN READ ONLY`, `WithTxRetries`, `USE <db>`, temporary tables, and `PREPARE`/`EXECUTE`.
- **Exact type handling**: fixed-point `Decimal` (including `Decimal(38, 10)`), `BigInt` (`Int128`–`UInt256`), `UInt64`, `UUID`, `Date`, `DateTime64` with time zones, `IPv4`/`IPv6` (`netip.Addr`), `Array(T)`, `Map(K, V)`, `Tuple(...)`, `Nested(...)`, `QBit`, `JSON`, `NaN`/`±Inf`, and lossless binary `[]byte`.
- **Standard `database/sql` driver**: compatible with `sql.Open("coordinatordb", dsn)`, `stdlib.OpenDB(opts)`, `sqlx`, `goose`, and standard connection pools.
- **Pluggable transport and shared contract**: wrap the HTTP transport via `Options.WrapTransport` or `NewHTTPTransport(opts)` for tracing, metrics, retries, or testing. The language-neutral specification lives in [`spec/CLIENT_CONTRACT.md`](spec/CLIENT_CONTRACT.md).

---

## Installation

Requires Go 1.21 or newer:

```bash
go get github.com/coordinatordb/coordinatordb-go
```

---

## Quick Start

```go
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/coordinatordb/coordinatordb-go"
)

type KindSummary struct {
	Kind  string                `cdb:"kind"`
	Rows  uint64                `cdb:"rows"`
	Total coordinatordb.Decimal `cdb:"total"`
}

func main() {
	ctx := context.Background()

	client, err := coordinatordb.Open(&coordinatordb.Options{
		Addr:           "127.0.0.1:24702",
		Database:       "default",
		Auth:           coordinatordb.Auth{Username: "analyst", Password: "secret"},
		ConnectTimeout: 5 * time.Second,
		QueryTimeout:   30 * time.Second,
	})
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	ping, err := client.Ping(ctx)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("Connected to %s (%s in %v)\n", ping.Endpoint, ping.Message, ping.Latency)

	err = client.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS events (
			id UInt64,
			kind String,
			amount Decimal(12, 2)
		) ORDER BY (kind, id)
	`)
	if err != nil {
		log.Fatal(err)
	}

	// Stream 10,000 rows in O(1) memory
	batch, err := client.PrepareBatch(ctx,
		"INSERT INTO events (id, kind, amount)",
		coordinatordb.WithBatchSize(5_000),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer batch.Abort()

	for i := uint64(1); i <= 10_000; i++ {
		if err := batch.Append(i, "purchase", coordinatordb.MustDecimal("19.99")); err != nil {
			log.Fatal(err)
		}
	}
	if err := batch.Send(); err != nil {
		log.Fatal(err)
	}

	// Query with HTTP bind parameters and read-only enforcement
	summaries, err := coordinatordb.QueryAll[KindSummary](ctx, client,
		`SELECT kind, count() AS rows, sum(amount) AS total
		 FROM events
		 WHERE amount >= {min:Decimal(12, 2)}
		 GROUP BY kind
		 ORDER BY kind`,
		coordinatordb.WithParam("min", coordinatordb.MustDecimal("10.00")),
		coordinatordb.WithReadOnly(),
	)
	if err != nil {
		log.Fatal(err)
	}
	for _, s := range summaries {
		fmt.Printf("%s: %d rows, total=%s\n", s.Kind, s.Rows, s.Total)
	}
}
```

---

## Export and Import

```go
// Export directly to any io.Writer
_, err := client.Export(
	ctx,
	"SELECT * FROM events ORDER BY id",
	coordinatordb.FormatParquet,
	outFile,
	coordinatordb.WithReadOnly(),
)

// Stream any io.Reader directly into a table
err = client.InsertReader(
	ctx,
	"INSERT INTO events",
	coordinatordb.FormatJSONLines,
	jsonlFile,
)
```

## Sessions and Transactions

```go
// Interactive MVCC transaction with savepoints and conflict retries
err := client.Tx(ctx, func(tx *coordinatordb.Tx) error {
	if err := tx.Exec("INSERT INTO events VALUES (?, ?, ?)", 1, "purchase", coordinatordb.MustDecimal("49.50")); err != nil {
		return err
	}
	cnt, err := coordinatordb.QueryOne[uint64](ctx, tx, "SELECT count() FROM events")
	if err != nil {
		return err
	}
	if err := tx.Savepoint("sp1"); err != nil {
		return err
	}
	if err := tx.Exec("INSERT INTO audit_log VALUES (?, ?)", cnt, "created"); err != nil {
		return err
	}
	return tx.ReleaseSavepoint("sp1")
}, coordinatordb.WithTxRetries(3))

// Stateful session for USE <db>, TEMP TABLE, SET, and PREPARE / EXECUTE
sess, err := client.NewSession(coordinatordb.WithSessionTimeout(60 * time.Second))
if err != nil {
	log.Fatal(err)
}
defer sess.Close(ctx)
```

## Error Handling

```go
var cdbErr *coordinatordb.Error
if errors.Is(err, coordinatordb.ErrCodeTooManyParts) {
	// Match numeric error codes via errors.Is
}
if errors.As(err, &cdbErr) && cdbErr.IsRetryable() {
	log.Printf("retryable error [%d %s]: %s", cdbErr.Code, cdbErr.Name, cdbErr.Message)
}
```

## Standard `database/sql` Driver

Importing `coordinatordb` or `coordinatordb/stdlib` registers the `"coordinatordb"` SQL driver:

```go
import (
	"database/sql"
	"github.com/coordinatordb/coordinatordb-go"
	"github.com/coordinatordb/coordinatordb-go/stdlib"
)

// Open with typed Options
db, err := stdlib.OpenDB(&coordinatordb.Options{
	Addr:     "127.0.0.1:24702",
	Database: "analytics",
	Auth:     coordinatordb.Auth{Username: "analyst", Password: "secret"},
})

// Or open with a DSN
db, err := sql.Open("coordinatordb", "coordinatordb://analyst:secret@127.0.0.1:24702/analytics")

rows, err := db.QueryContext(ctx,
	"SELECT id, amount FROM events WHERE amount >= {min:Decimal(12, 2)}",
	sql.Named("min", coordinatordb.MustDecimal("10.00")),
)
```

---

## DSN and Connection Options

```text
coordinatordb://[user[:password]@]host1[:port1][,host2[:port2],...][/database][?key=value&...]
http://[user[:password]@]host1[:port1][,host2[:port2],...][/database][?key=value&...]
https://[user[:password]@]host1[:port1][,host2[:port2],...][/database][?key=value&...]
coordinatordb+http://...
coordinatordb+https://...
```

| Option | DSN Parameter | Default | Description |
| --- | --- | --- | --- |
| `Addr` / `Addrs` | `host[:port][,host2[:port2]]` | `127.0.0.1:24702` | Single endpoint or comma-separated cluster failover endpoints. |
| `Database` | `/database`, `database`, `db` | `default` | Target database. |
| `Auth.Username` | `user`, `username` | *(empty)* | HTTP Basic Auth username (`users.xml`). |
| `Auth.Password` | `password` | *(empty)* | HTTP Basic Auth password. |
| `TLS.Enabled` | `ssl`, `tls` | `false` (`true` for `https://`) | Enable HTTPS (defaults to port `443`). |
| `TLS.CAFile` / `TLS.CAPEM` | `ssl_ca`, `sslCa`, `tls_ca` | *(system roots)* | Custom PEM CA bundle. |
| `TLS.ClientCertFile` / `TLS.ClientKeyFile` | `ssl_cert`, `ssl_key` | *(none)* | Client certificate and private key PEM files for mTLS. |
| `TLS.InsecureSkipVerify` | `ssl_verify=false` | `false` | Disable TLS certificate verification (development only). |
| `ConnectTimeout` | `connect_timeout` | `10s` | TCP dial and TLS handshake timeout (Go duration or ms). |
| `QueryTimeout` | `query_timeout`, `socket_timeout` | `0` *(unlimited)* | Default per-query timeout (Go duration or ms). |
| `SessionTimeout` | `session_timeout` | `60s` | Idle timeout for stateful HTTP sessions (Go duration or seconds). |
| `ReadOnly` | `read_only` | `false` | Send queries via HTTP `GET` (`403 READ_ONLY` on writes) and `BEGIN READ ONLY`. |
| `PathPrefix` | `path_prefix` | *(empty)* | Reverse-proxy URL prefix (for example `/coordinatordb`). |
| `ClientName` | `client_name` | `coordinatordb-go/<version>` | `User-Agent` recorded in `system.client_connections`. |
| `Headers` | — | *(none)* | Extra static HTTP headers sent on every request. |
| `Retry` | — | *(disabled)* | Optional `RetryPolicy` for safe read-only `GET` queries and `Ping`. |
| `Transport` / `WrapTransport` | — | HTTP/1.1 pool | Custom or wrapped `Transport` (use `NewHTTPTransport(opts)` to wrap default). |

---

## Type Mapping

| CoordinatorDB Type | Go Type |
| --- | --- |
| `Bool` | `bool` |
| `Int8`, `Int16`, `Int32`, `Int64` | `int8`, `int16`, `int32`, `int64` |
| `UInt8`, `UInt16`, `UInt32`, `UInt64` | `uint8`, `uint16`, `uint32`, `uint64` |
| `Int128`, `UInt128`, `Int256`, `UInt256` | `coordinatordb.BigInt` or `*big.Int` |
| `Float16`, `BFloat16`, `Float32`, `Float64` | `float32` / `float64` (preserves `NaN`, `±Inf`) |
| `Decimal(P, S)` | `coordinatordb.Decimal` |
| `String`, `FixedString(N)` | `string` or `[]byte` (lossless binary bytes) |
| `Nullable(T)` | `coordinatordb.Null[T]`, `*T`, or `sql.Null*` |
| `Date`, `Date32` | `coordinatordb.Date` or `time.Time` |
| `DateTime`, `DateTime64(P[, tz])` | `time.Time` |
| `UUID` | `coordinatordb.UUID` or `string` |
| `IPv4`, `IPv6` | `netip.Addr` or `string` |
| `Array(T)`, `QBit(E, D)` | `[]T` (for example `[]float32`, `[]string`, `[]int64`) |
| `Map(K, V)` | `map[K]V` |
| `Tuple(...)`, `Nested(...)` | Go struct or `[]any` |
| `JSON` | `json.RawMessage`, `string`, `map[string]any`, or Go struct |

---

## Development and Testing

```bash
# Run unit tests (and live integration tests if coordinator-db is present)
go test -race -v ./...

# Run live integration tests against a specific coordinator-db binary
COORDINATORDB_BINARY=/path/to/coordinator-db go test -race -v ./...

# Run live integration tests against a running CoordinatorDB HTTP server
COORDINATORDB_HTTP_URL=http://127.0.0.1:24702 go test -race -v ./...

# Verify spec generation and cross-SDK synchronization
python3 spec/generate.py --check
python3 spec/generate.py --check-sync
```

---

## Links and License

- **Database Repository**: [github.com/coordinatordb/coordinatordb](https://github.com/coordinatordb/coordinatordb)
- **Documentation**: [coordinatordb.com/docs/clients/go](https://coordinatordb.com/docs/clients/go)
- **HTTP SQL API**: [coordinatordb.com/docs/server/http-api](https://coordinatordb.com/docs/server/http-api)
- **JavaScript / TypeScript Client**: [github.com/coordinatordb/coordinatordb-js](https://github.com/coordinatordb/coordinatordb-js)
- **Rust Client**: [github.com/coordinatordb/coordinatordb-rs](https://github.com/coordinatordb/coordinatordb-rs)
- **JDBC Driver**: [github.com/coordinatordb/coordinatordb-jdbc](https://github.com/coordinatordb/coordinatordb-jdbc)
- **Helm Charts**: [github.com/coordinatordb/coordinatordb-helm](https://github.com/coordinatordb/coordinatordb-helm)
- **Homebrew Tap**: [github.com/coordinatordb/homebrew-tap](https://github.com/coordinatordb/homebrew-tap)
- **Agent Skills**: [github.com/coordinatordb/agent-skills](https://github.com/coordinatordb/agent-skills)
- **License**: [Elastic License 2.0 (ELv2)](LICENSE)
