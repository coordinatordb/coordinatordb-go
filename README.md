<img align="right" width="145" alt="CoordinatorDB Go Gopher" src=".github/assets/gopher-coordinatordb.png">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/coordinatordb/coordinatordb/main/.github/assets/logo-dark.png">
  <source media="(prefers-color-scheme: light)" srcset="https://raw.githubusercontent.com/coordinatordb/coordinatordb/main/.github/assets/logo-light.png">
  <img alt="CoordinatorDB" src="https://raw.githubusercontent.com/coordinatordb/coordinatordb/main/.github/assets/logo-light.png" width="380">
</picture>

### Official Zero-Dependency Go Client &amp; `database/sql` Driver for CoordinatorDB

<p>
  <a href="https://github.com/coordinatordb/coordinatordb-go/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/coordinatordb/coordinatordb-go/ci.yml?style=flat-square&label=build" alt="Build Status"></a>
  <a href="https://pkg.go.dev/github.com/coordinatordb/coordinatordb-go"><img src="https://pkg.go.dev/badge/github.com/coordinatordb/coordinatordb-go.svg" alt="Go Reference"></a>
  <a href="https://coordinatordb.com"><img src="https://img.shields.io/badge/docs-coordinatordb.com-0A66C2?style=flat-square" alt="Documentation"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Elastic%202.0-0A66C2?style=flat-square" alt="Elastic License 2.0"></a>
</p>

Official **Go client** and **`database/sql` driver** for **CoordinatorDB**, built with **zero external dependencies** and designed for first-class IDE autocomplete (`GoLand`, `VS Code + gopls`, `Cursor`) on **Go 1.21+**.

<br clear="right" />

## Highlights

- **Zero runtime dependencies** — pure Go standard library (`net/http`, `database/sql/driver`, `crypto/tls`). Clean `go.mod`, fast builds, no transitive dependency bloat.
- **IDE-first strongly-typed API** — typed `Options`, `Auth`, `TLSOptions` (with mTLS), `RetryPolicy`, `With...` query/batch/session/tx options, `Format*` constants (all 22 CoordinatorDB formats), `ErrCode*` constants with `.Name()` & `.Category()`, and Go Generics (`QueryAll[T]`, `QueryOne[T]`, `CollectRows[T]`, `Null[T]`) over `Querier` (`*Client`, `*Session`, `*Tx`).
- **O(1)-memory streaming reads & batch writes** — lazy zero-copy TSV streaming over `bufio.Reader` (`tsv_with_column_names_and_types`), streaming `PrepareBatch` over `io.Pipe` to avoid `TOO_MANY_PARTS` on `MergeColumns` tables, and direct `Export` / `InsertReader` for Parquet, Arrow IPC, JSON Lines, CSV, XLSX, and more.
- **Stateful HTTP sessions & interactive ACID transactions** — full server-side `session_id` support (`NewSession`, `BeginTx`, `Tx`, `database/sql` `BeginTx`) with MVCC Snapshot Isolation (`REPEATABLE READ`), read-your-own-writes, `SAVEPOINT`, `BEGIN READ ONLY`, `USE <db>`, `TEMP TABLE`, and `PREPARE`/`EXECUTE`.
- **Full CoordinatorDB type fidelity** — exact `Decimal` (including `Decimal(38, 10)`), `BigInt` (`Int128`–`UInt256`), `UInt64` up to `math.MaxUint64`, `UUID`, `Date`, `DateTime64` with time zones, `IPv4`/`IPv6` (`netip.Addr`), `Array(T)` (including `[]float32` HNSW embeddings), `Map(K, V)`, `Tuple(...)`, `JSON` (struct or `map[string]any`), `NaN`/`±Inf`, and lossless binary `[]byte`.
- **Standard `database/sql` driver included** — works seamlessly with `sql.Open("coordinatordb", dsn)`, `coordinatordb.OpenDB(opts)`, `stdlib.OpenDB(opts)`, `sqlx`, `goose`, and connection pooling.
- **Extensible `Transport` layer & shared client contract** — wrap the built-in HTTP transport via `Options.WrapTransport` or `NewHTTPTransport(opts)` for OpenTelemetry tracing, metrics, retries (`RetryPolicy`), or mocks. Language-neutral SDK contract & conformance vectors live in [`spec/CLIENT_CONTRACT.md`](spec/CLIENT_CONTRACT.md).

---

## Install

Requires **Go 1.21+**:

```bash
go get github.com/coordinatordb/coordinatordb-go
```

---

## Quick Start (Native Client)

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

	if err := client.Ping(ctx); err != nil {
		log.Fatal(err)
	}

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

	// Stream 10,000 rows in O(1) client memory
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

	// Generic typed query with native HTTP bind parameters and read-only enforcement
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

## Streaming Export & Import (Parquet, Arrow, JSON Lines, CSV, XLSX)

```go
// Export directly to any io.Writer (file, HTTP response, S3 uploader)
_, err := client.Export(
	ctx,
	"SELECT * FROM events ORDER BY id",
	coordinatordb.FormatParquet,
	outFile,
	coordinatordb.WithReadOnly(),
)

// Stream any io.Reader directly into CoordinatorDB
err = client.InsertReader(
	ctx,
	"INSERT INTO events",
	coordinatordb.FormatJSONLines,
	jsonlFile,
)
```

## Stateful HTTP Sessions & Interactive ACID Transactions

```go
// Interactive MVCC transaction with read-your-own-writes and savepoints
err := client.Tx(ctx, func(tx *coordinatordb.Tx) error {
	if err := tx.Exec("INSERT INTO events VALUES (?, ?, ?)", 1, "purchase", coordinatordb.MustDecimal("49.50")); err != nil {
		return err
	}
	// Read uncommitted writes inside the same transaction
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
})

// Stateful session for USE <db>, TEMP TABLE, SET, and PREPARE / EXECUTE
sess, err := client.NewSession(coordinatordb.WithSessionTimeout(60 * time.Second))
if err != nil {
	log.Fatal(err)
}
defer sess.Close(ctx)
```

## Structured Engine Error Matching

```go
var cdbErr *coordinatordb.Error
if errors.Is(err, coordinatordb.ErrCodeTooManyParts) {
	// Direct matching with errors.Is on any coordinatordb.ErrCode* constant
}
if errors.As(err, &cdbErr) && cdbErr.IsRetryable() {
	log.Printf("transient error [%d %s]: %s", cdbErr.Code, cdbErr.Name, cdbErr.Message)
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

// Option 1: Typed Options (recommended for IDE autocomplete)
db, err := stdlib.OpenDB(&coordinatordb.Options{
	Addr:     "127.0.0.1:24702",
	Database: "analytics",
	Auth:     coordinatordb.Auth{Username: "analyst", Password: "secret"},
})

// Option 2: Standard sql.Open with DSN
db, err := sql.Open("coordinatordb", "coordinatordb://analyst:secret@127.0.0.1:24702/analytics")

// Supports positional '?', sql.Named("min", ...), ColumnTypes(), USE <db>, and BeginTx
rows, err := db.QueryContext(ctx,
	"SELECT id, amount FROM events WHERE amount >= {min:Decimal(12, 2)}",
	sql.Named("min", coordinatordb.MustDecimal("10.00")),
)
```

---

## DSN & Connection Options

```text
coordinatordb://[user[:password]@]host1[:port1][,host2[:port2],...][/database][?key=value&...]
http://[user[:password]@]host1[:port1][,host2[:port2],...][/database][?key=value&...]
https://[user[:password]@]host1[:port1][,host2[:port2],...][/database][?key=value&...]
```

| `Options` Field | DSN Parameter | Default | Description |
| --- | --- | --- | --- |
| `Addr` / `Addrs` | `host[:port][,host2[:port2]]` | `127.0.0.1:24702` | Single endpoint or comma-separated cluster failover endpoints (sessions pin to their creating node). |
| `Database` | `/database`, `database`, `db` | `default` | Default target database. |
| `Auth.Username` | `user`, `username` | *(empty)* | HTTP Basic Auth username (`users.xml`). |
| `Auth.Password` | `password` | *(empty)* | HTTP Basic Auth password. |
| `TLS.Enabled` | `ssl`, `tls` | `false` (`true` for `https://`) | Enable HTTPS (defaults to port `443`). |
| `TLS.CAFile` / `TLS.CAPEM` | `ssl_ca`, `sslCa`, `tls_ca` | *(system roots)* | Custom PEM CA bundle for private/self-signed proxies. |
| `TLS.ClientCertFile` / `TLS.ClientKeyFile` | `ssl_cert`, `ssl_key` | *(none)* | Optional mTLS client certificate and private key PEM files. |
| `TLS.InsecureSkipVerify` | `ssl_verify=false` | `false` | Skip TLS certificate verification (local dev only). |
| `ConnectTimeout` | `connect_timeout` | `10s` | TCP dial & TLS handshake timeout (Go duration or ms). |
| `QueryTimeout` | `query_timeout`, `socketTimeout` | `0` *(unlimited)* | Default per-query timeout (Go duration or ms). |
| `SessionTimeout` | `session_timeout`, `sessionTimeout` | `60s` | Idle timeout for stateful HTTP sessions (Go duration or seconds). |
| `ReadOnly` | `read_only` | `false` | Execute via HTTP `GET` (`403 READ_ONLY` on writes) and `BEGIN READ ONLY`. |
| `PathPrefix` | `path_prefix` | *(empty)* | URL path prefix behind a reverse proxy (e.g. `/coordinatordb`). |
| `ClientName` | `client_name` | `coordinatordb-go/<version>` | Custom `User-Agent` recorded in `system.client_connections`. |
| `Headers` | — | *(none)* | Extra static HTTP headers for reverse proxies / API gateways. |
| `Retry` | — | *(disabled)* | Optional `RetryPolicy` for safe read-only GET queries and `Ping`. |
| `Transport` / `WrapTransport` | — | HTTP/1.1 pool | Custom or wrapped `Transport` (use `NewHTTPTransport(opts)` to wrap default). |

---

## Type Mapping

| CoordinatorDB Type | Recommended Go Type |
| --- | --- |
| `Bool` | `bool` |
| `Int8` / `Int16` / `Int32` / `Int64` | `int8` / `int16` / `int32` / `int64` |
| `UInt8` / `UInt16` / `UInt32` / `UInt64` | `uint8` / `uint16` / `uint32` / `uint64` |
| `Int128`, `UInt128`, `Int256`, `UInt256` | `coordinatordb.BigInt` (or `*big.Int`) |
| `Float16`, `BFloat16`, `Float32` / `Float64` | `float32` / `float64` (preserves `NaN`, `±Inf`) |
| `Decimal(P, S)` | `coordinatordb.Decimal` (exact precision, including `Decimal(38, 10)`) |
| `String` / `FixedString(N)` | `string` or `[]byte` (lossless binary bytes) |
| `Nullable(T)` | `coordinatordb.Null[T]`, `*T`, or `sql.Null*` |
| `Date` / `Date32` | `coordinatordb.Date` (or `time.Time`) |
| `DateTime` / `DateTime64(P[, tz])` | `time.Time` |
| `UUID` | `coordinatordb.UUID` (or `string`) |
| `IPv4` / `IPv6` | `netip.Addr` (or `string`) |
| `Array(T)` | `[]T` (e.g. `[]float32` for HNSW vectors, `[]string`, `[]int64`) |
| `Map(K, V)` | `map[K]V` |
| `Tuple(...)` | Go struct or `[]any` |
| `JSON` | `json.RawMessage`, `string`, `map[string]any`, or any Go struct |

---

## Development & Testing

```bash
# Run unit tests (and live integration tests if coordinator-db is found)
go test -race -v ./...

# Run live integration tests against a specific coordinator-db binary
COORDINATORDB_BINARY=/path/to/coordinator-db go test -race -v ./...

# Run live integration tests against an already running CoordinatorDB HTTP server
COORDINATORDB_HTTP_URL=http://127.0.0.1:24702 go test -race -v ./...

# Run benchmarks
go test -bench=. -benchmem -run=^$ .
```

---

## Links & License

- **Database Repository**: [github.com/coordinatordb/coordinatordb](https://github.com/coordinatordb/coordinatordb)
- **Documentation**: [coordinatordb.com/docs](https://coordinatordb.com/docs/overview)
- **HTTP SQL API**: [coordinatordb.com/docs/server/http-api](https://coordinatordb.com/docs/server/http-api)
- **JDBC Driver**: [github.com/coordinatordb/coordinatordb-jdbc](https://github.com/coordinatordb/coordinatordb-jdbc)
- **Homebrew Tap**: [github.com/coordinatordb/homebrew-tap](https://github.com/coordinatordb/homebrew-tap)
- **Agent Skills**: [github.com/coordinatordb/agent-skills](https://github.com/coordinatordb/agent-skills)
- **License**: [Elastic License 2.0 (ELv2)](LICENSE)
