<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/coordinatordb/coordinatordb/main/.github/assets/logo-dark.png">
    <source media="(prefers-color-scheme: light)" srcset="https://raw.githubusercontent.com/coordinatordb/coordinatordb/main/.github/assets/logo-light.png">
    <img alt="CoordinatorDB" src="https://raw.githubusercontent.com/coordinatordb/coordinatordb/main/.github/assets/logo-light.png" width="442">
  </picture>
</p>

<h3 align="center">
  Go Client (v2) &amp; <code>database/sql</code> Driver for CoordinatorDB
</h3>

<p align="center">
  <a href="https://github.com/coordinatordb/coordinatordb-go/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/coordinatordb/coordinatordb-go/ci.yml?style=flat-square&label=build" alt="Build Status"></a>
  <a href="https://pkg.go.dev/github.com/coordinatordb/coordinatordb-go"><img src="https://pkg.go.dev/badge/github.com/coordinatordb/coordinatordb-go.svg" alt="Go Reference"></a>
  <a href="https://coordinatordb.com/docs/clients/go"><img src="https://img.shields.io/badge/docs-coordinatordb.com-0A66C2?style=flat-square" alt="Documentation"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Elastic%202.0-0A66C2?style=flat-square" alt="Elastic License 2.0"></a>
</p>

The official Go client and `database/sql` driver for CoordinatorDB. It uses **only the Go standard library** (Go 1.21+, zero external dependencies), features an immutable scoped client (`With*`) with short, direct methods (`Query`, `Exec`, `Insert`, `Batch`, `Export`, `Session`, `Transaction`), and connects over CoordinatorDB's [HTTP SQL API](https://coordinatordb.com/docs/server/http-api).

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

func main() {
	ctx := context.Background()

	// 1-line DSN connection (or coordinatordb.NewClient(&coordinatordb.Options{...}))
	cdb, err := coordinatordb.Connect("coordinatordb://analyst:secret@127.0.0.1:24702/app")
	if err != nil {
		log.Fatal(err)
	}
	defer cdb.Close()

	// Health check & version
	ping, err := cdb.Ping(ctx)
	if err != nil {
		log.Fatal(err)
	}
	ver, err := cdb.Version(ctx)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("Connected to CoordinatorDB %s at %s (%s in %v)\n", ver, ping.Endpoint, ping.Message, ping.Latency)

	// Execute DDL directly on Client
	_, err = cdb.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS events (
			id UInt64,
			kind String,
			amount Decimal(12, 2)
		) ORDER BY (kind, id)
	`)
	if err != nil {
		log.Fatal(err)
	}

	// Stream 10,000 rows in O(1) memory via Batch
	batch, err := cdb.Batch(ctx, "events",
		coordinatordb.WithBatchColumns("id", "kind", "amount"),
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
	insertRes, err := batch.Send()
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("Inserted %d rows in %d batches (%v)\n", insertRes.RowsSent, insertRes.Batches, insertRes.Duration)

	// Derive an immutable scoped clone sharing the exact same HTTP connection pool
	analytics := cdb.WithDatabase("app").WithReadOnly().WithTimeout(5 * time.Second)

	// Query + dynamic map rows (for typed struct scanning, see Generic Collectors below)
	res, err := analytics.Query(ctx,
		`SELECT kind, count() AS rows, sum(amount) AS total
		 FROM events
		 WHERE amount >= {min:Decimal(12, 2)}
		 GROUP BY kind
		 ORDER BY kind`,
		coordinatordb.WithParam("min", coordinatordb.MustDecimal("10.00")),
	)
	if err != nil {
		log.Fatal(err)
	}
	rows, err := res.AllMaps()
	if err != nil {
		log.Fatal(err)
	}
	for _, r := range rows {
		fmt.Printf("%v: %v rows, total=%v (node=%s, %v)\n", r["kind"], r["rows"], r["total"], res.Meta().Endpoint, res.Meta().Duration)
	}

	// Stream Parquet export directly to disk
	exp, err := analytics.Export(ctx, "SELECT * FROM events ORDER BY id", coordinatordb.FormatParquet)
	if err != nil {
		log.Fatal(err)
	}
	if _, err := exp.SaveTo("events.parquet"); err != nil {
		log.Fatal(err)
	}

	// ACID MVCC transaction with savepoints & automatic conflict retries
	err = cdb.Transaction(ctx, func(tx *coordinatordb.Tx) error {
		if _, err := tx.Exec(ctx, "INSERT INTO events VALUES (?, ?, ?)",
			coordinatordb.WithArgs(10_001, "refund", coordinatordb.MustDecimal("-19.99")),
		); err != nil {
			return err
		}
		return tx.WithSavepoint("audit", func(tx *coordinatordb.Tx) error {
			res, err := tx.Query(ctx, "SELECT count() FROM events")
			if err != nil {
				return err
			}
			cnt, err := coordinatordb.Scalar[uint64](res)
			if err != nil {
				return err
			}
			fmt.Printf("In-tx row count: %d\n", cnt)
			return nil
		})
	}, coordinatordb.WithTxRetries(3))
	if err != nil {
		log.Fatal(err)
	}

	// Stateful HTTP session (always closes via session_close=1 on return or panic)
	err = cdb.Session(ctx, func(s *coordinatordb.Session) error {
		if _, err := s.Prepare(ctx, "add_pair", "SELECT $1 + $2"); err != nil {
			return err
		}
		res, err := s.ExecutePrepared(ctx, "add_pair", 19, 23)
		if err != nil {
			return err
		}
		total, err := coordinatordb.Scalar[int64](res)
		if err != nil {
			return err
		}
		fmt.Println("prepared total =", total)
		_, err = s.Deallocate(ctx, "add_pair")
		return err
	})
	if err != nil {
		log.Fatal(err)
	}
}
```

---

## Unified `Executor` Interface (`Client`, `Session`, `Tx`)

`*Client`, `*Session`, and `*Tx` all implement the exact same 5-method `coordinatordb.Executor` interface, so repository and service code works identically across stateless requests, stateful sessions, and ACID transactions:

| Method | Return | Description |
| --- | --- | --- |
| `Query(ctx, sql, opts...)` | `*QueryResult` | O(1)-memory lazy streaming query (`Next`/`Scan`/`ScanStruct` + generic collectors `All[T]`, `One[T]`, `First[T]`, `Scalar[T]`, `Column[T]`). |
| `Exec(ctx, sql, opts...)` | `*ExecResult` | Executes DDL/DML and drains the response body so mid-stream HTTP 200 errors are always surfaced. |
| `Insert(ctx, table, data, opts...)` | `*InsertResult` | Inserts row slices (`[][]any`, `[]Struct`, `[]*Struct`, `[]map[string]any`) or raw formatted bytes/streams (`io.Reader`, `[]byte`, `string` with `WithInsertFormat`), safely quoting `table` via `QuoteIdentifier`. |
| `Batch(ctx, target, opts...)` | `*Batch` | O(1)-memory streaming chunked batch builder (`Append`, `AppendStruct`, `AppendMap`, `Flush`, `Send`, `Abort`, `RowsSent`). |
| `Export(ctx, sql, format, opts...)` | `*ExportResult` | Streams any of the 23 CoordinatorDB formats (`Read`, `Bytes`, `WriteTo`, `SaveTo`, `Meta`, `Close`). |

---

## Generic Collectors & Direct One-Liner Helpers

Use the direct package-level generic helpers over any `Executor` (`*Client`, `*Session`, or `*Tx`), or consume a streaming `*QueryResult` with `All[T]` / `One[T]` / `First[T]` / `Scalar[T]` / `Column[T]`:

```go
// Direct one-liner generic helpers over *Client, *Session, or *Tx (auto-close stream)
all, err := coordinatordb.QueryAll[Event](ctx, cdb, "SELECT id, kind, amount FROM events ORDER BY id")
one, err := coordinatordb.QueryOne[Event](ctx, cdb, "SELECT id, kind, amount FROM events WHERE id = ?", coordinatordb.WithArgs(1))
first, ok, err := coordinatordb.QueryFirst[Event](ctx, cdb, "SELECT id, kind, amount FROM events LIMIT 1")
cnt, err := coordinatordb.QueryScalar[uint64](ctx, cdb, "SELECT count() FROM events")
kinds, err := coordinatordb.QueryColumn[string](ctx, cdb, "SELECT id, kind FROM events ORDER BY id", "kind")

// Or obtain *QueryResult directly for streaming iteration, ResponseMeta, and collectors
res, err := cdb.Query(ctx, "SELECT id, kind, amount FROM events ORDER BY id", coordinatordb.WithQueryID("req-42"))
all2, err := coordinatordb.All[Event](res)               // []Event
meta := res.Meta()                                       // Endpoint, Duration, HTTPStatus, InTransaction, QueryID

// Dynamic map collectors
maps, err := res.AllMaps()
row, err := res.OneMap()
row, ok, err := res.FirstMap()
val, err := res.Scalar()
```

## Safe Composable SQL Builder

Compose dynamic table/column identifiers, optional `WHERE` clauses, and `IN (...)` lists safely with zero string concatenation or SQL injection risk, then pass `.SQL()` directly to any `Executor` (`*Client`, `*Session`, `*Tx`) or `QueryAll[T]` helper:

```go
// Dynamic qualified identifiers (escapes both '\' and '"')
tbl, err := coordinatordb.SQLIdent("analytics", "events")

// Type-safe IN (...) lists and quote/comment-aware '?' substitution
ids, err := coordinatordb.SQLListSlice([]uint64{10, 20, 30})
idCond, err := coordinatordb.SQL("id IN (?)", ids)
kindCond, err := coordinatordb.SQL("kind = ?", "purchase")

// Optional conditions: SQLEmpty() is skipped; SQLAnd/SQLOr wrap multi-clauses in (...)
orCond := coordinatordb.SQLOr(
	coordinatordb.SQLRaw("priority = 1"),
	coordinatordb.SQLRaw("escalated = true"),
)

// Fluent deferred-error builder (first error wins on Build() / SQL())
query, err := coordinatordb.NewSQLBuilder().
	Write("SELECT id, kind, amount FROM ? ", tbl).
	WriteWhere(idCond, kindCond, orCond, coordinatordb.SQLEmpty()).
	Write(" ORDER BY ").WriteIdent("id").
	Write(" LIMIT ?", 100).
	SQL()
if err != nil {
	return err
}

rows, err := coordinatordb.QueryAll[Event](ctx, cdb, query, coordinatordb.WithReadOnly())
```

- **`SQLFragment` helpers**: `SQL(tmpl, args...)`, `SQLIdent(parts...)`, `SQLValue(v)`, `SQLList(vals...)`, `SQLListSlice(slice)`, `SQLJoin(sep, parts...)`, `SQLAnd(conds...)`, `SQLOr(conds...)`, `SQLWhere(conds...)`, `SQLRaw(raw)`, `SQLEmpty()`, plus `FormatLiteral(v)` and `QuoteIdentifier(name)`.
- **`SQLBuilder`**: `NewSQLBuilder()` with `Write`, `WriteFragment`, `WriteRaw`, `WriteIdent`, `WriteValue`, `WriteList`, `WriteWhere`, `Err`, `Build`, and `SQL`.

## Immutable Scoped Clones (`With*`), Per-Query Settings, Compression & Correlation IDs

Derive lightweight scoped clients sharing the **single underlying HTTP connection pool and health-aware failover state**. Closing a scoped clone never closes the root client's transport:

```go
analytics := cdb.
	WithDatabase("analytics").
	WithReadOnly().
	WithTimeout(5 * time.Second).
	WithHeader("X-Tenant", "acme").
	WithSetting("async_insert", true).
	WithSettings(map[string]any{"wait_for_async_insert": true, "async_insert_busy_timeout_ms": 50}).
	WithCompression().            // sends Accept-Encoding: gzip & streams compress/gzip responses
	WithQueryID("analytics-job"). // sends X-CoordinatorDB-Query-Id & populates ResponseMeta.QueryID
	WithRawStrings().             // decode String / FixedString(N) as lossless []byte in dynamic maps/values
	WithHook(coordinatordb.Hooks{
		OnBeforeRequest: func(ctx context.Context, ev coordinatordb.BeforeRequestEvent) {
			log.Printf("-> %s %s (%s) qid=%s", ev.Method, ev.Endpoint, ev.Database, ev.QueryID)
		},
		OnAfterResponse: func(ctx context.Context, ev coordinatordb.AfterResponseEvent) {
			log.Printf("<- %d %s (%v) qid=%s", ev.HTTPStatus, ev.Endpoint, ev.Duration, ev.QueryID)
		},
		OnError: func(ctx context.Context, ev coordinatordb.ErrorEvent) {
			log.Printf("!! %s error: %v qid=%s", ev.Endpoint, ev.Err, ev.QueryID)
		},
	})
defer analytics.Close() // Non-owning close: root connection pool stays open
```

- **Per-Query `SETTINGS`**: emitted natively as URL query parameters `&<name>=<val>` on `GET /`, `POST /`, and streaming `INSERT` (`WithSetting`, `WithSettings`, `WithInsertSetting`, `WithBatchSetting`), inherited into `Session`/`Tx`, validated against empty/reserved HTTP query names (`ErrInvalidConfig`), and **never** emitted on `session_close=1`.
- **Optional HTTP Compression**: `Options.Compression` / `Client.WithCompression()` sends `Accept-Encoding: gzip` and transparently decompresses `Content-Encoding: gzip` responses via stdlib `compress/gzip` in O(1) streaming fashion without breaking uncompressed CoordinatorDB responses.
- **Query Correlation IDs**: `Client.WithQueryID(id)` / `WithQueryID(id)` / `WithInsertQueryID(id)` / `WithBatchQueryID(id)` transmit `X-CoordinatorDB-Query-Id` and expose the resolved ID (preferring any server-echoed header) on `ResponseMeta.QueryID` and all lifecycle hook events.
- **`Retry-After` & Health-Aware Endpoint Cooldown**: server errors expose `RetryAfter time.Duration` parsed via `ParseRetryAfter` (both RFC 9110 delta-seconds and HTTP-date). `RetryTransport` honors `RetryAfter` (bounded by `MaxBackoff` and never sleeping past `ctx.Done()`). In multi-endpoint mode, `Options.FailoverCooldown` (default `5s`; negative or DSN `failover_cooldown=0` disables) skips cooled-down unhealthy nodes with zero wasted dials and falls back to probing the soonest-expiring endpoint when all endpoints are in cooldown, while keeping stateful sessions strictly pinned.

## Sessions, Transactions & Savepoints

```go
// Scoped session (auto-closes via session_close=1 on return or panic)
err := cdb.Session(ctx, func(s *coordinatordb.Session) error {
	if _, err := s.UseDatabase(ctx, "analytics"); err != nil {
		return err
	}
	if _, err := s.Set(ctx, "max_workers", 4); err != nil {
		return err
	}
	return s.Transaction(ctx, func(tx *coordinatordb.Tx) error {
		_, err := tx.Insert(ctx, "events", rows)
		return err
	})
})

// Or manual handles:
sess, err := cdb.OpenSession(coordinatordb.WithSessionTimeout(60 * time.Second))
defer sess.Close(ctx)

tx, err := cdb.BeginTransaction(ctx)
defer tx.Rollback(ctx)
// ...
err = tx.Commit(ctx)
```

## Typed Error Handling

All server errors classify deterministically into typed structs embedding `*ServerError` (`*Error`) with full `errors.As` and `errors.Is(err, ErrCode...)` support:

- `*AuthenticationError` (`5007`, `5008`, HTTP `401`)
- `*PermissionError` (`1017`, `1106`, HTTP `403`)
- `*TransactionConflictError` (`1110`, HTTP `409`)
- `*ConstraintViolationError` (`4000–4999`)
- `*RateLimitError` (`1091`, `6000–6999`, HTTP `503`/`504`)
- `*ClusterFailoverError` (`5009`, `5010`, `5011`)
- `*SQLError` (remaining `1000–1999`)
- `*ServerError` / `*Error` (all other server errors)
- `*ConnectionError` (transport errors with `DialFailed` and `TimedOut`)
- `*ClientError` (`ErrNoRows`, `ErrTooManyRows`, `ErrClosed`, `ErrInvalidConfig`, `ErrSessionBusy`)

```go
var rlErr *coordinatordb.RateLimitError
if errors.As(err, &rlErr) {
	log.Printf("rate limited [%d %s]: %s", rlErr.Code, rlErr.Name, rlErr.Message)
}
if errors.Is(err, coordinatordb.ErrCodeTooManyParts) {
	// Match specific numeric engine error codes via errors.Is
}
var connErr *coordinatordb.ConnectionError
if errors.As(err, &connErr) && connErr.TimedOut {
	// Handle network timeout
}
```

## Standard `database/sql` Driver

Importing `coordinatordb` or `coordinatordb/stdlib` registers the `"coordinatordb"` SQL driver with 100% standard-library compatibility:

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
| `RawStrings` | — | `false` | Decode `String` / `FixedString(N)` as lossless `[]byte` in dynamic value APIs. |
| `Compression` | `compression` | `false` | Send `Accept-Encoding: gzip` and stream-decompress `Content-Encoding: gzip` via `compress/gzip`. |
| `FailoverCooldown` | `failover_cooldown` | `5s` *(multi-host)* | Endpoint cooldown circuit breaker duration (negative or DSN `0` disables). |
| `Settings` | — | *(none)* | Default per-query CoordinatorDB `SETTINGS` emitted as URL query params (never on `session_close=1`). |
| `PathPrefix` | `path_prefix` | *(empty)* | Reverse-proxy URL prefix (for example `/coordinatordb`). |
| `ClientName` | `client_name` | `coordinatordb-go/<version>` | `User-Agent` recorded in `system.client_connections`. |
| `Headers` | — | *(none)* | Extra static HTTP headers sent on every request. |
| `Hooks` | — | *(none)* | Lifecycle observability callbacks (`OnBeforeRequest`, `OnAfterResponse`, `OnError`). |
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
