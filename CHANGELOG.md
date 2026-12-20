# Changelog

All notable changes to `coordinatordb-go` are documented in this file.

## [Unreleased]

### Added

- **Stateful HTTP Sessions & Interactive MVCC Transactions:**
  - Added `Session` (`Client.NewSession`, `WithSessionID`, `WithSessionDatabase`, `WithSessionTimeout`, `WithSessionReadOnly`, `WithSessionHeader`, `Session.Close`) backed by CoordinatorDB's `session_id`, `session_timeout`, `session_check`, `session_close`, and `X-CoordinatorDB-In-Transaction` protocol.
  - Upgraded `Tx` (`Client.BeginTx`, `Client.Tx`, `Session.BeginTx`, `Session.Tx`) to real interactive MVCC Snapshot Isolation transactions supporting read-your-own-writes (`Tx.Query`, `Tx.QueryRow`, `QueryAll`/`QueryOne` over `Querier`), `Tx.PrepareBatch`, `WithTxReadOnly` (`BEGIN READ ONLY`), `WithTxRetries` / `WithTxRetryBackoff` (automatic retry on `ErrCodeTransactionConflict`), `Savepoint`/`SavepointContext`, `RollbackTo`/`RollbackToContext`, `ReleaseSavepoint`/`ReleaseSavepointContext`, active stream guard (`ErrSessionBusy`), and automatic rollback on panic.
  - Upgraded `database/sql` `BeginTx` to stateful HTTP sessions with read-your-own-writes, `sql.Named` inside transactions, and strict isolation level validation (`RepeatableRead`/`Snapshot` supported; `Serializable` rejected).
- **Multi-Endpoint Failover, Transport Middleware, Retries, Proxy Headers & mTLS:**
  - Added multi-endpoint cluster failover via `Options.Addrs` and comma-separated cluster DSNs (`coordinatordb://node1:24702,node2:24702/db`) with sticky stateful session pinning.
  - Exported `NewHTTPTransport(opts)` and `Options.WrapTransport` so external callers can wrap the built-in HTTP transport for OpenTelemetry, metrics, logging, or custom middleware.
  - Added `RetryPolicy` and `NewRetryTransport` for opt-in exponential-backoff + jitter retries on safe `Ping` and stateless `ReadOnly` `GET` queries.
  - Added `Options.Headers`, `WithHeader`, `WithHeaders`, `WithBatchHeader`, `WithSessionHeader`, `WithTxHeader` for reverse proxies and tracing headers.
  - Added mTLS client certificate options (`TLSOptions.ClientCertFile`/`ClientKeyFile`/`ClientCertPEM`/`ClientKeyPEM` and DSN `ssl_cert`/`ssl_key`).
- **Complete Formats, Error Metadata & Shared Client Contract:**
  - Added missing `FormatBinaryRows` and `FormatRegexp` (all 22 CoordinatorDB formats) plus `AllFormats()`, `Format.IsInput()`, and `Format.IsOutput()`.
  - Added `ErrorCategory`, `ErrorCode.Category()`, `ErrorCode.Name()`, and `Error.InTransaction`.
  - Added `netip.Addr` (`IPv4`/`IPv6`) and `Tuple` struct/slice scanning support, and preserved full `ColumnType` metadata when scanning into `Null[T]` (fixing `Null[map[string]any]` on `Nullable(JSON)` and `Null[[]time.Time]` with timezones).
  - Added language-neutral [`spec/CLIENT_CONTRACT.md`](spec/CLIENT_CONTRACT.md), [`spec/error_codes.json`](spec/error_codes.json), [`spec/formats.json`](spec/formats.json), [`spec/conformance.json`](spec/conformance.json), [`spec/generate.py`](spec/generate.py), and `conformance_test.go`.

### Fixed

- Fixed `Null[T]` SQL literal & HTTP param encoding so `Null[Decimal]`, `Null[BigInt]`, `Null[UUID]`, `Null[Date]`, slices, and maps no longer degrade to plain strings via `driver.Valuer`.
- Fixed `Array` and `Map` encoding in `WithParam` and `PrepareBatch(..., WithBatchFormat(FormatTSV))`.
- Fixed `JSON` columns scanned into `map[string]any` (now uses `json.Unmarshal` instead of CoordinatorDB `Map` parser).
- Fixed inner `ColumnType` / `Timezone` propagation for `Array(...)` and `Map(...)` columns.
- Fixed `QueryRow` closing unread HTTP responses without draining small tails (now preserves HTTP/1.1 keep-alive connections).
- Fixed SQL lexer to handle dollar-quoted strings (`$$...$$`, `$tag$...$tag$`), nested block comments (`/* /* ... */ */`), `#` line comments, and `RETURNING` / `EXECUTE` / `CALL` result queries; rejected headerless TSV in `Rows`.
- Fixed HTTP client to disable automatic redirects (`http.ErrUseLastResponse`) and fixed `?ssl=false&ssl_verify=false` DSN parsing so it stays plain HTTP.
- Fixed `database/sql` `ColumnType.DecimalSize()` (now returns `ok=true` only for `Decimal`) and implemented `ColumnType.Length()` for `FixedString(N)`.
- Eliminated unnecessary per-cell heap allocations in `parseTSVDataLine` for unescaped cells.

## [0.1.0] - 2026-12-19

### Added

- **Zero-dependency Go 1.21+ native client (`coordinatordb`):**
  - Strongly-typed `Options`, `Auth`, `TLSOptions`, `ParseDSN`, `Open`, and `OpenDSN` with full IDE autocomplete.
  - Pluggable `Transport` interface and high-performance HTTP/1.1 keep-alive transport with custom PEM CA TLS support and context-driven server-side query cancellation.
  - O(1)-memory streaming `Rows` over `tsv_with_column_names_and_types` preserving raw binary bytes, exact `NULL` vs empty string semantics, `NaN`/`±Inf`, `Array(T)`, `Map(K, V)`, and `JSON`.
  - Go Generics collectors: `QueryAll[T]`, `QueryOne[T]`, `CollectRows[T]`, `CollectOneRow[T]`, `RowTo[T]`, `RowToStructByName[T]`, `RowToStructByPos[T]`, `RowToMap`, and `Null[T]` (Go 1.21+ compatible).
  - Cached struct reflection (`cdb:"..."` / `db:"..."` / snake_case + embedded structs) for `Rows.ScanStruct` and `Batch.AppendStruct`.
  - Streaming O(1)-memory `PrepareBatch` over `io.Pipe` (`FormatSQLValues` and `FormatTSV`) with `WithBatchSize` auto-flushing, `Flush`, `Send`, `Abort`, and `RowsSent`.
  - Direct streaming `Export` and `InsertReader` across all 19 CoordinatorDB formats (`FormatParquet`, `FormatArrowStream`, `FormatJSONLines`, `FormatCSVWithNames`, `FormatXLSX`, etc.).
  - Atomic single-request MVCC `Tx` with `Savepoint`, `RollbackTo`, and `ReleaseSavepoint`.
  - Full custom CoordinatorDB types: `Decimal` (including high-precision `Decimal(38, 10)`), `BigInt` (`Int128`–`UInt256`), `UUID`, `Date`, and `Null[T]`.
  - Complete registry of stable CoordinatorDB `ErrorCode` constants compatible with `errors.Is`, `errors.As`, `IsErrorCode`, and `(*Error).IsRetryable()`.
- **Standard `database/sql` driver (`coordinatordb` + `coordinatordb/stdlib`):**
  - Automatic `"coordinatordb"` driver registration plus `OpenDB`, `OpenDBDSN`, and `Connector`.
  - Full `database/sql/driver` support including `ColumnTypes()` metadata, positional `?` and `sql.Named` parameters, `USE <database>` tracking with `ResetSession`, and `BeginTx` (read-write and `ReadOnly`).
