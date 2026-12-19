# Changelog

All notable changes to `coordinatordb-go` are documented in this file.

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
