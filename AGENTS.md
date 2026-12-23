# AGENTS.md

Guidelines for maintaining `coordinatordb/coordinatordb-go`.

## Architecture Rules

- **Zero runtime dependencies**: `go.mod` must rely solely on the Go standard library (`net/http`, `database/sql/driver`, `crypto/tls`, etc.). Never add third-party dependencies.
- **Go 1.21+ compatibility**: `go.mod` targets `go 1.21`. Do not use stdlib features introduced in newer Go releases (e.g. `sql.Null[T]` from 1.22 or `iter.Seq2` from 1.23); use `coordinatordb.Null[T]` and `Rows.Next()`.
- **Variant 3 API — Immutable Scoped Client (`With*`) + Short Methods (v2.0)**:
  - **Zero** intermediate domain service wrapper types (`QueriesService`, `TablesService`, `BatchesService`, `ExportsService`, `DatabasesService`, `SessionsService`, `TransactionsService`, `SystemService` do NOT exist).
  - Unified 5-method `Executor` interface implemented identically by `*Client`, `*Session`, and `*Tx`: `Query`, `Exec`, `Insert`, `Batch`, `Export`.
  - Root `*Client` exposes constructors (`Connect`, `NewClient`), lifecycle/inspection (`Close`, `IsClosed`, `Config`, `Transport`), immutable scoped clones sharing one transport with non-owning close (`WithDatabase`, `WithReadOnly`, `WithTimeout`, `WithHeaders`, `WithHeader`, `WithSetting`, `WithSettings`, `WithCompression`, `WithQueryID`, `WithHook`, `WithRawStrings`), health/info (`Ping`, `Version`), the 5 `Executor` methods (`Query`, `Exec`, `Insert`, `Batch`, `Export`), and sessions/transactions (`Session`, `OpenSession`, `Transaction`, `BeginTransaction`).
  - `*Session` implements `Executor` (`Query`, `Exec`, `Insert`, `Batch`, `Export`) plus nested transactions (`Transaction`, `BeginTransaction`), session state (`UseDatabase`, `Set`, `Prepare`, `ExecutePrepared`, `Deallocate`), and lifecycle (`ID`, `InTransaction`, `IsClosed`, `Close`).
  - `*Tx` implements `Executor` (`Query`, `Exec`, `Insert`, `Batch`, `Export`) plus savepoints (`Savepoint`, `SavepointContext`, `WithSavepoint`, `WithSavepointContext`, `RollbackTo`, `RollbackToContext`, `ReleaseSavepoint`, `ReleaseSavepointContext`) and transaction control (`Commit`, `Rollback`, `SessionID`, `InTransaction`).
- **IDE autocomplete first**: expose concrete typed structs (`Options`, `Auth`, `TLSOptions`, `Hooks`, `ResponseMeta`), functional options prefixed with `With...`, typed constants (`Format*`, `ErrCode*`), typed server errors (`*AuthenticationError`, `*PermissionError`, `*TransactionConflictError`, `*ConstraintViolationError`, `*RateLimitError`, `*ClusterFailoverError`, `*SQLError`, `*ConnectionError`), and Go generics (`All[T]`, `One[T]`, `First[T]`, `Scalar[T]`, `Column[T]`, plus direct `Executor` helpers `QueryAll[T]`, `QueryOne[T]`, `QueryFirst[T]`, `QueryScalar[T]`, `QueryColumn[T]`). Document every exported symbol with clear GoDoc.
- **Extensible transport layer**: keep all wire logic behind the `Transport` interface (`NewHTTPTransport`, `Options.WrapTransport`, `RetryPolicy`) so tracing/metrics wrappers and future protocols (e.g. Native TCP) can plug in without breaking callers.
- **Shared Client Contract**: keep `spec/CLIENT_CONTRACT.md`, `spec/error_codes.json`, `spec/formats.json`, and `spec/conformance.json` in sync with `coordinatordb/coordinatordb` and run `TestContractSpec_*` before releasing.
- **Exact CoordinatorDB fidelity**:
  - Stateful HTTP sessions (`session_id`, `session_timeout`, `session_check`, `session_close`, `X-CoordinatorDB-In-Transaction`) back `Client.Session`, `Client.OpenSession`, `Client.Transaction`, `Client.BeginTransaction`, and `database/sql` `BeginTx`.
  - Streaming batch inserts default to `FORMAT sql_values` (`FormatSQLValues`) so empty strings vs `NULL`, high-precision `Decimal(38, 10)`, and 128/256-bit integers (`to_int128`/`to_uint256`) never lose fidelity.
  - TSV streaming parses header line 1 before reading header line 2 (the internal line buffer is reused across `readLine` calls), and `Rows.Close()` drains small tails so single-row queries reuse HTTP/1.1 keep-alive connections.
  - System metadata lives in `system.database_catalog`, `system.table_catalog`, `system.column_catalog`, `system.procedures`, and `system.sql_functions`.
- **License**: Elastic License 2.0 (`Elastic-2.0`), matching `coordinatordb/coordinatordb`.

## Verification

Before committing or opening a PR:

```bash
go vet ./...
COORDINATORDB_BINARY=/path/to/coordinator-db go test -race -count=1 ./...
```
