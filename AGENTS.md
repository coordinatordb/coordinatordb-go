# AGENTS.md

Guidelines for maintaining `coordinatordb/coordinatordb-go`.

## Architecture Rules

- **Zero runtime dependencies**: `go.mod` must rely solely on the Go standard library (`net/http`, `database/sql/driver`, `crypto/tls`, etc.). Never add third-party dependencies.
- **Go 1.21+ compatibility**: `go.mod` targets `go 1.21`. Do not use stdlib features introduced in newer Go releases (e.g. `sql.Null[T]` from 1.22 or `iter.Seq2` from 1.23); use `coordinatordb.Null[T]` and `Rows.Next()`.
- **IDE autocomplete first**: expose concrete typed structs (`Options`, `Auth`, `TLSOptions`), functional options prefixed with `With...`, typed constants (`Format*`, `ErrCode*`), and Go generics (`QueryAll[T]`, `QueryOne[T]`, `CollectRows[T]`). Document every exported symbol with clear GoDoc.
- **Extensible transport layer**: keep all wire logic behind the `Transport` interface (`NewHTTPTransport`, `Options.WrapTransport`, `RetryPolicy`) so tracing/metrics wrappers and future protocols (e.g. Native TCP) can plug in without breaking callers.
- **Shared Client Contract**: keep `spec/CLIENT_CONTRACT.md`, `spec/error_codes.json`, `spec/formats.json`, and `spec/conformance.json` in sync with `coordinatordb/coordinatordb` and run `TestContractSpec_*` before releasing.
- **Exact CoordinatorDB fidelity**:
  - Stateful HTTP sessions (`session_id`, `session_timeout`, `session_check`, `session_close`, `X-CoordinatorDB-In-Transaction`) back `Session`, `Client.BeginTx`, `Client.Tx`, and `database/sql` `BeginTx`.
  - Streaming batch inserts default to `FORMAT sql_values` (`FormatSQLValues`) so empty strings vs `NULL`, high-precision `Decimal(38, 10)`, and 128/256-bit integers (`to_int128`/`to_uint256`) never lose fidelity.
  - TSV streaming parses header line 1 before reading header line 2 (the internal line buffer is reused across `readLine` calls), and `Rows.Close()` drains small tails so `QueryRow` reuses HTTP/1.1 keep-alive connections.
  - System metadata lives in `system.database_catalog`, `system.table_catalog`, `system.column_catalog`, `system.procedures`, and `system.sql_functions`.
- **License**: Elastic License 2.0 (`Elastic-2.0`), matching `coordinatordb/coordinatordb`.

## Verification

Before committing or opening a PR:

```bash
go vet ./...
COORDINATORDB_BINARY=/path/to/coordinator-db go test -race -count=1 ./...
```
