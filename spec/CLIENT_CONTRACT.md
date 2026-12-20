# CoordinatorDB Client Contract (v1)

Language-neutral specification for official and third-party **CoordinatorDB HTTP clients** (Go, Java/JDBC, Python, TypeScript/JS, Rust, PHP, C#, etc.).

Machine-readable registries & conformance test vectors live alongside this document:
- [`error_codes.json`](error_codes.json) — all 145 stable engine error codes, categories, and retryability flags.
- [`formats.json`](formats.json) — all 22 built-in data formats with input/output capabilities and MIME `Content-Type`s.
- [`conformance.json`](conformance.json) — golden test vectors for DSN parsing, error parsing, `ColumnType` parsing, TSV escaping, SQL lexing, and SQL literal encoding.
- [`generate.py`](generate.py) — zero-dependency script to regenerate or verify (`--check`) `error_codes.json` and `formats.json` from `database/` in CI.

---

## 1. Wire Transport & HTTP Protocol

Clients target CoordinatorDB's HTTP/1.1 SQL API (`http://127.0.0.1:24702` by default).

### 1.1 Endpoints

| Operation | HTTP Method & Path | Body | Auth |
| --- | --- | --- | --- |
| Unauthenticated health check | `GET {pathPrefix}/ping` | empty | Never |
| Authenticated liveness check | `GET {pathPrefix}/` (no `query`) | empty | Required when `users.xml` is enabled |
| Read-only query | `GET {pathPrefix}/?database=...&query=...&param_*=...` | empty | Required |
| General SQL statement | `POST {pathPrefix}/?database=...&param_*=...` | UTF-8 SQL | Required |
| Streaming formatted INSERT | `POST {pathPrefix}/?database=...&query=INSERT+INTO+...+FORMAT+<fmt>` | Streamed rows | Required |
| Close stateful HTTP session | `POST {pathPrefix}/?session_id=<id>&session_close=1` | empty | Required |

### 1.2 Accepted URL Query Parameters

CoordinatorDB rejects unknown or repeated query parameters with `400 INVALID_ARGUMENT`. Clients MUST emit only:
- `database`: target database name (defaults to `default`; omit on subsequent `session_check=1` requests so server-side `USE <db>` persists).
- `query`: URL-encoded SQL (required for `GET` queries and streaming `POST` formatted inserts).
- `param_<name>`: named SQL bind parameter (`{name:Type}`, `:name`, `@name`). Keys MUST be non-empty; encode SQL `NULL` as `\N`.
- `session_id`: 1–128 ASCII characters from `[A-Za-z0-9._-]` (UUIDv4 recommended).
- `session_timeout`: positive integer seconds (requires `session_id`; default `60`).
- `session_check`: `1` or `0` (requires `session_id`). Set `0` (or omit) on the first request that creates the session, and `1` on all subsequent requests so expired sessions fail with `INVALID_TRANSACTION_STATE` instead of silently starting a fresh session.
- `session_close`: `1` on `POST` with empty body (requires `session_id`; cannot be combined with `query`, `session_timeout`, `session_check`, or `param_*`).

### 1.3 Headers & HTTP Client Requirements

- **User-Agent**: always set `User-Agent: coordinatordb-<lang>/<version>` (or configured `client_name`) — recorded in `system.client_connections`.
- **Auth**: HTTP Basic Auth (`Authorization: Basic <base64(user:password)>`). Credentials MUST NEVER be sent in URL query parameters.
- **Custom Headers**: clients SHOULD support extra static headers on client options and per-request headers (for HTTPS reverse proxies, Cloudflare Access, API gateways, `traceparent`).
- **Redirects**: clients MUST disable automatic HTTP redirects (`Redirect.NEVER` / `http.ErrUseLastResponse`) to prevent `POST`→`GET` conversion, streaming body breakage, or credential/query leakage.
- **Keep-Alive**: clients MUST reuse persistent HTTP/1.1 connections and cleanly drain small unread responses (e.g., single-row queries) before closing the stream so connections return to the pool; large abandoned streams should close immediately to trigger server-side query cancellation.
- **TLS / mTLS**: minimum TLS 1.2; support custom PEM CA bundles (`ssl_ca`), optional mTLS client cert+key (`ssl_cert`, `ssl_key`), and dev-only certificate verification opt-out (`ssl_verify=false`).
- **Extensible Transport**: expose a pluggable low-level `Transport` interface AND a constructor/wrapper for the built-in HTTP transport so callers can add OpenTelemetry tracing, metrics, logging, retries, or mocks without reimplementing HTTP.

---

## 2. Canonical DSN & Options Specification

Standard URL form (single-node or multi-node cluster failover):

```text
coordinatordb://[user[:password]@]host1[:port1][,host2[:port2],...][/database][?key=value&...]
http://[user[:password]@]host1[:port1][,host2[:port2],...][/database][?key=value&...]
https://[user[:password]@]host1[:port1][,host2[:port2],...][/database][?key=value&...]
```

Language-specific wrappers (such as JDBC's `jdbc:coordinatordb://...`, `jdbc:coordinatordb:http://...`, `jdbc:coordinatordb:https://...`) strip their prefix and follow the exact same rules.

### 2.0 Multi-Endpoint Cluster Failover Rules

When multiple endpoints are configured (`Addrs` or comma-separated DSN hosts):
- Clients maintain a sticky active endpoint index and fail over to the next node on connection failures or cluster failover errors (`NOT_METASTORE_LEADER` `5010`, `NO_METASTORE_QUORUM` `5009`, `SHARD_FAILOVER_IN_PROGRESS` `5011`; plus `503`/`502` on read-only queries and `Ping`).
- Mutating writes MUST ONLY fail over when TCP dial failed before sending the request, or when the server explicitly rejected the write before applying it (`5009`/`5010`/`5011`).
- **Stateful HTTP sessions MUST stay pinned** to the endpoint that created `session_id` (including `session_close=1`), never bouncing an established session mid-transaction to another node.

### 2.1 Defaults & Precedence

- Default host: `127.0.0.1`
- Default port: `24702` for HTTP, `443` for HTTPS (when `ssl=true` or `https://` / `coordinatordb+https://`)
- Default database: `default`
- Default connect timeout: `10000 ms` (`10s`)
- Default query/socket timeout: `0` (unlimited beyond caller deadline/context)
- Default session timeout: `60 s`
- Explicit query parameters override URL userinfo and path segments (`?database=foo` overrides `/bar`).
- Database path in URL MUST be a single segment (`/analytics`). Multi-segment paths MUST be rejected as invalid config (use `path_prefix` for reverse proxies).
- Boolean values accept (case-insensitively): `1`, `true`, `yes`, `on` → `true`; `0`, `false`, `no`, `off` → `false`.

### 2.2 Canonical Parameter Names & Aliases

| Canonical (`snake_case`) | Accepted Aliases | Type / Units | Default | Notes |
| --- | --- | --- | --- | --- |
| `user` | `username` | string | `""` | Basic Auth username |
| `password` | — | string | `""` | Basic Auth password |
| `database` | `db` | string | `default` | Target database |
| `ssl` | `tls` | bool | `false` (`true` for `https://`) | Enable HTTPS |
| `ssl_ca` | `sslCa`, `tls_ca` | path | `""` | PEM CA bundle (implies `ssl=true` unless `ssl=false` explicitly conflicts) |
| `ssl_cert` | `sslCert`, `tls_cert` | path | `""` | Optional mTLS client certificate PEM |
| `ssl_key` | `sslKey`, `tls_key` | path | `""` | Optional mTLS client private key PEM |
| `ssl_verify` | `sslVerify` | bool | `true` | Verify server cert; `ssl_verify=false` alone MUST NOT enable HTTPS when `ssl=false` |
| `connect_timeout` | `connectTimeout` | int ms or duration (`5s`, `500ms`) | `10000` (`10s`) | Dial + TLS handshake timeout |
| `query_timeout` | `queryTimeout`, `socket_timeout`, `socketTimeout` | int ms or duration | `0` | Per-request read/exec timeout |
| `session_timeout` | `sessionTimeout` | int seconds or duration (`60s`, `2m`) | `60` (`60s`) | Server-side idle session timeout (positive integer seconds) |
| `read_only` | `readOnly` | bool | `false` | Send queries via HTTP `GET` (and `BEGIN READ ONLY` in tx) |
| `path_prefix` | `pathPrefix` | URL path | `""` | Reverse-proxy mount prefix (normalized to `/prefix`, no trailing `/`) |
| `client_name` | `clientName` | string | `coordinatordb-<lang>/<ver>` | `User-Agent` header |

---

## 3. Stateful HTTP Sessions & ACID Transactions

Clients MUST support CoordinatorDB's stateful HTTP sessions (`session_id`) for interactive transactions and session-scoped state (`USE`, `SET`, `CREATE TEMPORARY TABLE`, `PREPARE`/`EXECUTE`/`DEALLOCATE`):

1. **Session creation**: generate a fresh random `session_id` (UUIDv4, valid `[A-Za-z0-9._-]`).
2. **First request**: pass `database`, `session_id`, `session_timeout`, and omit `session_check` (or `session_check=0`).
3. **Subsequent requests**: pass `session_id`, `session_timeout`, and `session_check=1`; omit `database` so `USE <db>` inside the session persists.
4. **Transaction state tracking**: read `X-CoordinatorDB-In-Transaction` (`1` / `0`) on EVERY session response (including HTTP error responses!) to track whether a transaction remains open on the server.
5. **Interactive transactions**:
   - Start with `BEGIN` (or `BEGIN READ ONLY` when read-only).
   - Allow both writes (`Exec`, `PrepareBatch`, `InsertReader`) AND reads (`Query`, `QueryRow`) inside the same transaction with full MVCC Snapshot Isolation (`REPEATABLE READ`) and read-your-own-writes.
   - Support `SAVEPOINT <ident>`, `ROLLBACK TO SAVEPOINT <ident>`, `RELEASE SAVEPOINT <ident>`.
   - Reject unsupported isolation levels (e.g., `SERIALIZABLE`) explicitly instead of silently downgrading.
   - On `Commit()` / `Rollback()` / callback error / panic: execute `COMMIT` or `ROLLBACK` and close the session via `POST /?session_id=<id>&session_close=1` (best-effort) so server resources release immediately without waiting for `session_timeout`.
6. **Exclusivity & active streaming guard**: CoordinatorDB holds a stateful session busy while a streaming result is still open on the server (>64 KiB responses). Clients MUST serialize concurrent operations on the same `Session` / `Tx` and reject a new statement while a previous streaming `Rows` cursor on that session has not been closed yet (`ErrSessionBusy`).
7. **Transaction conflict retries**: Automatic statement-level retries MUST NOT run inside a transaction; instead, clients SHOULD offer an opt-in callback-level retry option (e.g. `WithTxRetries(n)`) that re-runs the entire transaction callback from `BEGIN` with exponential backoff + jitter when CoordinatorDB returns `TRANSACTION_CONFLICT` (`1110`, HTTP `409`).

---

## 4. Tabular Streaming Format (`tsv_with_column_names_and_types`)

### 4.1 Result Format Detection & Header Validation

- For result-producing queries (`SELECT`, `WITH ... SELECT`, `SHOW`, `DESCRIBE`, `DESC`, `EXPLAIN`, `EXISTS`, `VALUES`, `TABLE`, top-level `RETURNING`, `EXECUTE`, `CALL`) without an explicit trailing `FORMAT <fmt>`, clients strip trailing semicolons/comments and append `\nFORMAT tsv_with_column_names_and_types`.
- Responses with `Content-Type` containing `header=present` (or `tsv_with_column_names_and_types`) contain:
  - Line 1: tab-separated escaped column names.
  - Line 2: tab-separated escaped SQL column types.
  - Lines 3..N: tab-separated data rows (may be zero rows; empty response body for DDL/DML means zero columns and zero rows).
- Clients SHOULD verify `header=present` when parsing `tsv_with_column_names_and_types` (when `Content-Type` is present and indicates TSV without headers, avoid silently treating row 1 as column names).

### 4.2 Exact TSV Escaping Rules

Mirrors `coordinator-output/src/tsv.rs`:
- Field separator: `\t` (0x09). Row separator: `\n` (0x0A; strip optional `\r`).
- SQL `NULL` cell: exact 2 bytes `\N`. Literal string `\N` is transmitted as `\\N`.
- Escape sequences: `\0` (NUL), `\b` (BS), `\t` (TAB), `\n` (LF), `\f` (FF), `\r` (CR), `\\` (backslash).
- Single quote `\'` is escaped ONLY in header lines and columns whose unwrapped base type (unwrapping `Nullable(...)`, `LowCardinality(...)`, `SimpleAggregateFunction(fn, T)`) is `String` or `FixedString(N)`.
- For composite columns (`Array(...)`, `Map(...)`, `Tuple(...)`, etc.), `\'` is NOT unescaped at the TSV cell level — it belongs to the inner quoted string literal and is unescaped when parsing the composite item.

---

## 5. SQL Lexing, Parameter Binding & Literal Formatting

### 5.1 Quote- and Comment-Aware Lexer

When scanning SQL for leading keywords, trailing `FORMAT`, trailing `;`, `USE <db>`, or positional `?` placeholders, clients MUST ignore tokens inside:
- Single-quoted strings `'...'` (with `\'` and `''` escapes)
- Double-quoted identifiers `"..."` (with `""` escape)
- Backtick-quoted identifiers `` `...` `` (with `` `` `` escape)
- Dollar-quoted strings `$$...$$` and `$tag$...$tag$`
- Line comments `-- ... \n` and `# ... \n`
- Nested block comments `/* ... /* ... */ ... */`

### 5.2 Exact SQL Literal Encoding (for `?` binding & `FORMAT sql_values` batches)

| Value | SQL Literal |
| --- | --- |
| `NULL` / nil | `NULL` |
| `Bool` | `true` / `false` |
| `Int8`..`Int64`, `UInt8`..`UInt64` | decimal digits (`-128`, `18446744073709551615`) |
| `Int128` / `UInt128` / `Int256` / `UInt256` | `to_int128('...')` / `to_uint128('...')` / `to_int256('...')` / `to_uint256('...')` |
| `Float32` / `Float64` finite | decimal float |
| `NaN` / `+Inf` / `-Inf` | `CAST('nan' AS Float32\|Float64)` / `CAST('inf' AS ...)` / `CAST('-inf' AS ...)` |
| `Decimal` (≤15 significant digits) | plain decimal (`19.99`) |
| `Decimal` (>15 significant digits) | `CAST('<val>' AS Decimal(<prec>, <scale>))` (prevents Float64 rounding!) |
| `String` | `'...'` escaping `\0`, `\b`, `\f`, `\n`, `\r`, `\t`, `\\`, `\'` |
| Binary `[]byte` | `hex_decode('<lowercase-hex>')` |
| `Date` | `to_date('YYYY-MM-DD')` |
| `Time` / `Time64` | `CAST('HH:MM:SS' AS Time)` / `CAST('HH:MM:SS.ffffff' AS Time64(6))` |
| `DateTime` / `DateTime64` (UTC) | `CAST('YYYY-MM-DD HH:MM:SS' AS DateTime('UTC'))` / `CAST('...ffffff' AS DateTime64(6\|9, 'UTC'))` |
| `UUID` | `to_uuid('xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx')` |
| `Array(T)` | `[elem1, elem2, ...]` |
| `Map(K, V)` | `map()` (empty) or `map(k1, v1, k2, v2)` |

### 5.3 HTTP `param_<name>` & TSV Cell Encoding

- `NULL` → `\N`
- `Bool` → `true` / `false`
- `Array(T)` → `[1,2,3]` / `['a','it\'s',NULL]` (plain text composite syntax, NEVER language debug formatting!)
- `Map(K, V)` → `{'a':1,'b':2}`
- `DateTime` / `DateTime64` → `YYYY-MM-DD HH:MM:SS[.ffffff[nnn]]` (UTC)
- `Decimal`, `BigInt`, `UUID`, `Date`, `IPv4`, `IPv6` → canonical base-10 / ISO / RFC text

---

## 6. Errors & Retryability

Server HTTP errors follow:

```text
CoordinatorDB::Exception [code=<int> name=<UPPER_SNAKE>]: <message>
```

- Clients MUST parse `code`, `name`, `message`, preserve `raw` body and `http_status`, and expose `in_transaction` (from `X-CoordinatorDB-In-Transaction`, if present).
- Clients MUST match errors by stable numeric `code` (from [`error_codes.json`](error_codes.json)), never by message substring.
- Category is determined by `code / 1000`:
  - `1` = `sql`, `2` = `format`, `3` = `io`, `4` = `constraint`, `5` = `server`, `6` = `resource_limit`.
- **Retryable errors**: codes marked `"retryable": true` in `error_codes.json` (`1091`, `1108`, `1110`, `5009`, `5010`, `5011`, `6003`, `6004`, `6005`) or HTTP statuses `409`, `503`, `504`.
- Automatic client retries (when opted in) MUST ONLY retry safe/idempotent operations (e.g., `ReadOnly` `GET` queries and `Ping`), NEVER mutating `POST` writes or stateful session requests mid-transaction.

---

## 7. Streaming Batch Inserts & Format Import/Export

- Streaming row-by-row batch builders SHOULD default to `FORMAT sql_values` (`FormatSQLValues`) to preserve exact distinction between `""` vs `NULL`, high-precision `Decimal(38, 10)`, and 128/256-bit integers, streaming over a chunked HTTP request body in O(1) memory to avoid `TOO_MANY_PARTS`.
- Raw `Export(query, format, writer)` and `InsertReader(insertSQL, format, reader)` MUST stream bytes directly without buffering entire payloads in memory, supporting all 22 formats in [`formats.json`](formats.json).

---

## 8. Type Mapping & NULL Policy

- **NULL policy**:
  - Nullable targets (`Null[T]`, `*T`, `Optional<T>`, `Option<T>`, `T | null`) MUST represent SQL `NULL` explicitly and distinguish it from empty string `""` or zero.
  - Standard database driver interfaces (`database/sql`, JDBC, DB-API 2.0) follow their ecosystem's strict NULL semantics.
  - Native ergonomic row scanners document whether scanning `NULL` into a non-nullable value target zeroes the target or returns an error (in Go's native `Rows.Scan`, non-nullable targets receive their zero value while `Null[T]`/`*T` preserve exact nullability).
- **Precision fidelity**: `Decimal(P, S)` MUST NOT go through IEEE-754 `float64`; `UInt64` MUST NOT overflow signed `int64`; `Int128`/`UInt128`/`Int256`/`UInt256` MUST use arbitrary-precision integers; `Float32`/`Float64` MUST preserve `NaN`, `+Inf`, `-Inf`; `String`/`FixedString` MUST support arbitrary raw bytes including `0x00` and non-UTF-8 bytes.
