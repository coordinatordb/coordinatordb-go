package coordinatordb

import (
	"context"
	"io"
	"time"
)

// PingResult reports the outcome of a successful [Client.Ping] or [Transport.Ping] check.
type PingResult struct {
	// OK is true when the server responded with HTTP 200 OK.
	OK bool

	// Message is the trimmed response body returned by the server (typically "Ok.").
	Message string

	// Latency is the elapsed round-trip duration of the successful ping attempt.
	Latency time.Duration

	// Endpoint is the base URL of the responding CoordinatorDB endpoint
	// (e.g. "http://127.0.0.1:24702" or "https://node2:443/prefix").
	Endpoint string
}

// Transport is the pluggable low-level wire interface used by [Client].
//
// Custom implementations can be supplied via [Options.Transport] or wrapped
// around the built-in HTTP transport via [Options.WrapTransport] and
// [NewHTTPTransport] to add OpenTelemetry tracing, metrics, logging, retries,
// or alternative wire protocols without breaking user code.
type Transport interface {
	// Ping checks server reachability and (when configured) authentication,
	// returning a structured [PingResult] on success.
	Ping(ctx context.Context) (PingResult, error)

	// Execute runs a SQL query or statement and returns a streaming response body.
	// Callers must close ExecuteResponse.Body when finished.
	Execute(ctx context.Context, req *ExecuteRequest) (*ExecuteResponse, error)

	// Insert streams a formatted INSERT body (such as sql_values, tsv, json_lines,
	// csv, or parquet) to the server and returns response metadata.
	Insert(ctx context.Context, req *InsertRequest) (*InsertResponse, error)

	// CloseSession explicitly closes a stateful server-side HTTP session
	// (POST /?session_id=<id>&session_close=1), immediately rolling back any
	// uncommitted transaction on the server.
	CloseSession(ctx context.Context, sessionID string) error

	// Close releases underlying transport resources such as idle connections.
	Close() error
}

// SessionOptions binds a [Transport] request to a stateful CoordinatorDB HTTP session.
type SessionOptions struct {
	// ID is the session identifier (1–128 ASCII chars from [A-Za-z0-9._-]).
	ID string

	// Timeout is the server-side idle session timeout (positive whole seconds).
	Timeout time.Duration

	// Check sets session_check=1 so expired sessions fail with
	// [ErrCodeInvalidTransactionState] instead of silently creating a fresh session.
	Check bool
}

// ExecuteRequest describes a single SQL execution sent over a [Transport].
type ExecuteRequest struct {
	// Database is the target database name (may be empty on subsequent stateful
	// session requests so server-side USE <db> persists).
	Database string

	// SQL is the SQL statement to execute (including any FORMAT clause).
	SQL string

	// Params holds named bind parameters formatted for CoordinatorDB (param_<name>).
	Params map[string]string

	// Settings holds per-query CoordinatorDB SETTINGS formatted as URL query
	// parameters (&<name>=<val>). Never emitted on session_close=1.
	Settings map[string]string

	// Headers holds optional extra HTTP headers for this request (e.g. proxy auth, traceparent).
	Headers map[string]string

	// QueryID is an optional correlation ID transmitted via X-CoordinatorDB-Query-Id.
	QueryID string

	// Compression enables Accept-Encoding: gzip and streaming gzip response decompression.
	Compression bool

	// Session optionally binds this request to a stateful HTTP session.
	Session *SessionOptions

	// ReadOnly instructs the transport to enforce read-only execution (HTTP GET).
	ReadOnly bool

	// Timeout optionally overrides the client's default query timeout.
	Timeout time.Duration

	// NoDefaultTimeout prevents the transport from applying its default
	// QueryTimeout when Timeout == 0 (used by scoped Client.WithTimeout(0)).
	NoDefaultTimeout bool
}

// ExecuteResponse holds the streaming response returned by [Transport.Execute].
type ExecuteResponse struct {
	// Body streams the raw server response bytes.
	Body io.ReadCloser

	// ContentType is the server's MIME content type, if provided.
	ContentType string

	// StatusCode is the HTTP response status code (0 for non-HTTP transports).
	StatusCode int

	// Endpoint is the base URL of the responding CoordinatorDB node.
	Endpoint string

	// InTransaction reports the server's X-CoordinatorDB-In-Transaction header
	// value on stateful HTTP session responses (nil for stateless requests).
	InTransaction *bool

	// QueryID is the resolved correlation ID (server-echoed X-CoordinatorDB-Query-Id
	// if present, otherwise the sent QueryID).
	QueryID string
}

// InsertRequest describes a streaming INSERT sent over a [Transport].
type InsertRequest struct {
	// Database is the target database name.
	Database string

	// Query is the "INSERT INTO ... FORMAT <fmt>" prefix passed in the URL query parameter.
	Query string

	// Params holds optional named bind parameters.
	Params map[string]string

	// Settings holds per-query CoordinatorDB SETTINGS formatted as URL query
	// parameters (&<name>=<val>, e.g. async_insert=1).
	Settings map[string]string

	// Headers holds optional extra HTTP headers for this request.
	Headers map[string]string

	// QueryID is an optional correlation ID transmitted via X-CoordinatorDB-Query-Id.
	QueryID string

	// Session optionally binds this insert to a stateful HTTP session.
	Session *SessionOptions

	// Body streams the formatted rows directly to the server.
	Body io.Reader

	// Timeout optionally overrides the client's default query timeout.
	Timeout time.Duration

	// NoDefaultTimeout prevents the transport from applying its default
	// QueryTimeout when Timeout == 0 (used by scoped Client.WithTimeout(0)).
	NoDefaultTimeout bool
}

// InsertResponse holds metadata returned by [Transport.Insert].
type InsertResponse struct {
	// StatusCode is the HTTP response status code (0 for non-HTTP transports).
	StatusCode int

	// Endpoint is the base URL of the responding CoordinatorDB node.
	Endpoint string

	// InTransaction reports the server's X-CoordinatorDB-In-Transaction header
	// value on stateful HTTP session responses (nil for stateless requests).
	InTransaction *bool

	// QueryID is the resolved correlation ID (server-echoed X-CoordinatorDB-Query-Id
	// if present, otherwise the sent QueryID).
	QueryID string
}
