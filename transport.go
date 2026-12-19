package coordinatordb

import (
	"context"
	"io"
	"time"
)

// Transport is the pluggable low-level wire interface used by [Client].
//
// Custom implementations can be supplied via [Options.Transport] to add
// instrumentation (OpenTelemetry, logging, retries), mock responses in unit
// tests, or introduce alternative wire protocols without breaking user code.
type Transport interface {
	// Ping checks server reachability and (when configured) authentication.
	Ping(ctx context.Context) error

	// Execute runs a SQL query or statement and returns a streaming response body.
	// Callers must close ExecuteResponse.Body when finished.
	Execute(ctx context.Context, req *ExecuteRequest) (*ExecuteResponse, error)

	// Insert streams a formatted INSERT body (such as VALUES, TSV, JSONLines,
	// CSV, or Parquet) to the server.
	Insert(ctx context.Context, req *InsertRequest) error

	// Close releases underlying transport resources such as idle connections.
	Close() error
}

// ExecuteRequest describes a single SQL execution sent over a [Transport].
type ExecuteRequest struct {
	// Database is the target database name.
	Database string

	// SQL is the SQL statement to execute (including any FORMAT clause).
	SQL string

	// Params holds named bind parameters formatted for CoordinatorDB (param_<name>).
	Params map[string]string

	// ReadOnly instructs the transport to enforce read-only execution (HTTP GET).
	ReadOnly bool

	// Timeout optionally overrides the client's default query timeout.
	Timeout time.Duration
}

// ExecuteResponse holds the streaming response returned by [Transport.Execute].
type ExecuteResponse struct {
	// Body streams the raw server response bytes.
	Body io.ReadCloser

	// ContentType is the server's MIME content type, if provided.
	ContentType string
}

// InsertRequest describes a streaming INSERT sent over a [Transport].
type InsertRequest struct {
	// Database is the target database name.
	Database string

	// Query is the "INSERT INTO ... FORMAT <fmt>" prefix passed in the URL query parameter.
	Query string

	// Params holds optional named bind parameters.
	Params map[string]string

	// Body streams the formatted rows directly to the server.
	Body io.Reader

	// Timeout optionally overrides the client's default query timeout.
	Timeout time.Duration
}
