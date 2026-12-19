package coordinatordb

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync/atomic"
)

// Client is a concurrency-safe CoordinatorDB database client.
//
// Create one Client per CoordinatorDB cluster/endpoint and reuse it across
// goroutines. Close it when shutting down to release idle connections.
type Client struct {
	opts      *Options
	cfg       *normalizedConfig
	transport Transport
	closed    atomic.Bool
}

// Open creates a new CoordinatorDB [*Client] from strongly-typed [*Options].
//
// Passing nil uses default local settings (http://127.0.0.1:24702/default).
// Open validates the configuration and initializes connection pooling without
// issuing a network request; call [Client.Ping] to verify connectivity.
func Open(opts *Options) (*Client, error) {
	if opts == nil {
		opts = &Options{}
	}
	cfg, err := opts.normalize()
	if err != nil {
		return nil, err
	}
	tr := opts.Transport
	if tr == nil {
		tr = newHTTPTransport(cfg)
	}
	return &Client{
		opts:      opts.Clone(),
		cfg:       cfg,
		transport: tr,
	}, nil
}

// OpenDSN parses a CoordinatorDB DSN URL and creates a new [*Client].
//
// Example:
//
//	client, err := coordinatordb.OpenDSN("coordinatordb://analyst:secret@127.0.0.1:24702/analytics")
func OpenDSN(dsn string) (*Client, error) {
	opts, err := ParseDSN(dsn)
	if err != nil {
		return nil, err
	}
	return Open(opts)
}

// Options returns a defensive copy of the [*Options] used to open this client.
func (c *Client) Options() *Options {
	return c.opts.Clone()
}

// Close closes the client and releases any idle transport connections.
// Safe to call multiple times.
func (c *Client) Close() error {
	if c.closed.Swap(true) {
		return nil
	}
	if c.transport != nil {
		return c.transport.Close()
	}
	return nil
}

// Ping verifies server reachability and (when credentials are configured)
// authentication against CoordinatorDB.
func (c *Client) Ping(ctx context.Context) error {
	if c.closed.Load() {
		return ErrClosed
	}
	return c.transport.Ping(ctx)
}

// ServerVersion returns the running CoordinatorDB server version string
// (via "SELECT version()").
func (c *Client) ServerVersion(ctx context.Context) (string, error) {
	return QueryOne[string](ctx, c, "SELECT version()", WithReadOnly())
}

// Exec executes a SQL statement that does not return a result set (such as
// CREATE TABLE, INSERT, UPDATE, DELETE, DROP, or SYSTEM commands).
func (c *Client) Exec(ctx context.Context, query string, opts ...QueryOption) error {
	if c.closed.Load() {
		return ErrClosed
	}
	req, err := c.buildExecRequest(query, "", opts)
	if err != nil {
		return err
	}
	resp, err := c.transport.Execute(ctx, req)
	if err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.Body.Close()
}

// Query executes a SQL query and returns an O(1)-memory streaming [*Rows] cursor.
//
// CoordinatorDB's tsv_with_column_names_and_types format is appended automatically
// unless the query already ends with an explicit FORMAT clause. Always call
// rows.Close() when done.
func (c *Client) Query(ctx context.Context, query string, opts ...QueryOption) (*Rows, error) {
	if c.closed.Load() {
		return nil, ErrClosed
	}
	req, err := c.buildExecRequest(query, FormatTSVWithNamesAndTypes, opts)
	if err != nil {
		return nil, err
	}
	resp, err := c.transport.Execute(ctx, req)
	if err != nil {
		return nil, err
	}
	return newRows(resp.Body)
}

// QueryRow executes a query expected to return at most one row.
// Errors are deferred until [Row.Scan] or [Row.ScanStruct] is called.
func (c *Client) QueryRow(ctx context.Context, query string, opts ...QueryOption) *Row {
	rows, err := c.Query(ctx, query, opts...)
	if err != nil {
		return &Row{err: err}
	}
	return &Row{rows: rows}
}

// Export executes query in the requested CoordinatorDB [Format] (such as
// [FormatParquet], [FormatArrowStream], [FormatJSONLines], [FormatCSVWithNames],
// or [FormatXLSX]) and streams the raw bytes directly into dst.
//
// Returns the number of bytes written to dst.
func (c *Client) Export(ctx context.Context, query string, format Format, dst io.Writer, opts ...QueryOption) (int64, error) {
	if c.closed.Load() {
		return 0, ErrClosed
	}
	if format == "" {
		return 0, errors.New("coordinatordb: Export requires a non-empty Format")
	}
	if dst == nil {
		return 0, errors.New("coordinatordb: Export destination writer is nil")
	}
	req, err := c.buildExecRequest(query, format, opts)
	if err != nil {
		return 0, err
	}
	resp, err := c.transport.Execute(ctx, req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	return io.Copy(dst, resp.Body)
}

// InsertReader streams pre-formatted rows from src directly into CoordinatorDB
// using "INSERT INTO ... FORMAT <format>".
//
// Example:
//
//	err := client.InsertReader(ctx, "INSERT INTO events", coordinatordb.FormatJSONLines, file)
func (c *Client) InsertReader(ctx context.Context, insertSQL string, format Format, src io.Reader, opts ...QueryOption) error {
	if c.closed.Load() {
		return ErrClosed
	}
	if format == "" {
		return errors.New("coordinatordb: InsertReader requires a non-empty Format")
	}
	if src == nil {
		return errors.New("coordinatordb: InsertReader source reader is nil")
	}
	qCfg := applyQueryOptions(opts)
	if (qCfg.readOnly != nil && *qCfg.readOnly) || (qCfg.readOnly == nil && c.cfg.readOnly) {
		return &Error{
			Code:       ErrCodeReadOnly,
			Name:       "READ_ONLY",
			Message:    "Cannot execute INSERT on a read-only client",
			HTTPStatus: 403,
		}
	}

	prefix := strings.TrimSpace(stripTrailingSemicolons(insertSQL))
	if !hasTrailingFormatClause(prefix) {
		prefix = prefix + " FORMAT " + string(format)
	}
	params, err := formatParamsMap(qCfg.params)
	if err != nil {
		return err
	}

	db := qCfg.database
	if db == "" {
		db = c.cfg.database
	}

	return c.transport.Insert(ctx, &InsertRequest{
		Database: db,
		Query:    prefix,
		Params:   params,
		Body:     src,
		Timeout:  qCfg.timeout,
	})
}

// PrepareBatch starts a streaming batch insert into CoordinatorDB.
//
// Example:
//
//	batch, err := client.PrepareBatch(ctx, "INSERT INTO events (id, kind, amount)")
func (c *Client) PrepareBatch(ctx context.Context, insertSQL string, opts ...BatchOption) (*Batch, error) {
	if c.closed.Load() {
		return nil, ErrClosed
	}
	if c.cfg.readOnly {
		return nil, &Error{
			Code:       ErrCodeReadOnly,
			Name:       "READ_ONLY",
			Message:    "Cannot prepare batch INSERT on a read-only client",
			HTTPStatus: 403,
		}
	}
	return newBatch(ctx, c, insertSQL, opts...)
}

// Tx executes fn inside an atomic CoordinatorDB MVCC transaction.
//
// Statements queued on the [*Tx] are executed together as a single
// "BEGIN; ...; COMMIT;" HTTP POST request. If fn returns a non-nil error,
// the transaction is not submitted and fn's error is returned unchanged.
func (c *Client) Tx(ctx context.Context, fn func(tx *Tx) error, opts ...QueryOption) error {
	if c.closed.Load() {
		return ErrClosed
	}
	if fn == nil {
		return errors.New("coordinatordb: Tx callback is nil")
	}
	tx := &Tx{}
	if err := fn(tx); err != nil {
		return err
	}
	if tx.Len() == 0 {
		return nil
	}
	return c.Exec(ctx, tx.buildSQL(), opts...)
}

func (c *Client) buildExecRequest(query string, defaultFormat Format, opts []QueryOption) (*ExecuteRequest, error) {
	qCfg := applyQueryOptions(opts)

	boundSQL, err := bindPositional(query, qCfg.args)
	if err != nil {
		return nil, err
	}

	format := qCfg.format
	if format == "" {
		format = defaultFormat
	}
	preparedSQL := prepareForFormat(boundSQL, format)

	params, err := formatParamsMap(qCfg.params)
	if err != nil {
		return nil, err
	}

	db := qCfg.database
	if db == "" {
		db = c.cfg.database
	}

	readOnly := c.cfg.readOnly
	if qCfg.readOnly != nil {
		readOnly = *qCfg.readOnly
	}

	return &ExecuteRequest{
		Database: db,
		SQL:      preparedSQL,
		Params:   params,
		ReadOnly: readOnly,
		Timeout:  qCfg.timeout,
	}, nil
}

func formatParamsMap(params map[string]any) (map[string]string, error) {
	if len(params) == 0 {
		return nil, nil
	}
	out := make(map[string]string, len(params))
	for k, v := range params {
		if strings.TrimSpace(k) == "" {
			return nil, fmt.Errorf("coordinatordb: named parameter key cannot be empty")
		}
		formatted, err := formatHTTPParam(v)
		if err != nil {
			return nil, fmt.Errorf("coordinatordb: parameter %q: %w", k, err)
		}
		out[k] = formatted
	}
	return out, nil
}
