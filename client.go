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
	if opts.Retry != nil && opts.Retry.MaxRetries > 0 {
		tr = NewRetryTransport(tr, *opts.Retry)
	}
	if opts.WrapTransport != nil {
		tr = opts.WrapTransport(tr)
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
// authentication against CoordinatorDB, returning a structured [PingResult]
// containing the server response message, round-trip latency, and responding
// endpoint base URL.
func (c *Client) Ping(ctx context.Context) (PingResult, error) {
	if c.closed.Load() {
		return PingResult{}, ErrClosed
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
	req, err := c.buildExecRequest(query, "", opts, false)
	if err != nil {
		return err
	}
	resp, err := c.transport.Execute(ctx, req)
	if err != nil {
		return err
	}
	_, copyErr := io.Copy(io.Discard, resp.Body)
	closeErr := resp.Body.Close()
	if copyErr != nil {
		return copyErr
	}
	return closeErr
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
	qCfg := applyQueryOptions(opts)
	if qCfg.format != "" && qCfg.format != FormatTSVWithNamesAndTypes {
		return nil, fmt.Errorf("coordinatordb: Query requires %s (got WithFormat(%q)); use Client.Export for other formats", FormatTSVWithNamesAndTypes, qCfg.format)
	}
	req, err := c.buildExecRequest(query, FormatTSVWithNamesAndTypes, opts, true)
	if err != nil {
		return nil, err
	}
	resp, err := c.transport.Execute(ctx, req)
	if err != nil {
		return nil, err
	}
	return newRows(resp.Body, resp.ContentType)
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
	req, err := c.buildExecRequest(query, format, opts, true)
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
		Headers:  qCfg.headers,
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
	return newBatch(ctx, c, nil, insertSQL, opts...)
}

// NewSession opens a stateful server-side HTTP [*Session] that preserves
// USE <database>, SET settings, temporary tables, PREPARE/EXECUTE, and
// interactive transactions across sequential HTTP requests.
//
// Always call session.Close(ctx) when done.
func (c *Client) NewSession(opts ...SessionOption) (*Session, error) {
	if c.closed.Load() {
		return nil, ErrClosed
	}
	return newSession(c, opts...)
}

// BeginTx starts an interactive CoordinatorDB MVCC Snapshot Isolation
// transaction backed by a dedicated stateful HTTP session.
//
// Always call `defer tx.Rollback(ctx)` and finish with `tx.Commit(ctx)` so the
// server-side HTTP session is closed cleanly.
func (c *Client) BeginTx(ctx context.Context, opts ...TxOption) (*Tx, error) {
	if c.closed.Load() {
		return nil, ErrClosed
	}
	cfg := applyTxOptions(opts)
	if err := validateTxIsolation(cfg.isolation); err != nil {
		return nil, err
	}
	ro := c.cfg.readOnly
	if cfg.readOnly != nil {
		ro = *cfg.readOnly
	}
	var sessOpts []SessionOption
	if cfg.database != "" {
		sessOpts = append(sessOpts, WithSessionDatabase(cfg.database))
	}
	if cfg.sessionTimeout > 0 {
		sessOpts = append(sessOpts, WithSessionTimeout(cfg.sessionTimeout))
	}
	if ro {
		sessOpts = append(sessOpts, WithSessionReadOnly())
	} else {
		sessOpts = append(sessOpts, func(sc *sessionConfig) {
			v := false
			sc.readOnly = &v
		})
	}
	for k, v := range cfg.headers {
		sessOpts = append(sessOpts, WithSessionHeader(k, v))
	}
	sess, err := newSession(c, sessOpts...)
	if err != nil {
		return nil, err
	}
	return startTxOnSession(ctx, sess, true, ro, cfg.timeout, cfg.headers)
}

// Tx executes fn inside an interactive CoordinatorDB MVCC Snapshot Isolation
// transaction backed by a stateful HTTP session.
//
// Inside fn you may run writes ([Tx.Exec], [Tx.ExecContext], [Tx.PrepareBatch]),
// read-your-own-writes queries ([Tx.Query], [Tx.QueryRow], [QueryAll], [QueryOne]),
// and savepoints ([Tx.Savepoint], [Tx.RollbackTo], [Tx.ReleaseSavepoint]).
//
// If fn returns nil, the transaction is committed. If fn returns a non-nil error
// or panics, the transaction is rolled back and the server session is closed.
func (c *Client) Tx(ctx context.Context, fn func(tx *Tx) error, opts ...TxOption) error {
	if c.closed.Load() {
		return ErrClosed
	}
	if fn == nil {
		return errors.New("coordinatordb: Tx callback is nil")
	}
	cfg := applyTxOptions(opts)
	return runTxWithRetries(ctx, cfg, func() (*Tx, error) {
		return c.BeginTx(ctx, opts...)
	}, fn)
}

func (c *Client) buildExecRequest(query string, fixedFormat Format, opts []QueryOption, lockFormat bool) (*ExecuteRequest, error) {
	qCfg := applyQueryOptions(opts)

	boundSQL, err := bindPositional(query, qCfg.args)
	if err != nil {
		return nil, err
	}

	format := fixedFormat
	if !lockFormat && qCfg.format != "" {
		format = qCfg.format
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
		Headers:  qCfg.headers,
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
