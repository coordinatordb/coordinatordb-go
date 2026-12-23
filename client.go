package coordinatordb

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"time"
)

type clientRoot struct {
	transport Transport
	closed    atomic.Bool
}

// Client is a concurrency-safe CoordinatorDB client with immutable scoped
// modifiers (`With*`) and direct, short execution methods.
//
// Create one root Client per CoordinatorDB cluster/endpoint with [Connect] or
// [NewClient] and reuse it across goroutines. Derive zero-overhead scoped
// clones with [Client.WithDatabase], [Client.WithReadOnly],
// [Client.WithTimeout], [Client.WithHeaders], [Client.WithHeader],
// [Client.WithSetting], [Client.WithSettings], [Client.WithCompression],
// [Client.WithQueryID], [Client.WithHook], and [Client.WithRawStrings] — clones
// share the same underlying HTTP connection pool and health-aware cluster
// failover state, and closing a scoped clone never tears down the root
// transport.
//
// Client implements the unified 5-method [Executor] interface ([Client.Query],
// [Client.Exec], [Client.Insert], [Client.Batch], [Client.Export]) identically
// with [*Session] and [*Tx], alongside health/info ([Client.Ping],
// [Client.Version]) and stateful sessions/transactions ([Client.Session],
// [Client.OpenSession], [Client.Transaction], [Client.BeginTransaction]).
type Client struct {
	root              *clientRoot
	ownsRoot          bool
	opts              *Options
	cfg               *normalizedConfig
	timeoutOverridden bool
	hooks             []Hooks
	closed            atomic.Bool
}

// NewClient creates a new CoordinatorDB [*Client] from strongly-typed [*Options].
//
// Passing nil uses default local settings (http://127.0.0.1:24702/default).
// NewClient validates the configuration and initializes connection pooling
// without issuing a network request; call [Client.Ping] to verify connectivity.
func NewClient(opts *Options) (*Client, error) {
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
	optsCopy := opts.Clone()
	return &Client{
		root:     &clientRoot{transport: tr},
		ownsRoot: true,
		opts:     optsCopy,
		cfg:      cfg,
		hooks:    append([]Hooks(nil), optsCopy.Hooks...),
	}, nil
}

// Connect parses a CoordinatorDB DSN URL and creates a new [*Client].
//
// Example:
//
//	cdb, err := coordinatordb.Connect("coordinatordb://analyst:secret@127.0.0.1:24702/analytics")
func Connect(dsn string) (*Client, error) {
	opts, err := ParseDSN(dsn)
	if err != nil {
		return nil, err
	}
	return NewClient(opts)
}

// Config returns a defensive copy of the [*Options] reflecting this client's
// effective configuration (including any scoped With* overrides).
func (c *Client) Config() *Options {
	if c == nil {
		return &Options{}
	}
	return c.opts.Clone()
}

// Transport returns the underlying [Transport] shared by this client and its
// scoped clones.
func (c *Client) Transport() Transport {
	if c == nil || c.root == nil {
		return nil
	}
	return c.root.transport
}

// IsClosed reports whether this client handle (or its root transport) has been
// closed.
func (c *Client) IsClosed() bool {
	return c == nil || c.closed.Load() || c.root == nil || c.root.closed.Load()
}

// Close closes this client handle.
//
// Closing a scoped clone created via [Client.WithDatabase],
// [Client.WithReadOnly], [Client.WithTimeout], [Client.WithHeaders],
// [Client.WithHeader], [Client.WithSetting], [Client.WithSettings],
// [Client.WithCompression], [Client.WithQueryID], [Client.WithHook], or
// [Client.WithRawStrings] marks only that clone closed and MUST NOT close the
// shared underlying transport pool still in use by the root client or sibling
// clones. Closing the root client releases the underlying transport pool. Safe
// to call multiple times.
func (c *Client) Close() error {
	if c == nil {
		return nil
	}
	if c.closed.Swap(true) {
		return nil
	}
	if !c.ownsRoot || c.root == nil {
		return nil
	}
	if c.root.closed.Swap(true) {
		return nil
	}
	if c.root.transport != nil {
		return c.root.transport.Close()
	}
	return nil
}

func (c *Client) cloneScope() (*Client, *normalizedConfig, *Options) {
	cfgCopy := *c.cfg
	cfgCopy.headers = cloneStringMap(c.cfg.headers)
	cfgCopy.settings = cloneAnyMap(c.cfg.settings)
	optsCopy := c.opts.Clone()
	return &Client{
		root:              c.root,
		ownsRoot:          false,
		opts:              optsCopy,
		cfg:               &cfgCopy,
		timeoutOverridden: c.timeoutOverridden,
		hooks:             c.hooks,
	}, &cfgCopy, optsCopy
}

// WithDatabase returns an immutable scoped clone targeting database while
// sharing the same underlying transport and connection pool.
func (c *Client) WithDatabase(database string) *Client {
	clone, cfgCopy, optsCopy := c.cloneScope()
	db := strings.TrimSpace(database)
	if db == "" {
		db = DefaultDatabase
	}
	cfgCopy.database = db
	optsCopy.Database = db
	return clone
}

// WithReadOnly returns an immutable scoped clone with read-only mode toggled
// (defaults to true when called without arguments), sharing the same transport.
func (c *Client) WithReadOnly(readOnly ...bool) *Client {
	clone, cfgCopy, optsCopy := c.cloneScope()
	ro := true
	if len(readOnly) > 0 {
		ro = readOnly[0]
	}
	cfgCopy.readOnly = ro
	optsCopy.ReadOnly = ro
	return clone
}

// WithTimeout returns an immutable scoped clone overriding the default
// per-request query timeout (0 disables the default timeout), sharing the same
// transport and connection pool.
func (c *Client) WithTimeout(d time.Duration) *Client {
	clone, cfgCopy, optsCopy := c.cloneScope()
	if d < 0 {
		d = 0
	}
	cfgCopy.queryTimeout = d
	optsCopy.QueryTimeout = d
	clone.timeoutOverridden = true
	return clone
}

// WithHeaders returns an immutable scoped clone merging extra HTTP headers
// case-insensitively without mutating the parent client's headers.
func (c *Client) WithHeaders(headers map[string]string) *Client {
	clone, cfgCopy, optsCopy := c.cloneScope()
	merged := mergeHeadersCaseInsensitive(cfgCopy.headers, headers)
	cfgCopy.headers = merged
	optsCopy.Headers = cloneStringMap(merged)
	return clone
}

// WithHeader returns an immutable scoped clone setting a single extra HTTP
// header case-insensitively without mutating the parent client's headers.
func (c *Client) WithHeader(key, value string) *Client {
	return c.WithHeaders(map[string]string{key: value})
}

// WithHook returns an immutable scoped clone with h appended to the lifecycle
// observability hooks without mutating the parent client's hooks.
func (c *Client) WithHook(h Hooks) *Client {
	clone, _, optsCopy := c.cloneScope()
	nextHooks := make([]Hooks, len(c.hooks)+1)
	copy(nextHooks, c.hooks)
	nextHooks[len(c.hooks)] = h
	clone.hooks = nextHooks
	optsCopy.Hooks = append([]Hooks(nil), nextHooks...)
	return clone
}

// WithRawStrings returns an immutable scoped clone with raw binary byte
// decoding for String and FixedString(N) columns toggled (defaults to true when
// called without arguments), sharing the same transport and connection pool.
func (c *Client) WithRawStrings(raw ...bool) *Client {
	clone, cfgCopy, optsCopy := c.cloneScope()
	v := true
	if len(raw) > 0 {
		v = raw[0]
	}
	cfgCopy.rawStrings = v
	optsCopy.RawStrings = v
	return clone
}

// WithSetting returns an immutable scoped clone with a single CoordinatorDB
// per-query SETTING attached (emitted as &<name>=<val> on execute and insert
// requests, never on session_close=1), sharing the same transport and
// connection pool. Inherited by [*Session] and [*Tx] created from the clone.
//
// Example:
//
//	asyncClient := cdb.WithSetting("async_insert", true).
//		WithSetting("wait_for_async_insert", true)
//	defer asyncClient.Close()
func (c *Client) WithSetting(name string, value any) *Client {
	return c.WithSettings(map[string]any{name: value})
}

// WithSettings returns an immutable scoped clone merging CoordinatorDB
// per-query SETTINGS without mutating the parent client's settings, sharing
// the same transport and connection pool. Inherited by [*Session] and [*Tx]
// created from the clone.
func (c *Client) WithSettings(settings map[string]any) *Client {
	clone, cfgCopy, optsCopy := c.cloneScope()
	merged := mergeAnyMap(cfgCopy.settings, settings)
	cfgCopy.settings = merged
	optsCopy.Settings = cloneAnyMap(merged)
	return clone
}

// WithCompression returns an immutable scoped clone with optional HTTP gzip
// response compression toggled (defaults to true when called without
// arguments), sharing the same transport and connection pool.
//
// When enabled, the client sends "Accept-Encoding: gzip" and transparently
// decompresses "Content-Encoding: gzip" responses in O(1) streaming fashion
// while seamlessly reading uncompressed responses.
//
// Example:
//
//	fast := cdb.WithCompression()
//	defer fast.Close()
func (c *Client) WithCompression(enabled ...bool) *Client {
	clone, cfgCopy, optsCopy := c.cloneScope()
	v := true
	if len(enabled) > 0 {
		v = enabled[0]
	}
	cfgCopy.compression = v
	optsCopy.Compression = v
	return clone
}

// WithQueryID returns an immutable scoped clone attaching an
// X-CoordinatorDB-Query-Id correlation header to requests (validated non-empty
// and free of CR/LF/NUL when dispatched), sharing the same transport and
// connection pool. The resolved ID is surfaced on [ResponseMeta.QueryID] and
// all [Hooks] events.
//
// Example:
//
//	traced := cdb.WithQueryID("job-nightly-42")
//	defer traced.Close()
func (c *Client) WithQueryID(id string) *Client {
	clone, cfgCopy, _ := c.cloneScope()
	cfgCopy.queryID = id
	cfgCopy.queryIDSet = true
	return clone
}

// Ping verifies server reachability and (when credentials are configured)
// authentication against CoordinatorDB, returning a structured [*PingResult].
func (c *Client) Ping(ctx context.Context) (*PingResult, error) {
	if c.IsClosed() {
		return nil, ErrClosed
	}

	pingPath := "/ping"
	if c.cfg.hasCredentials() {
		pingPath = "/"
	}
	baseEP := c.cfg.baseURL()
	started := time.Now()
	c.invokeBeforeHooks(ctx, BeforeRequestEvent{
		Method:   http.MethodGet,
		Endpoint: baseEP,
		Path:     pingPath,
		Database: c.cfg.database,
		ReadOnly: true,
		Headers:  c.cfg.headers,
	})

	callCtx := ctx
	if c.timeoutOverridden || c.cfg.queryTimeout > 0 || len(c.cfg.headers) > 0 {
		callCtx = withPingOverrides(ctx, pingOverrides{
			timeout:          c.cfg.queryTimeout,
			noDefaultTimeout: c.timeoutOverridden && c.cfg.queryTimeout == 0,
			headers:          c.cfg.headers,
		})
	}

	res, err := c.root.transport.Ping(callCtx)
	dur := time.Since(started)
	if err != nil {
		c.invokeErrorHooks(ctx, ErrorEvent{
			Method:   http.MethodGet,
			Endpoint: baseEP,
			Path:     pingPath,
			Database: c.cfg.database,
			ReadOnly: true,
			Duration: dur,
			Err:      err,
		})
		return nil, err
	}

	ep := res.Endpoint
	if ep == "" {
		ep = baseEP
	}
	c.invokeAfterHooks(ctx, AfterResponseEvent{
		Method:     http.MethodGet,
		Endpoint:   ep,
		Path:       pingPath,
		Database:   c.cfg.database,
		ReadOnly:   true,
		HTTPStatus: http.StatusOK,
		Duration:   dur,
	})
	return &res, nil
}

// Version returns the running CoordinatorDB server version via "SELECT version()".
func (c *Client) Version(ctx context.Context) (string, error) {
	res, err := c.Query(ctx, "SELECT version()", WithReadOnly())
	if err != nil {
		return "", err
	}
	return Scalar[string](res)
}

// Exec executes a SQL statement that does not return a result set (such as
// CREATE TABLE, INSERT, UPDATE, DELETE, DROP, or SYSTEM commands) and drains
// the response body so mid-stream HTTP 200 errors are always surfaced.
func (c *Client) Exec(ctx context.Context, sqlText string, opts ...RequestOption) (*ExecResult, error) {
	if c.IsClosed() {
		return nil, ErrClosed
	}
	req, err := c.buildExecRequest(sqlText, "", opts, false)
	if err != nil {
		return nil, err
	}

	method := http.MethodPost
	if req.ReadOnly {
		method = http.MethodGet
	}
	baseEP := c.cfg.baseURL()
	started := time.Now()
	c.invokeBeforeHooks(ctx, BeforeRequestEvent{
		Method:   method,
		Endpoint: baseEP,
		Path:     "/",
		Database: req.Database,
		SQL:      req.SQL,
		ReadOnly: req.ReadOnly,
		QueryID:  req.QueryID,
		Headers:  req.Headers,
	})

	resp, err := c.root.transport.Execute(ctx, req)
	if err != nil {
		c.invokeErrorHooks(ctx, ErrorEvent{
			Method:   method,
			Endpoint: baseEP,
			Path:     "/",
			Database: req.Database,
			SQL:      req.SQL,
			ReadOnly: req.ReadOnly,
			QueryID:  req.QueryID,
			Duration: time.Since(started),
			Err:      err,
		})
		return nil, err
	}
	_, copyErr := io.Copy(io.Discard, resp.Body)
	closeErr := resp.Body.Close()
	dur := time.Since(started)

	ep := resp.Endpoint
	if ep == "" {
		ep = baseEP
	}
	qid := resp.QueryID
	if qid == "" {
		qid = req.QueryID
	}
	if copyErr != nil {
		c.invokeErrorHooks(ctx, ErrorEvent{
			Method:        method,
			Endpoint:      ep,
			Path:          "/",
			Database:      req.Database,
			SQL:           req.SQL,
			ReadOnly:      req.ReadOnly,
			QueryID:       qid,
			HTTPStatus:    resp.StatusCode,
			Duration:      dur,
			InTransaction: resp.InTransaction,
			Err:           copyErr,
		})
		return nil, copyErr
	}
	if closeErr != nil {
		c.invokeErrorHooks(ctx, ErrorEvent{
			Method:        method,
			Endpoint:      ep,
			Path:          "/",
			Database:      req.Database,
			SQL:           req.SQL,
			ReadOnly:      req.ReadOnly,
			QueryID:       qid,
			HTTPStatus:    resp.StatusCode,
			Duration:      dur,
			InTransaction: resp.InTransaction,
			Err:           closeErr,
		})
		return nil, closeErr
	}

	c.invokeAfterHooks(ctx, AfterResponseEvent{
		Method:        method,
		Endpoint:      ep,
		Path:          "/",
		Database:      req.Database,
		SQL:           req.SQL,
		ReadOnly:      req.ReadOnly,
		QueryID:       qid,
		HTTPStatus:    resp.StatusCode,
		Duration:      dur,
		InTransaction: resp.InTransaction,
	})
	return &ExecResult{
		Endpoint:      ep,
		Duration:      dur,
		HTTPStatus:    resp.StatusCode,
		InTransaction: resp.InTransaction,
		QueryID:       qid,
	}, nil
}

// Query executes a result-producing SQL query and returns an O(1)-memory
// streaming [*QueryResult].
//
// CoordinatorDB's tsv_with_column_names_and_types format is appended
// automatically unless the query already ends with an explicit FORMAT clause.
// Always close the result (or consume via [All], [One], [First], [Scalar],
// [Column], or *Map methods).
func (c *Client) Query(ctx context.Context, sqlText string, opts ...RequestOption) (*QueryResult, error) {
	if c.IsClosed() {
		return nil, ErrClosed
	}
	qCfg := applyRequestOptions(opts)
	if qCfg.format != "" && qCfg.format != FormatTSVWithNamesAndTypes {
		return nil, fmt.Errorf("%w: Query requires %s (got WithFormat(%q)); use Export for other formats", ErrInvalidConfig, FormatTSVWithNamesAndTypes, qCfg.format)
	}
	req, err := c.buildExecRequest(sqlText, FormatTSVWithNamesAndTypes, opts, true)
	if err != nil {
		return nil, err
	}

	rawStrings := c.cfg.rawStrings
	if qCfg.rawStrings != nil {
		rawStrings = *qCfg.rawStrings
	}

	method := http.MethodPost
	if req.ReadOnly {
		method = http.MethodGet
	}
	baseEP := c.cfg.baseURL()
	started := time.Now()
	c.invokeBeforeHooks(ctx, BeforeRequestEvent{
		Method:   method,
		Endpoint: baseEP,
		Path:     "/",
		Database: req.Database,
		SQL:      req.SQL,
		ReadOnly: req.ReadOnly,
		QueryID:  req.QueryID,
		Headers:  req.Headers,
	})

	resp, err := c.root.transport.Execute(ctx, req)
	if err != nil {
		c.invokeErrorHooks(ctx, ErrorEvent{
			Method:   method,
			Endpoint: baseEP,
			Path:     "/",
			Database: req.Database,
			SQL:      req.SQL,
			ReadOnly: req.ReadOnly,
			QueryID:  req.QueryID,
			Duration: time.Since(started),
			Err:      err,
		})
		return nil, err
	}

	rows, err := newRowsWithOptions(resp.Body, resp.ContentType, rawStrings)
	dur := time.Since(started)
	ep := resp.Endpoint
	if ep == "" {
		ep = baseEP
	}
	qid := resp.QueryID
	if qid == "" {
		qid = req.QueryID
	}
	if err != nil {
		c.invokeErrorHooks(ctx, ErrorEvent{
			Method:        method,
			Endpoint:      ep,
			Path:          "/",
			Database:      req.Database,
			SQL:           req.SQL,
			ReadOnly:      req.ReadOnly,
			QueryID:       qid,
			HTTPStatus:    resp.StatusCode,
			Duration:      dur,
			InTransaction: resp.InTransaction,
			Err:           err,
		})
		return nil, err
	}

	c.invokeAfterHooks(ctx, AfterResponseEvent{
		Method:        method,
		Endpoint:      ep,
		Path:          "/",
		Database:      req.Database,
		SQL:           req.SQL,
		ReadOnly:      req.ReadOnly,
		QueryID:       qid,
		HTTPStatus:    resp.StatusCode,
		Duration:      dur,
		InTransaction: resp.InTransaction,
	})
	return &QueryResult{
		rows: rows,
		meta: ResponseMeta{
			Endpoint:      ep,
			Duration:      dur,
			HTTPStatus:    resp.StatusCode,
			InTransaction: resp.InTransaction,
			QueryID:       qid,
		},
	}, nil
}

// Export executes sqlText in the requested CoordinatorDB [Format] (such as
// [FormatParquet], [FormatArrowStream], [FormatJSONLines], [FormatCSVWithNames],
// or [FormatXLSX]) and returns a streaming [*ExportResult].
func (c *Client) Export(ctx context.Context, sqlText string, format Format, opts ...RequestOption) (*ExportResult, error) {
	if c.IsClosed() {
		return nil, ErrClosed
	}
	if format == "" {
		return nil, fmt.Errorf("%w: Export requires a non-empty Format", ErrInvalidConfig)
	}
	req, err := c.buildExecRequest(sqlText, format, opts, true)
	if err != nil {
		return nil, err
	}

	method := http.MethodPost
	if req.ReadOnly {
		method = http.MethodGet
	}
	baseEP := c.cfg.baseURL()
	started := time.Now()
	c.invokeBeforeHooks(ctx, BeforeRequestEvent{
		Method:   method,
		Endpoint: baseEP,
		Path:     "/",
		Database: req.Database,
		SQL:      req.SQL,
		ReadOnly: req.ReadOnly,
		QueryID:  req.QueryID,
		Headers:  req.Headers,
	})

	resp, err := c.root.transport.Execute(ctx, req)
	dur := time.Since(started)
	if err != nil {
		c.invokeErrorHooks(ctx, ErrorEvent{
			Method:   method,
			Endpoint: baseEP,
			Path:     "/",
			Database: req.Database,
			SQL:      req.SQL,
			ReadOnly: req.ReadOnly,
			QueryID:  req.QueryID,
			Duration: dur,
			Err:      err,
		})
		return nil, err
	}

	ep := resp.Endpoint
	if ep == "" {
		ep = baseEP
	}
	qid := resp.QueryID
	if qid == "" {
		qid = req.QueryID
	}
	c.invokeAfterHooks(ctx, AfterResponseEvent{
		Method:        method,
		Endpoint:      ep,
		Path:          "/",
		Database:      req.Database,
		SQL:           req.SQL,
		ReadOnly:      req.ReadOnly,
		QueryID:       qid,
		HTTPStatus:    resp.StatusCode,
		Duration:      dur,
		InTransaction: resp.InTransaction,
	})
	return &ExportResult{
		body:        resp.Body,
		format:      format,
		contentType: resp.ContentType,
		meta: ResponseMeta{
			Endpoint:      ep,
			Duration:      dur,
			HTTPStatus:    resp.StatusCode,
			InTransaction: resp.InTransaction,
			QueryID:       qid,
		},
	}, nil
}

// Insert inserts data into table (safely quoted via [QuoteIdentifier]).
//
// data accepts:
//   - Row slices: [][]any, []Struct, []*Struct, []map[string]any (streamed via
//     [Batch], defaulting to [FormatSQLValues])
//   - Raw formatted payloads: io.Reader, []byte, string (streamed directly with
//     an explicit [WithInsertFormat])
func (c *Client) Insert(ctx context.Context, table string, data any, opts ...InsertOption) (*InsertResult, error) {
	if c.IsClosed() {
		return nil, ErrClosed
	}
	cfg := applyInsertOptions(opts)
	if (cfg.readOnly != nil && *cfg.readOnly) || (cfg.readOnly == nil && c.cfg.readOnly) {
		return nil, newReadOnlyError("Cannot execute INSERT on a read-only client")
	}
	return insertData(ctx, c, c.rawInsert, table, data, opts)
}

func (c *Client) rawInsert(ctx context.Context, insertSQL string, format Format, src io.Reader, cfg insertConfig) (*InsertResult, error) {
	if c.IsClosed() {
		return nil, ErrClosed
	}
	if format == "" {
		return nil, fmt.Errorf("%w: Insert requires a non-empty Format", ErrInvalidConfig)
	}
	if src == nil {
		return nil, fmt.Errorf("%w: Insert source reader is nil", ErrInvalidConfig)
	}

	prefix := strings.TrimSpace(stripTrailingSemicolons(insertSQL))
	if !hasTrailingFormatClause(prefix) {
		prefix = prefix + " FORMAT " + string(format)
	}
	params, err := formatParamsMap(cfg.params)
	if err != nil {
		return nil, err
	}
	settings, err := mergeAndFormatSettings(c.cfg.settings, cfg.settings)
	if err != nil {
		return nil, err
	}
	queryID, err := resolveRequestQueryID(c.cfg.queryIDSet, c.cfg.queryID, cfg.queryIDSet, cfg.queryID)
	if err != nil {
		return nil, err
	}

	db := cfg.database
	if db == "" {
		db = c.cfg.database
	}

	timeout := cfg.timeout
	noDefaultTimeout := false
	if timeout <= 0 {
		timeout = c.cfg.queryTimeout
		if timeout == 0 && c.timeoutOverridden {
			noDefaultTimeout = true
		}
	}

	started := time.Now()
	resp, err := c.dispatchInsert(ctx, &InsertRequest{
		Database:         db,
		Query:            prefix,
		Params:           params,
		Settings:         settings,
		Headers:          mergeHeadersCaseInsensitive(c.cfg.headers, cfg.headers),
		QueryID:          queryID,
		Body:             src,
		Timeout:          timeout,
		NoDefaultTimeout: noDefaultTimeout,
	})
	if err != nil {
		return nil, err
	}
	dur := time.Since(started)
	ep := c.cfg.baseURL()
	status := http.StatusOK
	var inTx *bool
	qid := queryID
	if resp != nil {
		if resp.Endpoint != "" {
			ep = resp.Endpoint
		}
		if resp.StatusCode != 0 {
			status = resp.StatusCode
		}
		inTx = resp.InTransaction
		if resp.QueryID != "" {
			qid = resp.QueryID
		}
	}
	return &InsertResult{
		RowsSent:      0,
		Batches:       1,
		Endpoint:      ep,
		Duration:      dur,
		HTTPStatus:    status,
		InTransaction: inTx,
		QueryID:       qid,
	}, nil
}

func (c *Client) dispatchInsert(ctx context.Context, req *InsertRequest) (*InsertResponse, error) {
	baseEP := c.cfg.baseURL()
	sessionID := ""
	if req.Session != nil {
		sessionID = req.Session.ID
	}
	started := time.Now()
	c.invokeBeforeHooks(ctx, BeforeRequestEvent{
		Method:    http.MethodPost,
		Endpoint:  baseEP,
		Path:      "/",
		Database:  req.Database,
		SQL:       req.Query,
		ReadOnly:  false,
		SessionID: sessionID,
		QueryID:   req.QueryID,
		Headers:   req.Headers,
	})

	resp, err := c.root.transport.Insert(ctx, req)
	dur := time.Since(started)
	if err != nil {
		c.invokeErrorHooks(ctx, ErrorEvent{
			Method:    http.MethodPost,
			Endpoint:  baseEP,
			Path:      "/",
			Database:  req.Database,
			SQL:       req.Query,
			ReadOnly:  false,
			SessionID: sessionID,
			QueryID:   req.QueryID,
			Duration:  dur,
			Err:       err,
		})
		return nil, err
	}

	ep := baseEP
	status := http.StatusOK
	var inTx *bool
	qid := req.QueryID
	if resp != nil {
		if resp.Endpoint != "" {
			ep = resp.Endpoint
		}
		if resp.StatusCode != 0 {
			status = resp.StatusCode
		}
		inTx = resp.InTransaction
		if resp.QueryID != "" {
			qid = resp.QueryID
		}
	}
	c.invokeAfterHooks(ctx, AfterResponseEvent{
		Method:        http.MethodPost,
		Endpoint:      ep,
		Path:          "/",
		Database:      req.Database,
		SQL:           req.Query,
		ReadOnly:      false,
		SessionID:     sessionID,
		QueryID:       qid,
		HTTPStatus:    status,
		Duration:      dur,
		InTransaction: inTx,
	})
	return resp, nil
}

// Batch starts a streaming row-by-row [*Batch] insert targeting either a table
// name (safely quoted via [QuoteIdentifier]) or a full "INSERT INTO ..." statement.
//
// Example:
//
//	batch, err := cdb.Batch(ctx, "events", coordinatordb.WithBatchColumns("id", "kind", "amount"))
func (c *Client) Batch(ctx context.Context, target string, opts ...BatchOption) (*Batch, error) {
	if c.IsClosed() {
		return nil, ErrClosed
	}
	if c.cfg.readOnly {
		return nil, newReadOnlyError("Cannot prepare batch INSERT on a read-only client")
	}
	return newBatch(ctx, c, nil, target, opts...)
}

// OpenSession opens a manual stateful server-side HTTP [*Session]. The caller
// owns closing it via [Session.Close].
func (c *Client) OpenSession(opts ...SessionOption) (*Session, error) {
	if c.IsClosed() {
		return nil, ErrClosed
	}
	return newSession(c, opts...)
}

// Session opens a stateful server-side HTTP [*Session], invokes fn, and ALWAYS
// closes the server-side session (POST /?session_id=...&session_close=1) when
// fn returns or panics.
func (c *Client) Session(ctx context.Context, fn func(sess *Session) error, opts ...SessionOption) error {
	if c.IsClosed() {
		return ErrClosed
	}
	if fn == nil {
		return errors.New("coordinatordb: Session callback is nil")
	}
	sess, err := newSession(c, opts...)
	if err != nil {
		return err
	}
	defer func() {
		if p := recover(); p != nil {
			_ = sess.Close(context.Background())
			panic(p)
		}
	}()

	err = fn(sess)
	closeErr := sess.Close(ctx)
	if err != nil {
		return err
	}
	return closeErr
}

// BeginTransaction starts a manual interactive MVCC Snapshot Isolation
// transaction on a dedicated stateful HTTP session. Always defer
// tx.Rollback(ctx) and finish with tx.Commit(ctx).
func (c *Client) BeginTransaction(ctx context.Context, opts ...TxOption) (*Tx, error) {
	if c.IsClosed() {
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

// Transaction executes fn inside an interactive CoordinatorDB MVCC Snapshot
// Isolation transaction.
//
// If fn returns nil, the transaction is committed. If fn returns a non-nil
// error or panics, the transaction is rolled back and the dedicated session is
// closed. Pass [WithTxRetries] to automatically retry the entire transaction
// callback from BEGIN on [TransactionConflictError]
// ([ErrCodeTransactionConflict]).
func (c *Client) Transaction(ctx context.Context, fn func(tx *Tx) error, opts ...TxOption) error {
	if c.IsClosed() {
		return ErrClosed
	}
	if fn == nil {
		return errors.New("coordinatordb: Transaction callback is nil")
	}
	cfg := applyTxOptions(opts)
	return runTxWithRetries(ctx, cfg, func() (*Tx, error) {
		return c.BeginTransaction(ctx, opts...)
	}, fn)
}

func (c *Client) buildExecRequest(query string, fixedFormat Format, opts []RequestOption, lockFormat bool) (*ExecuteRequest, error) {
	qCfg := applyRequestOptions(opts)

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
	settings, err := mergeAndFormatSettings(c.cfg.settings, qCfg.settings)
	if err != nil {
		return nil, err
	}
	queryID, err := resolveRequestQueryID(c.cfg.queryIDSet, c.cfg.queryID, qCfg.queryIDSet, qCfg.queryID)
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

	timeout := qCfg.timeout
	noDefaultTimeout := false
	if timeout <= 0 {
		timeout = c.cfg.queryTimeout
		if timeout == 0 && c.timeoutOverridden {
			noDefaultTimeout = true
		}
	}

	return &ExecuteRequest{
		Database:         db,
		SQL:              preparedSQL,
		Params:           params,
		Settings:         settings,
		Headers:          mergeHeadersCaseInsensitive(c.cfg.headers, qCfg.headers),
		QueryID:          queryID,
		Compression:      c.cfg.compression,
		ReadOnly:         readOnly,
		Timeout:          timeout,
		NoDefaultTimeout: noDefaultTimeout,
	}, nil
}

func formatParamsMap(params map[string]any) (map[string]string, error) {
	if len(params) == 0 {
		return nil, nil
	}
	out := make(map[string]string, len(params))
	for k, v := range params {
		if strings.TrimSpace(k) == "" {
			return nil, fmt.Errorf("%w: named parameter key cannot be empty", ErrInvalidConfig)
		}
		formatted, err := formatHTTPParam(v)
		if err != nil {
			return nil, fmt.Errorf("coordinatordb: parameter %q: %w", k, err)
		}
		out[k] = formatted
	}
	return out, nil
}
