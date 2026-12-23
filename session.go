package coordinatordb

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

// Session represents a stateful server-side CoordinatorDB HTTP session
// (backed by CoordinatorDB's session_id / session_timeout / session_check /
// session_close HTTP protocol).
//
// Session implements the unified 5-method [Executor] interface ([Session.Query],
// [Session.Exec], [Session.Insert], [Session.Batch], [Session.Export]) and
// preserves open transactions ([Session.Transaction],
// [Session.BeginTransaction]), USE <database> ([Session.UseDatabase]),
// SET settings ([Session.Set]), temporary tables, and prepared statements
// ([Session.Prepare], [Session.ExecutePrepared], [Session.Deallocate]) across
// sequential HTTP requests.
//
// CoordinatorDB enforces exclusive access per session_id; Session serializes
// operations safely. Prefer [Client.Session] for automatic cleanup, or open a
// manual session via [Client.OpenSession] and always call [Session.Close].
//
// Example:
//
//	err := cdb.Session(ctx, func(s *coordinatordb.Session) error {
//		if _, err := s.UseDatabase(ctx, "analytics"); err != nil {
//			return err
//		}
//		if _, err := s.Set(ctx, "max_workers", 4); err != nil {
//			return err
//		}
//		return s.Transaction(ctx, func(tx *coordinatordb.Tx) error {
//			_, err := tx.Insert(ctx, "events", rows)
//			return err
//		})
//	})
type Session struct {
	client      *Client
	id          string
	timeout     time.Duration
	initialDB   string
	readOnly    bool
	rawStrings  bool
	compression bool
	settings    map[string]any
	queryID     string
	queryIDSet  bool
	headers     map[string]string

	mu            sync.Mutex
	established   bool
	inTransaction bool
	activeStream  bool
	activeCloser  io.Closer
	closed        bool
}

func newSession(client *Client, opts ...SessionOption) (*Session, error) {
	cfg := applySessionOptions(opts)

	id := strings.TrimSpace(cfg.id)
	if id == "" {
		var err error
		id, err = generateSessionID()
		if err != nil {
			return nil, fmt.Errorf("coordinatordb: generate session_id: %w", err)
		}
	} else if err := validateSessionID(id); err != nil {
		return nil, err
	}

	timeout := cfg.timeout
	if timeout == 0 {
		timeout = client.cfg.sessionTimeout
	}
	if timeout < time.Second {
		return nil, fmt.Errorf("%w: session timeout must be >= 1s (got %v)", ErrInvalidConfig, timeout)
	}

	db := strings.TrimSpace(cfg.database)
	if db == "" {
		db = client.cfg.database
	}

	ro := client.cfg.readOnly
	if cfg.readOnly != nil {
		ro = *cfg.readOnly
	}

	return &Session{
		client:      client,
		id:          id,
		timeout:     timeout,
		initialDB:   db,
		readOnly:    ro,
		rawStrings:  client.cfg.rawStrings,
		compression: client.cfg.compression,
		settings:    cloneAnyMap(client.cfg.settings),
		queryID:     client.cfg.queryID,
		queryIDSet:  client.cfg.queryIDSet,
		headers:     mergeHeadersCaseInsensitive(client.cfg.headers, cfg.headers),
	}, nil
}

// ID returns the CoordinatorDB HTTP session_id for this session.
func (s *Session) ID() string {
	return s.id
}

// InTransaction reports whether the server last indicated an open transaction
// on this session (via the X-CoordinatorDB-In-Transaction response header).
func (s *Session) InTransaction() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.inTransaction
}

// IsClosed reports whether this session (or its underlying client) has been
// closed.
func (s *Session) IsClosed() bool {
	if s == nil {
		return true
	}
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	return closed || s.client.IsClosed()
}

// Exec executes a DDL/DML SQL statement on this stateful session and drains
// the HTTP response body so mid-stream HTTP 200 errors are always surfaced.
func (s *Session) Exec(ctx context.Context, query string, opts ...RequestOption) (*ExecResult, error) {
	started := time.Now()
	resp, metaSQL, metaDB, metaRO, sentQID, err := s.execute(ctx, query, "", opts, false, false)
	if err != nil {
		return nil, err
	}
	_, copyErr := io.Copy(io.Discard, resp.Body)
	closeErr := resp.Body.Close()
	dur := time.Since(started)

	method := http.MethodPost
	if metaRO {
		method = http.MethodGet
	}
	ep := resp.Endpoint
	if ep == "" {
		ep = s.client.cfg.baseURL()
	}
	qid := resp.QueryID
	if qid == "" {
		qid = sentQID
	}
	if copyErr != nil {
		s.client.invokeErrorHooks(ctx, ErrorEvent{
			Method:        method,
			Endpoint:      ep,
			Path:          "/",
			Database:      metaDB,
			SQL:           metaSQL,
			ReadOnly:      metaRO,
			SessionID:     s.id,
			QueryID:       qid,
			HTTPStatus:    resp.StatusCode,
			Duration:      dur,
			InTransaction: resp.InTransaction,
			Err:           copyErr,
		})
		return nil, copyErr
	}
	if closeErr != nil {
		s.client.invokeErrorHooks(ctx, ErrorEvent{
			Method:        method,
			Endpoint:      ep,
			Path:          "/",
			Database:      metaDB,
			SQL:           metaSQL,
			ReadOnly:      metaRO,
			SessionID:     s.id,
			QueryID:       qid,
			HTTPStatus:    resp.StatusCode,
			Duration:      dur,
			InTransaction: resp.InTransaction,
			Err:           closeErr,
		})
		return nil, closeErr
	}
	s.client.invokeAfterHooks(ctx, AfterResponseEvent{
		Method:        method,
		Endpoint:      ep,
		Path:          "/",
		Database:      metaDB,
		SQL:           metaSQL,
		ReadOnly:      metaRO,
		SessionID:     s.id,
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

// Query executes a result-producing SQL query on this stateful session and
// returns an O(1)-memory streaming [*QueryResult].
func (s *Session) Query(ctx context.Context, query string, opts ...RequestOption) (*QueryResult, error) {
	qCfg := applyRequestOptions(opts)
	if qCfg.format != "" && qCfg.format != FormatTSVWithNamesAndTypes {
		return nil, fmt.Errorf("%w: Query requires %s (got WithFormat(%q)); use Export for other formats", ErrInvalidConfig, FormatTSVWithNamesAndTypes, qCfg.format)
	}
	rawStrings := s.rawStrings
	if qCfg.rawStrings != nil {
		rawStrings = *qCfg.rawStrings
	}

	started := time.Now()
	resp, metaSQL, metaDB, metaRO, sentQID, err := s.execute(ctx, query, FormatTSVWithNamesAndTypes, opts, true, true)
	if err != nil {
		return nil, err
	}
	rows, err := newRowsWithOptions(resp.Body, resp.ContentType, rawStrings)
	dur := time.Since(started)
	method := http.MethodPost
	if metaRO {
		method = http.MethodGet
	}
	ep := resp.Endpoint
	if ep == "" {
		ep = s.client.cfg.baseURL()
	}
	qid := resp.QueryID
	if qid == "" {
		qid = sentQID
	}
	if err != nil {
		s.client.invokeErrorHooks(ctx, ErrorEvent{
			Method:        method,
			Endpoint:      ep,
			Path:          "/",
			Database:      metaDB,
			SQL:           metaSQL,
			ReadOnly:      metaRO,
			SessionID:     s.id,
			QueryID:       qid,
			HTTPStatus:    resp.StatusCode,
			Duration:      dur,
			InTransaction: resp.InTransaction,
			Err:           err,
		})
		return nil, err
	}
	s.client.invokeAfterHooks(ctx, AfterResponseEvent{
		Method:        method,
		Endpoint:      ep,
		Path:          "/",
		Database:      metaDB,
		SQL:           metaSQL,
		ReadOnly:      metaRO,
		SessionID:     s.id,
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

// Export streams a query result on this stateful session in any CoordinatorDB
// output [Format], returning [*ExportResult].
func (s *Session) Export(ctx context.Context, query string, format Format, opts ...RequestOption) (*ExportResult, error) {
	if format == "" {
		return nil, fmt.Errorf("%w: Export requires a non-empty Format", ErrInvalidConfig)
	}
	started := time.Now()
	resp, metaSQL, metaDB, metaRO, sentQID, err := s.executeExport(ctx, query, format, opts)
	if err != nil {
		return nil, err
	}
	dur := time.Since(started)
	method := http.MethodPost
	if metaRO {
		method = http.MethodGet
	}
	ep := resp.Endpoint
	if ep == "" {
		ep = s.client.cfg.baseURL()
	}
	qid := resp.QueryID
	if qid == "" {
		qid = sentQID
	}
	s.client.invokeAfterHooks(ctx, AfterResponseEvent{
		Method:        method,
		Endpoint:      ep,
		Path:          "/",
		Database:      metaDB,
		SQL:           metaSQL,
		ReadOnly:      metaRO,
		SessionID:     s.id,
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

// Insert inserts row slices or raw formatted payloads into table on this
// stateful session (quoting table safely via [QuoteIdentifier]).
func (s *Session) Insert(ctx context.Context, table string, data any, opts ...InsertOption) (*InsertResult, error) {
	s.mu.Lock()
	closed := s.closed || s.client.IsClosed()
	ro := s.readOnly
	s.mu.Unlock()
	if closed {
		return nil, ErrClosed
	}
	cfg := applyInsertOptions(opts)
	if (cfg.readOnly != nil && *cfg.readOnly) || (cfg.readOnly == nil && ro) {
		return nil, newReadOnlyError("Cannot execute INSERT on a read-only session")
	}
	return insertData(ctx, s, s.rawInsert, table, data, opts)
}

func (s *Session) rawInsert(ctx context.Context, insertSQL string, format Format, src io.Reader, cfg insertConfig) (*InsertResult, error) {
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
	settings, err := mergeAndFormatSettings(s.settings, cfg.settings)
	if err != nil {
		return nil, err
	}
	queryID, err := resolveRequestQueryID(s.queryIDSet, s.queryID, cfg.queryIDSet, cfg.queryID)
	if err != nil {
		return nil, err
	}

	timeout := cfg.timeout
	noDefaultTimeout := false
	if timeout <= 0 {
		timeout = s.client.cfg.queryTimeout
		if timeout == 0 && s.client.timeoutOverridden {
			noDefaultTimeout = true
		}
	}

	started := time.Now()
	resp, err := s.executeInsert(ctx, &InsertRequest{
		Database:         cfg.database,
		Query:            prefix,
		Params:           params,
		Settings:         settings,
		Headers:          cfg.headers,
		QueryID:          queryID,
		Body:             src,
		Timeout:          timeout,
		NoDefaultTimeout: noDefaultTimeout,
	})
	if err != nil {
		return nil, err
	}
	dur := time.Since(started)
	ep := s.client.cfg.baseURL()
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

// Batch starts a streaming row-by-row [*Batch] insert bound to this stateful
// session.
func (s *Session) Batch(ctx context.Context, target string, opts ...BatchOption) (*Batch, error) {
	s.mu.Lock()
	closed := s.closed || s.client.IsClosed()
	ro := s.readOnly
	s.mu.Unlock()
	if closed {
		return nil, ErrClosed
	}
	if ro {
		return nil, newReadOnlyError("Cannot prepare batch INSERT on a read-only session")
	}
	return newBatch(ctx, s.client, s, target, opts...)
}

// BeginTransaction starts a manual interactive MVCC Snapshot Isolation
// transaction on this session (borrowing the session without closing it on
// commit/rollback). Always defer tx.Rollback(ctx) and finish with tx.Commit(ctx).
func (s *Session) BeginTransaction(ctx context.Context, opts ...TxOption) (*Tx, error) {
	if s.IsClosed() {
		return nil, ErrClosed
	}
	cfg := applyTxOptions(opts)
	if err := validateTxIsolation(cfg.isolation); err != nil {
		return nil, err
	}
	ro := s.readOnly
	if cfg.readOnly != nil {
		ro = *cfg.readOnly
	}
	return startTxOnSession(ctx, s, false, ro, cfg.timeout, cfg.headers)
}

// Transaction executes fn inside an interactive MVCC Snapshot Isolation
// transaction on this session (borrowing the session without closing it).
// Pass [WithTxRetries] to retry the callback from BEGIN on
// [TransactionConflictError].
func (s *Session) Transaction(ctx context.Context, fn func(tx *Tx) error, opts ...TxOption) error {
	if s.IsClosed() {
		return ErrClosed
	}
	if fn == nil {
		return errors.New("coordinatordb: Transaction callback is nil")
	}
	cfg := applyTxOptions(opts)
	return runTxWithRetries(ctx, cfg, func() (*Tx, error) {
		return s.BeginTransaction(ctx, opts...)
	}, fn)
}

// UseDatabase switches the active database for this stateful session
// ("USE <quoted_db>").
func (s *Session) UseDatabase(ctx context.Context, db string) (*ExecResult, error) {
	if strings.TrimSpace(db) == "" {
		return nil, fmt.Errorf("%w: database name cannot be empty", ErrInvalidConfig)
	}
	return s.Exec(ctx, "USE "+QuoteIdentifier(db), WithReadWrite())
}

// Set configures a session-scoped CoordinatorDB setting
// ("SET <quoted_setting> = <sql_literal>").
func (s *Session) Set(ctx context.Context, setting string, value any) (*ExecResult, error) {
	if strings.TrimSpace(setting) == "" {
		return nil, fmt.Errorf("%w: setting name cannot be empty", ErrInvalidConfig)
	}
	lit, err := formatSQLLiteral(value)
	if err != nil {
		return nil, fmt.Errorf("coordinatordb: SET %q value: %w", setting, err)
	}
	return s.Exec(ctx, "SET "+QuoteIdentifier(setting)+" = "+lit, WithReadWrite())
}

// Prepare creates a session-scoped prepared statement
// ("PREPARE <quoted_name> AS <sql>").
func (s *Session) Prepare(ctx context.Context, name, sqlText string) (*ExecResult, error) {
	if strings.TrimSpace(name) == "" {
		return nil, fmt.Errorf("%w: prepared statement name cannot be empty", ErrInvalidConfig)
	}
	if strings.TrimSpace(sqlText) == "" {
		return nil, fmt.Errorf("%w: prepared statement SQL cannot be empty", ErrInvalidConfig)
	}
	return s.Exec(ctx, "PREPARE "+QuoteIdentifier(name)+" AS "+sqlText, WithReadWrite())
}

// ExecutePrepared executes a session-scoped prepared statement
// ("EXECUTE <quoted_name> [(args...)]") and returns a streaming [*QueryResult].
func (s *Session) ExecutePrepared(ctx context.Context, name string, args ...any) (*QueryResult, error) {
	if strings.TrimSpace(name) == "" {
		return nil, fmt.Errorf("%w: prepared statement name cannot be empty", ErrInvalidConfig)
	}
	var sb strings.Builder
	sb.WriteString("EXECUTE ")
	sb.WriteString(QuoteIdentifier(name))
	if len(args) > 0 {
		sb.WriteByte('(')
		for i, arg := range args {
			if i > 0 {
				sb.WriteString(", ")
			}
			lit, err := formatSQLLiteral(arg)
			if err != nil {
				return nil, fmt.Errorf("coordinatordb: EXECUTE %q arg %d: %w", name, i+1, err)
			}
			sb.WriteString(lit)
		}
		sb.WriteByte(')')
	}
	return s.Query(ctx, sb.String(), WithReadWrite())
}

// Deallocate removes a session-scoped prepared statement
// ("DEALLOCATE PREPARE <quoted_name>").
func (s *Session) Deallocate(ctx context.Context, name string) (*ExecResult, error) {
	if strings.TrimSpace(name) == "" {
		return nil, fmt.Errorf("%w: prepared statement name cannot be empty", ErrInvalidConfig)
	}
	return s.Exec(ctx, "DEALLOCATE PREPARE "+QuoteIdentifier(name), WithReadWrite())
}

// Close explicitly closes the server-side HTTP session (POST /?session_id=...&session_close=1),
// immediately rolling back any uncommitted transaction. Any open streaming cursor on this
// session is closed first so the server accepts session_close=1 cleanly. Safe to call multiple times.
func (s *Session) Close(ctx context.Context) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	established := s.established
	activeCloser := s.activeCloser
	s.activeCloser = nil
	s.activeStream = false
	s.inTransaction = false
	headers := cloneStringMap(s.headers)
	s.mu.Unlock()

	if activeCloser != nil {
		_ = activeCloser.Close()
	}

	if !established || s.client.IsClosed() {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if len(headers) > 0 {
		ctx = withSessionCloseHeaders(ctx, headers)
	}
	return s.client.root.transport.CloseSession(ctx, s.id)
}

func (s *Session) execute(ctx context.Context, query string, defaultFormat Format, opts []RequestOption, useFormat bool, trackStream bool) (*ExecuteResponse, string, string, bool, string, error) {
	qCfg := applyRequestOptions(opts)

	boundSQL, err := bindPositional(query, qCfg.args)
	if err != nil {
		return nil, "", "", false, "", err
	}

	preparedSQL := boundSQL
	if useFormat {
		preparedSQL = prepareForFormat(boundSQL, defaultFormat)
	} else if qCfg.format != "" {
		preparedSQL = prepareForFormat(boundSQL, qCfg.format)
	}

	params, err := formatParamsMap(qCfg.params)
	if err != nil {
		return nil, "", "", false, "", err
	}
	settings, err := mergeAndFormatSettings(s.settings, qCfg.settings)
	if err != nil {
		return nil, "", "", false, "", err
	}
	queryID, err := resolveRequestQueryID(s.queryIDSet, s.queryID, qCfg.queryIDSet, qCfg.queryID)
	if err != nil {
		return nil, "", "", false, "", err
	}

	return s.sendExecute(ctx, preparedSQL, qCfg.database, params, settings, qCfg.headers, queryID, qCfg.readOnly, qCfg.timeout, trackStream)
}

func (s *Session) executeExport(ctx context.Context, query string, format Format, opts []RequestOption) (*ExecuteResponse, string, string, bool, string, error) {
	qCfg := applyRequestOptions(opts)
	boundSQL, err := bindPositional(query, qCfg.args)
	if err != nil {
		return nil, "", "", false, "", err
	}
	preparedSQL := prepareForFormat(boundSQL, format)
	params, err := formatParamsMap(qCfg.params)
	if err != nil {
		return nil, "", "", false, "", err
	}
	settings, err := mergeAndFormatSettings(s.settings, qCfg.settings)
	if err != nil {
		return nil, "", "", false, "", err
	}
	queryID, err := resolveRequestQueryID(s.queryIDSet, s.queryID, qCfg.queryIDSet, qCfg.queryID)
	if err != nil {
		return nil, "", "", false, "", err
	}
	return s.sendExecute(ctx, preparedSQL, qCfg.database, params, settings, qCfg.headers, queryID, qCfg.readOnly, qCfg.timeout, true)
}

func (s *Session) sendExecute(
	ctx context.Context,
	sqlText string,
	dbOverride string,
	params map[string]string,
	settings map[string]string,
	reqHeaders map[string]string,
	queryID string,
	readOnlyOverride *bool,
	timeout time.Duration,
	trackStream bool,
) (*ExecuteResponse, string, string, bool, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed || s.client.IsClosed() {
		return nil, "", "", false, "", ErrClosed
	}
	if s.activeStream {
		return nil, "", "", false, "", ErrSessionBusy
	}

	sessionCheck := s.established
	db := dbOverride
	if db == "" && !sessionCheck {
		db = s.initialDB
	}

	effectiveRO := s.readOnly
	if readOnlyOverride != nil {
		effectiveRO = *readOnlyOverride
	}
	useGet := effectiveRO

	effectiveTimeout := timeout
	noDefaultTimeout := false
	if effectiveTimeout <= 0 {
		effectiveTimeout = s.client.cfg.queryTimeout
		if effectiveTimeout == 0 && s.client.timeoutOverridden {
			noDefaultTimeout = true
		}
	}

	mergedHeaders := mergeHeadersCaseInsensitive(s.headers, reqHeaders)
	req := &ExecuteRequest{
		Database:    db,
		SQL:         sqlText,
		Params:      params,
		Settings:    settings,
		Headers:     mergedHeaders,
		QueryID:     queryID,
		Compression: s.compression,
		Session: &SessionOptions{
			ID:      s.id,
			Timeout: s.timeout,
			Check:   sessionCheck,
		},
		ReadOnly:         useGet,
		Timeout:          effectiveTimeout,
		NoDefaultTimeout: noDefaultTimeout,
	}

	method := http.MethodPost
	if useGet {
		method = http.MethodGet
	}
	baseEP := s.client.cfg.baseURL()
	started := time.Now()
	s.client.invokeBeforeHooks(ctx, BeforeRequestEvent{
		Method:    method,
		Endpoint:  baseEP,
		Path:      "/",
		Database:  db,
		SQL:       sqlText,
		ReadOnly:  useGet,
		SessionID: s.id,
		QueryID:   queryID,
		Headers:   mergedHeaders,
	})

	resp, err := s.client.root.transport.Execute(ctx, req)
	if err != nil {
		var cdbErr *ServerError
		if errors.As(err, &cdbErr) && cdbErr.InTransaction != nil {
			s.established = true
			s.inTransaction = *cdbErr.InTransaction
		}
		s.client.invokeErrorHooks(ctx, ErrorEvent{
			Method:    method,
			Endpoint:  baseEP,
			Path:      "/",
			Database:  db,
			SQL:       sqlText,
			ReadOnly:  useGet,
			SessionID: s.id,
			QueryID:   queryID,
			Duration:  time.Since(started),
			Err:       err,
		})
		return nil, sqlText, db, useGet, queryID, err
	}

	s.established = true
	if resp.InTransaction != nil {
		s.inTransaction = *resp.InTransaction
	}
	if trackStream && resp.Body != nil {
		guard := &sessionStreamGuard{
			ReadCloser: resp.Body,
			session:    s,
		}
		s.activeStream = true
		s.activeCloser = guard
		resp.Body = guard
	}
	return resp, sqlText, db, useGet, queryID, nil
}

func (s *Session) releaseStream(guard io.Closer) {
	s.mu.Lock()
	if s.activeCloser == guard {
		s.activeCloser = nil
		s.activeStream = false
	}
	s.mu.Unlock()
}

type sessionStreamGuard struct {
	io.ReadCloser
	session *Session
	once    sync.Once
}

func (g *sessionStreamGuard) Close() error {
	err := g.ReadCloser.Close()
	g.once.Do(func() { g.session.releaseStream(g) })
	return err
}

func (s *Session) executeInsert(ctx context.Context, req *InsertRequest) (*InsertResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed || s.client.IsClosed() {
		return nil, ErrClosed
	}
	if s.activeStream {
		return nil, ErrSessionBusy
	}

	sessionCheck := s.established
	db := req.Database
	if db == "" && !sessionCheck {
		db = s.initialDB
	}

	reqCopy := *req
	reqCopy.Database = db
	reqCopy.Headers = mergeHeadersCaseInsensitive(s.headers, req.Headers)
	reqCopy.Session = &SessionOptions{
		ID:      s.id,
		Timeout: s.timeout,
		Check:   sessionCheck,
	}

	resp, err := s.client.dispatchInsert(ctx, &reqCopy)
	if err != nil {
		var cdbErr *ServerError
		if errors.As(err, &cdbErr) && cdbErr.InTransaction != nil {
			s.established = true
			s.inTransaction = *cdbErr.InTransaction
		}
		return nil, err
	}
	s.established = true
	if resp != nil && resp.InTransaction != nil {
		s.inTransaction = *resp.InTransaction
	}
	return resp, nil
}

func generateSessionID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	// RFC 4122 UUIDv4
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	var out [36]byte
	hex.Encode(out[0:8], b[0:4])
	out[8] = '-'
	hex.Encode(out[9:13], b[4:6])
	out[13] = '-'
	hex.Encode(out[14:18], b[6:8])
	out[18] = '-'
	hex.Encode(out[19:23], b[8:10])
	out[23] = '-'
	hex.Encode(out[24:36], b[10:16])
	return string(out[:]), nil
}

func validateSessionID(id string) error {
	if len(id) == 0 || len(id) > 128 {
		return fmt.Errorf("%w: session_id must be 1..128 ASCII characters", ErrInvalidConfig)
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		ok := (c >= 'A' && c <= 'Z') ||
			(c >= 'a' && c <= 'z') ||
			(c >= '0' && c <= '9') ||
			c == '.' || c == '_' || c == '-'
		if !ok {
			return fmt.Errorf("%w: invalid character %q in session_id (allowed: [A-Za-z0-9._-])", ErrInvalidConfig, c)
		}
	}
	return nil
}

func cloneStringMap(m map[string]string) map[string]string {
	if len(m) == 0 {
		return nil
	}
	cp := make(map[string]string, len(m))
	for k, v := range m {
		cp[k] = v
	}
	return cp
}

func mergeHeadersCaseInsensitive(base, override map[string]string) map[string]string {
	if len(base) == 0 && len(override) == 0 {
		return nil
	}
	out := make(map[string]string, len(base)+len(override))
	for k, v := range base {
		out[k] = v
	}
	for k, v := range override {
		for existing := range out {
			if strings.EqualFold(existing, k) {
				delete(out, existing)
			}
		}
		out[k] = v
	}
	return out
}
