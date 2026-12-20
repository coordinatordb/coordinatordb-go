package coordinatordb

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"
)

// Session represents a stateful server-side CoordinatorDB HTTP session
// (backed by CoordinatorDB's session_id / session_timeout / session_check /
// session_close HTTP protocol).
//
// A Session preserves open transactions, savepoints, USE <database>, SET
// settings, temporary tables, and PREPARE / EXECUTE / DEALLOCATE across
// sequential HTTP requests.
//
// CoordinatorDB enforces exclusive access per session_id; Session serializes
// operations safely. Always call [Session.Close] when finished so server-side
// resources and any uncommitted transaction are released immediately.
type Session struct {
	client    *Client
	id        string
	timeout   time.Duration
	initialDB string
	readOnly  bool
	headers   map[string]string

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
		client:    client,
		id:        id,
		timeout:   timeout,
		initialDB: db,
		readOnly:  ro,
		headers:   cloneStringMap(cfg.headers),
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

// Exec executes a SQL statement inside this stateful session.
func (s *Session) Exec(ctx context.Context, query string, opts ...QueryOption) error {
	resp, err := s.execute(ctx, query, "", opts, false, false)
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

// Query executes a SQL query inside this stateful session and returns a
// streaming [*Rows] cursor. Always call rows.Close() before issuing the next
// statement on the same session; otherwise subsequent operations return
// [ErrSessionBusy].
func (s *Session) Query(ctx context.Context, query string, opts ...QueryOption) (*Rows, error) {
	qCfg := applyQueryOptions(opts)
	if qCfg.format != "" && qCfg.format != FormatTSVWithNamesAndTypes {
		return nil, fmt.Errorf("coordinatordb: Query requires %s (got WithFormat(%q)); use Export for other formats", FormatTSVWithNamesAndTypes, qCfg.format)
	}
	resp, err := s.execute(ctx, query, FormatTSVWithNamesAndTypes, opts, true, true)
	if err != nil {
		return nil, err
	}
	return newRows(resp.Body, resp.ContentType)
}

// QueryRow executes a query expected to return at most one row inside this session.
func (s *Session) QueryRow(ctx context.Context, query string, opts ...QueryOption) *Row {
	rows, err := s.Query(ctx, query, opts...)
	if err != nil {
		return &Row{err: err}
	}
	return &Row{rows: rows}
}

// Export executes query inside this session in the requested [Format] and
// streams raw bytes into dst.
func (s *Session) Export(ctx context.Context, query string, format Format, dst io.Writer, opts ...QueryOption) (int64, error) {
	if format == "" {
		return 0, errors.New("coordinatordb: Export requires a non-empty Format")
	}
	if dst == nil {
		return 0, errors.New("coordinatordb: Export destination writer is nil")
	}
	resp, err := s.executeExport(ctx, query, format, opts)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	return io.Copy(dst, resp.Body)
}

// InsertReader streams pre-formatted rows from src directly into CoordinatorDB
// inside this stateful session (participating in any active transaction).
func (s *Session) InsertReader(ctx context.Context, insertSQL string, format Format, src io.Reader, opts ...QueryOption) error {
	if format == "" {
		return errors.New("coordinatordb: InsertReader requires a non-empty Format")
	}
	if src == nil {
		return errors.New("coordinatordb: InsertReader source reader is nil")
	}
	qCfg := applyQueryOptions(opts)
	if (qCfg.readOnly != nil && *qCfg.readOnly) || (qCfg.readOnly == nil && s.readOnly) {
		return &Error{
			Code:       ErrCodeReadOnly,
			Name:       "READ_ONLY",
			Message:    "Cannot execute INSERT on a read-only session",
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

	return s.executeInsert(ctx, &InsertRequest{
		Database: qCfg.database,
		Query:    prefix,
		Params:   params,
		Headers:  qCfg.headers,
		Body:     src,
		Timeout:  qCfg.timeout,
	})
}

// PrepareBatch starts a streaming batch insert bound to this stateful session
// (participating in any open transaction on this session).
func (s *Session) PrepareBatch(ctx context.Context, insertSQL string, opts ...BatchOption) (*Batch, error) {
	s.mu.Lock()
	closed := s.closed || s.client.closed.Load()
	ro := s.readOnly
	s.mu.Unlock()
	if closed {
		return nil, ErrClosed
	}
	if ro {
		return nil, &Error{
			Code:       ErrCodeReadOnly,
			Name:       "READ_ONLY",
			Message:    "Cannot prepare batch INSERT on a read-only session",
			HTTPStatus: 403,
		}
	}
	return newBatch(ctx, s.client, s, insertSQL, opts...)
}

// BeginTx starts an interactive MVCC Snapshot Isolation transaction on this session.
//
// Committing or rolling back the returned [*Tx] ends the transaction while
// keeping this [*Session] open for further use.
func (s *Session) BeginTx(ctx context.Context, opts ...TxOption) (*Tx, error) {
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

// Tx runs fn inside an interactive MVCC transaction on this session, committing
// when fn returns nil and rolling back on error or panic. Supports [WithTxRetries].
func (s *Session) Tx(ctx context.Context, fn func(tx *Tx) error, opts ...TxOption) error {
	if fn == nil {
		return errors.New("coordinatordb: Tx callback is nil")
	}
	cfg := applyTxOptions(opts)
	return runTxWithRetries(ctx, cfg, func() (*Tx, error) {
		return s.BeginTx(ctx, opts...)
	}, fn)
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

	if !established || s.client.closed.Load() {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if len(headers) > 0 {
		ctx = withSessionCloseHeaders(ctx, headers)
	}
	return s.client.transport.CloseSession(ctx, s.id)
}

func (s *Session) execute(ctx context.Context, query string, defaultFormat Format, opts []QueryOption, useFormat bool, trackStream bool) (*ExecuteResponse, error) {
	qCfg := applyQueryOptions(opts)

	boundSQL, err := bindPositional(query, qCfg.args)
	if err != nil {
		return nil, err
	}

	preparedSQL := boundSQL
	if useFormat {
		preparedSQL = prepareForFormat(boundSQL, defaultFormat)
	} else if qCfg.format != "" {
		preparedSQL = prepareForFormat(boundSQL, qCfg.format)
	}

	params, err := formatParamsMap(qCfg.params)
	if err != nil {
		return nil, err
	}

	return s.sendExecute(ctx, preparedSQL, qCfg.database, params, qCfg.headers, qCfg.readOnly, qCfg.timeout, trackStream)
}

func (s *Session) executeExport(ctx context.Context, query string, format Format, opts []QueryOption) (*ExecuteResponse, error) {
	qCfg := applyQueryOptions(opts)
	boundSQL, err := bindPositional(query, qCfg.args)
	if err != nil {
		return nil, err
	}
	preparedSQL := prepareForFormat(boundSQL, format)
	params, err := formatParamsMap(qCfg.params)
	if err != nil {
		return nil, err
	}
	return s.sendExecute(ctx, preparedSQL, qCfg.database, params, qCfg.headers, qCfg.readOnly, qCfg.timeout, true)
}

func (s *Session) sendExecute(
	ctx context.Context,
	sqlText string,
	dbOverride string,
	params map[string]string,
	reqHeaders map[string]string,
	readOnlyOverride *bool,
	timeout time.Duration,
	trackStream bool,
) (*ExecuteResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed || s.client.closed.Load() {
		return nil, ErrClosed
	}
	if s.activeStream {
		return nil, ErrSessionBusy
	}

	sessionCheck := s.established
	db := dbOverride
	if db == "" && !sessionCheck {
		db = s.initialDB
	}

	// Read-only sessions send statements via HTTP GET so the server rejects
	// DDL/DML writes with READ_ONLY; Tx explicitly overrides with WithReadWrite()
	// for transaction control statements (BEGIN READ ONLY / COMMIT / ROLLBACK / SAVEPOINT).
	effectiveRO := s.readOnly
	if readOnlyOverride != nil {
		effectiveRO = *readOnlyOverride
	}
	useGet := effectiveRO

	req := &ExecuteRequest{
		Database: db,
		SQL:      sqlText,
		Params:   params,
		Headers:  mergeHeaders(s.headers, reqHeaders),
		Session: &SessionOptions{
			ID:      s.id,
			Timeout: s.timeout,
			Check:   sessionCheck,
		},
		ReadOnly: useGet,
		Timeout:  timeout,
	}

	resp, err := s.client.transport.Execute(ctx, req)
	if err != nil {
		var cdbErr *Error
		if errors.As(err, &cdbErr) && cdbErr.InTransaction != nil {
			s.established = true
			s.inTransaction = *cdbErr.InTransaction
		}
		return nil, err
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
	return resp, nil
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

func (s *Session) executeInsert(ctx context.Context, req *InsertRequest) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed || s.client.closed.Load() {
		return ErrClosed
	}
	if s.activeStream {
		return ErrSessionBusy
	}

	sessionCheck := s.established
	db := req.Database
	if db == "" && !sessionCheck {
		db = s.initialDB
	}

	reqCopy := *req
	reqCopy.Database = db
	reqCopy.Headers = mergeHeaders(s.headers, req.Headers)
	reqCopy.Session = &SessionOptions{
		ID:      s.id,
		Timeout: s.timeout,
		Check:   sessionCheck,
	}

	err := s.client.transport.Insert(ctx, &reqCopy)
	if err != nil {
		var cdbErr *Error
		if errors.As(err, &cdbErr) && cdbErr.InTransaction != nil {
			s.established = true
			s.inTransaction = *cdbErr.InTransaction
		}
		return err
	}
	s.established = true
	return nil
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

func mergeHeaders(base, override map[string]string) map[string]string {
	if len(base) == 0 {
		return override
	}
	if len(override) == 0 {
		return base
	}
	out := make(map[string]string, len(base)+len(override))
	for k, v := range base {
		out[k] = v
	}
	for k, v := range override {
		out[k] = v
	}
	return out
}
