package coordinatordb

import (
	"bufio"
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"reflect"
	"sort"
	"strings"
	"sync"
	"time"
)

// Batch streams rows into CoordinatorDB via a chunked HTTP INSERT request with
// O(1) client memory, avoiding [ErrCodeTooManyParts] on MergeColumns tables.
//
// Configure columns, auto-flush size, format, per-query settings, and
// correlation IDs with [BatchOption] helpers ([WithBatchColumns],
// [WithBatchSize], [WithBatchFormat], [WithBatchSetting], [WithBatchQueryID]).
//
// Typical usage:
//
//	batch, err := cdb.Batch(ctx, "events",
//		coordinatordb.WithBatchColumns("id", "kind", "amount"),
//		coordinatordb.WithBatchSize(5_000),
//	)
//	if err != nil {
//		return err
//	}
//	defer batch.Abort()
//
//	for _, ev := range events {
//		if err := batch.AppendStruct(&ev); err != nil {
//			return err
//		}
//	}
//	res, err := batch.Send()
type Batch struct {
	client    *Client
	session   *Session // optional stateful HTTP session binding
	ctx       context.Context
	cfg       batchConfig
	settings  map[string]string
	queryID   string
	baseQuery string // "INSERT INTO ..." without trailing " FORMAT <fmt>"
	query     string // "INSERT INTO ... FORMAT <fmt>"
	columns   []string
	fromTable bool

	mu             sync.Mutex
	started        time.Time
	pw             *io.PipeWriter
	bw             *bufio.Writer
	doneCh         chan batchFlushResult
	inFlight       bool
	pending        int
	rowsSent       int64
	batches        int
	lastEndpoint   string
	lastHTTPStatus int
	lastInTx       *bool
	lastQueryID    string
	closed         bool
	aborted        bool
	firstErr       error
	rowBuf         []byte
}

type batchFlushResult struct {
	resp *InsertResponse
	err  error
}

func newBatch(ctx context.Context, client *Client, session *Session, target string, opts ...BatchOption) (*Batch, error) {
	cfg := applyBatchOptions(opts)
	if cfg.format != FormatSQLValues && cfg.format != FormatTSV {
		return nil, fmt.Errorf("%w: unsupported batch format %q (supported: FormatSQLValues, FormatTSV)", ErrInvalidConfig, cfg.format)
	}

	var baseSettings map[string]any
	var baseQIDSet bool
	var baseQID string
	if session != nil {
		baseSettings = session.settings
		baseQIDSet = session.queryIDSet
		baseQID = session.queryID
	} else if client != nil && client.cfg != nil {
		baseSettings = client.cfg.settings
		baseQIDSet = client.cfg.queryIDSet
		baseQID = client.cfg.queryID
	}
	settings, err := mergeAndFormatSettings(baseSettings, cfg.settings)
	if err != nil {
		return nil, err
	}
	queryID, err := resolveRequestQueryID(baseQIDSet, baseQID, cfg.queryIDSet, cfg.queryID)
	if err != nil {
		return nil, err
	}

	trimmed := strings.TrimSpace(target)
	if trimmed == "" {
		return nil, fmt.Errorf("%w: Batch target cannot be empty", ErrInvalidConfig)
	}

	var baseQuery string
	var cols []string
	var fromTable bool
	if strings.EqualFold(leadingKeyword(trimmed), "INSERT") {
		var err error
		baseQuery, cols, err = normalizeBatchInsertBase(trimmed)
		if err != nil {
			return nil, err
		}
	} else {
		var err error
		baseQuery, err = buildQuotedInsertTarget(trimmed, cfg.columns)
		if err != nil {
			return nil, err
		}
		cols = append([]string(nil), cfg.columns...)
		fromTable = true
	}

	return &Batch{
		client:    client,
		session:   session,
		ctx:       ctx,
		cfg:       cfg,
		settings:  settings,
		queryID:   queryID,
		baseQuery: baseQuery,
		query:     baseQuery + " FORMAT " + string(cfg.format),
		columns:   cols,
		fromTable: fromTable,
		started:   time.Now(),
		rowBuf:    make([]byte, 0, 512),
	}, nil
}

// Append writes a single row of positional values into the streaming batch.
func (b *Batch) Append(values ...any) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.appendLocked(values)
}

func (b *Batch) appendLocked(values []any) error {
	if b.closed || b.aborted {
		return ErrClosed
	}
	if b.firstErr != nil {
		return b.firstErr
	}
	if len(values) == 0 {
		return errors.New("coordinatordb: Batch.Append requires at least one value")
	}

	b.rowBuf = b.rowBuf[:0]
	var err error
	if b.cfg.format == FormatTSV {
		b.rowBuf, err = appendBatchTSVRow(b.rowBuf, values)
	} else {
		b.rowBuf, err = appendBatchValuesRow(b.rowBuf, values)
	}
	if err != nil {
		return err
	}

	if err := b.ensureStreamLocked(); err != nil {
		return err
	}

	if _, err := b.bw.Write(b.rowBuf); err != nil {
		return b.handleWriteErrorLocked(err)
	}
	b.pending++

	if b.cfg.batchSize > 0 && b.pending >= b.cfg.batchSize {
		return b.flushLocked()
	}
	return nil
}

// AppendStruct extracts field values from a struct (or pointer to struct) and
// appends them as a row.
//
// If the batch specifies an explicit column list (via [WithBatchColumns] or
// "INSERT INTO events (id, kind, amount)"), fields are matched by `cdb:"..."` /
// `db:"..."` tags or field names in that exact column order. Otherwise, exported
// struct fields are appended in declaration order.
func (b *Batch) AppendStruct(src any) error {
	if src == nil {
		return errors.New("coordinatordb: Batch.AppendStruct requires a non-nil struct or pointer to struct")
	}
	rv := reflect.ValueOf(src)
	if rv.Kind() == reflect.Pointer {
		if rv.IsNil() {
			return errors.New("coordinatordb: Batch.AppendStruct received nil struct pointer")
		}
		rv = rv.Elem()
	}
	if rv.Kind() != reflect.Struct {
		return fmt.Errorf("coordinatordb: Batch.AppendStruct expects struct or *struct, got %T", src)
	}

	mapping := getStructMapping(rv.Type())
	b.mu.Lock()
	defer b.mu.Unlock()

	var values []any
	if len(b.columns) > 0 {
		values = make([]any, len(b.columns))
		for i, col := range b.columns {
			fi, ok := mapping.lookup(col)
			if !ok {
				return fmt.Errorf("coordinatordb: struct %s has no field matching column %q", rv.Type(), col)
			}
			values[i] = readFieldValue(rv, fi.index)
		}
	} else {
		values = make([]any, len(mapping.fields))
		for i, fi := range mapping.fields {
			values[i] = readFieldValue(rv, fi.index)
		}
	}
	return b.appendLocked(values)
}

// AppendMap appends a row keyed by column name.
//
// If the batch already has an explicit column list, values are extracted in
// that column order (missing keys bind as SQL NULL). If the batch was opened
// with a table name without explicit columns and no rows have been written yet,
// sorted keys from the first map establish the column list automatically.
func (b *Batch) AppendMap(row map[string]any) error {
	if len(row) == 0 {
		return errors.New("coordinatordb: Batch.AppendMap requires a non-empty map")
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	if b.closed || b.aborted {
		return ErrClosed
	}
	if b.firstErr != nil {
		return b.firstErr
	}

	if len(b.columns) == 0 {
		if b.inFlight || b.rowsSent > 0 || !b.fromTable {
			return fmt.Errorf("%w: Batch.AppendMap requires explicit columns when appending to an active or raw-SQL batch", ErrInvalidConfig)
		}
		cols := make([]string, 0, len(row))
		for k := range row {
			if strings.TrimSpace(k) == "" {
				return fmt.Errorf("%w: column name cannot be empty", ErrInvalidConfig)
			}
			cols = append(cols, k)
		}
		sort.Strings(cols)
		var sb strings.Builder
		sb.WriteString(b.baseQuery)
		sb.WriteString(" (")
		for i, col := range cols {
			if i > 0 {
				sb.WriteString(", ")
			}
			sb.WriteString(QuoteIdentifier(col))
		}
		sb.WriteByte(')')
		b.columns = cols
		b.baseQuery = sb.String()
		b.query = b.baseQuery + " FORMAT " + string(b.cfg.format)
	}

	values := make([]any, len(b.columns))
	for i, col := range b.columns {
		values[i] = row[col]
	}
	return b.appendLocked(values)
}

// Flush finishes the current in-flight INSERT request and waits for server
// acknowledgment. You may continue calling [Batch.Append] afterwards.
func (b *Batch) Flush() error {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.closed || b.aborted {
		return ErrClosed
	}
	if b.firstErr != nil {
		return b.firstErr
	}
	return b.flushLocked()
}

// Send flushes any remaining buffered rows, waits for the server to commit the
// INSERT, closes the batch, and returns [*InsertResult] with [ResponseMeta].
// Calling Send with zero pending rows succeeds and returns an empty InsertResult.
func (b *Batch) Send() (*InsertResult, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.aborted {
		return nil, ErrClosed
	}
	if b.closed {
		if b.firstErr != nil {
			return nil, b.firstErr
		}
		return b.resultLocked(), nil
	}
	err := b.flushLocked()
	b.closed = true
	if err != nil {
		return nil, err
	}
	return b.resultLocked(), nil
}

func (b *Batch) resultLocked() *InsertResult {
	qid := b.lastQueryID
	if qid == "" {
		qid = b.queryID
	}
	return &InsertResult{
		RowsSent:      b.rowsSent,
		Batches:       b.batches,
		Endpoint:      b.lastEndpoint,
		Duration:      time.Since(b.started),
		HTTPStatus:    b.lastHTTPStatus,
		InTransaction: b.lastInTx,
		QueryID:       qid,
	}
}

// Abort cancels any in-flight streaming INSERT without committing pending rows.
// Safe to call in a defer after [Executor.Batch]; it is a no-op once [Batch.Send] completes.
func (b *Batch) Abort() error {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.closed || b.aborted {
		return nil
	}
	b.aborted = true
	if b.inFlight && b.pw != nil {
		_ = b.pw.CloseWithError(errors.New("coordinatordb: batch aborted"))
		<-b.doneCh
		b.inFlight = false
		b.pw = nil
		b.bw = nil
		b.pending = 0
	}
	return nil
}

// RowsSent returns the total number of rows confirmed inserted by the server.
func (b *Batch) RowsSent() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.rowsSent
}

func (b *Batch) ensureStreamLocked() error {
	if b.inFlight {
		return nil
	}
	pr, pw := io.Pipe()
	doneCh := make(chan batchFlushResult, 1)

	db := b.cfg.database
	if db == "" && b.session == nil {
		db = b.client.cfg.database
	}

	timeout := b.cfg.timeout
	noDefaultTimeout := false
	if timeout <= 0 {
		timeout = b.client.cfg.queryTimeout
		if timeout == 0 && b.client.timeoutOverridden {
			noDefaultTimeout = true
		}
	}

	req := &InsertRequest{
		Database:         db,
		Query:            b.query,
		Settings:         b.settings,
		Headers:          mergeHeadersCaseInsensitive(b.client.cfg.headers, b.cfg.headers),
		QueryID:          b.queryID,
		Body:             pr,
		Timeout:          timeout,
		NoDefaultTimeout: noDefaultTimeout,
	}

	go func() {
		var resp *InsertResponse
		var err error
		if b.session != nil {
			resp, err = b.session.executeInsert(b.ctx, req)
		} else {
			resp, err = b.client.dispatchInsert(b.ctx, req)
		}
		_ = pr.Close()
		doneCh <- batchFlushResult{resp: resp, err: err}
	}()

	b.pw = pw
	b.bw = bufio.NewWriterSize(pw, 64*1024)
	b.doneCh = doneCh
	b.inFlight = true
	return nil
}

func (b *Batch) flushLocked() error {
	if !b.inFlight {
		return b.firstErr
	}
	flushErr := b.bw.Flush()
	closeErr := b.pw.Close()
	res := <-b.doneCh

	flushedRows := b.pending
	b.inFlight = false
	b.pw = nil
	b.bw = nil
	b.pending = 0

	if res.err != nil {
		b.firstErr = res.err
		return res.err
	}
	if flushErr != nil {
		b.firstErr = flushErr
		return flushErr
	}
	if closeErr != nil {
		b.firstErr = closeErr
		return closeErr
	}
	b.rowsSent += int64(flushedRows)
	b.batches++
	if res.resp != nil {
		b.lastEndpoint = res.resp.Endpoint
		b.lastHTTPStatus = res.resp.StatusCode
		b.lastInTx = res.resp.InTransaction
		if res.resp.QueryID != "" {
			b.lastQueryID = res.resp.QueryID
		}
	}
	return nil
}

func (b *Batch) handleWriteErrorLocked(writeErr error) error {
	_ = b.pw.CloseWithError(writeErr)
	res := <-b.doneCh
	b.inFlight = false
	b.pw = nil
	b.bw = nil
	b.pending = 0
	if res.err != nil {
		b.firstErr = res.err
		return res.err
	}
	b.firstErr = writeErr
	return writeErr
}

func appendBatchValuesRow(dst []byte, values []any) ([]byte, error) {
	dst = append(dst, '(')
	for i, v := range values {
		if i > 0 {
			dst = append(dst, ',')
		}
		lit, err := formatSQLLiteral(v)
		if err != nil {
			return nil, fmt.Errorf("coordinatordb: batch column %d: %w", i+1, err)
		}
		dst = append(dst, lit...)
	}
	dst = append(dst, ')', '\n')
	return dst, nil
}

func appendBatchTSVRow(dst []byte, values []any) ([]byte, error) {
	for i, v := range values {
		if i > 0 {
			dst = append(dst, '\t')
		}
		formatted, isNull, err := formatTSVCellValue(v)
		if err != nil {
			return nil, fmt.Errorf("coordinatordb: batch column %d: %w", i+1, err)
		}
		if isNull {
			dst = append(dst, '\\', 'N')
		} else {
			dst = appendTSVEscaped(dst, []byte(formatted))
		}
	}
	dst = append(dst, '\n')
	return dst, nil
}

func formatTSVCellValue(v any) (string, bool, error) {
	if v == nil {
		return "", true, nil
	}
	if nv, ok := v.(nullableValue); ok {
		inner, valid := nv.nullUnwrap()
		if !valid {
			return "", true, nil
		}
		return formatTSVCellValue(inner)
	}
	rv := reflect.ValueOf(v)
	if rv.Kind() == reflect.Pointer && rv.IsNil() {
		return "", true, nil
	}
	switch val := v.(type) {
	case []byte:
		if val == nil {
			return "", true, nil
		}
		return string(val), false, nil
	case json.RawMessage:
		if val == nil {
			return "", true, nil
		}
		return string(val), false, nil
	case netip.Addr:
		if !val.IsValid() {
			return "", true, nil
		}
		return val.String(), false, nil
	}
	if valuer, ok := v.(driver.Valuer); ok {
		dv, err := valuer.Value()
		if err != nil {
			return "", false, err
		}
		if dv == nil {
			return "", true, nil
		}
		return formatTSVCellValue(dv)
	}
	s, err := formatHTTPParam(v)
	if err != nil {
		return "", false, err
	}
	return s, false, nil
}

// normalizeBatchInsertBase strips trailing semicolons and any trailing FORMAT or VALUES
// clause from an "INSERT INTO ..." statement and extracts any explicit column list.
func normalizeBatchInsertBase(insertSQL string) (string, []string, error) {
	trimmed := strings.TrimSpace(stripTrailingSemicolons(insertSQL))
	if !strings.EqualFold(leadingKeyword(trimmed), "INSERT") {
		return "", nil, fmt.Errorf("%w: Batch requires a table name or INSERT statement, got %q", ErrInvalidConfig, insertSQL)
	}

	// Strip trailing FORMAT <name> or VALUES if caller included them.
	if idx := trailingFormatClauseStart(trimmed); idx >= 0 {
		trimmed = strings.TrimSpace(trimmed[:idx])
	} else if len(trimmed) > len("VALUES") &&
		strings.EqualFold(trimmed[len(trimmed)-len("VALUES"):], "VALUES") &&
		isASCIIWhitespace(trimmed[len(trimmed)-len("VALUES")-1]) {
		trimmed = strings.TrimSpace(trimmed[:len(trimmed)-len("VALUES")])
	}

	cols := extractInsertColumnList(trimmed)
	return trimmed, cols, nil
}

// extractInsertColumnList parses column names from "INSERT INTO [db.]tbl (c1, c2, ...) [SETTINGS ...]".
// It ignores parenthesized expressions after VALUES or SETTINGS.
func extractInsertColumnList(sqlText string) []string {
	n := len(sqlText)
	i := skipWhitespaceAndComments(sqlText, 0, n)
	kw := readSQLWord(sqlText, i, n)
	if !strings.EqualFold(kw, "INSERT") {
		return nil
	}
	i = skipWhitespaceAndComments(sqlText, i+len(kw), n)
	if next := readSQLWord(sqlText, i, n); strings.EqualFold(next, "INTO") {
		i = skipWhitespaceAndComments(sqlText, i+len(next), n)
	}
	// Skip optional TABLE keyword.
	if next := readSQLWord(sqlText, i, n); strings.EqualFold(next, "TABLE") {
		i = skipWhitespaceAndComments(sqlText, i+len(next), n)
	}
	// Skip table identifier (optionally qualified: db.tbl).
	i = skipSQLIdentifier(sqlText, i, n)
	i = skipWhitespaceAndComments(sqlText, i, n)
	if i < n && sqlText[i] == '.' {
		i = skipWhitespaceAndComments(sqlText, i+1, n)
		i = skipSQLIdentifier(sqlText, i, n)
		i = skipWhitespaceAndComments(sqlText, i, n)
	}
	if i >= n || sqlText[i] != '(' {
		return nil
	}
	// Find matching ')'.
	start := i
	depth := 0
	end := -1
	for j := start; j < n; j++ {
		c := sqlText[j]
		if c == '-' && j+1 < n && sqlText[j+1] == '-' {
			j = skipLineComment(sqlText, j+2, n) - 1
			continue
		}
		if c == '#' && j+1 < n && (sqlText[j+1] == '!' || sqlText[j+1] == ' ') {
			j = skipLineComment(sqlText, j+2, n) - 1
			continue
		}
		if c == '/' && j+1 < n && sqlText[j+1] == '*' {
			j = skipBlockComment(sqlText, j+2, n) - 1
			continue
		}
		if c == '$' {
			if tagEnd := matchDollarTag(sqlText, j, n); tagEnd > 0 {
				j = skipDollarQuoted(sqlText, j, tagEnd, n) - 1
				continue
			}
		}
		if c == '\'' || c == '"' || c == '`' {
			j = skipQuoted(sqlText, j, n, c) - 1
			continue
		}
		if c == '(' {
			depth++
		} else if c == ')' {
			depth--
			if depth == 0 {
				end = j
				break
			}
		}
	}
	if end < 0 {
		return nil
	}
	inner := sqlText[start+1 : end]
	parts := splitTopLevelCommas(inner)
	cols := make([]string, 0, len(parts))
	for _, p := range parts {
		name := unquoteSQLIdentifier(strings.TrimSpace(p))
		if name != "" {
			cols = append(cols, name)
		}
	}
	return cols
}

func skipSQLIdentifier(sqlText string, i, n int) int {
	if i >= n {
		return i
	}
	if sqlText[i] == '`' || sqlText[i] == '"' {
		return skipQuoted(sqlText, i, n, sqlText[i])
	}
	for i < n && (isSQLWordPart(sqlText[i]) || sqlText[i] == '-') {
		i++
	}
	return i
}

func readFieldValue(rv reflect.Value, index []int) any {
	v := rv
	for _, i := range index {
		if v.Kind() == reflect.Pointer {
			if v.IsNil() {
				return nil
			}
			v = v.Elem()
		}
		v = v.Field(i)
	}
	return v.Interface()
}
