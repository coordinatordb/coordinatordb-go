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
	"strings"
	"sync"
)

// Batch streams rows into CoordinatorDB via a chunked HTTP INSERT request with
// O(1) client memory, avoiding TOO_MANY_PARTS on MergeColumns tables.
//
// Typical usage:
//
//	batch, err := client.PrepareBatch(ctx, "INSERT INTO events (id, kind, amount)")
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
//	if err := batch.Send(); err != nil {
//		return err
//	}
type Batch struct {
	client  *Client
	session *Session // optional stateful HTTP session binding
	ctx     context.Context
	cfg     batchConfig
	query   string
	columns []string // optional column list extracted from "INSERT INTO tbl (c1, c2)"

	mu       sync.Mutex
	pw       *io.PipeWriter
	bw       *bufio.Writer
	doneCh   chan error
	inFlight bool
	pending  int
	rowsSent int64
	closed   bool
	aborted  bool
	firstErr error
	rowBuf   []byte
}

func newBatch(ctx context.Context, client *Client, session *Session, insertSQL string, opts ...BatchOption) (*Batch, error) {
	cfg := applyBatchOptions(opts)
	if cfg.format != FormatSQLValues && cfg.format != FormatTSV {
		return nil, fmt.Errorf("coordinatordb: unsupported batch format %q (supported: FormatSQLValues, FormatTSV)", cfg.format)
	}

	prefix, cols, err := normalizeBatchInsertSQL(insertSQL, cfg.format)
	if err != nil {
		return nil, err
	}

	return &Batch{
		client:  client,
		session: session,
		ctx:     ctx,
		cfg:     cfg,
		query:   prefix,
		columns: cols,
		rowBuf:  make([]byte, 0, 512),
	}, nil
}

// Append writes a single row of positional values into the streaming batch.
func (b *Batch) Append(values ...any) error {
	b.mu.Lock()
	defer b.mu.Unlock()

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
// If the INSERT statement specifies an explicit column list (such as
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
	return b.Append(values...)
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
// INSERT, and closes the batch. Calling Send with zero pending rows succeeds.
func (b *Batch) Send() error {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.aborted {
		return ErrClosed
	}
	if b.closed {
		return b.firstErr
	}
	err := b.flushLocked()
	b.closed = true
	return err
}

// Abort cancels any in-flight streaming INSERT without committing pending rows.
// Safe to call in a defer after [Client.PrepareBatch]; it is a no-op once [Batch.Send] completes.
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
	doneCh := make(chan error, 1)

	db := b.cfg.database
	if db == "" && b.session == nil {
		db = b.client.cfg.database
	}

	req := &InsertRequest{
		Database: db,
		Query:    b.query,
		Headers:  b.cfg.headers,
		Body:     pr,
		Timeout:  b.cfg.timeout,
	}

	go func() {
		var err error
		if b.session != nil {
			err = b.session.executeInsert(b.ctx, req)
		} else {
			err = b.client.transport.Insert(b.ctx, req)
		}
		_ = pr.Close()
		doneCh <- err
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
	serverErr := <-b.doneCh

	flushedRows := b.pending
	b.inFlight = false
	b.pw = nil
	b.bw = nil
	b.pending = 0

	if serverErr != nil {
		b.firstErr = serverErr
		return serverErr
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
	return nil
}

func (b *Batch) handleWriteErrorLocked(writeErr error) error {
	_ = b.pw.CloseWithError(writeErr)
	serverErr := <-b.doneCh
	b.inFlight = false
	b.pw = nil
	b.bw = nil
	b.pending = 0
	if serverErr != nil {
		b.firstErr = serverErr
		return serverErr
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

// normalizeBatchInsertSQL accepts "INSERT INTO tbl [(cols)] [SETTINGS ...] [VALUES | FORMAT ...]"
// and produces a clean "INSERT INTO tbl [(cols)] [SETTINGS ...] FORMAT <fmt>" query prefix plus
// any explicitly listed column names.
func normalizeBatchInsertSQL(insertSQL string, format Format) (string, []string, error) {
	trimmed := strings.TrimSpace(stripTrailingSemicolons(insertSQL))
	if !strings.EqualFold(leadingKeyword(trimmed), "INSERT") {
		return "", nil, fmt.Errorf("coordinatordb: PrepareBatch requires an INSERT statement, got %q", insertSQL)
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
	return trimmed + " FORMAT " + string(format), cols, nil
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
