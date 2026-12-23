package coordinatordb

import (
	"errors"
	"fmt"
	"io"
	"os"
	"time"
)

// ResponseMeta carries transport and execution metadata attached to every
// CoordinatorDB result object ([QueryResult], [ExecResult], [InsertResult],
// and [ExportResult]).
type ResponseMeta struct {
	// Endpoint is the base URL of the responding CoordinatorDB node
	// (e.g. "http://127.0.0.1:24702").
	Endpoint string

	// Duration is the end-to-end elapsed time of the request/execution.
	Duration time.Duration

	// HTTPStatus is the HTTP status code returned by the server (e.g. 200).
	HTTPStatus int

	// InTransaction reports the server's X-CoordinatorDB-In-Transaction header
	// value on stateful HTTP session responses (nil on stateless requests).
	InTransaction *bool

	// QueryID is the resolved query correlation ID (preferring the server-echoed
	// X-CoordinatorDB-Query-Id header if present, otherwise the client-supplied
	// query ID; empty when neither was set).
	QueryID string
}

// ExecResult reports the outcome of a DDL/DML [Executor.Exec] call.
type ExecResult struct {
	// Endpoint is the base URL of the responding CoordinatorDB node.
	Endpoint string

	// Duration is the end-to-end elapsed execution duration.
	Duration time.Duration

	// HTTPStatus is the HTTP status code returned by the server.
	HTTPStatus int

	// InTransaction reports the server's X-CoordinatorDB-In-Transaction header
	// value on stateful HTTP session responses (nil on stateless requests).
	InTransaction *bool

	// QueryID is the resolved query correlation ID (X-CoordinatorDB-Query-Id).
	QueryID string
}

// Meta returns the [ResponseMeta] for this execution.
func (r *ExecResult) Meta() ResponseMeta {
	if r == nil {
		return ResponseMeta{}
	}
	return ResponseMeta{
		Endpoint:      r.Endpoint,
		Duration:      r.Duration,
		HTTPStatus:    r.HTTPStatus,
		InTransaction: r.InTransaction,
		QueryID:       r.QueryID,
	}
}

// InsertResult reports the outcome of an [Executor.Insert] or [Batch.Send] call.
type InsertResult struct {
	// RowsSent is the number of rows confirmed inserted (0 for raw streaming
	// reader/bytes inserts where row count is determined server-side).
	RowsSent int64

	// Batches is the number of HTTP INSERT requests sent to the server.
	Batches int

	// Endpoint is the base URL of the responding CoordinatorDB node.
	Endpoint string

	// Duration is the elapsed duration of the insert operation.
	Duration time.Duration

	// HTTPStatus is the HTTP status code returned by the server.
	HTTPStatus int

	// InTransaction reports the server's X-CoordinatorDB-In-Transaction header
	// value on stateful HTTP session responses (nil on stateless requests).
	InTransaction *bool

	// QueryID is the resolved query correlation ID (X-CoordinatorDB-Query-Id).
	QueryID string
}

// Meta returns the [ResponseMeta] for this insert.
func (r *InsertResult) Meta() ResponseMeta {
	if r == nil {
		return ResponseMeta{}
	}
	return ResponseMeta{
		Endpoint:      r.Endpoint,
		Duration:      r.Duration,
		HTTPStatus:    r.HTTPStatus,
		InTransaction: r.InTransaction,
		QueryID:       r.QueryID,
	}
}

// QueryResult wraps an O(1)-memory streaming [*Rows] cursor alongside
// [ResponseMeta] and ergonomic row collectors.
//
// Either iterate row-by-row with [QueryResult.Next] / [QueryResult.Scan] /
// [QueryResult.ScanStruct] (and defer [QueryResult.Close]), or consume via a
// collector such as [All], [One], [First], [Scalar], [Column],
// [QueryResult.AllMaps], [QueryResult.OneMap], [QueryResult.FirstMap], or
// [QueryResult.Scalar] which close the stream automatically.
//
// Example:
//
//	res, err := cdb.Query(ctx, "SELECT id, kind FROM events ORDER BY id")
//	if err != nil {
//		return err
//	}
//	rows, err := coordinatordb.All[Event](res)
//	meta := res.Meta() // Endpoint, Duration, HTTPStatus, QueryID
type QueryResult struct {
	rows *Rows
	meta ResponseMeta
}

// Meta returns the [ResponseMeta] captured when the query response began.
func (r *QueryResult) Meta() ResponseMeta {
	if r == nil {
		return ResponseMeta{}
	}
	return r.meta
}

// Rows returns the underlying streaming [*Rows] cursor.
func (r *QueryResult) Rows() *Rows {
	if r == nil {
		return nil
	}
	return r.rows
}

// Columns returns the result column names in order.
func (r *QueryResult) Columns() []string {
	if r == nil || r.rows == nil {
		return nil
	}
	return r.rows.Columns()
}

// ColumnTypes returns parsed CoordinatorDB type metadata for every result column.
func (r *QueryResult) ColumnTypes() []ColumnType {
	if r == nil || r.rows == nil {
		return nil
	}
	return r.rows.ColumnTypes()
}

// Next advances the stream to the next row.
func (r *QueryResult) Next() bool {
	if r == nil || r.rows == nil {
		return false
	}
	return r.rows.Next()
}

// Scan copies the columns in the current row into dest pointers.
func (r *QueryResult) Scan(dest ...any) error {
	if r == nil || r.rows == nil {
		return ErrClosed
	}
	return r.rows.Scan(dest...)
}

// ScanStruct scans the current row into a pointer to a struct.
func (r *QueryResult) ScanStruct(dst any) error {
	if r == nil || r.rows == nil {
		return ErrClosed
	}
	return r.rows.ScanStruct(dst)
}

// ScanStructByPos scans the current row into exported struct fields in positional order.
func (r *QueryResult) ScanStructByPos(dst any) error {
	if r == nil || r.rows == nil {
		return ErrClosed
	}
	return r.rows.ScanStructByPos(dst)
}

// Values returns the current row decoded into natural Go values.
func (r *QueryResult) Values() ([]any, error) {
	if r == nil || r.rows == nil {
		return nil, ErrClosed
	}
	return r.rows.Values()
}

// Map returns the current row as a map[string]any keyed by column name.
func (r *QueryResult) Map() (map[string]any, error) {
	if r == nil || r.rows == nil {
		return nil, ErrClosed
	}
	return r.rows.Map()
}

// Err returns the first non-EOF error encountered during iteration.
func (r *QueryResult) Err() error {
	if r == nil || r.rows == nil {
		return nil
	}
	return r.rows.Err()
}

// Close closes the underlying HTTP response stream. Safe to call multiple times.
func (r *QueryResult) Close() error {
	if r == nil || r.rows == nil {
		return nil
	}
	return r.rows.Close()
}

// AllMaps materializes all remaining rows as []map[string]any and closes the stream.
func (r *QueryResult) AllMaps() ([]map[string]any, error) {
	if r == nil || r.rows == nil {
		return nil, ErrClosed
	}
	defer r.Close()
	out := make([]map[string]any, 0)
	for r.rows.Next() {
		m, err := r.rows.Map()
		if err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	if err := r.rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// OneMap expects exactly one row, returns it as map[string]any, and closes the stream.
// Returns [ErrNoRows] if zero rows are returned or [ErrTooManyRows] if more than one row is returned.
func (r *QueryResult) OneMap() (map[string]any, error) {
	if r == nil || r.rows == nil {
		return nil, ErrClosed
	}
	defer r.Close()
	if !r.rows.Next() {
		if err := r.rows.Err(); err != nil {
			return nil, err
		}
		return nil, ErrNoRows
	}
	m, err := r.rows.Map()
	if err != nil {
		return nil, err
	}
	if r.rows.Next() {
		return nil, ErrTooManyRows
	}
	if err := r.rows.Err(); err != nil {
		return nil, err
	}
	return m, nil
}

// FirstMap returns the first row as (map, true, nil), or (nil, false, nil) if
// the query produced zero rows, closing the stream in all cases.
func (r *QueryResult) FirstMap() (map[string]any, bool, error) {
	if r == nil || r.rows == nil {
		return nil, false, ErrClosed
	}
	defer r.Close()
	if !r.rows.Next() {
		if err := r.rows.Err(); err != nil {
			return nil, false, err
		}
		return nil, false, nil
	}
	m, err := r.rows.Map()
	if err != nil {
		return nil, false, err
	}
	return m, true, nil
}

// Scalar returns column 0 of the single row decoded as a natural Go value, and
// closes the stream. Returns [ErrNoRows] if zero rows are returned or
// [ErrTooManyRows] if more than one row is returned.
func (r *QueryResult) Scalar() (any, error) {
	if r == nil || r.rows == nil {
		return nil, ErrClosed
	}
	defer r.Close()
	if !r.rows.Next() {
		if err := r.rows.Err(); err != nil {
			return nil, err
		}
		return nil, ErrNoRows
	}
	if len(r.rows.colTypes) == 0 {
		return nil, errors.New("coordinatordb: Scalar called on result with 0 columns")
	}
	val, err := decodeCellNatural(r.rows.cells[0], r.rows.colTypes[0], r.rows.rawStrings)
	if err != nil {
		return nil, fmt.Errorf("coordinatordb: decode scalar column 0 (%q): %w", r.rows.columns[0], err)
	}
	if r.rows.Next() {
		return nil, ErrTooManyRows
	}
	if err := r.rows.Err(); err != nil {
		return nil, err
	}
	return val, nil
}

// ExportResult streams formatted query output (such as [FormatParquet],
// [FormatArrowStream], [FormatCSVWithNames], [FormatJSONLines], or
// [FormatXLSX]) directly from CoordinatorDB without buffering the full payload
// in memory.
//
// ExportResult implements [io.ReadCloser] and [io.WriterTo]. Always call
// [ExportResult.Close] (or consume via [ExportResult.Bytes],
// [ExportResult.WriteTo], or [ExportResult.SaveTo], which close automatically).
//
// Example:
//
//	exp, err := cdb.Export(ctx, "SELECT * FROM events", coordinatordb.FormatParquet)
//	if err != nil {
//		return err
//	}
//	defer exp.Close()
//	_, err = exp.SaveTo("events.parquet")
type ExportResult struct {
	body        io.ReadCloser
	format      Format
	contentType string
	meta        ResponseMeta
	closed      bool
}

var (
	_ io.ReadCloser = (*ExportResult)(nil)
	_ io.WriterTo   = (*ExportResult)(nil)
)

// Read streams raw exported bytes directly from the CoordinatorDB response.
func (e *ExportResult) Read(p []byte) (int, error) {
	if e == nil || e.closed || e.body == nil {
		return 0, ErrClosed
	}
	return e.body.Read(p)
}

// Close closes the underlying HTTP response stream. Safe to call multiple times.
func (e *ExportResult) Close() error {
	if e == nil || e.closed {
		return nil
	}
	e.closed = true
	if e.body != nil {
		return e.body.Close()
	}
	return nil
}

// Format returns the requested CoordinatorDB export [Format].
func (e *ExportResult) Format() Format {
	if e == nil {
		return ""
	}
	return e.format
}

// ContentType returns the server's HTTP Content-Type header for this export.
func (e *ExportResult) ContentType() string {
	if e == nil {
		return ""
	}
	return e.contentType
}

// Meta returns the [ResponseMeta] for this export request.
func (e *ExportResult) Meta() ResponseMeta {
	if e == nil {
		return ResponseMeta{}
	}
	return e.meta
}

// Bytes reads all remaining exported bytes into memory and closes the stream.
func (e *ExportResult) Bytes() ([]byte, error) {
	if e == nil || e.closed || e.body == nil {
		return nil, ErrClosed
	}
	defer e.Close()
	data, err := io.ReadAll(e.body)
	if err != nil {
		return nil, err
	}
	if closeErr := e.Close(); closeErr != nil {
		return nil, closeErr
	}
	return data, nil
}

// WriteTo streams all remaining exported bytes directly into w and closes the stream.
func (e *ExportResult) WriteTo(w io.Writer) (int64, error) {
	if e == nil || e.closed || e.body == nil {
		return 0, ErrClosed
	}
	if w == nil {
		_ = e.Close()
		return 0, errors.New("coordinatordb: ExportResult.WriteTo destination writer is nil")
	}
	defer e.Close()
	n, err := io.Copy(w, e.body)
	if err != nil {
		return n, err
	}
	if closeErr := e.Close(); closeErr != nil {
		return n, closeErr
	}
	return n, nil
}

// SaveTo streams all remaining exported bytes directly into a newly created
// file at path without buffering the payload in memory, and closes the stream.
func (e *ExportResult) SaveTo(path string) (int64, error) {
	if e == nil || e.closed || e.body == nil {
		return 0, ErrClosed
	}
	defer e.Close()
	f, err := os.Create(path)
	if err != nil {
		return 0, fmt.Errorf("coordinatordb: create export file %q: %w", path, err)
	}
	n, copyErr := io.Copy(f, e.body)
	fileCloseErr := f.Close()
	streamCloseErr := e.Close()
	if copyErr != nil {
		return n, copyErr
	}
	if fileCloseErr != nil {
		return n, fileCloseErr
	}
	if streamCloseErr != nil {
		return n, streamCloseErr
	}
	return n, nil
}
