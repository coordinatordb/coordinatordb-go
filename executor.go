package coordinatordb

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"reflect"
	"sort"
	"strings"
)

// Executor is the unified 5-method execution interface implemented identically
// by [*Client], [*Session], and [*Tx].
//
// Application and repository functions can accept an Executor transparently
// across stateless requests, stateful HTTP sessions, and ACID MVCC
// transactions, and pair it directly with the package-level generic helpers
// ([QueryAll], [QueryOne], [QueryFirst], [QueryScalar], [QueryColumn]) or
// safely composed SQL from [SQL] / [NewSQLBuilder]:
//
//	func listEvents(ctx context.Context, exec coordinatordb.Executor, kind string) ([]Event, error) {
//		return coordinatordb.QueryAll[Event](ctx, exec,
//			"SELECT id, kind, amount FROM events WHERE kind = ? ORDER BY id",
//			coordinatordb.WithArgs(kind),
//		)
//	}
type Executor interface {
	// Query executes a result-producing SQL query and returns an O(1)-memory
	// streaming [*QueryResult].
	Query(ctx context.Context, sql string, opts ...RequestOption) (*QueryResult, error)

	// Exec executes a DDL/DML SQL statement and drains the HTTP response body
	// so mid-stream HTTP 200 errors are always surfaced.
	Exec(ctx context.Context, sql string, opts ...RequestOption) (*ExecResult, error)

	// Insert inserts row slices ([][]any, []Struct, []*Struct, []map[string]any)
	// or raw pre-formatted payloads (io.Reader, []byte, string with
	// [WithInsertFormat]) into table (safely quoted via [QuoteIdentifier]).
	Insert(ctx context.Context, table string, data any, opts ...InsertOption) (*InsertResult, error)

	// Batch opens an O(1)-memory streaming chunked [*Batch] writer targeting
	// either a table name (quoted via [QuoteIdentifier]) or a full
	// "INSERT INTO ..." statement.
	Batch(ctx context.Context, target string, opts ...BatchOption) (*Batch, error)

	// Export streams any CoordinatorDB output [Format] without buffering the
	// full payload in memory, returning [*ExportResult].
	Export(ctx context.Context, sql string, format Format, opts ...RequestOption) (*ExportResult, error)
}

var (
	_ Executor = (*Client)(nil)
	_ Executor = (*Session)(nil)
	_ Executor = (*Tx)(nil)
)

type rawInsertFn func(ctx context.Context, insertSQL string, format Format, src io.Reader, cfg insertConfig) (*InsertResult, error)

func buildQuotedInsertTarget(table string, columns []string) (string, error) {
	if strings.TrimSpace(table) == "" {
		return "", fmt.Errorf("%w: table name cannot be empty", ErrInvalidConfig)
	}
	var sb strings.Builder
	sb.WriteString("INSERT INTO ")
	sb.WriteString(QuoteIdentifier(table))
	if len(columns) > 0 {
		sb.WriteString(" (")
		for i, col := range columns {
			if strings.TrimSpace(col) == "" {
				return "", fmt.Errorf("%w: column name cannot be empty", ErrInvalidConfig)
			}
			if i > 0 {
				sb.WriteString(", ")
			}
			sb.WriteString(QuoteIdentifier(col))
		}
		sb.WriteByte(')')
	}
	return sb.String(), nil
}

func insertData(
	ctx context.Context,
	exec Executor,
	rawInsert rawInsertFn,
	table string,
	data any,
	opts []InsertOption,
) (*InsertResult, error) {
	if strings.TrimSpace(table) == "" {
		return nil, fmt.Errorf("%w: table name cannot be empty", ErrInvalidConfig)
	}
	if data == nil {
		return nil, fmt.Errorf("%w: Insert data cannot be nil", ErrInvalidConfig)
	}

	cfg := applyInsertOptions(opts)

	// Fast paths for raw pre-formatted payloads (io.Reader, []byte, string).
	switch src := data.(type) {
	case io.Reader:
		if cfg.format == "" {
			return nil, fmt.Errorf("%w: Insert with io.Reader requires WithInsertFormat(format)", ErrInvalidConfig)
		}
		prefix, err := buildQuotedInsertTarget(table, cfg.columns)
		if err != nil {
			return nil, err
		}
		return rawInsert(ctx, prefix, cfg.format, src, cfg)
	case []byte:
		if cfg.format == "" {
			return nil, fmt.Errorf("%w: Insert with []byte requires WithInsertFormat(format)", ErrInvalidConfig)
		}
		prefix, err := buildQuotedInsertTarget(table, cfg.columns)
		if err != nil {
			return nil, err
		}
		return rawInsert(ctx, prefix, cfg.format, bytes.NewReader(src), cfg)
	case string:
		if cfg.format == "" {
			return nil, fmt.Errorf("%w: Insert with string requires WithInsertFormat(format)", ErrInvalidConfig)
		}
		prefix, err := buildQuotedInsertTarget(table, cfg.columns)
		if err != nil {
			return nil, err
		}
		return rawInsert(ctx, prefix, cfg.format, strings.NewReader(src), cfg)
	}

	batchOpts := make([]BatchOption, 0, 7)
	if cfg.database != "" {
		batchOpts = append(batchOpts, WithBatchDatabase(cfg.database))
	}
	if cfg.timeout > 0 {
		batchOpts = append(batchOpts, WithBatchTimeout(cfg.timeout))
	}
	if len(cfg.headers) > 0 {
		batchOpts = append(batchOpts, WithBatchHeaders(cfg.headers))
	}
	if len(cfg.settings) > 0 {
		batchOpts = append(batchOpts, WithBatchSettings(cfg.settings))
	}
	if cfg.queryIDSet {
		batchOpts = append(batchOpts, WithBatchQueryID(cfg.queryID))
	}
	if cfg.batchSize > 0 {
		batchOpts = append(batchOpts, WithBatchSize(cfg.batchSize))
	}
	if cfg.format != "" {
		batchOpts = append(batchOpts, WithBatchFormat(cfg.format))
	}

	// Fast path for [][]any rows.
	if rows, ok := data.([][]any); ok {
		target, err := buildQuotedInsertTarget(table, cfg.columns)
		if err != nil {
			return nil, err
		}
		batch, err := exec.Batch(ctx, target, batchOpts...)
		if err != nil {
			return nil, err
		}
		defer func() { _ = batch.Abort() }()
		for i, row := range rows {
			if err := batch.Append(row...); err != nil {
				return nil, fmt.Errorf("coordinatordb: insert row %d: %w", i, err)
			}
		}
		return batch.Send()
	}

	// Reflection paths for slices/arrays of structs, maps, or rows.
	rv := reflect.ValueOf(data)
	if rv.Kind() != reflect.Slice && rv.Kind() != reflect.Array {
		return nil, fmt.Errorf("%w: unsupported Insert data type %T (expected [][]any, slice of structs/maps, io.Reader, []byte, or string)", ErrInvalidConfig, data)
	}

	elemType := rv.Type().Elem()
	baseElemType := elemType
	for baseElemType.Kind() == reflect.Pointer {
		baseElemType = baseElemType.Elem()
	}

	// 1. Slice of structs or pointers to structs.
	if baseElemType.Kind() == reflect.Struct && !isScalarStructType(baseElemType) {
		cols := cfg.columns
		if len(cols) == 0 {
			mapping := getStructMapping(baseElemType)
			cols = make([]string, len(mapping.fields))
			for i, fi := range mapping.fields {
				cols[i] = fi.colName
			}
		}
		target, err := buildQuotedInsertTarget(table, cols)
		if err != nil {
			return nil, err
		}
		batch, err := exec.Batch(ctx, target, batchOpts...)
		if err != nil {
			return nil, err
		}
		defer func() { _ = batch.Abort() }()
		for i := 0; i < rv.Len(); i++ {
			if err := batch.AppendStruct(rv.Index(i).Interface()); err != nil {
				return nil, fmt.Errorf("coordinatordb: insert row %d: %w", i, err)
			}
		}
		return batch.Send()
	}

	// 2. Slice of maps (map[string]any or map[string]V).
	if baseElemType.Kind() == reflect.Map && baseElemType.Key().Kind() == reflect.String {
		cols := cfg.columns
		if len(cols) == 0 && rv.Len() > 0 {
			first := rv.Index(0)
			if first.Kind() == reflect.Pointer && !first.IsNil() {
				first = first.Elem()
			}
			if first.Kind() == reflect.Map && !first.IsNil() {
				keys := make([]string, 0, first.Len())
				iter := first.MapRange()
				for iter.Next() {
					keys = append(keys, iter.Key().String())
				}
				sort.Strings(keys)
				cols = keys
			}
		}
		target, err := buildQuotedInsertTarget(table, cols)
		if err != nil {
			return nil, err
		}
		batch, err := exec.Batch(ctx, target, batchOpts...)
		if err != nil {
			return nil, err
		}
		defer func() { _ = batch.Abort() }()
		for i := 0; i < rv.Len(); i++ {
			item := rv.Index(i)
			if item.Kind() == reflect.Pointer {
				if item.IsNil() {
					return nil, fmt.Errorf("coordinatordb: insert row %d: nil map pointer", i)
				}
				item = item.Elem()
			}
			vals := make([]any, len(cols))
			for j, col := range cols {
				mv := item.MapIndex(reflect.ValueOf(col).Convert(baseElemType.Key()))
				if mv.IsValid() {
					vals[j] = mv.Interface()
				} else {
					vals[j] = nil
				}
			}
			if err := batch.Append(vals...); err != nil {
				return nil, fmt.Errorf("coordinatordb: insert row %d: %w", i, err)
			}
		}
		return batch.Send()
	}

	// 3. Slice of slices (e.g. [][]string, [][]int64).
	if elemType.Kind() == reflect.Slice || elemType.Kind() == reflect.Array {
		target, err := buildQuotedInsertTarget(table, cfg.columns)
		if err != nil {
			return nil, err
		}
		batch, err := exec.Batch(ctx, target, batchOpts...)
		if err != nil {
			return nil, err
		}
		defer func() { _ = batch.Abort() }()
		for i := 0; i < rv.Len(); i++ {
			rowVal := rv.Index(i)
			vals := make([]any, rowVal.Len())
			for j := 0; j < rowVal.Len(); j++ {
				vals[j] = rowVal.Index(j).Interface()
			}
			if err := batch.Append(vals...); err != nil {
				return nil, fmt.Errorf("coordinatordb: insert row %d: %w", i, err)
			}
		}
		return batch.Send()
	}

	return nil, fmt.Errorf("%w: unsupported Insert data type %T (expected [][]any, slice of structs/maps, io.Reader, []byte, or string)", ErrInvalidConfig, data)
}
