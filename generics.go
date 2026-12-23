package coordinatordb

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
)

// RowFunc converts the current row of [*QueryResult] into a value of type T.
type RowFunc[T any] func(res *QueryResult) (T, error)

// RowTo scans a single-column query row into a value of type T.
func RowTo[T any](res *QueryResult) (T, error) {
	var v T
	if err := res.Scan(&v); err != nil {
		return v, err
	}
	return v, nil
}

// RowToStructByName scans the current row into a struct of type T by matching
// column names against `cdb:"..."` / `db:"..."` struct tags or field names.
func RowToStructByName[T any](res *QueryResult) (T, error) {
	var v T
	if err := res.ScanStruct(&v); err != nil {
		return v, err
	}
	return v, nil
}

// RowToStructByPos scans the current row into a struct of type T in positional
// field declaration order.
func RowToStructByPos[T any](res *QueryResult) (T, error) {
	var v T
	if err := res.ScanStructByPos(&v); err != nil {
		return v, err
	}
	return v, nil
}

// RowToMap scans the current row into a map[string]any keyed by column name.
func RowToMap(res *QueryResult) (map[string]any, error) {
	return res.Map()
}

// CollectRows iterates through all remaining rows of res, converts each via fn,
// and always closes res before returning.
func CollectRows[T any](res *QueryResult, fn RowFunc[T]) ([]T, error) {
	if res == nil || res.rows == nil {
		return nil, ErrClosed
	}
	defer res.Close()
	out := make([]T, 0)
	for res.Next() {
		item, err := fn(res)
		if err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	if err := res.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// CollectOneRow expects exactly one row from res, converts it via fn, and
// closes res. Returns [ErrNoRows] if zero rows are returned or [ErrTooManyRows]
// if more than one row is returned.
func CollectOneRow[T any](res *QueryResult, fn RowFunc[T]) (T, error) {
	var zero T
	if res == nil || res.rows == nil {
		return zero, ErrClosed
	}
	defer res.Close()
	if !res.Next() {
		if err := res.Err(); err != nil {
			return zero, err
		}
		return zero, ErrNoRows
	}
	val, err := fn(res)
	if err != nil {
		return zero, err
	}
	if res.Next() {
		return zero, ErrTooManyRows
	}
	if err := res.Err(); err != nil {
		return zero, err
	}
	return val, nil
}

// All materializes all remaining rows of res into a strongly-typed slice []T
// and closes res.
//
// If T is a Go struct (other than scalar value types such as [time.Time],
// [Decimal], [BigInt], [Date], [Null], or any [database/sql.Scanner]), columns
// are matched by `cdb:"..."` / `db:"..."` tags or field names. If T is
// map[string]any and the result has multiple columns (or a non-JSON/Map single
// column), each row is decoded via [QueryResult.Map]. Otherwise T is scanned
// from a single-column result.
func All[T any](res *QueryResult) ([]T, error) {
	if res == nil || res.rows == nil {
		return nil, ErrClosed
	}
	return CollectRows(res, defaultRowFunc[T](res))
}

// One expects exactly one row from res, scans it into T, and closes res.
// Returns [ErrNoRows] if zero rows are returned or [ErrTooManyRows] if more
// than one row is returned.
func One[T any](res *QueryResult) (T, error) {
	var zero T
	if res == nil || res.rows == nil {
		return zero, ErrClosed
	}
	return CollectOneRow(res, defaultRowFunc[T](res))
}

// First returns the first row of res scanned into T as (val, true, nil), or
// (zero, false, nil) if res produced zero rows, closing res in all cases.
func First[T any](res *QueryResult) (T, bool, error) {
	var zero T
	if res == nil || res.rows == nil {
		return zero, false, ErrClosed
	}
	defer res.Close()
	fn := defaultRowFunc[T](res)
	if !res.Next() {
		if err := res.Err(); err != nil {
			return zero, false, err
		}
		return zero, false, nil
	}
	val, err := fn(res)
	if err != nil {
		return zero, false, err
	}
	return val, true, nil
}

// Scalar scans column 0 of the single row of res into T and closes res.
// Returns [ErrNoRows] if zero rows are returned or [ErrTooManyRows] if more
// than one row is returned.
func Scalar[T any](res *QueryResult) (T, error) {
	var zero T
	if res == nil || res.rows == nil {
		return zero, ErrClosed
	}
	defer res.Close()
	if !res.rows.Next() {
		if err := res.rows.Err(); err != nil {
			return zero, err
		}
		return zero, ErrNoRows
	}
	if len(res.rows.colTypes) == 0 {
		return zero, errors.New("coordinatordb: Scalar called on result with 0 columns")
	}
	var val T
	if err := scanCellOpts(&val, res.rows.cells[0], res.rows.colTypes[0], res.rows.rawStrings); err != nil {
		return zero, fmt.Errorf("coordinatordb: scan scalar column 0 (%q, %s): %w", res.rows.columns[0], res.rows.colTypes[0].DatabaseType, err)
	}
	if res.rows.Next() {
		return zero, ErrTooManyRows
	}
	if err := res.rows.Err(); err != nil {
		return zero, err
	}
	return val, nil
}

// Column collects all values of a single column across all remaining rows of
// res into []T and closes res. col may be either a 0-based integer index (int)
// or a column name (string).
func Column[T any](res *QueryResult, col any) ([]T, error) {
	if res == nil || res.rows == nil {
		return nil, ErrClosed
	}
	defer res.Close()

	idx, err := resolveColumnIndex(res.rows.columns, col)
	if err != nil {
		return nil, err
	}

	out := make([]T, 0)
	for res.rows.Next() {
		var val T
		if err := scanCellOpts(&val, res.rows.cells[idx], res.rows.colTypes[idx], res.rows.rawStrings); err != nil {
			return nil, fmt.Errorf("coordinatordb: scan column %d (%q, %s): %w", idx, res.rows.columns[idx], res.rows.colTypes[idx].DatabaseType, err)
		}
		out = append(out, val)
	}
	if err := res.rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// QueryAll executes sql on exec (any [*Client], [*Session], or [*Tx]) and
// materializes all rows into a strongly-typed slice []T, closing the underlying
// stream automatically.
//
// Works directly with SQL built via [SQL] or [NewSQLBuilder]:
//
//	rows, err := coordinatordb.QueryAll[Event](ctx, cdb,
//		"SELECT id, kind, amount FROM events WHERE kind = ? ORDER BY id",
//		coordinatordb.WithArgs("purchase"),
//		coordinatordb.WithReadOnly(),
//	)
func QueryAll[T any](ctx context.Context, exec Executor, sql string, opts ...RequestOption) ([]T, error) {
	if exec == nil {
		return nil, fmt.Errorf("%w: QueryAll executor is nil", ErrInvalidConfig)
	}
	res, err := exec.Query(ctx, sql, opts...)
	if err != nil {
		return nil, err
	}
	return All[T](res)
}

// QueryOne executes sql on exec (any [*Client], [*Session], or [*Tx]), expects
// exactly one row scanned into T, and closes the stream automatically.
// Returns [ErrNoRows] if zero rows are returned or [ErrTooManyRows] if more
// than one row is returned.
//
//	ev, err := coordinatordb.QueryOne[Event](ctx, cdb,
//		"SELECT id, kind, amount FROM events WHERE id = ?",
//		coordinatordb.WithArgs(42),
//	)
func QueryOne[T any](ctx context.Context, exec Executor, sql string, opts ...RequestOption) (T, error) {
	var zero T
	if exec == nil {
		return zero, fmt.Errorf("%w: QueryOne executor is nil", ErrInvalidConfig)
	}
	res, err := exec.Query(ctx, sql, opts...)
	if err != nil {
		return zero, err
	}
	return One[T](res)
}

// QueryFirst executes sql on exec (any [*Client], [*Session], or [*Tx]) and
// returns the first row scanned into T as (val, true, nil), or
// (zero, false, nil) if zero rows are returned, closing the stream in all cases.
func QueryFirst[T any](ctx context.Context, exec Executor, sql string, opts ...RequestOption) (T, bool, error) {
	var zero T
	if exec == nil {
		return zero, false, fmt.Errorf("%w: QueryFirst executor is nil", ErrInvalidConfig)
	}
	res, err := exec.Query(ctx, sql, opts...)
	if err != nil {
		return zero, false, err
	}
	return First[T](res)
}

// QueryScalar executes sql on exec (any [*Client], [*Session], or [*Tx]),
// scans column 0 of the single row into T, and closes the stream automatically.
// Returns [ErrNoRows] if zero rows are returned or [ErrTooManyRows] if more
// than one row is returned.
//
//	total, err := coordinatordb.QueryScalar[uint64](ctx, cdb,
//		"SELECT count() FROM events",
//		coordinatordb.WithReadOnly(),
//	)
func QueryScalar[T any](ctx context.Context, exec Executor, sql string, opts ...RequestOption) (T, error) {
	var zero T
	if exec == nil {
		return zero, fmt.Errorf("%w: QueryScalar executor is nil", ErrInvalidConfig)
	}
	res, err := exec.Query(ctx, sql, opts...)
	if err != nil {
		return zero, err
	}
	return Scalar[T](res)
}

// QueryColumn executes sql on exec (any [*Client], [*Session], or [*Tx]),
// collects all values of a single column across all rows into []T, and closes
// the stream automatically. col may be either a 0-based integer index (int) or a
// column name (string).
func QueryColumn[T any](ctx context.Context, exec Executor, sql string, col any, opts ...RequestOption) ([]T, error) {
	if exec == nil {
		return nil, fmt.Errorf("%w: QueryColumn executor is nil", ErrInvalidConfig)
	}
	res, err := exec.Query(ctx, sql, opts...)
	if err != nil {
		return nil, err
	}
	return Column[T](res, col)
}

func resolveColumnIndex(columns []string, col any) (int, error) {
	switch c := col.(type) {
	case int:
		if c < 0 || c >= len(columns) {
			return -1, fmt.Errorf("%w: column index %d out of range (0..%d)", ErrInvalidConfig, c, len(columns)-1)
		}
		return c, nil
	case int32:
		return resolveColumnIndex(columns, int(c))
	case int64:
		return resolveColumnIndex(columns, int(c))
	case uint:
		return resolveColumnIndex(columns, int(c))
	case string:
		for i, name := range columns {
			if name == c {
				return i, nil
			}
		}
		for i, name := range columns {
			if strings.EqualFold(name, c) {
				return i, nil
			}
		}
		return -1, fmt.Errorf("%w: unknown column %q", ErrInvalidConfig, c)
	default:
		return -1, fmt.Errorf("%w: Column selector must be string or int, got %T", ErrInvalidConfig, col)
	}
}

var typeMapStringAny = reflect.TypeOf(map[string]any(nil))

func defaultRowFunc[T any](res *QueryResult) RowFunc[T] {
	var zero T
	t := reflect.TypeOf(zero)
	if t == typeMapStringAny {
		if res != nil && res.rows != nil && len(res.rows.colTypes) == 1 {
			bt := res.rows.colTypes[0].BaseType
			if strings.EqualFold(bt, "JSON") || strings.EqualFold(bt, "Map") {
				return RowTo[T]
			}
		}
		return func(r *QueryResult) (T, error) {
			m, err := r.Map()
			if err != nil {
				return zero, err
			}
			return any(m).(T), nil
		}
	}
	if t != nil && t.Kind() == reflect.Struct && !isScalarStructType(t) {
		return RowToStructByName[T]
	}
	return RowTo[T]
}
