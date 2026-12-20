package coordinatordb

import (
	"context"
	"reflect"
)

// Querier is implemented by [*Client], [*Session], and [*Tx], allowing generic
// helpers such as [QueryAll] and [QueryOne] to work seamlessly both outside and
// inside stateful HTTP sessions and MVCC transactions.
type Querier interface {
	Query(ctx context.Context, query string, opts ...QueryOption) (*Rows, error)
}

// RowFunc converts the current row of [*Rows] into a value of type T.
type RowFunc[T any] func(rows *Rows) (T, error)

// RowTo scans a single-column query row into a value of type T.
func RowTo[T any](rows *Rows) (T, error) {
	var v T
	if err := rows.Scan(&v); err != nil {
		return v, err
	}
	return v, nil
}

// RowToStructByName scans the current row into a struct of type T by matching
// column names against `cdb:"..."` / `db:"..."` struct tags or field names.
func RowToStructByName[T any](rows *Rows) (T, error) {
	var v T
	if err := rows.ScanStruct(&v); err != nil {
		return v, err
	}
	return v, nil
}

// RowToStructByPos scans the current row into a struct of type T in positional
// field declaration order.
func RowToStructByPos[T any](rows *Rows) (T, error) {
	var v T
	if err := rows.ScanStructByPos(&v); err != nil {
		return v, err
	}
	return v, nil
}

// RowToMap scans the current row into a map[string]any keyed by column name.
func RowToMap(rows *Rows) (map[string]any, error) {
	return rows.Map()
}

// CollectRows iterates through all remaining rows, converts each via fn, and
// always closes rows before returning.
func CollectRows[T any](rows *Rows, fn RowFunc[T]) ([]T, error) {
	defer rows.Close()
	out := make([]T, 0)
	for rows.Next() {
		item, err := fn(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// CollectOneRow expects exactly one row from rows, converts it via fn, and
// closes rows. Returns [ErrNoRows] if zero rows are returned or [ErrTooManyRows]
// if more than one row is returned.
func CollectOneRow[T any](rows *Rows, fn RowFunc[T]) (T, error) {
	defer rows.Close()
	var zero T
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return zero, err
		}
		return zero, ErrNoRows
	}
	val, err := fn(rows)
	if err != nil {
		return zero, err
	}
	if rows.Next() {
		return zero, ErrTooManyRows
	}
	if err := rows.Err(); err != nil {
		return zero, err
	}
	return val, nil
}

// QueryAll executes query on q ([*Client], [*Session], or [*Tx]) and scans
// every returned row into a strongly-typed slice []T.
//
// If T is a Go struct (other than scalar value types such as [time.Time],
// [Decimal], [BigInt], [Date], [Null], or any [database/sql.Scanner]), columns
// are matched by `cdb:"..."` / `db:"..."` tags or field names. Otherwise, T is
// scanned from a single-column result.
func QueryAll[T any](ctx context.Context, q Querier, query string, opts ...QueryOption) ([]T, error) {
	rows, err := q.Query(ctx, query, opts...)
	if err != nil {
		return nil, err
	}
	return CollectRows(rows, defaultRowFunc[T]())
}

// QueryOne executes query on q ([*Client], [*Session], or [*Tx]) and scans
// exactly one row into T.
//
// Returns [ErrNoRows] if the query returns zero rows, or [ErrTooManyRows] if
// the query returns more than one row.
func QueryOne[T any](ctx context.Context, q Querier, query string, opts ...QueryOption) (T, error) {
	var zero T
	rows, err := q.Query(ctx, query, opts...)
	if err != nil {
		return zero, err
	}
	return CollectOneRow(rows, defaultRowFunc[T]())
}

func defaultRowFunc[T any]() RowFunc[T] {
	var zero T
	t := reflect.TypeOf(zero)
	if t != nil && t.Kind() == reflect.Struct && !isScalarStructType(t) {
		return RowToStructByName[T]
	}
	return RowTo[T]
}
