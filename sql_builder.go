package coordinatordb

import (
	"fmt"
	"strings"
)

// SQLFragment is an immutable, composable piece of safely constructed
// CoordinatorDB SQL.
//
// Construct fragments with [SQL], [SQLIdent], [SQLValue], [SQLList],
// [SQLListSlice], [SQLRaw], or [SQLEmpty], combine them with [SQLJoin],
// [SQLAnd], [SQLOr], and [SQLWhere], or assemble complex statements fluently
// with [NewSQLBuilder]. Pass the resulting SQL directly to any [Executor]
// method ([Client], [Session], or [Tx]) via [SQLFragment.SQL] or
// [SQLFragment.String]:
//
//	tbl, err := coordinatordb.SQLIdent("analytics", "events")
//	if err != nil {
//		return err
//	}
//	q, err := coordinatordb.SQL("SELECT id, kind FROM ? WHERE amount >= ?", tbl, 10)
//	if err != nil {
//		return err
//	}
//	rows, err := coordinatordb.QueryAll[Event](ctx, cdb, q.SQL())
type SQLFragment struct {
	sql string
}

// SQL returns the rendered SQL string for this fragment.
func (f SQLFragment) SQL() string {
	return f.sql
}

// String implements [fmt.Stringer], returning the rendered SQL string for this
// fragment.
func (f SQLFragment) String() string {
	return f.sql
}

// IsEmpty reports whether this fragment contains no non-whitespace SQL text.
func (f SQLFragment) IsEmpty() bool {
	return strings.TrimSpace(f.sql) == ""
}

// SQLEmpty returns an empty [SQLFragment].
//
// Empty fragments are automatically skipped by [SQLJoin], [SQLAnd], [SQLOr],
// [SQLWhere], and [SQLBuilder.WriteFragment], which makes optional query
// clauses concise and safe.
func SQLEmpty() SQLFragment {
	return SQLFragment{}
}

// SQLRaw wraps a trusted, caller-authored raw SQL string as a [SQLFragment]
// without escaping.
//
// Never pass untrusted user input to SQLRaw; use [SQLValue] or [SQL] for data
// values and [SQLIdent] for dynamic table, database, or column identifiers.
func SQLRaw(raw string) SQLFragment {
	return SQLFragment{sql: raw}
}

// SQLValue encodes any supported Go value as a safely escaped CoordinatorDB SQL
// literal [SQLFragment] via [FormatLiteral].
//
// Example:
//
//	val, err := coordinatordb.SQLValue("O'Reilly")
//	// val.SQL() == `'O\'Reilly'`
func SQLValue(v any) (SQLFragment, error) {
	lit, err := FormatLiteral(v)
	if err != nil {
		return SQLFragment{}, err
	}
	return SQLFragment{sql: lit}, nil
}

// SQLIdent safely quotes one or more SQL identifier parts (for example a column
// name, table name, or dot-qualified "database"."table" reference) using
// [QuoteIdentifier] (which escapes both backslash and double-quote characters)
// and joins them with ".".
//
// Returns [ErrInvalidConfig] if no parts are provided or if any part is empty
// or whitespace-only.
//
// Example:
//
//	tbl, err := coordinatordb.SQLIdent("analytics", "events")
//	// tbl.SQL() == `"analytics"."events"`
func SQLIdent(parts ...string) (SQLFragment, error) {
	if len(parts) == 0 {
		return SQLFragment{}, fmt.Errorf("%w: SQLIdent requires at least one identifier part", ErrInvalidConfig)
	}
	var sb strings.Builder
	for i, part := range parts {
		if strings.TrimSpace(part) == "" {
			return SQLFragment{}, fmt.Errorf("%w: SQLIdent part %d cannot be empty", ErrInvalidConfig, i)
		}
		if i > 0 {
			sb.WriteByte('.')
		}
		sb.WriteString(QuoteIdentifier(part))
	}
	return SQLFragment{sql: sb.String()}, nil
}

// SQLList formats one or more values as a comma-separated [SQLFragment] suitable
// for IN (...) lists, VALUES tuples, or SELECT column lists.
//
// Any element that is a [SQLFragment] (or non-nil [*SQLFragment]) is spliced
// directly via [SQLFragment.SQL]; all other values are encoded safely via
// [FormatLiteral]. Returns [ErrInvalidConfig] if values is empty.
//
// Example:
//
//	list, err := coordinatordb.SQLList("click", "purchase")
//	// list.SQL() == `'click', 'purchase'`
func SQLList(values ...any) (SQLFragment, error) {
	if len(values) == 0 {
		return SQLFragment{}, fmt.Errorf("%w: SQLList requires at least one value", ErrInvalidConfig)
	}
	var sb strings.Builder
	for i, v := range values {
		if i > 0 {
			sb.WriteString(", ")
		}
		part, err := formatSQLArg(v)
		if err != nil {
			return SQLFragment{}, fmt.Errorf("coordinatordb: SQLList element %d: %w", i+1, err)
		}
		sb.WriteString(part)
	}
	return SQLFragment{sql: sb.String()}, nil
}

// SQLListSlice formats a typed Go slice (such as []int, []uint64, []string, or
// []SQLFragment) as a comma-separated [SQLFragment].
//
// Any element whose dynamic value is a [SQLFragment] (or non-nil [*SQLFragment])
// is spliced directly; all other elements are encoded safely via
// [FormatLiteral]. Returns [ErrInvalidConfig] if values is empty.
//
// Example:
//
//	ids, err := coordinatordb.SQLListSlice([]uint64{10, 20, 30})
//	// ids.SQL() == `10, 20, 30`
//	q, err := coordinatordb.SQL("SELECT * FROM events WHERE id IN (?)", ids)
func SQLListSlice[T any](values []T) (SQLFragment, error) {
	if len(values) == 0 {
		return SQLFragment{}, fmt.Errorf("%w: SQLListSlice requires at least one value", ErrInvalidConfig)
	}
	var sb strings.Builder
	for i, v := range values {
		if i > 0 {
			sb.WriteString(", ")
		}
		part, err := formatSQLArg(v)
		if err != nil {
			return SQLFragment{}, fmt.Errorf("coordinatordb: SQLListSlice element %d: %w", i+1, err)
		}
		sb.WriteString(part)
	}
	return SQLFragment{sql: sb.String()}, nil
}

// SQL builds a [SQLFragment] from template by substituting every unquoted,
// uncommented '?' placeholder with the corresponding argument in args.
//
// Placeholders inside single-quoted strings, double-quoted or backtick-quoted
// identifiers, dollar-quoted strings ($$...$$ or $tag$...$tag$), line comments
// (-- or # ), and nested block comments (/* ... */) are left untouched.
//
// When an argument is a [SQLFragment] (or non-nil [*SQLFragment]), its SQL
// text is spliced directly so fragments from [SQLIdent], [SQLList],
// [SQLListSlice], [SQLWhere], or nested [SQL] calls compose cleanly. All other
// arguments are safely escaped as CoordinatorDB SQL literals via
// [FormatLiteral].
//
// Returns [ErrInvalidConfig] if the number of '?' placeholders does not match
// len(args).
//
// Example:
//
//	tbl, _ := coordinatordb.SQLIdent("events")
//	ids, _ := coordinatordb.SQLListSlice([]uint64{1, 2, 3})
//	q, err := coordinatordb.SQL(
//		"SELECT id, kind FROM ? WHERE id IN (?) AND kind = ?",
//		tbl, ids, "purchase",
//	)
func SQL(template string, args ...any) (SQLFragment, error) {
	parts := splitPlaceholders(template)
	expected := len(parts) - 1
	if expected != len(args) {
		return SQLFragment{}, fmt.Errorf("%w: SQL template has %d '?' placeholder(s), got %d argument(s)", ErrInvalidConfig, expected, len(args))
	}
	if expected == 0 {
		return SQLFragment{sql: template}, nil
	}
	var sb strings.Builder
	sb.Grow(len(template) + len(args)*16)
	for i, arg := range args {
		sb.WriteString(parts[i])
		rendered, err := formatSQLArg(arg)
		if err != nil {
			return SQLFragment{}, fmt.Errorf("coordinatordb: SQL argument %d: %w", i+1, err)
		}
		sb.WriteString(rendered)
	}
	sb.WriteString(parts[len(parts)-1])
	return SQLFragment{sql: sb.String()}, nil
}

// SQLJoin concatenates all non-empty fragments in parts with sep.
//
// Empty fragments (where [SQLFragment.IsEmpty] is true) are skipped. If all
// fragments are empty, SQLJoin returns [SQLEmpty].
func SQLJoin(sep string, parts ...SQLFragment) SQLFragment {
	var sb strings.Builder
	count := 0
	for _, p := range parts {
		if p.IsEmpty() {
			continue
		}
		if count > 0 {
			sb.WriteString(sep)
		}
		sb.WriteString(p.sql)
		count++
	}
	if count == 0 {
		return SQLEmpty()
	}
	return SQLFragment{sql: sb.String()}
}

// SQLAnd combines all non-empty conditions in conds with " AND ".
//
// Empty fragments are skipped. When more than one non-empty condition is
// present, each condition is wrapped in parentheses "(...)" to preserve
// boolean operator precedence (for example when combining with [SQLOr]).
// Returns [SQLEmpty] when no non-empty conditions are given.
func SQLAnd(conds ...SQLFragment) SQLFragment {
	return combineBoolFragments(" AND ", conds)
}

// SQLOr combines all non-empty conditions in conds with " OR ".
//
// Empty fragments are skipped. When more than one non-empty condition is
// present, each condition is wrapped in parentheses "(...)" to preserve
// boolean operator precedence (for example when combining with [SQLAnd]).
// Returns [SQLEmpty] when no non-empty conditions are given.
func SQLOr(conds ...SQLFragment) SQLFragment {
	return combineBoolFragments(" OR ", conds)
}

// SQLWhere builds a "WHERE <conditions>" [SQLFragment] by combining all
// non-empty conditions in conds with [SQLAnd].
//
// If every condition is empty (or no conditions are supplied), SQLWhere returns
// [SQLEmpty] so optional filters never emit a dangling WHERE keyword.
//
// Example:
//
//	var conds []coordinatordb.SQLFragment
//	if minAmount > 0 {
//		c, _ := coordinatordb.SQL("amount >= ?", minAmount)
//		conds = append(conds, c)
//	}
//	where := coordinatordb.SQLWhere(conds...)
func SQLWhere(conds ...SQLFragment) SQLFragment {
	combined := SQLAnd(conds...)
	if combined.IsEmpty() {
		return SQLEmpty()
	}
	return SQLFragment{sql: "WHERE " + combined.sql}
}

func combineBoolFragments(op string, conds []SQLFragment) SQLFragment {
	nonEmpty := make([]SQLFragment, 0, len(conds))
	for _, c := range conds {
		if !c.IsEmpty() {
			nonEmpty = append(nonEmpty, c)
		}
	}
	switch len(nonEmpty) {
	case 0:
		return SQLEmpty()
	case 1:
		return nonEmpty[0]
	default:
		var sb strings.Builder
		for i, c := range nonEmpty {
			if i > 0 {
				sb.WriteString(op)
			}
			sb.WriteByte('(')
			sb.WriteString(c.sql)
			sb.WriteByte(')')
		}
		return SQLFragment{sql: sb.String()}
	}
}

func formatSQLArg(v any) (string, error) {
	switch frag := v.(type) {
	case SQLFragment:
		return frag.sql, nil
	case *SQLFragment:
		if frag == nil {
			return "NULL", nil
		}
		return frag.sql, nil
	default:
		return FormatLiteral(v)
	}
}

// SQLBuilder is a fluent, deferred-error builder for composing dynamic
// CoordinatorDB SQL statements safely without repetitive intermediate error
// checks.
//
// Any error from [SQLBuilder.Write], [SQLBuilder.WriteIdent],
// [SQLBuilder.WriteValue], or [SQLBuilder.WriteList] is captured on the
// builder; subsequent Write* calls become no-ops and the first error is
// returned by [SQLBuilder.Err], [SQLBuilder.Build], and [SQLBuilder.SQL].
//
// Example:
//
//	b := coordinatordb.NewSQLBuilder().
//		Write("SELECT id, kind, amount FROM ").
//		WriteIdent("analytics", "events").
//		WriteWhere(kindFilter, minAmountFilter).
//		Write(" ORDER BY ").WriteIdent("id").
//		Write(" LIMIT ?", 100)
//
//	query, err := b.SQL()
//	if err != nil {
//		return err
//	}
//	rows, err := coordinatordb.QueryAll[Event](ctx, cdb, query)
type SQLBuilder struct {
	sb  strings.Builder
	err error
}

// NewSQLBuilder creates an empty [*SQLBuilder].
func NewSQLBuilder() *SQLBuilder {
	return &SQLBuilder{}
}

// Write appends a template rendered via [SQL] to the builder.
//
// If template has a placeholder/argument mismatch or a value cannot be
// formatted, the error is recorded on the builder and returned by
// [SQLBuilder.Err], [SQLBuilder.Build], and [SQLBuilder.SQL].
func (b *SQLBuilder) Write(template string, args ...any) *SQLBuilder {
	if b == nil || b.err != nil {
		return b
	}
	frag, err := SQL(template, args...)
	if err != nil {
		b.err = err
		return b
	}
	b.sb.WriteString(frag.sql)
	return b
}

// WriteFragment appends f to the builder if f is non-empty.
func (b *SQLBuilder) WriteFragment(f SQLFragment) *SQLBuilder {
	if b == nil || b.err != nil || f.IsEmpty() {
		return b
	}
	b.sb.WriteString(f.sql)
	return b
}

// WriteRaw appends trusted raw SQL text directly to the builder without escaping.
//
// Never pass untrusted user input to WriteRaw; use [SQLBuilder.Write],
// [SQLBuilder.WriteValue], or [SQLBuilder.WriteIdent] instead.
func (b *SQLBuilder) WriteRaw(raw string) *SQLBuilder {
	if b == nil || b.err != nil {
		return b
	}
	b.sb.WriteString(raw)
	return b
}

// WriteIdent safely quotes one or more identifier parts via [SQLIdent] and
// appends them to the builder.
func (b *SQLBuilder) WriteIdent(parts ...string) *SQLBuilder {
	if b == nil || b.err != nil {
		return b
	}
	frag, err := SQLIdent(parts...)
	if err != nil {
		b.err = err
		return b
	}
	b.sb.WriteString(frag.sql)
	return b
}

// WriteValue encodes v as a safe CoordinatorDB SQL literal via [SQLValue] and
// appends it to the builder.
func (b *SQLBuilder) WriteValue(v any) *SQLBuilder {
	if b == nil || b.err != nil {
		return b
	}
	frag, err := SQLValue(v)
	if err != nil {
		b.err = err
		return b
	}
	b.sb.WriteString(frag.sql)
	return b
}

// WriteList encodes values as a comma-separated list via [SQLList] and appends
// it to the builder.
func (b *SQLBuilder) WriteList(values ...any) *SQLBuilder {
	if b == nil || b.err != nil {
		return b
	}
	frag, err := SQLList(values...)
	if err != nil {
		b.err = err
		return b
	}
	b.sb.WriteString(frag.sql)
	return b
}

// WriteWhere builds a WHERE clause via [SQLWhere] and appends it to the builder
// when at least one condition is non-empty.
//
// If the builder already contains text that does not end with ASCII whitespace,
// a single space is inserted automatically before "WHERE". When all conditions
// are empty, WriteWhere is a no-op.
func (b *SQLBuilder) WriteWhere(conds ...SQLFragment) *SQLBuilder {
	if b == nil || b.err != nil {
		return b
	}
	where := SQLWhere(conds...)
	if where.IsEmpty() {
		return b
	}
	if b.sb.Len() > 0 {
		s := b.sb.String()
		if !isASCIIWhitespace(s[len(s)-1]) {
			b.sb.WriteByte(' ')
		}
	}
	b.sb.WriteString(where.sql)
	return b
}

// Err returns the first error encountered during building, or nil if none.
func (b *SQLBuilder) Err() error {
	if b == nil {
		return nil
	}
	return b.err
}

// Build finalizes the builder and returns the resulting [SQLFragment] or the
// first deferred error encountered during building.
func (b *SQLBuilder) Build() (SQLFragment, error) {
	if b == nil {
		return SQLFragment{}, fmt.Errorf("%w: SQLBuilder is nil", ErrInvalidConfig)
	}
	if b.err != nil {
		return SQLFragment{}, b.err
	}
	return SQLFragment{sql: b.sb.String()}, nil
}

// SQL finalizes the builder and returns the rendered SQL string or the first
// deferred error encountered during building.
func (b *SQLBuilder) SQL() (string, error) {
	frag, err := b.Build()
	if err != nil {
		return "", err
	}
	return frag.sql, nil
}
