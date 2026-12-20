package coordinatordb

import (
	"math"
	"testing"
	"time"
)

func TestSQLHelpers(t *testing.T) {
	if kw := leadingKeyword("  /* comment */ -- line\n (SELECT 1) UNION ALL (SELECT 2)"); kw != "SELECT" {
		t.Fatalf("expected SELECT, got %q", kw)
	}
	if !isResultQuery("WITH x AS (SELECT 1) SELECT * FROM x") {
		t.Fatalf("expected CTE SELECT to be a result query")
	}
	if isResultQuery("WITH x AS (SELECT 1) INSERT INTO t SELECT * FROM x") {
		t.Fatalf("expected CTE INSERT not to be a result query")
	}
	if isResultQuery("CREATE TABLE t (id UInt64)") {
		t.Fatalf("expected DDL not to be a result query")
	}

	if db, ok := parseUseDatabase("  USE `my_analytics`; "); !ok || db != "my_analytics" {
		t.Fatalf("parseUseDatabase failed: db=%q ok=%v", db, ok)
	}
	if _, ok := parseUseDatabase("SELECT 1"); ok {
		t.Fatalf("expected SELECT not to parse as USE")
	}

	prepared := prepareForFormat("SELECT 1; -- trailing", FormatTSVWithNamesAndTypes)
	want := "SELECT 1\nFORMAT tsv_with_column_names_and_types"
	if prepared != want {
		t.Fatalf("unexpected prepared SQL:\ngot:  %q\nwant: %q", prepared, want)
	}

	already := prepareForFormat("SELECT 1 FORMAT json_lines", FormatTSVWithNamesAndTypes)
	if already != "SELECT 1 FORMAT json_lines" {
		t.Fatalf("should preserve explicit FORMAT, got %q", already)
	}
}

func TestBindPositionalAndLiterals(t *testing.T) {
	// Question marks inside quotes and comments must be ignored.
	sqlText := `SELECT '?' AS q, /* ? */ id FROM t WHERE name = ? AND score > ? -- ?`
	bound, err := bindPositional(sqlText, []any{"it's\nme", 42.5})
	if err != nil {
		t.Fatalf("bindPositional failed: %v", err)
	}
	want := `SELECT '?' AS q, /* ? */ id FROM t WHERE name = 'it\'s\nme' AND score > 42.5 -- ?`
	if bound != want {
		t.Fatalf("unexpected bound SQL:\ngot:  %s\nwant: %s", bound, want)
	}

	// Verify special literals, including Null[T] preserving rich types.
	big128, _ := ParseBigInt("170141183460469231731687303715884105727")
	cases := []struct {
		val  any
		want string
	}{
		{nil, "NULL"},
		{true, "true"},
		{false, "false"},
		{math.NaN(), "CAST('nan' AS Float64)"},
		{math.Inf(1), "CAST('inf' AS Float64)"},
		{math.Inf(-1), "CAST('-inf' AS Float64)"},
		{NewDate(2026, time.December, 19), "to_date('2026-12-19')"},
		{MustUUID("550e8400-e29b-41d4-a716-446655440000"), "to_uuid('550e8400-e29b-41d4-a716-446655440000')"},
		{[]byte{0xde, 0xad, 0xbe, 0xef}, "hex_decode('deadbeef')"},
		{[]int64{1, 2, 3}, "[1, 2, 3]"},
		{map[string]int64{"b": 2, "a": 1}, "map('a', 1, 'b', 2)"},
		{MustDecimal("19.99"), "19.99"},
		{MustDecimal("12345678901234567890.1234567890"), "CAST('12345678901234567890.1234567890' AS Decimal(30, 10))"},
		{NullOf[string](), "NULL"},
		{NewNull("ok"), "'ok'"},
		{NewNull(MustDecimal("12345678901234567890.1234567890")), "CAST('12345678901234567890.1234567890' AS Decimal(30, 10))"},
		{NewNull(big128), "to_int128('170141183460469231731687303715884105727')"},
		{NewNull(MustUUID("550e8400-e29b-41d4-a716-446655440000")), "to_uuid('550e8400-e29b-41d4-a716-446655440000')"},
		{NewNull(NewDate(2026, time.December, 19)), "to_date('2026-12-19')"},
		{NewNull([]int64{1, 2}), "[1, 2]"},
	}
	for _, tc := range cases {
		got, err := formatSQLLiteral(tc.val)
		if err != nil {
			t.Fatalf("formatSQLLiteral(%#v) failed: %v", tc.val, err)
		}
		if got != tc.want {
			t.Fatalf("formatSQLLiteral(%#v) = %q, want %q", tc.val, got, tc.want)
		}
	}

	// Verify HTTP param formatting for slices, maps, and Null[T].
	paramCases := []struct {
		val  any
		want string
	}{
		{[]int64{1, 2, 3}, "[1,2,3]"},
		{[]string{"a", "it's"}, `['a','it\'s']`},
		{map[string]int64{"b": 2, "a": 1}, "{'a':1,'b':2}"},
		{NewNull([]int64{10, 20}), "[10,20]"},
		{NullOf[[]int64](), `\N`},
		{math.NaN(), "nan"},
		{math.Inf(1), "inf"},
		{math.Inf(-1), "-inf"},
	}
	for _, tc := range paramCases {
		got, err := formatHTTPParam(tc.val)
		if err != nil {
			t.Fatalf("formatHTTPParam(%#v) failed: %v", tc.val, err)
		}
		if got != tc.want {
			t.Fatalf("formatHTTPParam(%#v) = %q, want %q", tc.val, got, tc.want)
		}
	}

	// Verify extractInsertColumnList handles SETTINGS and does not misparse VALUES (...).
	if cols := extractInsertColumnList("INSERT INTO db.events (id, kind) SETTINGS max_threads = 2"); len(cols) != 2 || cols[0] != "id" || cols[1] != "kind" {
		t.Fatalf("unexpected cols with SETTINGS: %#v", cols)
	}
	if cols := extractInsertColumnList("INSERT INTO events VALUES (1, 2)"); len(cols) != 0 {
		t.Fatalf("VALUES (...) must not be parsed as column list, got %#v", cols)
	}
}
