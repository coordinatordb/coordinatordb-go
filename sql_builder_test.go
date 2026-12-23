package coordinatordb_test

import (
	"database/sql/driver"
	"errors"
	"math"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/coordinatordb/coordinatordb-go"
)

type failingValuer struct{}

func (failingValuer) Value() (driver.Value, error) {
	return nil, errors.New("boom valuer")
}

func TestSQLFragment_Basics(t *testing.T) {
	empty := coordinatordb.SQLEmpty()
	if !empty.IsEmpty() || empty.SQL() != "" || empty.String() != "" {
		t.Fatalf("unexpected SQLEmpty: sql=%q isEmpty=%v", empty.SQL(), empty.IsEmpty())
	}

	ws := coordinatordb.SQLRaw("   \t\n  ")
	if !ws.IsEmpty() {
		t.Fatalf("expected whitespace-only fragment to report IsEmpty=true")
	}

	raw := coordinatordb.SQLRaw("count() AS total")
	if raw.IsEmpty() || raw.SQL() != "count() AS total" || raw.String() != "count() AS total" {
		t.Fatalf("unexpected SQLRaw: %q", raw.SQL())
	}
}

func TestSQLIdent(t *testing.T) {
	tests := []struct {
		name    string
		parts   []string
		want    string
		wantErr bool
	}{
		{name: "single", parts: []string{"events"}, want: `"events"`},
		{name: "qualified", parts: []string{"analytics", "events"}, want: `"analytics"."events"`},
		{name: "three-part", parts: []string{"db", "tbl", "col"}, want: `"db"."tbl"."col"`},
		{name: "spaces inside", parts: []string{"my table", "user name"}, want: `"my table"."user name"`},
		{name: "quotes and backslashes", parts: []string{`a"b\c`}, want: `"a""b\\c"`},
		{name: "injection payload", parts: []string{`events"; DROP TABLE users; --`}, want: `"events""; DROP TABLE users; --"`},
		{name: "backslash quote breakout", parts: []string{`events\" OR 1=1 --`}, want: `"events\\"" OR 1=1 --"`},
		{name: "no parts", parts: nil, wantErr: true},
		{name: "empty single", parts: []string{""}, wantErr: true},
		{name: "whitespace single", parts: []string{"   \t "}, wantErr: true},
		{name: "empty second part", parts: []string{"analytics", " "}, wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := coordinatordb.SQLIdent(tc.parts...)
			if tc.wantErr {
				if !errors.Is(err, coordinatordb.ErrInvalidConfig) {
					t.Fatalf("expected ErrInvalidConfig, got err=%v frag=%q", err, got.SQL())
				}
				return
			}
			if err != nil {
				t.Fatalf("SQLIdent(%q) failed: %v", tc.parts, err)
			}
			if got.SQL() != tc.want {
				t.Fatalf("SQLIdent(%q) = %q, want %q", tc.parts, got.SQL(), tc.want)
			}
		})
	}
}

func TestSQLValue_AndFormatLiteral(t *testing.T) {
	cases := []struct {
		name string
		val  any
		want string
	}{
		{"nil", nil, "NULL"},
		{"string", "it's\nme", `'it\'s\nme'`},
		{"bool", true, "true"},
		{"int", 42, "42"},
		{"float nan", math.NaN(), "CAST('nan' AS Float64)"},
		{"decimal", coordinatordb.MustDecimal("19.99"), "CAST('19.99' AS Decimal(4, 2))"},
		{"uuid", coordinatordb.MustUUID("550e8400-e29b-41d4-a716-446655440000"), "to_uuid('550e8400-e29b-41d4-a716-446655440000')"},
		{"date", coordinatordb.NewDate(2026, time.December, 23), "to_date('2026-12-23')"},
		{"ip", netip.MustParseAddr("192.0.2.1"), "'192.0.2.1'"},
		{"null empty", coordinatordb.NullOf[int64](), "NULL"},
		{"null present", coordinatordb.NewNull("hi"), "'hi'"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			lit, err := coordinatordb.FormatLiteral(tc.val)
			if err != nil {
				t.Fatalf("FormatLiteral failed: %v", err)
			}
			if lit != tc.want {
				t.Fatalf("FormatLiteral = %q, want %q", lit, tc.want)
			}
			frag, err := coordinatordb.SQLValue(tc.val)
			if err != nil {
				t.Fatalf("SQLValue failed: %v", err)
			}
			if frag.SQL() != tc.want {
				t.Fatalf("SQLValue = %q, want %q", frag.SQL(), tc.want)
			}
		})
	}

	if _, err := coordinatordb.SQLValue(failingValuer{}); err == nil {
		t.Fatalf("expected error from failingValuer")
	}
}

func TestSQLList_AndSQLListSlice(t *testing.T) {
	if _, err := coordinatordb.SQLList(); !errors.Is(err, coordinatordb.ErrInvalidConfig) {
		t.Fatalf("SQLList() expected ErrInvalidConfig, got %v", err)
	}
	if _, err := coordinatordb.SQLListSlice([]int(nil)); !errors.Is(err, coordinatordb.ErrInvalidConfig) {
		t.Fatalf("SQLListSlice(nil) expected ErrInvalidConfig, got %v", err)
	}
	if _, err := coordinatordb.SQLListSlice([]string{}); !errors.Is(err, coordinatordb.ErrInvalidConfig) {
		t.Fatalf("SQLListSlice(empty) expected ErrInvalidConfig, got %v", err)
	}

	colA, _ := coordinatordb.SQLIdent("a")
	colB, _ := coordinatordb.SQLIdent("b")
	mixed, err := coordinatordb.SQLList(colA, &colB, "x'y", 7, nil)
	if err != nil {
		t.Fatalf("SQLList mixed failed: %v", err)
	}
	if want := `"a", "b", 'x\'y', 7, NULL`; mixed.SQL() != want {
		t.Fatalf("SQLList mixed = %q, want %q", mixed.SQL(), want)
	}

	var nilFrag *coordinatordb.SQLFragment
	withNilFrag, err := coordinatordb.SQLList(1, nilFrag)
	if err != nil {
		t.Fatalf("SQLList nilFrag failed: %v", err)
	}
	if withNilFrag.SQL() != "1, NULL" {
		t.Fatalf("SQLList nilFrag = %q, want %q", withNilFrag.SQL(), "1, NULL")
	}

	ints, err := coordinatordb.SQLListSlice([]int{1, 2, 3})
	if err != nil || ints.SQL() != "1, 2, 3" {
		t.Fatalf("SQLListSlice([]int) = %q, err=%v", ints.SQL(), err)
	}

	u64s, err := coordinatordb.SQLListSlice([]uint64{10, 20})
	if err != nil || u64s.SQL() != "10, 20" {
		t.Fatalf("SQLListSlice([]uint64) = %q, err=%v", u64s.SQL(), err)
	}

	strs, err := coordinatordb.SQLListSlice([]string{"one", "two's", `a\b`})
	if err != nil || strs.SQL() != `'one', 'two\'s', 'a\\b'` {
		t.Fatalf("SQLListSlice([]string) = %q, err=%v", strs.SQL(), err)
	}

	frags, err := coordinatordb.SQLListSlice([]coordinatordb.SQLFragment{colA, colB})
	if err != nil || frags.SQL() != `"a", "b"` {
		t.Fatalf("SQLListSlice([]SQLFragment) = %q, err=%v", frags.SQL(), err)
	}

	if _, err := coordinatordb.SQLList(1, failingValuer{}); err == nil {
		t.Fatalf("expected error from failingValuer in SQLList")
	}
	if _, err := coordinatordb.SQLListSlice([]any{failingValuer{}}); err == nil {
		t.Fatalf("expected error from failingValuer in SQLListSlice")
	}
}

func TestSQL_PlaceholdersQuotesCommentsDollarQuotes(t *testing.T) {
	tbl, _ := coordinatordb.SQLIdent("analytics", "events")
	ids, _ := coordinatordb.SQLListSlice([]uint64{1, 2, 3})

	// '?' inside single quotes, double quotes, backticks, dollar-quotes ($$ and $tag$),
	// line comments (-- and # ), and nested block comments (/* /* ? */ ? */) MUST NOT be substituted!
	tmpl := strings.Join([]string{
		"SELECT '?' AS q1,",
		`"col?" AS q2,`,
		"`bt?` AS q3,",
		"$$dollar ? here$$ AS q4,",
		"$tag$tagged ? here$tag$ AS q5,",
		"/* outer ? /* nested ? */ still comment ? */",
		"-- line comment ?\n",
		"# hash comment ?\n",
		"id FROM ? WHERE id IN (?) AND note = ?",
	}, " ")

	frag, err := coordinatordb.SQL(tmpl, tbl, ids, "val?1")
	if err != nil {
		t.Fatalf("SQL failed: %v", err)
	}

	got := frag.SQL()
	for _, preserved := range []string{
		"'?' AS q1",
		`"col?" AS q2`,
		"`bt?` AS q3",
		"$$dollar ? here$$ AS q4",
		"$tag$tagged ? here$tag$ AS q5",
		"/* outer ? /* nested ? */ still comment ? */",
		"-- line comment ?",
		"# hash comment ?",
		`FROM "analytics"."events" WHERE id IN (1, 2, 3) AND note = 'val?1'`,
	} {
		if !strings.Contains(got, preserved) {
			t.Fatalf("rendered SQL missing %q:\n%s", preserved, got)
		}
	}

	// Zero placeholders + zero args succeeds.
	noArgs, err := coordinatordb.SQL("SELECT '?' AS lit")
	if err != nil || noArgs.SQL() != "SELECT '?' AS lit" {
		t.Fatalf("SQL without args failed: %q err=%v", noArgs.SQL(), err)
	}

	// Mismatch cases MUST return ErrInvalidConfig.
	if _, err := coordinatordb.SQL("SELECT * FROM t WHERE id = ?"); !errors.Is(err, coordinatordb.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for missing arg, got %v", err)
	}
	if _, err := coordinatordb.SQL("SELECT 1", 42); !errors.Is(err, coordinatordb.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for extra arg, got %v", err)
	}
	if _, err := coordinatordb.SQL("SELECT ?, ?", 1); !errors.Is(err, coordinatordb.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for too few args, got %v", err)
	}
	if _, err := coordinatordb.SQL("SELECT ?", failingValuer{}); err == nil {
		t.Fatalf("expected error from failingValuer in SQL")
	}
}

func TestSQLJoin_And_Or_Where(t *testing.T) {
	e := coordinatordb.SQLEmpty()
	ws := coordinatordb.SQLRaw("   ")
	a := coordinatordb.SQLRaw("a = 1")
	b := coordinatordb.SQLRaw("b = 2")
	c := coordinatordb.SQLRaw("c = 3")

	if got := coordinatordb.SQLJoin(", ", e, ws); !got.IsEmpty() {
		t.Fatalf("SQLJoin all empty = %q", got.SQL())
	}
	if got := coordinatordb.SQLJoin(", ", e, a, ws, b); got.SQL() != "a = 1, b = 2" {
		t.Fatalf("SQLJoin = %q", got.SQL())
	}

	if got := coordinatordb.SQLAnd(e, ws); !got.IsEmpty() {
		t.Fatalf("SQLAnd empty = %q", got.SQL())
	}
	if got := coordinatordb.SQLAnd(e, a); got.SQL() != "a = 1" {
		t.Fatalf("SQLAnd single = %q, want %q", got.SQL(), "a = 1")
	}
	if got := coordinatordb.SQLAnd(a, e, b); got.SQL() != "(a = 1) AND (b = 2)" {
		t.Fatalf("SQLAnd multi = %q", got.SQL())
	}

	if got := coordinatordb.SQLOr(e); !got.IsEmpty() {
		t.Fatalf("SQLOr empty = %q", got.SQL())
	}
	if got := coordinatordb.SQLOr(a); got.SQL() != "a = 1" {
		t.Fatalf("SQLOr single = %q", got.SQL())
	}
	if got := coordinatordb.SQLOr(a, b); got.SQL() != "(a = 1) OR (b = 2)" {
		t.Fatalf("SQLOr multi = %q", got.SQL())
	}

	// Nested precedence preservation: a AND (b OR c).
	nested := coordinatordb.SQLAnd(a, coordinatordb.SQLOr(b, c))
	if want := "(a = 1) AND ((b = 2) OR (c = 3))"; nested.SQL() != want {
		t.Fatalf("nested SQLAnd/SQLOr = %q, want %q", nested.SQL(), want)
	}

	if got := coordinatordb.SQLWhere(); !got.IsEmpty() {
		t.Fatalf("SQLWhere() = %q, want empty", got.SQL())
	}
	if got := coordinatordb.SQLWhere(e, ws); !got.IsEmpty() {
		t.Fatalf("SQLWhere(empty) = %q, want empty", got.SQL())
	}
	if got := coordinatordb.SQLWhere(a); got.SQL() != "WHERE a = 1" {
		t.Fatalf("SQLWhere(single) = %q", got.SQL())
	}
	if got := coordinatordb.SQLWhere(a, e, coordinatordb.SQLOr(b, c)); got.SQL() != "WHERE (a = 1) AND ((b = 2) OR (c = 3))" {
		t.Fatalf("SQLWhere(multi) = %q", got.SQL())
	}
}

func TestSQLBuilder_FluentAndDeferredErrors(t *testing.T) {
	c1, _ := coordinatordb.SQL("kind = ?", "click")
	c2, _ := coordinatordb.SQL("score >= ?", 10.5)

	b := coordinatordb.NewSQLBuilder().
		Write("SELECT ").
		WriteList(coordinatordb.SQLRaw("id"), coordinatordb.SQLRaw("kind")).
		WriteRaw(" FROM ").
		WriteIdent("analytics", "events").
		WriteWhere(c1, coordinatordb.SQLEmpty(), c2).
		Write(" AND extra = ").
		WriteValue("it's").
		WriteFragment(coordinatordb.SQLEmpty()).
		WriteFragment(coordinatordb.SQLRaw(" ORDER BY id"))

	if b.Err() != nil {
		t.Fatalf("unexpected builder Err: %v", b.Err())
	}
	frag, err := b.Build()
	if err != nil {
		t.Fatalf("Build failed: %v", err)
	}
	sqlStr, err := b.SQL()
	if err != nil {
		t.Fatalf("SQL failed: %v", err)
	}
	want := `SELECT id, kind FROM "analytics"."events" WHERE (kind = 'click') AND (score >= 10.5) AND extra = 'it\'s' ORDER BY id`
	if frag.SQL() != want || sqlStr != want {
		t.Fatalf("builder mismatch:\ngot:  %s\nwant: %s", sqlStr, want)
	}

	// WriteWhere with empty conditions adds nothing; WriteWhere after trailing space avoids double space.
	noWhere, err := coordinatordb.NewSQLBuilder().
		Write("SELECT * FROM ").
		WriteIdent("events").
		WriteWhere(coordinatordb.SQLEmpty()).
		Write(" LIMIT ?", 5).
		SQL()
	if err != nil || noWhere != `SELECT * FROM "events" LIMIT 5` {
		t.Fatalf("builder empty where = %q err=%v", noWhere, err)
	}

	spWhere, err := coordinatordb.NewSQLBuilder().
		Write("SELECT * FROM events ").
		WriteWhere(c1).
		SQL()
	if err != nil || spWhere != "SELECT * FROM events WHERE kind = 'click'" {
		t.Fatalf("builder space before where = %q err=%v", spWhere, err)
	}

	// Deferred error propagation: first error wins and subsequent Write* calls are no-ops.
	bad := coordinatordb.NewSQLBuilder().
		Write("SELECT * FROM ").
		WriteIdent("").               // first error: empty ident
		Write(" WHERE id = ?", 1, 2). // second error: ignored
		WriteList().                  // third error: ignored
		WriteValue(failingValuer{})   // fourth error: ignored

	if !errors.Is(bad.Err(), coordinatordb.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig from first error, got %v", bad.Err())
	}
	if !strings.Contains(bad.Err().Error(), "SQLIdent") {
		t.Fatalf("expected first error (SQLIdent) to be preserved, got %v", bad.Err())
	}
	if _, err := bad.Build(); !errors.Is(err, coordinatordb.ErrInvalidConfig) {
		t.Fatalf("Build should return deferred error, got %v", err)
	}
	if _, err := bad.SQL(); !errors.Is(err, coordinatordb.ErrInvalidConfig) {
		t.Fatalf("SQL should return deferred error, got %v", err)
	}

	// Nil builder safety.
	var nilBuilder *coordinatordb.SQLBuilder
	if nilBuilder.Err() != nil {
		t.Fatalf("nil builder Err should be nil")
	}
	if _, err := nilBuilder.SQL(); !errors.Is(err, coordinatordb.ErrInvalidConfig) {
		t.Fatalf("nil builder SQL should return ErrInvalidConfig, got %v", err)
	}
}

func TestSQLBuilder_InjectionPayloads(t *testing.T) {
	payloads := []string{
		`' OR '1'='1`,
		`'; DROP TABLE events; --`,
		`\' OR 1=1 --`,
		`\\'; DELETE FROM events; /*`,
		"a\x00b\nc\rd\t'\"\\",
	}
	for _, p := range payloads {
		q, err := coordinatordb.SQL("SELECT * FROM events WHERE name = ?", p)
		if err != nil {
			t.Fatalf("SQL(%q) failed: %v", p, err)
		}
		// Must not contain any unescaped single quote inside the literal.
		rendered := q.SQL()
		prefix := "SELECT * FROM events WHERE name = '"
		if !strings.HasPrefix(rendered, prefix) || !strings.HasSuffix(rendered, "'") {
			t.Fatalf("unexpected literal framing for %q: %s", p, rendered)
		}
		inner := rendered[len(prefix) : len(rendered)-1]
		for i := 0; i < len(inner); i++ {
			if inner[i] == '\\' {
				i++
				continue
			}
			if inner[i] == '\'' {
				t.Fatalf("unescaped single quote found in literal for %q: %s", p, rendered)
			}
		}
	}

	// Identifier injection payloads must stay strictly inside double quotes.
	identPayloads := []string{
		`events"; DROP TABLE users; --`,
		`events\" OR 1=1 --`,
		`events\\"; SELECT 1`,
	}
	for _, p := range identPayloads {
		id, err := coordinatordb.SQLIdent(p)
		if err != nil {
			t.Fatalf("SQLIdent(%q) failed: %v", p, err)
		}
		s := id.SQL()
		if !strings.HasPrefix(s, `"`) || !strings.HasSuffix(s, `"`) {
			t.Fatalf("expected double-quoted ident for %q, got %s", p, s)
		}
		inner := s[1 : len(s)-1]
		for i := 0; i < len(inner); i++ {
			if inner[i] == '\\' {
				if i+1 >= len(inner) || inner[i+1] != '\\' {
					t.Fatalf("unescaped backslash in ident for %q: %s", p, s)
				}
				i++
				continue
			}
			if inner[i] == '"' {
				if i+1 >= len(inner) || inner[i+1] != '"' {
					t.Fatalf("unescaped quote in ident for %q: %s", p, s)
				}
				i++
				continue
			}
		}
	}
}
