package coordinatordb

import (
	"database/sql/driver"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"net/netip"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"time"
)

var readOnlyKeywords = map[string]struct{}{
	"SELECT":   {},
	"WITH":     {},
	"SHOW":     {},
	"DESCRIBE": {},
	"DESC":     {},
	"EXPLAIN":  {},
	"EXISTS":   {},
	"VALUES":   {},
	"TABLE":    {},
}

var resultOnlyKeywords = map[string]struct{}{
	"EXECUTE": {},
	"CALL":    {},
}

// leadingKeyword extracts the first SQL keyword outside leading whitespace and
// comments, upper-cased.
func leadingKeyword(sqlText string) string {
	n := len(sqlText)
	i := skipWhitespaceAndComments(sqlText, 0, n)
	if i >= n {
		return ""
	}
	if sqlText[i] == '(' {
		inner := skipWhitespaceAndComments(sqlText, i+1, n)
		if kw := readSQLWord(sqlText, inner, n); kw != "" {
			return strings.ToUpper(kw)
		}
	}
	return strings.ToUpper(readSQLWord(sqlText, i, n))
}

// isResultQuery reports whether sqlText produces a tabular result set and can
// safely take a trailing FORMAT clause.
func isResultQuery(sqlText string) bool {
	kw := leadingKeyword(sqlText)
	if kw == "" {
		return false
	}
	if kw == "WITH" {
		if !containsTopLevelDMLAfterWith(sqlText) {
			return true
		}
		return containsTopLevelKeyword(sqlText, "RETURNING")
	}
	if _, ok := readOnlyKeywords[kw]; ok {
		return true
	}
	if _, ok := resultOnlyKeywords[kw]; ok {
		return true
	}
	if kw == "INSERT" || kw == "REPLACE" || kw == "UPDATE" || kw == "DELETE" || kw == "MERGE" {
		return containsTopLevelKeyword(sqlText, "RETURNING")
	}
	return false
}

// isReadOnlyQuery reports whether sqlText is safe to send via HTTP GET.
func isReadOnlyQuery(sqlText string) bool {
	kw := leadingKeyword(sqlText)
	if kw == "" {
		return false
	}
	if kw == "WITH" {
		return !containsTopLevelDMLAfterWith(sqlText)
	}
	_, ok := readOnlyKeywords[kw]
	return ok
}

// isTransactionBoundary reports whether sqlText starts a transaction control statement.
func isTransactionBoundary(sqlText string) bool {
	switch leadingKeyword(sqlText) {
	case "BEGIN", "START", "COMMIT", "ROLLBACK":
		return true
	default:
		return false
	}
}

// parseUseDatabase extracts the target database name if sqlText is a standalone
// USE <database> statement.
func parseUseDatabase(sqlText string) (string, bool) {
	n := len(sqlText)
	i := skipWhitespaceAndComments(sqlText, 0, n)
	kw := readSQLWord(sqlText, i, n)
	if !strings.EqualFold(kw, "USE") {
		return "", false
	}
	i = skipWhitespaceAndComments(sqlText, i+len(kw), n)
	if i >= n {
		return "", false
	}
	var dbName string
	if sqlText[i] == '`' || sqlText[i] == '"' {
		quote := sqlText[i]
		end := i + 1
		var sb strings.Builder
		for end < n {
			c := sqlText[end]
			if c == '\\' && end+1 < n {
				sb.WriteByte(sqlText[end+1])
				end += 2
				continue
			}
			if c == quote {
				if end+1 < n && sqlText[end+1] == quote {
					sb.WriteByte(quote)
					end += 2
					continue
				}
				end++
				break
			}
			sb.WriteByte(c)
			end++
		}
		dbName = sb.String()
		i = end
	} else {
		start := i
		for i < n && !isASCIIWhitespace(sqlText[i]) && sqlText[i] != ';' {
			i++
		}
		dbName = sqlText[start:i]
	}
	i = skipWhitespaceAndComments(sqlText, i, n)
	for i < n && sqlText[i] == ';' {
		i = skipWhitespaceAndComments(sqlText, i+1, n)
	}
	if i < n || dbName == "" {
		return "", false
	}
	return dbName, true
}

// hasTrailingFormatClause reports whether sqlText already ends with FORMAT <fmt>.
func hasTrailingFormatClause(sqlText string) bool {
	return trailingFormatClauseStart(sqlText) >= 0
}

// trailingFormatClauseStart returns the exact byte offset in sqlText of a trailing
// "FORMAT <format_name>" clause, or -1 if absent. Avoids false positives on table
// aliases like "SELECT * FROM format t" or "INSERT INTO format t".
func trailingFormatClauseStart(sqlText string) int {
	tokens := extractTopLevelTokenSpans(sqlText)
	if len(tokens) < 2 {
		return -1
	}
	fmtTok := tokens[len(tokens)-2]
	if !strings.EqualFold(fmtTok.text, "FORMAT") {
		return -1
	}
	if len(tokens) >= 3 {
		prev := strings.ToUpper(tokens[len(tokens)-3].text)
		if prev == "FROM" || prev == "JOIN" || prev == "INTO" || prev == "TABLE" || prev == "SELECT" || prev == "," {
			return -1
		}
	}
	nameTok := tokens[len(tokens)-1]
	if len(nameTok.text) == 0 || !isSQLWordStart(nameTok.text[0]) {
		return -1
	}
	return fmtTok.start
}

type sqlTokenSpan struct {
	text  string
	start int
}

func extractTopLevelTokenSpans(sqlText string) []sqlTokenSpan {
	var tokens []sqlTokenSpan
	n := len(sqlText)
	i := 0
	depth := 0
	for i < n {
		i = skipWhitespaceAndComments(sqlText, i, n)
		if i >= n {
			break
		}
		c := sqlText[i]
		if c == ';' {
			i++
			continue
		}
		if c == '(' {
			depth++
			if depth == 1 {
				tokens = append(tokens, sqlTokenSpan{text: "(", start: i})
			}
			i++
		} else if c == ')' {
			if depth > 0 {
				depth--
			}
			if depth == 0 {
				tokens = append(tokens, sqlTokenSpan{text: ")", start: i})
			}
			i++
		} else if c == '\'' || c == '"' || c == '`' {
			end := skipQuoted(sqlText, i, n, c)
			if depth == 0 {
				tokens = append(tokens, sqlTokenSpan{text: sqlText[i:end], start: i})
			}
			i = end
		} else if c == '$' {
			if tagEnd := matchDollarTag(sqlText, i, n); tagEnd > 0 {
				end := skipDollarQuoted(sqlText, i, tagEnd, n)
				if depth == 0 {
					tokens = append(tokens, sqlTokenSpan{text: sqlText[i:end], start: i})
				}
				i = end
			} else {
				if depth == 0 {
					tokens = append(tokens, sqlTokenSpan{text: "$", start: i})
				}
				i++
			}
		} else if isSQLWordStart(c) {
			word := readSQLWord(sqlText, i, n)
			if depth == 0 {
				tokens = append(tokens, sqlTokenSpan{text: word, start: i})
			}
			i += len(word)
		} else {
			if depth == 0 {
				tokens = append(tokens, sqlTokenSpan{text: sqlText[i : i+1], start: i})
			}
			i++
		}
	}
	return tokens
}

func unquoteSQLIdentifier(raw string) string {
	if len(raw) < 2 || (raw[0] != '"' && raw[0] != '`') || raw[len(raw)-1] != raw[0] {
		return raw
	}
	quote := raw[0]
	var sb strings.Builder
	for i := 1; i < len(raw)-1; i++ {
		c := raw[i]
		if c == '\\' && i+1 < len(raw)-1 {
			sb.WriteByte(raw[i+1])
			i++
			continue
		}
		if c == quote && i+1 < len(raw)-1 && raw[i+1] == quote {
			sb.WriteByte(quote)
			i++
			continue
		}
		sb.WriteByte(c)
	}
	return sb.String()
}

// prepareForFormat appends "\nFORMAT <format>" to result-producing statements
// that do not already declare a trailing FORMAT clause.
func prepareForFormat(sqlText string, format Format) string {
	if format == "" || !isResultQuery(sqlText) || hasTrailingFormatClause(sqlText) {
		return sqlText
	}
	stripped := stripTrailingSemicolons(sqlText)
	return stripped + "\nFORMAT " + string(format)
}

// stripTrailingSemicolons removes trailing semicolons and trailing whitespace/comments.
func stripTrailingSemicolons(sqlText string) string {
	n := len(sqlText)
	i := 0
	lastNonSemiEnd := 0
	for i < n {
		next := skipWhitespaceAndComments(sqlText, i, n)
		if next >= n {
			break
		}
		if sqlText[next] == ';' {
			i = next + 1
			continue
		}
		i = advanceOneSQLToken(sqlText, next, n)
		lastNonSemiEnd = i
	}
	return sqlText[:lastNonSemiEnd]
}

// splitPlaceholders splits sqlText on unquoted, uncommented '?' placeholders.
func splitPlaceholders(sqlText string) []string {
	parts := make([]string, 0, 4)
	n := len(sqlText)
	segStart := 0
	i := 0
	for i < n {
		c := sqlText[i]
		switch {
		case c == '-' && i+1 < n && sqlText[i+1] == '-':
			i = skipLineComment(sqlText, i+2, n)
		case c == '#' && i+1 < n && (sqlText[i+1] == '!' || sqlText[i+1] == ' '):
			i = skipLineComment(sqlText, i+2, n)
		case c == '/' && i+1 < n && sqlText[i+1] == '*':
			i = skipBlockComment(sqlText, i+2, n)
		case c == '\'' || c == '"' || c == '`':
			i = skipQuoted(sqlText, i, n, c)
		case c == '$':
			if tagEnd := matchDollarTag(sqlText, i, n); tagEnd > 0 {
				i = skipDollarQuoted(sqlText, i, tagEnd, n)
			} else {
				i++
			}
		case c == '?':
			parts = append(parts, sqlText[segStart:i])
			i++
			segStart = i
		default:
			i++
		}
	}
	parts = append(parts, sqlText[segStart:])
	return parts
}

// bindPositional substitutes positional '?' placeholders with safely escaped
// CoordinatorDB SQL literals.
func bindPositional(sqlText string, args []any) (string, error) {
	if len(args) == 0 {
		return sqlText, nil
	}
	parts := splitPlaceholders(sqlText)
	expected := len(parts) - 1
	if expected != len(args) {
		return "", fmt.Errorf("coordinatordb: SQL has %d '?' placeholder(s), got %d argument(s)", expected, len(args))
	}
	var sb strings.Builder
	sb.Grow(len(sqlText) + len(args)*16)
	for i, arg := range args {
		sb.WriteString(parts[i])
		lit, err := formatSQLLiteral(arg)
		if err != nil {
			return "", fmt.Errorf("coordinatordb: argument %d: %w", i+1, err)
		}
		sb.WriteString(lit)
	}
	sb.WriteString(parts[len(parts)-1])
	return sb.String(), nil
}

// formatHTTPParam formats a Go value for CoordinatorDB's HTTP param_<name>
// URL query string and TSV cell values (using "\N" for NULL).
func formatHTTPParam(v any) (string, error) {
	if v == nil {
		return `\N`, nil
	}
	// Unwrap Null[T] before driver.Valuer so rich types (Decimal, BigInt, slices, maps) keep fidelity.
	if nv, ok := v.(nullableValue); ok {
		inner, valid := nv.nullUnwrap()
		if !valid {
			return `\N`, nil
		}
		return formatHTTPParam(inner)
	}
	switch val := v.(type) {
	case Decimal:
		return val.String(), nil
	case *Decimal:
		if val == nil {
			return `\N`, nil
		}
		return val.String(), nil
	case BigInt:
		return val.String(), nil
	case *BigInt:
		if val == nil {
			return `\N`, nil
		}
		return val.String(), nil
	case UUID:
		return val.String(), nil
	case *UUID:
		if val == nil {
			return `\N`, nil
		}
		return val.String(), nil
	case Date:
		return val.String(), nil
	case *Date:
		if val == nil {
			return `\N`, nil
		}
		return val.String(), nil
	case netip.Addr:
		if !val.IsValid() {
			return `\N`, nil
		}
		return val.String(), nil
	case *netip.Addr:
		if val == nil || !val.IsValid() {
			return `\N`, nil
		}
		return val.String(), nil
	case time.Time:
		return formatDateTimePlain(val), nil
	case *time.Time:
		if val == nil {
			return `\N`, nil
		}
		return formatDateTimePlain(*val), nil
	case *big.Int:
		if val == nil {
			return `\N`, nil
		}
		return val.String(), nil
	case json.RawMessage:
		if val == nil {
			return `\N`, nil
		}
		return string(val), nil
	case driver.Valuer:
		dv, err := val.Value()
		if err != nil {
			return "", err
		}
		if dv == nil {
			return `\N`, nil
		}
		return formatHTTPParam(dv)
	case bool:
		if val {
			return "true", nil
		}
		return "false", nil
	case string:
		return val, nil
	case []byte:
		if val == nil {
			return `\N`, nil
		}
		return string(val), nil
	case int:
		return strconv.FormatInt(int64(val), 10), nil
	case int8:
		return strconv.FormatInt(int64(val), 10), nil
	case int16:
		return strconv.FormatInt(int64(val), 10), nil
	case int32:
		return strconv.FormatInt(int64(val), 10), nil
	case int64:
		return strconv.FormatInt(val, 10), nil
	case uint:
		return strconv.FormatUint(uint64(val), 10), nil
	case uint8:
		return strconv.FormatUint(uint64(val), 10), nil
	case uint16:
		return strconv.FormatUint(uint64(val), 10), nil
	case uint32:
		return strconv.FormatUint(uint64(val), 10), nil
	case uint64:
		return strconv.FormatUint(val, 10), nil
	case float32:
		return formatFloatPlain(float64(val), 32), nil
	case float64:
		return formatFloatPlain(val, 64), nil
	}

	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Pointer:
		if rv.IsNil() {
			return `\N`, nil
		}
		return formatHTTPParam(rv.Elem().Interface())
	case reflect.Slice, reflect.Array:
		return formatCompositeArrayText(rv)
	case reflect.Map:
		return formatCompositeMapText(rv)
	case reflect.String:
		return rv.String(), nil
	case reflect.Bool:
		if rv.Bool() {
			return "true", nil
		}
		return "false", nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return strconv.FormatInt(rv.Int(), 10), nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return strconv.FormatUint(rv.Uint(), 10), nil
	case reflect.Float32:
		return formatFloatPlain(rv.Float(), 32), nil
	case reflect.Float64:
		return formatFloatPlain(rv.Float(), 64), nil
	}
	return fmt.Sprint(v), nil
}

func formatFloatPlain(v float64, bitSize int) string {
	if math.IsNaN(v) {
		return "nan"
	}
	if math.IsInf(v, 1) {
		return "inf"
	}
	if math.IsInf(v, -1) {
		return "-inf"
	}
	return strconv.FormatFloat(v, 'g', -1, bitSize)
}

func formatCompositeArrayText(rv reflect.Value) (string, error) {
	var sb strings.Builder
	sb.WriteByte('[')
	for i := 0; i < rv.Len(); i++ {
		if i > 0 {
			sb.WriteByte(',')
		}
		elem, err := formatCompositeElementText(rv.Index(i).Interface())
		if err != nil {
			return "", err
		}
		sb.WriteString(elem)
	}
	sb.WriteByte(']')
	return sb.String(), nil
}

func formatCompositeMapText(rv reflect.Value) (string, error) {
	if rv.IsNil() || rv.Len() == 0 {
		return "{}", nil
	}
	type kvPair struct {
		k string
		v string
	}
	pairs := make([]kvPair, 0, rv.Len())
	iter := rv.MapRange()
	for iter.Next() {
		kText, err := formatCompositeElementText(iter.Key().Interface())
		if err != nil {
			return "", err
		}
		vText, err := formatCompositeElementText(iter.Value().Interface())
		if err != nil {
			return "", err
		}
		pairs = append(pairs, kvPair{k: kText, v: vText})
	}
	sort.Slice(pairs, func(i, j int) bool { return pairs[i].k < pairs[j].k })
	var sb strings.Builder
	sb.WriteByte('{')
	for i, p := range pairs {
		if i > 0 {
			sb.WriteByte(',')
		}
		sb.WriteString(p.k)
		sb.WriteByte(':')
		sb.WriteString(p.v)
	}
	sb.WriteByte('}')
	return sb.String(), nil
}

// formatCompositeElementText formats a single element inside CoordinatorDB's
// composite text syntax (Array/Map): NULL as "NULL", strings/dates/UUIDs/IPs
// single-quoted, numbers/booleans unquoted, nested arrays/maps recursive.
func formatCompositeElementText(v any) (string, error) {
	if v == nil {
		return "NULL", nil
	}
	if nv, ok := v.(nullableValue); ok {
		inner, valid := nv.nullUnwrap()
		if !valid {
			return "NULL", nil
		}
		return formatCompositeElementText(inner)
	}
	switch val := v.(type) {
	case Decimal:
		return val.String(), nil
	case *Decimal:
		if val == nil {
			return "NULL", nil
		}
		return val.String(), nil
	case BigInt:
		return val.String(), nil
	case *BigInt:
		if val == nil {
			return "NULL", nil
		}
		return val.String(), nil
	case *big.Int:
		if val == nil {
			return "NULL", nil
		}
		return val.String(), nil
	case UUID:
		return "'" + val.String() + "'", nil
	case *UUID:
		if val == nil {
			return "NULL", nil
		}
		return "'" + val.String() + "'", nil
	case Date:
		return "'" + val.String() + "'", nil
	case *Date:
		if val == nil {
			return "NULL", nil
		}
		return "'" + val.String() + "'", nil
	case time.Time:
		return "'" + formatDateTimePlain(val) + "'", nil
	case *time.Time:
		if val == nil {
			return "NULL", nil
		}
		return "'" + formatDateTimePlain(*val) + "'", nil
	case netip.Addr:
		if !val.IsValid() {
			return "NULL", nil
		}
		return "'" + val.String() + "'", nil
	case *netip.Addr:
		if val == nil || !val.IsValid() {
			return "NULL", nil
		}
		return "'" + val.String() + "'", nil
	case bool:
		if val {
			return "true", nil
		}
		return "false", nil
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return formatHTTPParam(val)
	case float32:
		return formatFloatPlain(float64(val), 32), nil
	case float64:
		return formatFloatPlain(val, 64), nil
	case string:
		return quoteSQLString(val), nil
	case []byte:
		if val == nil {
			return "NULL", nil
		}
		return quoteSQLString(string(val)), nil
	case json.RawMessage:
		if val == nil {
			return "NULL", nil
		}
		return quoteSQLString(string(val)), nil
	case driver.Valuer:
		dv, err := val.Value()
		if err != nil {
			return "", err
		}
		if dv == nil {
			return "NULL", nil
		}
		return formatCompositeElementText(dv)
	}

	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Pointer:
		if rv.IsNil() {
			return "NULL", nil
		}
		return formatCompositeElementText(rv.Elem().Interface())
	case reflect.Slice, reflect.Array:
		return formatCompositeArrayText(rv)
	case reflect.Map:
		return formatCompositeMapText(rv)
	case reflect.String:
		return quoteSQLString(rv.String()), nil
	case reflect.Bool:
		if rv.Bool() {
			return "true", nil
		}
		return "false", nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return strconv.FormatInt(rv.Int(), 10), nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return strconv.FormatUint(rv.Uint(), 10), nil
	case reflect.Float32:
		return formatFloatPlain(rv.Float(), 32), nil
	case reflect.Float64:
		return formatFloatPlain(rv.Float(), 64), nil
	}
	return quoteSQLString(fmt.Sprint(v)), nil
}

// FormatLiteral formats any supported Go value as a safe CoordinatorDB SQL
// literal.
//
// Supported types include nil / typed nil pointers (NULL), bool (true/false),
// integers, floats (including NaN and ±Inf via CAST), strings (single-quoted
// with backslash escaping), []byte (hex_decode), [Decimal] (exact Decimal CAST
// when fractional or >15 digits), [BigInt] and [*big.Int] (to_int128 /
// to_uint128 / to_int256 / to_uint256), [UUID] (to_uuid), [Date] (to_date /
// to_date32), [time.Time] (DateTime / DateTime64 UTC CAST), [netip.Addr],
// [json.RawMessage], [Null], slices/arrays ([...]), maps (map(...)), and
// [database/sql/driver.Valuer].
//
// Example:
//
//	lit, err := coordinatordb.FormatLiteral("O'Reilly")
//	// lit == `'O\'Reilly'`
func FormatLiteral(v any) (string, error) {
	return formatSQLLiteral(v)
}

// formatSQLLiteral formats any supported Go value as a safe CoordinatorDB SQL literal.
func formatSQLLiteral(v any) (string, error) {
	if v == nil {
		return "NULL", nil
	}
	// Unwrap Null[T] before driver.Valuer so Decimal, BigInt, UUID, Date, slices,
	// and maps retain exact CoordinatorDB SQL literal encoding.
	if nv, ok := v.(nullableValue); ok {
		inner, valid := nv.nullUnwrap()
		if !valid {
			return "NULL", nil
		}
		return formatSQLLiteral(inner)
	}
	switch val := v.(type) {
	case Decimal:
		return formatDecimalLiteral(val.String()), nil
	case *Decimal:
		if val == nil {
			return "NULL", nil
		}
		return formatDecimalLiteral(val.String()), nil
	case BigInt:
		return formatBigIntLiteral(val.Int()), nil
	case *BigInt:
		if val == nil {
			return "NULL", nil
		}
		return formatBigIntLiteral(val.Int()), nil
	case UUID:
		return "to_uuid('" + val.String() + "')", nil
	case *UUID:
		if val == nil {
			return "NULL", nil
		}
		return "to_uuid('" + val.String() + "')", nil
	case Date:
		return formatDateLiteral(val), nil
	case *Date:
		if val == nil {
			return "NULL", nil
		}
		return formatDateLiteral(*val), nil
	case netip.Addr:
		if !val.IsValid() {
			return "NULL", nil
		}
		return quoteSQLString(val.String()), nil
	case *netip.Addr:
		if val == nil || !val.IsValid() {
			return "NULL", nil
		}
		return quoteSQLString(val.String()), nil
	case time.Time:
		return formatTimeLiteral(val), nil
	case *time.Time:
		if val == nil {
			return "NULL", nil
		}
		return formatTimeLiteral(*val), nil
	case *big.Int:
		if val == nil {
			return "NULL", nil
		}
		return formatBigIntLiteral(val), nil
	case json.RawMessage:
		if val == nil {
			return "NULL", nil
		}
		return quoteSQLString(string(val)), nil
	case driver.Valuer:
		dv, err := val.Value()
		if err != nil {
			return "", err
		}
		if dv == nil {
			return "NULL", nil
		}
		return formatSQLLiteral(dv)
	case bool:
		if val {
			return "true", nil
		}
		return "false", nil
	case int:
		return strconv.FormatInt(int64(val), 10), nil
	case int8:
		return strconv.FormatInt(int64(val), 10), nil
	case int16:
		return strconv.FormatInt(int64(val), 10), nil
	case int32:
		return strconv.FormatInt(int64(val), 10), nil
	case int64:
		return strconv.FormatInt(val, 10), nil
	case uint:
		return strconv.FormatUint(uint64(val), 10), nil
	case uint8:
		return strconv.FormatUint(uint64(val), 10), nil
	case uint16:
		return strconv.FormatUint(uint64(val), 10), nil
	case uint32:
		return strconv.FormatUint(uint64(val), 10), nil
	case uint64:
		return strconv.FormatUint(val, 10), nil
	case float32:
		if math.IsNaN(float64(val)) {
			return "CAST('nan' AS Float32)", nil
		}
		if math.IsInf(float64(val), 1) {
			return "CAST('inf' AS Float32)", nil
		}
		if math.IsInf(float64(val), -1) {
			return "CAST('-inf' AS Float32)", nil
		}
		return strconv.FormatFloat(float64(val), 'g', -1, 32), nil
	case float64:
		if math.IsNaN(val) {
			return "CAST('nan' AS Float64)", nil
		}
		if math.IsInf(val, 1) {
			return "CAST('inf' AS Float64)", nil
		}
		if math.IsInf(val, -1) {
			return "CAST('-inf' AS Float64)", nil
		}
		return strconv.FormatFloat(val, 'g', -1, 64), nil
	case string:
		return quoteSQLString(val), nil
	case []byte:
		if val == nil {
			return "NULL", nil
		}
		return "hex_decode('" + hex.EncodeToString(val) + "')", nil
	}

	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Pointer:
		if rv.IsNil() {
			return "NULL", nil
		}
		return formatSQLLiteral(rv.Elem().Interface())
	case reflect.Slice, reflect.Array:
		var sb strings.Builder
		sb.WriteByte('[')
		for i := 0; i < rv.Len(); i++ {
			if i > 0 {
				sb.WriteString(", ")
			}
			elemLit, err := formatSQLLiteral(rv.Index(i).Interface())
			if err != nil {
				return "", err
			}
			sb.WriteString(elemLit)
		}
		sb.WriteByte(']')
		return sb.String(), nil
	case reflect.Map:
		if rv.IsNil() || rv.Len() == 0 {
			return "map()", nil
		}
		type kvPair struct {
			kLit string
			vLit string
		}
		pairs := make([]kvPair, 0, rv.Len())
		iter := rv.MapRange()
		for iter.Next() {
			kLit, err := formatSQLLiteral(iter.Key().Interface())
			if err != nil {
				return "", err
			}
			vLit, err := formatSQLLiteral(iter.Value().Interface())
			if err != nil {
				return "", err
			}
			pairs = append(pairs, kvPair{kLit: kLit, vLit: vLit})
		}
		sort.Slice(pairs, func(i, j int) bool { return pairs[i].kLit < pairs[j].kLit })
		var sb strings.Builder
		sb.WriteString("map(")
		for i, p := range pairs {
			if i > 0 {
				sb.WriteString(", ")
			}
			sb.WriteString(p.kLit)
			sb.WriteString(", ")
			sb.WriteString(p.vLit)
		}
		sb.WriteByte(')')
		return sb.String(), nil
	case reflect.String:
		return quoteSQLString(rv.String()), nil
	case reflect.Bool:
		if rv.Bool() {
			return "true", nil
		}
		return "false", nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return strconv.FormatInt(rv.Int(), 10), nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return strconv.FormatUint(rv.Uint(), 10), nil
	case reflect.Float32, reflect.Float64:
		return formatSQLLiteral(rv.Float())
	}

	return quoteSQLString(fmt.Sprint(v)), nil
}

// formatDecimalLiteral emits exact Decimal literals. Integer decimals up to 15
// digits stay plain integer literals; any fractional decimal (scale > 0) or
// integer >15 digits uses an explicit Decimal CAST so CoordinatorDB's SQL parser
// never rounds fractional values like 19.99 via Float64 (19.989999... -> 19.98).
func formatDecimalLiteral(s string) string {
	digits := 0
	scale := 0
	afterDot := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == '.' {
			afterDot = true
			continue
		}
		if c >= '0' && c <= '9' {
			digits++
			if afterDot {
				scale++
			}
		}
	}
	if scale == 0 && digits <= 15 {
		return s
	}
	prec := digits
	if prec < scale+1 {
		prec = scale + 1
	}
	return fmt.Sprintf("CAST('%s' AS Decimal(%d, %d))", s, prec, scale)
}

var (
	minInt128Big  = new(big.Int).Neg(new(big.Int).Lsh(big.NewInt(1), 127))
	maxInt128Big  = new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 127), big.NewInt(1))
	maxUint128Big = new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 128), big.NewInt(1))
)

// formatBigIntLiteral encodes arbitrary-width integers without losing precision
// through 64-bit float literal parsing.
func formatBigIntLiteral(n *big.Int) string {
	if n == nil {
		return "0"
	}
	if n.IsInt64() || n.IsUint64() {
		return n.String()
	}
	s := n.String()
	if n.Sign() < 0 {
		if n.Cmp(minInt128Big) >= 0 {
			return "to_int128('" + s + "')"
		}
		return "to_int256('" + s + "')"
	}
	if n.Cmp(maxInt128Big) <= 0 {
		return "to_int128('" + s + "')"
	}
	if n.Cmp(maxUint128Big) <= 0 {
		return "to_uint128('" + s + "')"
	}
	return "to_uint256('" + s + "')"
}

var (
	dateMinUTC = time.Date(1970, time.January, 1, 0, 0, 0, 0, time.UTC)
	dateMaxUTC = time.Date(2149, time.June, 6, 0, 0, 0, 0, time.UTC)
)

// formatDateLiteral encodes calendar dates using to_date() within CoordinatorDB's
// uint16 Date range (1970-01-01..2149-06-06) and to_date32() outside that range
// so pre-1970 and post-2149 Date32 values are never silently clamped.
func formatDateLiteral(d Date) string {
	t := d.Time()
	if t.Before(dateMinUTC) || t.After(dateMaxUTC) {
		return "to_date32('" + d.String() + "')"
	}
	return "to_date('" + d.String() + "')"
}

func formatDateTimePlain(t time.Time) string {
	utc := t.UTC()
	base := utc.Format("2006-01-02 15:04:05")
	nanos := utc.Nanosecond()
	if nanos == 0 {
		return base
	}
	if nanos%1_000 == 0 {
		return fmt.Sprintf("%s.%06d", base, nanos/1_000)
	}
	return fmt.Sprintf("%s.%09d", base, nanos)
}

func formatTimeLiteral(t time.Time) string {
	utc := t.UTC()
	base := utc.Format("2006-01-02 15:04:05")
	nanos := utc.Nanosecond()
	if nanos == 0 {
		unix := utc.Unix()
		if unix < 0 || unix > math.MaxUint32 {
			return "CAST('" + base + "' AS DateTime64(0, 'UTC'))"
		}
		return "CAST('" + base + "' AS DateTime('UTC'))"
	}
	if nanos%1_000 == 0 {
		return fmt.Sprintf("CAST('%s.%06d' AS DateTime64(6, 'UTC'))", base, nanos/1_000)
	}
	return fmt.Sprintf("CAST('%s.%09d' AS DateTime64(9, 'UTC'))", base, nanos)
}

// quoteSQLString quotes and escapes a string as a CoordinatorDB single-quoted SQL literal.
func quoteSQLString(s string) string {
	var sb strings.Builder
	sb.Grow(len(s) + 2)
	sb.WriteByte('\'')
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case 0:
			sb.WriteString(`\0`)
		case '\b':
			sb.WriteString(`\b`)
		case '\f':
			sb.WriteString(`\f`)
		case '\n':
			sb.WriteString(`\n`)
		case '\r':
			sb.WriteString(`\r`)
		case '\t':
			sb.WriteString(`\t`)
		case '\\':
			sb.WriteString(`\\`)
		case '\'':
			sb.WriteString(`\'`)
		default:
			sb.WriteByte(s[i])
		}
	}
	sb.WriteByte('\'')
	return sb.String()
}

func containsTopLevelDMLAfterWith(sqlText string) bool {
	n := len(sqlText)
	i := 0
	depth := 0
	for i < n {
		i = skipWhitespaceAndComments(sqlText, i, n)
		if i >= n {
			break
		}
		c := sqlText[i]
		switch {
		case c == '\'' || c == '"' || c == '`':
			i = skipQuoted(sqlText, i, n, c)
		case c == '$':
			if tagEnd := matchDollarTag(sqlText, i, n); tagEnd > 0 {
				i = skipDollarQuoted(sqlText, i, tagEnd, n)
			} else {
				i++
			}
		case c == '(':
			depth++
			i++
		case c == ')':
			if depth > 0 {
				depth--
			}
			i++
		case isSQLWordStart(c):
			word := readSQLWord(sqlText, i, n)
			if depth == 0 {
				switch strings.ToUpper(word) {
				case "INSERT", "UPDATE", "DELETE", "MERGE":
					return true
				case "SELECT":
					return false
				}
			}
			i += len(word)
		default:
			i++
		}
	}
	return false
}

func containsTopLevelKeyword(sqlText, targetUpper string) bool {
	n := len(sqlText)
	i := 0
	depth := 0
	for i < n {
		i = skipWhitespaceAndComments(sqlText, i, n)
		if i >= n {
			break
		}
		c := sqlText[i]
		switch {
		case c == '\'' || c == '"' || c == '`':
			i = skipQuoted(sqlText, i, n, c)
		case c == '$':
			if tagEnd := matchDollarTag(sqlText, i, n); tagEnd > 0 {
				i = skipDollarQuoted(sqlText, i, tagEnd, n)
			} else {
				i++
			}
		case c == '(':
			depth++
			i++
		case c == ')':
			if depth > 0 {
				depth--
			}
			i++
		case isSQLWordStart(c):
			word := readSQLWord(sqlText, i, n)
			if depth == 0 && strings.EqualFold(word, targetUpper) {
				return true
			}
			i += len(word)
		default:
			i++
		}
	}
	return false
}

func extractTrailingWordTokens(sqlText string) []string {
	tokens := make([]string, 0, 8)
	n := len(sqlText)
	i := 0
	depth := 0
	for i < n {
		i = skipWhitespaceAndComments(sqlText, i, n)
		if i >= n {
			break
		}
		c := sqlText[i]
		if c == ';' {
			i++
			continue
		}
		switch {
		case c == '(':
			depth++
			if depth == 1 {
				tokens = append(tokens, "(")
			}
			i++
		case c == ')':
			if depth > 0 {
				depth--
			}
			if depth == 0 {
				tokens = append(tokens, ")")
			}
			i++
		case c == '\'' || c == '"' || c == '`':
			end := skipQuoted(sqlText, i, n, c)
			if depth == 0 {
				tokens = append(tokens, sqlText[i:end])
			}
			i = end
		case c == '$':
			if tagEnd := matchDollarTag(sqlText, i, n); tagEnd > 0 {
				end := skipDollarQuoted(sqlText, i, tagEnd, n)
				if depth == 0 {
					tokens = append(tokens, sqlText[i:end])
				}
				i = end
			} else {
				if depth == 0 {
					tokens = append(tokens, "$")
				}
				i++
			}
		case isSQLWordStart(c):
			word := readSQLWord(sqlText, i, n)
			if depth == 0 {
				tokens = append(tokens, word)
			}
			i += len(word)
		default:
			if depth == 0 {
				tokens = append(tokens, string(c))
			}
			i++
		}
	}
	return tokens
}

func advanceOneSQLToken(sqlText string, i, n int) int {
	c := sqlText[i]
	if c == '\'' || c == '"' || c == '`' {
		return skipQuoted(sqlText, i, n, c)
	}
	if c == '$' {
		if tagEnd := matchDollarTag(sqlText, i, n); tagEnd > 0 {
			return skipDollarQuoted(sqlText, i, tagEnd, n)
		}
	}
	if isSQLWordStart(c) {
		end := i + 1
		for end < n && isSQLWordPart(sqlText[end]) {
			end++
		}
		return end
	}
	return i + 1
}

func skipWhitespaceAndComments(sqlText string, i, n int) int {
	for i < n {
		c := sqlText[i]
		if isASCIIWhitespace(c) {
			i++
		} else if c == '-' && i+1 < n && sqlText[i+1] == '-' {
			i = skipLineComment(sqlText, i+2, n)
		} else if c == '#' && i+1 < n && (sqlText[i+1] == '!' || sqlText[i+1] == ' ') {
			i = skipLineComment(sqlText, i+2, n)
		} else if c == '/' && i+1 < n && sqlText[i+1] == '*' {
			i = skipBlockComment(sqlText, i+2, n)
		} else {
			break
		}
	}
	return i
}

func skipLineComment(sqlText string, i, n int) int {
	for i < n && sqlText[i] != '\n' {
		i++
	}
	return i
}

// skipBlockComment handles nested /* ... /* ... */ ... */ comments matching CoordinatorDB's lexer.
func skipBlockComment(sqlText string, i, n int) int {
	depth := 1
	for i+1 < n {
		if sqlText[i] == '/' && sqlText[i+1] == '*' {
			depth++
			i += 2
			continue
		}
		if sqlText[i] == '*' && sqlText[i+1] == '/' {
			depth--
			i += 2
			if depth == 0 {
				return i
			}
			continue
		}
		i++
	}
	return n
}

func skipQuoted(sqlText string, start, n int, quote byte) int {
	i := start + 1
	for i < n {
		c := sqlText[i]
		// CoordinatorDB's lexer interprets backslash escapes in single-quoted
		// strings as well as double-quoted and backtick-quoted identifiers.
		if c == '\\' && i+1 < n {
			i += 2
			continue
		}
		if c == quote {
			if i+1 < n && sqlText[i+1] == quote {
				i += 2
				continue
			}
			return i + 1
		}
		i++
	}
	return n
}

// matchDollarTag checks if sqlText[start:] begins with $$ or $tag$ (where tag
// matches [A-Za-z0-9_]*, mirroring database/crates/coordinator-sql/src/token.rs::heredoc_tag_len).
// Returns the index just after the closing '$', or 0.
func matchDollarTag(sqlText string, start, n int) int {
	if start >= n || sqlText[start] != '$' {
		return 0
	}
	i := start + 1
	for i < n && isSQLWordPart(sqlText[i]) {
		i++
	}
	if i < n && sqlText[i] == '$' {
		return i + 1
	}
	return 0
}

func skipDollarQuoted(sqlText string, start, tagEnd, n int) int {
	tag := sqlText[start:tagEnd]
	if idx := strings.Index(sqlText[tagEnd:], tag); idx >= 0 {
		return tagEnd + idx + len(tag)
	}
	return n
}

func readSQLWord(sqlText string, start, n int) string {
	if start >= n || !isSQLWordStart(sqlText[start]) {
		return ""
	}
	end := start + 1
	for end < n && isSQLWordPart(sqlText[end]) {
		end++
	}
	return sqlText[start:end]
}

func isSQLWordStart(c byte) bool {
	return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || c == '_'
}

func isSQLWordPart(c byte) bool {
	return isSQLWordStart(c) || (c >= '0' && c <= '9')
}

func isASCIIWhitespace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\v'
}
