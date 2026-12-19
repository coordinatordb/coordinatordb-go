package coordinatordb

import (
	"database/sql/driver"
	"encoding/hex"
	"fmt"
	"math"
	"math/big"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"time"
)

var resultKeywords = map[string]struct{}{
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
		return !containsTopLevelDMLAfterWith(sqlText)
	}
	_, ok := resultKeywords[kw]
	return ok
}

// isReadOnlyQuery reports whether sqlText is safe to send via HTTP GET.
func isReadOnlyQuery(sqlText string) bool {
	return isResultQuery(sqlText)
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
	tokens := extractTrailingWordTokens(sqlText)
	if len(tokens) < 2 {
		return false
	}
	return strings.EqualFold(tokens[len(tokens)-2], "FORMAT")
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
		case c == '/' && i+1 < n && sqlText[i+1] == '*':
			i = skipBlockComment(sqlText, i+2, n)
		case c == '\'' || c == '"' || c == '`':
			i = skipQuoted(sqlText, i, n, c)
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
// URL query string (using "\N" for NULL).
func formatHTTPParam(v any) (string, error) {
	if v == nil {
		return `\N`, nil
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
		return strconv.FormatFloat(float64(val), 'g', -1, 32), nil
	case float64:
		return strconv.FormatFloat(val, 'g', -1, 64), nil
	}

	rv := reflect.ValueOf(v)
	if rv.Kind() == reflect.Pointer {
		if rv.IsNil() {
			return `\N`, nil
		}
		return formatHTTPParam(rv.Elem().Interface())
	}
	return fmt.Sprint(v), nil
}

// formatSQLLiteral formats any supported Go value as a safe CoordinatorDB SQL literal.
func formatSQLLiteral(v any) (string, error) {
	if v == nil {
		return "NULL", nil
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
		return "to_date('" + val.String() + "')", nil
	case *Date:
		if val == nil {
			return "NULL", nil
		}
		return "to_date('" + val.String() + "')", nil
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

// formatDecimalLiteral emits exact Decimal literals. Short decimals stay plain
// numeric literals; high-precision decimals (>15 significant digits) use an
// explicit Decimal128/Decimal256 CAST so the SQL parser never rounds via Float64.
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
	if digits <= 15 {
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

func skipBlockComment(sqlText string, i, n int) int {
	for i+1 < n {
		if sqlText[i] == '*' && sqlText[i+1] == '/' {
			return i + 2
		}
		i++
	}
	return n
}

func skipQuoted(sqlText string, start, n int, quote byte) int {
	i := start + 1
	for i < n {
		c := sqlText[i]
		if c == '\\' && quote == '\'' && i+1 < n {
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
