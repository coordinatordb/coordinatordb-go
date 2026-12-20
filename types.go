package coordinatordb

import (
	"database/sql/driver"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/big"
	"reflect"
	"strconv"
	"strings"
	"time"
)

// nullableValue is implemented by Null[T] so formatSQLLiteral and formatHTTPParam
// can unwrap the concrete Go value without losing type fidelity via driver.Valuer.
type nullableValue interface {
	nullUnwrap() (any, bool)
}

// columnScanner is implemented by Null[T] so scanCell can preserve full
// ColumnType metadata (such as JSON base type or nested Array/Map Timezone)
// instead of erasing it through database/sql.Scanner.
type columnScanner interface {
	scanColumn(cell tsvCell, colType ColumnType) error
}

// ColumnType describes the CoordinatorDB SQL type metadata of a result column.
type ColumnType struct {
	// Name is the column name or alias returned by the query.
	Name string

	// DatabaseType is the full raw CoordinatorDB type name (e.g. "Nullable(Decimal(12, 2))").
	DatabaseType string

	// BaseType is the unwrapped CoordinatorDB type family (e.g. "Decimal", "UInt64", "String").
	BaseType string

	// Nullable reports whether the column is wrapped in Nullable(...) or Nothing.
	Nullable bool

	// Precision is the numeric precision or fixed length (0 when unbounded/not applicable).
	Precision int

	// Scale is the fractional scale for Decimal, DateTime64, and Time64 columns.
	Scale int

	// Timezone is the parsed IANA location for DateTime/DateTime64 columns with explicit time zones.
	Timezone *time.Location

	// ElementType holds the parsed element type for Array(T) columns.
	ElementType *ColumnType

	// KeyType and ValueType hold the parsed key/value types for Map(K, V) columns.
	KeyType   *ColumnType
	ValueType *ColumnType

	// TupleTypes holds the parsed element types for Tuple(...) columns.
	TupleTypes []ColumnType

	// stringTSVValue mirrors coordinator-output/src/tsv.rs::is_string_value.
	stringTSVValue bool
}

// ParseColumnType parses a CoordinatorDB SQL type declaration (such as
// "LowCardinality(Nullable(String))", "DateTime64(6, 'UTC')", or
// "Map(String, Array(DateTime64(3, 'UTC')))") into [ColumnType].
func ParseColumnType(name, rawType string) ColumnType {
	original := strings.TrimSpace(rawType)
	if original == "" {
		original = "String"
	}
	current := original
	nullable := false

	for {
		switch {
		case hasTypeWrapper(current, "Nullable"):
			nullable = true
			current = unwrapType(current)
		case hasTypeWrapper(current, "LowCardinality"):
			current = unwrapType(current)
		case hasTypeWrapper(current, "SimpleAggregateFunction"):
			inner := unwrapType(current)
			parts := splitTopLevelCommas(inner)
			if len(parts) >= 2 {
				current = strings.TrimSpace(parts[len(parts)-1])
			} else {
				goto doneUnwrap
			}
		default:
			goto doneUnwrap
		}
	}
doneUnwrap:

	family := extractTypeFamily(current)
	args := extractTypeArgs(current)
	upper := strings.ToUpper(family)

	ct := ColumnType{
		Name:         name,
		DatabaseType: original,
		BaseType:     family,
		Nullable:     nullable,
	}

	switch upper {
	case "NOTHING":
		ct.BaseType = "Nothing"
		ct.Nullable = true
	case "BOOL", "BOOLEAN":
		ct.BaseType = "Bool"
		ct.Precision = 1
	case "INT8":
		ct.BaseType = "Int8"
		ct.Precision = 3
	case "INT16":
		ct.BaseType = "Int16"
		ct.Precision = 5
	case "INT32":
		ct.BaseType = "Int32"
		ct.Precision = 10
	case "INT64":
		ct.BaseType = "Int64"
		ct.Precision = 19
	case "INT128":
		ct.BaseType = "Int128"
		ct.Precision = 39
	case "INT256":
		ct.BaseType = "Int256"
		ct.Precision = 77
	case "UINT8":
		ct.BaseType = "UInt8"
		ct.Precision = 3
	case "UINT16":
		ct.BaseType = "UInt16"
		ct.Precision = 5
	case "UINT32":
		ct.BaseType = "UInt32"
		ct.Precision = 10
	case "UINT64":
		ct.BaseType = "UInt64"
		ct.Precision = 20
	case "UINT128":
		ct.BaseType = "UInt128"
		ct.Precision = 39
	case "UINT256":
		ct.BaseType = "UInt256"
		ct.Precision = 78
	case "FLOAT16":
		ct.BaseType = "Float16"
		ct.Precision = 7
	case "BFLOAT16":
		ct.BaseType = "BFloat16"
		ct.Precision = 7
	case "FLOAT32":
		ct.BaseType = "Float32"
		ct.Precision = 7
	case "FLOAT64":
		ct.BaseType = "Float64"
		ct.Precision = 15
	case "DECIMAL":
		ct.BaseType = "Decimal"
		ct.Precision, ct.Scale = parseDecimalArgs(args)
	case "STRING":
		ct.BaseType = "String"
		ct.stringTSVValue = true
	case "FIXEDSTRING":
		ct.BaseType = "FixedString"
		ct.Precision = parseFirstIntArg(args, 0)
		ct.stringTSVValue = true
	case "DATE":
		ct.BaseType = "Date"
		ct.Precision = 10
	case "DATE32":
		ct.BaseType = "Date32"
		ct.Precision = 10
	case "TIME":
		ct.BaseType = "Time"
		ct.Precision = 8
	case "TIME64":
		ct.BaseType = "Time64"
		ct.Scale = parseFirstIntArg(args, 3)
		ct.Precision = 8
		if ct.Scale > 0 {
			ct.Precision = 9 + ct.Scale
		}
	case "DATETIME":
		ct.BaseType = "DateTime"
		ct.Precision = 19
		ct.Timezone = parseTimezoneArg(args, 0)
	case "DATETIME64":
		ct.BaseType = "DateTime64"
		ct.Scale = parseFirstIntArg(args, 3)
		ct.Precision = 19
		if ct.Scale > 0 {
			ct.Precision = 20 + ct.Scale
		}
		ct.Timezone = parseTimezoneArg(args, 1)
	case "UUID":
		ct.BaseType = "UUID"
		ct.Precision = 36
	case "IPV4":
		ct.BaseType = "IPv4"
		ct.Precision = 15
	case "IPV6":
		ct.BaseType = "IPv6"
		ct.Precision = 39
	case "JSON":
		ct.BaseType = "JSON"
	case "ARRAY":
		ct.BaseType = "Array"
		if args != "" {
			elem := ParseColumnType("", args)
			ct.ElementType = &elem
		}
	case "MAP":
		ct.BaseType = "Map"
		if comma := findTopLevelComma(args); comma >= 0 {
			k := ParseColumnType("", strings.TrimSpace(args[:comma]))
			v := ParseColumnType("", strings.TrimSpace(args[comma+1:]))
			ct.KeyType = &k
			ct.ValueType = &v
		}
	case "TUPLE":
		ct.BaseType = "Tuple"
		if args != "" {
			parts := splitTopLevelCommas(args)
			ct.TupleTypes = make([]ColumnType, 0, len(parts))
			for _, part := range parts {
				tName, tType := parseTupleElementDecl(part)
				ct.TupleTypes = append(ct.TupleTypes, ParseColumnType(tName, tType))
			}
		}
	case "NESTED":
		ct.BaseType = "Nested"
		if args != "" {
			parts := splitTopLevelCommas(args)
			ct.TupleTypes = make([]ColumnType, 0, len(parts))
			for _, part := range parts {
				tName, tType := parseTupleElementDecl(part)
				ct.TupleTypes = append(ct.TupleTypes, ParseColumnType(tName, tType))
			}
		}
	case "QBIT":
		ct.BaseType = "QBit"
		if args != "" {
			elemDecl := args
			if comma := findTopLevelComma(args); comma >= 0 {
				elemDecl = strings.TrimSpace(args[:comma])
			}
			if elemDecl != "" {
				elem := ParseColumnType("", elemDecl)
				ct.ElementType = &elem
			}
		}
	}

	return ct
}

// GoType returns the natural Go [reflect.Type] for scanning values of this column.
func (c ColumnType) GoType() reflect.Type {
	switch strings.ToUpper(c.BaseType) {
	case "BOOL":
		return reflect.TypeOf(false)
	case "INT8":
		return reflect.TypeOf(int8(0))
	case "INT16":
		return reflect.TypeOf(int16(0))
	case "INT32":
		return reflect.TypeOf(int32(0))
	case "INT64":
		return reflect.TypeOf(int64(0))
	case "UINT8":
		return reflect.TypeOf(uint8(0))
	case "UINT16":
		return reflect.TypeOf(uint16(0))
	case "UINT32":
		return reflect.TypeOf(uint32(0))
	case "UINT64":
		return reflect.TypeOf(uint64(0))
	case "INT128", "INT256", "UINT128", "UINT256":
		return reflect.TypeOf(BigInt{})
	case "FLOAT16", "BFLOAT16", "FLOAT32":
		return reflect.TypeOf(float32(0))
	case "FLOAT64":
		return reflect.TypeOf(float64(0))
	case "DECIMAL":
		return reflect.TypeOf(Decimal{})
	case "DATE", "DATE32":
		return reflect.TypeOf(Date{})
	case "DATETIME", "DATETIME64":
		return reflect.TypeOf(time.Time{})
	case "UUID":
		return reflect.TypeOf(UUID{})
	default:
		return reflect.TypeOf("")
	}
}

func hasTypeWrapper(s, wrapper string) bool {
	return len(s) > len(wrapper)+2 &&
		strings.EqualFold(s[:len(wrapper)], wrapper) &&
		s[len(wrapper)] == '(' &&
		s[len(s)-1] == ')'
}

func unwrapType(s string) string {
	open := strings.IndexByte(s, '(')
	return strings.TrimSpace(s[open+1 : len(s)-1])
}

func extractTypeFamily(s string) string {
	open := strings.IndexByte(s, '(')
	if open < 0 {
		return strings.TrimSpace(s)
	}
	return strings.TrimSpace(s[:open])
}

func extractTypeArgs(s string) string {
	open := strings.IndexByte(s, '(')
	if open < 0 || s[len(s)-1] != ')' {
		return ""
	}
	return strings.TrimSpace(s[open+1 : len(s)-1])
}

func findTopLevelComma(s string) int {
	depth := 0
	var quote byte
	for i := 0; i < len(s); i++ {
		c := s[i]
		if quote != 0 {
			if c == '\\' && i+1 < len(s) {
				i++
			} else if c == quote {
				quote = 0
			}
			continue
		}
		switch c {
		case '\'', '`', '"':
			quote = c
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		case ',':
			if depth == 0 {
				return i
			}
		}
	}
	return -1
}

func splitTopLevelCommas(s string) []string {
	var parts []string
	depth := 0
	var quote byte
	start := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		if quote != 0 {
			if c == '\\' && i+1 < len(s) {
				i++
			} else if c == quote {
				quote = 0
			}
			continue
		}
		switch c {
		case '\'', '`', '"':
			quote = c
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		case ',':
			if depth == 0 {
				parts = append(parts, strings.TrimSpace(s[start:i]))
				start = i + 1
			}
		}
	}
	parts = append(parts, strings.TrimSpace(s[start:]))
	return parts
}

// parseTupleElementDecl handles anonymous ("String"), plain named ("x Int64"),
// and backtick/double-quoted named ("`a b` Int8") tuple elements.
func parseTupleElementDecl(decl string) (string, string) {
	trimmed := strings.TrimSpace(decl)
	if trimmed == "" {
		return "", ""
	}
	if trimmed[0] == '`' || trimmed[0] == '"' {
		q := trimmed[0]
		var sb strings.Builder
		i := 1
		for i < len(trimmed) {
			c := trimmed[i]
			if c == '\\' && i+1 < len(trimmed) {
				sb.WriteByte(trimmed[i+1])
				i += 2
				continue
			}
			if c == q {
				if i+1 < len(trimmed) && trimmed[i+1] == q {
					sb.WriteByte(q)
					i += 2
					continue
				}
				rest := strings.TrimSpace(trimmed[i+1:])
				if rest != "" {
					return sb.String(), rest
				}
				break
			}
			sb.WriteByte(c)
			i++
		}
		return "", trimmed
	}
	open := strings.IndexByte(trimmed, '(')
	space := strings.IndexAny(trimmed, " \t")
	if space > 0 && (open < 0 || space < open) {
		name := strings.TrimSpace(trimmed[:space])
		rest := strings.TrimSpace(trimmed[space+1:])
		if rest != "" {
			return name, rest
		}
	}
	return "", trimmed
}

func parseDecimalArgs(args string) (int, int) {
	if args == "" {
		return 18, 0
	}
	parts := strings.Split(args, ",")
	p := 18
	s := 0
	if len(parts) > 0 {
		if v, err := strconv.Atoi(strings.TrimSpace(parts[0])); err == nil {
			p = v
		}
	}
	if len(parts) > 1 {
		if v, err := strconv.Atoi(strings.TrimSpace(parts[1])); err == nil {
			s = v
		}
	}
	return p, s
}

func parseFirstIntArg(args string, fallback int) int {
	if args == "" {
		return fallback
	}
	first := args
	if idx := strings.IndexByte(args, ','); idx >= 0 {
		first = args[:idx]
	}
	if v, err := strconv.Atoi(strings.TrimSpace(first)); err == nil {
		return v
	}
	return fallback
}

func parseTimezoneArg(args string, idx int) *time.Location {
	if args == "" {
		return nil
	}
	parts := strings.Split(args, ",")
	if idx >= len(parts) {
		return nil
	}
	raw := strings.TrimSpace(parts[idx])
	raw = strings.Trim(raw, "'\"")
	if raw == "" {
		return nil
	}
	loc, err := time.LoadLocation(raw)
	if err != nil {
		return nil
	}
	return loc
}

// Null represents a nullable CoordinatorDB value of any Go type T.
//
// It works on Go 1.21+ without requiring Go 1.22's database/sql.Null[T] and
// implements [database/sql.Scanner], [driver.Valuer], and JSON marshaling.
type Null[T any] struct {
	V     T
	Valid bool
}

// NewNull returns a valid (non-NULL) [Null] wrapping v.
func NewNull[T any](v T) Null[T] {
	return Null[T]{V: v, Valid: true}
}

// NullOf returns a SQL NULL value of type [Null][T].
func NullOf[T any]() Null[T] {
	return Null[T]{}
}

func (n Null[T]) nullUnwrap() (any, bool) {
	if !n.Valid {
		return nil, false
	}
	return n.V, true
}

func (n *Null[T]) scanColumn(cell tsvCell, colType ColumnType) error {
	if cell.isNull {
		var zero T
		n.V = zero
		n.Valid = false
		return nil
	}
	innerType := colType
	innerType.Nullable = false
	if err := scanCell(&n.V, cell, innerType); err != nil {
		return err
	}
	n.Valid = true
	return nil
}

// Scan implements [database/sql.Scanner].
func (n *Null[T]) Scan(src any) error {
	if src == nil {
		var zero T
		n.V = zero
		n.Valid = false
		return nil
	}
	if err := convertAssign(&n.V, src); err != nil {
		return err
	}
	n.Valid = true
	return nil
}

// Value implements [driver.Valuer].
func (n Null[T]) Value() (driver.Value, error) {
	if !n.Valid {
		return nil, nil
	}
	return toDriverValue(n.V)
}

// MarshalJSON encodes SQL NULL as JSON null and non-null values as V.
func (n Null[T]) MarshalJSON() ([]byte, error) {
	if !n.Valid {
		return []byte("null"), nil
	}
	return json.Marshal(n.V)
}

// UnmarshalJSON decodes JSON null as invalid Null[T] and non-null values into V.
func (n *Null[T]) UnmarshalJSON(data []byte) error {
	if strings.TrimSpace(string(data)) == "null" {
		var zero T
		n.V = zero
		n.Valid = false
		return nil
	}
	if err := json.Unmarshal(data, &n.V); err != nil {
		return err
	}
	n.Valid = true
	return nil
}

// Decimal represents an exact fixed-point CoordinatorDB Decimal(P, S) value
// without binary floating-point rounding loss.
type Decimal struct {
	raw string
}

// ParseDecimal validates and constructs a [Decimal] from a strict base-10
// fixed-point decimal string (rejecting fractions like "1/3" and scientific notation).
func ParseDecimal(s string) (Decimal, error) {
	trimmed := strings.TrimSpace(s)
	if !isStrictFixedPointDecimal(trimmed) {
		return Decimal{}, fmt.Errorf("coordinatordb: invalid Decimal %q", s)
	}
	return Decimal{raw: trimmed}, nil
}

func isStrictFixedPointDecimal(s string) bool {
	if s == "" {
		return false
	}
	i := 0
	if s[0] == '+' || s[0] == '-' {
		i = 1
	}
	if i >= len(s) {
		return false
	}
	digits := 0
	dotSeen := false
	for ; i < len(s); i++ {
		c := s[i]
		if c >= '0' && c <= '9' {
			digits++
		} else if c == '.' && !dotSeen {
			dotSeen = true
		} else {
			return false
		}
	}
	return digits > 0
}

// MustDecimal parses s as a [Decimal] and panics if invalid.
func MustDecimal(s string) Decimal {
	d, err := ParseDecimal(s)
	if err != nil {
		panic(err)
	}
	return d
}

// String returns the exact decimal string (or "0" for the zero value).
func (d Decimal) String() string {
	if d.raw == "" {
		return "0"
	}
	return d.raw
}

// Rat returns the exact [*big.Rat] representation of d.
func (d Decimal) Rat() (*big.Rat, bool) {
	return new(big.Rat).SetString(d.String())
}

// Float64 converts d to float64.
func (d Decimal) Float64() (float64, error) {
	return strconv.ParseFloat(d.String(), 64)
}

// IsZero reports whether d equals zero.
func (d Decimal) IsZero() bool {
	r, ok := d.Rat()
	return ok && r.Sign() == 0
}

// Scan implements [database/sql.Scanner].
func (d *Decimal) Scan(src any) error {
	switch v := src.(type) {
	case nil:
		d.raw = "0"
		return nil
	case Decimal:
		*d = v
		return nil
	case string:
		parsed, err := ParseDecimal(v)
		if err != nil {
			return err
		}
		*d = parsed
		return nil
	case []byte:
		parsed, err := ParseDecimal(string(v))
		if err != nil {
			return err
		}
		*d = parsed
		return nil
	case int64:
		d.raw = strconv.FormatInt(v, 10)
		return nil
	case uint64:
		d.raw = strconv.FormatUint(v, 10)
		return nil
	case float64:
		d.raw = strconv.FormatFloat(v, 'f', -1, 64)
		return nil
	default:
		return fmt.Errorf("coordinatordb: cannot scan %T into Decimal", src)
	}
}

// Value implements [driver.Valuer].
func (d Decimal) Value() (driver.Value, error) {
	return d.String(), nil
}

// MarshalJSON encodes Decimal as a JSON string to preserve exact precision.
func (d Decimal) MarshalJSON() ([]byte, error) {
	return json.Marshal(d.String())
}

// UnmarshalJSON decodes either a JSON string or JSON number into Decimal.
func (d *Decimal) UnmarshalJSON(data []byte) error {
	trimmed := strings.TrimSpace(string(data))
	if len(trimmed) >= 2 && trimmed[0] == '"' && trimmed[len(trimmed)-1] == '"' {
		var s string
		if err := json.Unmarshal(data, &s); err != nil {
			return err
		}
		parsed, err := ParseDecimal(s)
		if err != nil {
			return err
		}
		*d = parsed
		return nil
	}
	parsed, err := ParseDecimal(trimmed)
	if err != nil {
		return err
	}
	*d = parsed
	return nil
}

// BigInt represents arbitrary-width CoordinatorDB integer columns such as
// Int128, UInt128, Int256, and UInt256.
type BigInt struct {
	v *big.Int
}

// ParseBigInt parses a base-10 integer string into a [BigInt].
func ParseBigInt(s string) (BigInt, error) {
	n, ok := new(big.Int).SetString(strings.TrimSpace(s), 10)
	if !ok {
		return BigInt{}, fmt.Errorf("coordinatordb: invalid BigInt %q", s)
	}
	return BigInt{v: n}, nil
}

// NewBigIntFromInt64 constructs a [BigInt] from an int64.
func NewBigIntFromInt64(v int64) BigInt {
	return BigInt{v: big.NewInt(v)}
}

// NewBigIntFromUint64 constructs a [BigInt] from a uint64.
func NewBigIntFromUint64(v uint64) BigInt {
	return BigInt{v: new(big.Int).SetUint64(v)}
}

// Int returns a copy of the underlying [*big.Int].
func (b BigInt) Int() *big.Int {
	if b.v == nil {
		return big.NewInt(0)
	}
	return new(big.Int).Set(b.v)
}

// String returns the base-10 integer representation.
func (b BigInt) String() string {
	if b.v == nil {
		return "0"
	}
	return b.v.String()
}

// Scan implements [database/sql.Scanner].
func (b *BigInt) Scan(src any) error {
	switch v := src.(type) {
	case nil:
		b.v = big.NewInt(0)
		return nil
	case BigInt:
		b.v = v.Int()
		return nil
	case *big.Int:
		if v == nil {
			b.v = big.NewInt(0)
		} else {
			b.v = new(big.Int).Set(v)
		}
		return nil
	case string:
		parsed, err := ParseBigInt(v)
		if err != nil {
			return err
		}
		*b = parsed
		return nil
	case []byte:
		parsed, err := ParseBigInt(string(v))
		if err != nil {
			return err
		}
		*b = parsed
		return nil
	case int64:
		b.v = big.NewInt(v)
		return nil
	case uint64:
		b.v = new(big.Int).SetUint64(v)
		return nil
	default:
		return fmt.Errorf("coordinatordb: cannot scan %T into BigInt", src)
	}
}

// Value implements [driver.Valuer].
func (b BigInt) Value() (driver.Value, error) {
	return b.String(), nil
}

// MarshalJSON encodes BigInt as a JSON string to avoid IEEE-754 precision loss.
func (b BigInt) MarshalJSON() ([]byte, error) {
	return json.Marshal(b.String())
}

// UnmarshalJSON decodes a JSON string or integer into BigInt.
func (b *BigInt) UnmarshalJSON(data []byte) error {
	trimmed := strings.TrimSpace(string(data))
	if len(trimmed) >= 2 && trimmed[0] == '"' && trimmed[len(trimmed)-1] == '"' {
		var s string
		if err := json.Unmarshal(data, &s); err != nil {
			return err
		}
		parsed, err := ParseBigInt(s)
		if err != nil {
			return err
		}
		*b = parsed
		return nil
	}
	parsed, err := ParseBigInt(trimmed)
	if err != nil {
		return err
	}
	*b = parsed
	return nil
}

// UUID represents a 128-bit CoordinatorDB UUID value with zero external dependencies.
type UUID [16]byte

// ParseUUID parses a canonical hyphenated or 32-hex-digit UUID string.
func ParseUUID(s string) (UUID, error) {
	var u UUID
	cleaned := strings.TrimSpace(s)
	var hexStr string
	switch len(cleaned) {
	case 36:
		if cleaned[8] != '-' || cleaned[13] != '-' || cleaned[18] != '-' || cleaned[23] != '-' {
			return u, fmt.Errorf("coordinatordb: invalid UUID %q", s)
		}
		hexStr = cleaned[0:8] + cleaned[9:13] + cleaned[14:18] + cleaned[19:23] + cleaned[24:36]
	case 32:
		hexStr = cleaned
	default:
		return u, fmt.Errorf("coordinatordb: invalid UUID %q", s)
	}
	b, err := hex.DecodeString(hexStr)
	if err != nil || len(b) != 16 {
		return u, fmt.Errorf("coordinatordb: invalid UUID %q", s)
	}
	copy(u[:], b)
	return u, nil
}

// MustUUID parses s as a [UUID] and panics if invalid.
func MustUUID(s string) UUID {
	u, err := ParseUUID(s)
	if err != nil {
		panic(err)
	}
	return u
}

// IsZero reports whether u is the all-zero UUID.
func (u UUID) IsZero() bool {
	return u == (UUID{})
}

// String formats u as a canonical lowercase hyphenated UUID.
func (u UUID) String() string {
	var buf [36]byte
	hex.Encode(buf[0:8], u[0:4])
	buf[8] = '-'
	hex.Encode(buf[9:13], u[4:6])
	buf[13] = '-'
	hex.Encode(buf[14:18], u[6:8])
	buf[18] = '-'
	hex.Encode(buf[19:23], u[8:10])
	buf[23] = '-'
	hex.Encode(buf[24:36], u[10:16])
	return string(buf[:])
}

// Scan implements [database/sql.Scanner].
func (u *UUID) Scan(src any) error {
	switch v := src.(type) {
	case nil:
		*u = UUID{}
		return nil
	case UUID:
		*u = v
		return nil
	case string:
		parsed, err := ParseUUID(v)
		if err != nil {
			return err
		}
		*u = parsed
		return nil
	case []byte:
		if len(v) == 16 {
			copy(u[:], v)
			return nil
		}
		parsed, err := ParseUUID(string(v))
		if err != nil {
			return err
		}
		*u = parsed
		return nil
	default:
		return fmt.Errorf("coordinatordb: cannot scan %T into UUID", src)
	}
}

// Value implements [driver.Valuer].
func (u UUID) Value() (driver.Value, error) {
	return u.String(), nil
}

// MarshalText implements [encoding.TextMarshaler].
func (u UUID) MarshalText() ([]byte, error) {
	return []byte(u.String()), nil
}

// UnmarshalText implements [encoding.TextUnmarshaler].
func (u *UUID) UnmarshalText(text []byte) error {
	parsed, err := ParseUUID(string(text))
	if err != nil {
		return err
	}
	*u = parsed
	return nil
}

// Date represents a calendar date (YYYY-MM-DD) for CoordinatorDB Date and Date32 columns.
type Date struct {
	Year  int
	Month time.Month
	Day   int
}

// NewDate constructs a [Date] from year, month, and day.
func NewDate(year int, month time.Month, day int) Date {
	return Date{Year: year, Month: month, Day: day}
}

// ParseDate parses an ISO-8601 date string ("YYYY-MM-DD").
func ParseDate(s string) (Date, error) {
	t, err := time.Parse("2006-01-02", strings.TrimSpace(s))
	if err != nil {
		return Date{}, fmt.Errorf("coordinatordb: invalid Date %q: %v", s, err)
	}
	return Date{Year: t.Year(), Month: t.Month(), Day: t.Day()}, nil
}

// Time converts d into a UTC midnight [time.Time].
func (d Date) Time() time.Time {
	return time.Date(d.Year, d.Month, d.Day, 0, 0, 0, 0, time.UTC)
}

// String formats d as "YYYY-MM-DD".
func (d Date) String() string {
	return fmt.Sprintf("%04d-%02d-%02d", d.Year, int(d.Month), d.Day)
}

// Scan implements [database/sql.Scanner].
func (d *Date) Scan(src any) error {
	switch v := src.(type) {
	case nil:
		*d = Date{}
		return nil
	case Date:
		*d = v
		return nil
	case time.Time:
		*d = Date{Year: v.Year(), Month: v.Month(), Day: v.Day()}
		return nil
	case string:
		parsed, err := ParseDate(v)
		if err != nil {
			return err
		}
		*d = parsed
		return nil
	case []byte:
		parsed, err := ParseDate(string(v))
		if err != nil {
			return err
		}
		*d = parsed
		return nil
	default:
		return fmt.Errorf("coordinatordb: cannot scan %T into Date", src)
	}
}

// Value implements [driver.Valuer].
func (d Date) Value() (driver.Value, error) {
	return d.String(), nil
}

// MarshalText implements [encoding.TextMarshaler].
func (d Date) MarshalText() ([]byte, error) {
	return []byte(d.String()), nil
}

// UnmarshalText implements [encoding.TextUnmarshaler].
func (d *Date) UnmarshalText(text []byte) error {
	parsed, err := ParseDate(string(text))
	if err != nil {
		return err
	}
	*d = parsed
	return nil
}

// parseDateTime parses a CoordinatorDB DateTime or DateTime64 text value.
func parseDateTime(s string, loc *time.Location) (time.Time, error) {
	trimmed := strings.TrimSpace(s)
	if loc == nil {
		loc = time.UTC
	}
	// Handle RFC3339 / ISO timestamps with explicit timezone offsets first.
	for _, layout := range []string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02 15:04:05.999999999Z07:00",
		"2006-01-02 15:04:05Z07:00",
	} {
		if t, err := time.Parse(layout, trimmed); err == nil {
			return t, nil
		}
	}
	for _, layout := range []string{
		"2006-01-02 15:04:05.999999999",
		"2006-01-02 15:04:05",
		"2006-01-02T15:04:05.999999999",
		"2006-01-02T15:04:05",
		"2006-01-02",
	} {
		if t, err := time.ParseInLocation(layout, trimmed, loc); err == nil {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("coordinatordb: cannot parse datetime %q", s)
}
