package coordinatordb

import (
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"net/netip"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
)

const keepAliveDrainLimit = 512

// Rows streams tabular query results from CoordinatorDB in O(1) memory.
//
// Callers must iterate with [Rows.Next], scan values with [Rows.Scan] or
// [Rows.ScanStruct], check [Rows.Err], and always call [Rows.Close].
type Rows struct {
	body     io.ReadCloser
	tsv      *tsvStreamReader
	columns  []string
	colTypes []ColumnType
	cells    []tsvCell
	err      error
	closed   bool
	eof      bool
	hasRow   bool
}

func newRows(body io.ReadCloser, contentType string) (*Rows, error) {
	// If the server explicitly reported a headerless TSV response, avoid silently
	// misinterpreting data row 1 as column names.
	ctLower := strings.ToLower(contentType)
	if strings.Contains(ctLower, "text/tab-separated-values") && !strings.Contains(ctLower, "header=present") {
		// Still allow empty bodies (DDL/DML with 0 bytes).
		br := newTSVStreamReader(body)
		firstLine, err := br.readLine()
		if errors.Is(err, io.EOF) {
			_ = body.Close()
			return &Rows{body: body, eof: true, closed: true}, nil
		}
		_ = body.Close()
		if err != nil {
			return nil, fmt.Errorf("coordinatordb: read response: %w", err)
		}
		return nil, fmt.Errorf("coordinatordb: query returned headerless TSV (%q, first line %q); remove explicit FORMAT clause or use Client.Export", contentType, string(firstLine))
	}

	r := &Rows{
		body: body,
		tsv:  newTSVStreamReader(body),
	}

	nameLine, err := r.tsv.readLine()
	if errors.Is(err, io.EOF) {
		r.eof = true
		_ = r.Close()
		return r, nil
	}
	if err != nil {
		_ = body.Close()
		return nil, fmt.Errorf("coordinatordb: read column names header: %w", err)
	}
	// Parse immediately because tsvStreamReader reuses its internal line buffer on the next readLine.
	names := parseTSVHeaderLine(nameLine)

	typeLine, err := r.tsv.readLine()
	if err != nil {
		_ = body.Close()
		return nil, fmt.Errorf("coordinatordb: read column types header: %w", err)
	}
	types := parseTSVHeaderLine(typeLine)

	r.columns = names
	r.colTypes = make([]ColumnType, len(names))
	for i, name := range names {
		rawType := "String"
		if i < len(types) {
			rawType = types[i]
		}
		r.colTypes[i] = ParseColumnType(name, rawType)
	}
	r.cells = make([]tsvCell, len(names))
	return r, nil
}

// Columns returns the result column names in order.
func (r *Rows) Columns() []string {
	cp := make([]string, len(r.columns))
	copy(cp, r.columns)
	return cp
}

// ColumnTypes returns parsed CoordinatorDB type metadata for every result column.
func (r *Rows) ColumnTypes() []ColumnType {
	cp := make([]ColumnType, len(r.colTypes))
	copy(cp, r.colTypes)
	return cp
}

// Next advances the stream to the next row. It returns false when no more rows
// remain or when an error occurs (inspect via [Rows.Err]).
func (r *Rows) Next() bool {
	if r.closed || r.eof || r.err != nil {
		r.hasRow = false
		return false
	}
	line, err := r.tsv.readLine()
	if errors.Is(err, io.EOF) {
		r.eof = true
		r.hasRow = false
		_ = r.Close()
		return false
	}
	if err != nil {
		r.err = err
		r.hasRow = false
		_ = r.Close()
		return false
	}
	r.cells = parseTSVDataLine(line, r.colTypes, r.cells)
	r.hasRow = true
	return true
}

// Err returns the first non-EOF error encountered during iteration.
func (r *Rows) Err() error {
	return r.err
}

// Close closes the underlying HTTP response stream. Safe to call multiple times.
//
// When a small response (such as a single-row QueryRow result) has not yet
// reached EOF, Close drains up to 512 bytes so the HTTP/1.1 keep-alive
// connection can be reused cleanly without reading large abandoned streams.
func (r *Rows) Close() error {
	if r.closed {
		return nil
	}
	r.closed = true
	r.hasRow = false
	if r.body != nil {
		if !r.eof && r.err == nil && r.tsv != nil && r.tsv.br != nil {
			_, _ = io.CopyN(io.Discard, r.tsv.br, keepAliveDrainLimit)
		}
		return r.body.Close()
	}
	return nil
}

// Scan copies the columns in the current row into dest pointers.
func (r *Rows) Scan(dest ...any) error {
	if r.closed && !r.hasRow {
		return ErrClosed
	}
	if !r.hasRow {
		return errors.New("coordinatordb: Scan called without calling Next")
	}
	if len(dest) != len(r.colTypes) {
		return fmt.Errorf("coordinatordb: expected %d destination argument(s) in Scan, got %d", len(r.colTypes), len(dest))
	}
	for i := range dest {
		if err := scanCell(dest[i], r.cells[i], r.colTypes[i]); err != nil {
			return fmt.Errorf("coordinatordb: scan column %d (%q, %s): %w", i, r.columns[i], r.colTypes[i].DatabaseType, err)
		}
	}
	return nil
}

// ScanStruct scans the current row into a pointer to a struct, matching columns
// by `cdb:"name"` tag, then `db:"name"` tag, then case-insensitive/snake_case
// field name.
func (r *Rows) ScanStruct(dst any) error {
	if !r.hasRow {
		return errors.New("coordinatordb: ScanStruct called without calling Next")
	}
	rv := reflect.ValueOf(dst)
	if rv.Kind() != reflect.Pointer || rv.IsNil() || rv.Elem().Kind() != reflect.Struct {
		return fmt.Errorf("coordinatordb: ScanStruct destination must be a non-nil pointer to struct, got %T", dst)
	}
	elem := rv.Elem()
	mapping := getStructMapping(elem.Type())
	for i, col := range r.columns {
		fi, ok := mapping.lookup(col)
		if !ok {
			continue
		}
		fv := fieldByIndexAlloc(elem, fi.index)
		if err := scanCell(fv.Addr().Interface(), r.cells[i], r.colTypes[i]); err != nil {
			return fmt.Errorf("coordinatordb: scan column %q (%s) into field %s: %w", col, r.colTypes[i].DatabaseType, fi.name, err)
		}
	}
	return nil
}

// ScanStructByPos scans the current row into exported struct fields in positional order.
func (r *Rows) ScanStructByPos(dst any) error {
	if !r.hasRow {
		return errors.New("coordinatordb: ScanStructByPos called without calling Next")
	}
	rv := reflect.ValueOf(dst)
	if rv.Kind() != reflect.Pointer || rv.IsNil() || rv.Elem().Kind() != reflect.Struct {
		return fmt.Errorf("coordinatordb: ScanStructByPos destination must be a non-nil pointer to struct, got %T", dst)
	}
	elem := rv.Elem()
	mapping := getStructMapping(elem.Type())
	if len(mapping.fields) < len(r.colTypes) {
		return fmt.Errorf("coordinatordb: struct %s has %d exported field(s), query returned %d column(s)", elem.Type(), len(mapping.fields), len(r.colTypes))
	}
	for i := range r.colTypes {
		fi := mapping.fields[i]
		fv := fieldByIndexAlloc(elem, fi.index)
		if err := scanCell(fv.Addr().Interface(), r.cells[i], r.colTypes[i]); err != nil {
			return fmt.Errorf("coordinatordb: scan column %d (%q) into field %s: %w", i, r.columns[i], fi.name, err)
		}
	}
	return nil
}

// Values returns the current row decoded into natural Go values.
func (r *Rows) Values() ([]any, error) {
	if !r.hasRow {
		return nil, errors.New("coordinatordb: Values called without calling Next")
	}
	out := make([]any, len(r.colTypes))
	for i := range r.colTypes {
		v, err := decodeCellNatural(r.cells[i], r.colTypes[i])
		if err != nil {
			return nil, fmt.Errorf("coordinatordb: decode column %d (%q): %w", i, r.columns[i], err)
		}
		out[i] = v
	}
	return out, nil
}

// Map returns the current row as a map[string]any keyed by column name.
func (r *Rows) Map() (map[string]any, error) {
	vals, err := r.Values()
	if err != nil {
		return nil, err
	}
	m := make(map[string]any, len(r.columns))
	for i, name := range r.columns {
		m[name] = vals[i]
	}
	return m, nil
}

// Row is the result of [Client.QueryRow], representing at most one row.
type Row struct {
	rows *Rows
	err  error
}

// Err returns any error encountered before scanning.
func (r *Row) Err() error {
	return r.err
}

// Scan copies the columns from the single row into dest and closes the stream.
// Returns [ErrNoRows] if the query returned zero rows.
func (r *Row) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	defer r.rows.Close()
	if !r.rows.Next() {
		if err := r.rows.Err(); err != nil {
			return err
		}
		return ErrNoRows
	}
	return r.rows.Scan(dest...)
}

// ScanStruct scans the single row into a struct pointer and closes the stream.
// Returns [ErrNoRows] if the query returned zero rows.
func (r *Row) ScanStruct(dst any) error {
	if r.err != nil {
		return r.err
	}
	defer r.rows.Close()
	if !r.rows.Next() {
		if err := r.rows.Err(); err != nil {
			return err
		}
		return ErrNoRows
	}
	return r.rows.ScanStruct(dst)
}

// decodeCellNatural decodes a cell into its natural Go type according to colType.
func decodeCellNatural(cell tsvCell, colType ColumnType) (any, error) {
	if cell.isNull {
		return nil, nil
	}
	text := string(cell.data)
	switch strings.ToUpper(colType.BaseType) {
	case "NOTHING":
		return nil, nil
	case "BOOL":
		return parseBoolText(text)
	case "INT8":
		v, err := strconv.ParseInt(text, 10, 8)
		return int8(v), err
	case "INT16":
		v, err := strconv.ParseInt(text, 10, 16)
		return int16(v), err
	case "INT32":
		v, err := strconv.ParseInt(text, 10, 32)
		return int32(v), err
	case "INT64":
		return strconv.ParseInt(text, 10, 64)
	case "UINT8":
		v, err := strconv.ParseUint(text, 10, 8)
		return uint8(v), err
	case "UINT16":
		v, err := strconv.ParseUint(text, 10, 16)
		return uint16(v), err
	case "UINT32":
		v, err := strconv.ParseUint(text, 10, 32)
		return uint32(v), err
	case "UINT64":
		return strconv.ParseUint(text, 10, 64)
	case "INT128", "INT256", "UINT128", "UINT256":
		return ParseBigInt(text)
	case "FLOAT16", "BFLOAT16", "FLOAT32":
		v, err := parseFloatText(text, 32)
		return float32(v), err
	case "FLOAT64":
		return parseFloatText(text, 64)
	case "DECIMAL":
		return ParseDecimal(text)
	case "DATE", "DATE32":
		return ParseDate(text)
	case "DATETIME", "DATETIME64":
		return parseDateTime(text, colType.Timezone)
	case "UUID":
		return ParseUUID(text)
	default:
		return text, nil
	}
}

func scanCell(dest any, cell tsvCell, colType ColumnType) error {
	if dest == nil {
		return errors.New("destination pointer is nil")
	}

	// Preserve full ColumnType metadata (JSON, Array/Map inner Timezones, Tuple)
	// for Null[T] before falling back to generic database/sql.Scanner.
	if cs, ok := dest.(columnScanner); ok {
		return cs.scanColumn(cell, colType)
	}

	// Handle sql.Scanner (Decimal, BigInt, UUID, Date, sql.NullString, etc.) next.
	if scanner, ok := dest.(sql.Scanner); ok {
		if cell.isNull {
			return scanner.Scan(nil)
		}
		// Copy []byte for String/FixedString so custom scanners can retain slices safely
		// while preserving arbitrary binary bytes.
		if colType.stringTSVValue {
			cp := make([]byte, len(cell.data))
			copy(cp, cell.data)
			return scanner.Scan(cp)
		}
		if strings.EqualFold(colType.BaseType, "DateTime") || strings.EqualFold(colType.BaseType, "DateTime64") {
			if t, err := parseDateTime(string(cell.data), colType.Timezone); err == nil {
				return scanner.Scan(t)
			}
		}
		return scanner.Scan(string(cell.data))
	}

	// Fast paths for common Go pointer types.
	switch d := dest.(type) {
	case *any:
		v, err := decodeCellNatural(cell, colType)
		if err != nil {
			return err
		}
		*d = v
		return nil
	case *string:
		if cell.isNull {
			*d = ""
			return nil
		}
		*d = string(cell.data)
		return nil
	case *[]byte:
		if cell.isNull {
			*d = nil
			return nil
		}
		cp := make([]byte, len(cell.data))
		copy(cp, cell.data)
		*d = cp
		return nil
	case *json.RawMessage:
		if cell.isNull {
			*d = nil
			return nil
		}
		cp := make(json.RawMessage, len(cell.data))
		copy(cp, cell.data)
		*d = cp
		return nil
	case *netip.Addr:
		if cell.isNull {
			*d = netip.Addr{}
			return nil
		}
		addr, err := netip.ParseAddr(strings.TrimSpace(string(cell.data)))
		if err != nil {
			return err
		}
		*d = addr
		return nil
	case *bool:
		if cell.isNull {
			*d = false
			return nil
		}
		v, err := parseBoolText(string(cell.data))
		if err != nil {
			return err
		}
		*d = v
		return nil
	case *int:
		if cell.isNull {
			*d = 0
			return nil
		}
		v, err := strconv.ParseInt(string(cell.data), 10, strconv.IntSize)
		if err != nil {
			return err
		}
		*d = int(v)
		return nil
	case *int8:
		if cell.isNull {
			*d = 0
			return nil
		}
		v, err := strconv.ParseInt(string(cell.data), 10, 8)
		if err != nil {
			return err
		}
		*d = int8(v)
		return nil
	case *int16:
		if cell.isNull {
			*d = 0
			return nil
		}
		v, err := strconv.ParseInt(string(cell.data), 10, 16)
		if err != nil {
			return err
		}
		*d = int16(v)
		return nil
	case *int32:
		if cell.isNull {
			*d = 0
			return nil
		}
		v, err := strconv.ParseInt(string(cell.data), 10, 32)
		if err != nil {
			return err
		}
		*d = int32(v)
		return nil
	case *int64:
		if cell.isNull {
			*d = 0
			return nil
		}
		v, err := strconv.ParseInt(string(cell.data), 10, 64)
		if err != nil {
			return err
		}
		*d = v
		return nil
	case *uint:
		if cell.isNull {
			*d = 0
			return nil
		}
		v, err := strconv.ParseUint(string(cell.data), 10, strconv.IntSize)
		if err != nil {
			return err
		}
		*d = uint(v)
		return nil
	case *uint8:
		if cell.isNull {
			*d = 0
			return nil
		}
		v, err := strconv.ParseUint(string(cell.data), 10, 8)
		if err != nil {
			return err
		}
		*d = uint8(v)
		return nil
	case *uint16:
		if cell.isNull {
			*d = 0
			return nil
		}
		v, err := strconv.ParseUint(string(cell.data), 10, 16)
		if err != nil {
			return err
		}
		*d = uint16(v)
		return nil
	case *uint32:
		if cell.isNull {
			*d = 0
			return nil
		}
		v, err := strconv.ParseUint(string(cell.data), 10, 32)
		if err != nil {
			return err
		}
		*d = uint32(v)
		return nil
	case *uint64:
		if cell.isNull {
			*d = 0
			return nil
		}
		v, err := strconv.ParseUint(string(cell.data), 10, 64)
		if err != nil {
			return err
		}
		*d = v
		return nil
	case *float32:
		if cell.isNull {
			*d = 0
			return nil
		}
		v, err := parseFloatText(string(cell.data), 32)
		if err != nil {
			return err
		}
		*d = float32(v)
		return nil
	case *float64:
		if cell.isNull {
			*d = 0
			return nil
		}
		v, err := parseFloatText(string(cell.data), 64)
		if err != nil {
			return err
		}
		*d = v
		return nil
	case *time.Time:
		if cell.isNull {
			*d = time.Time{}
			return nil
		}
		t, err := parseDateTime(string(cell.data), colType.Timezone)
		if err != nil {
			return err
		}
		*d = t
		return nil
	case *big.Int:
		if cell.isNull {
			d.SetInt64(0)
			return nil
		}
		if _, ok := d.SetString(string(cell.data), 10); !ok {
			return fmt.Errorf("cannot parse %q as big.Int", string(cell.data))
		}
		return nil
	case **big.Int:
		if cell.isNull {
			*d = nil
			return nil
		}
		n, ok := new(big.Int).SetString(string(cell.data), 10)
		if !ok {
			return fmt.Errorf("cannot parse %q as *big.Int", string(cell.data))
		}
		*d = n
		return nil
	}

	// Reflection fallback: pointer-to-pointer (**T for nullable fields), defined types,
	// slices (CoordinatorDB Array(T)), maps (CoordinatorDB Map(K, V) or JSON),
	// tuples (CoordinatorDB Tuple(...)), and JSON structs.
	rv := reflect.ValueOf(dest)
	if rv.Kind() != reflect.Pointer || rv.IsNil() {
		return fmt.Errorf("destination must be a non-nil pointer, got %T", dest)
	}
	elem := rv.Elem()

	if elem.Kind() == reflect.Pointer {
		if cell.isNull {
			elem.Set(reflect.Zero(elem.Type()))
			return nil
		}
		ptr := reflect.New(elem.Type().Elem())
		if err := scanCell(ptr.Interface(), cell, colType); err != nil {
			return err
		}
		elem.Set(ptr)
		return nil
	}

	if cell.isNull {
		elem.Set(reflect.Zero(elem.Type()))
		return nil
	}

	text := string(cell.data)
	switch elem.Kind() {
	case reflect.String:
		elem.SetString(text)
		return nil
	case reflect.Bool:
		v, err := parseBoolText(text)
		if err != nil {
			return err
		}
		elem.SetBool(v)
		return nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		v, err := strconv.ParseInt(text, 10, elem.Type().Bits())
		if err != nil {
			return err
		}
		elem.SetInt(v)
		return nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		v, err := strconv.ParseUint(text, 10, elem.Type().Bits())
		if err != nil {
			return err
		}
		elem.SetUint(v)
		return nil
	case reflect.Float32, reflect.Float64:
		v, err := parseFloatText(text, elem.Type().Bits())
		if err != nil {
			return err
		}
		elem.SetFloat(v)
		return nil
	case reflect.Slice:
		if strings.EqualFold(colType.BaseType, "JSON") {
			return json.Unmarshal(cell.data, dest)
		}
		if strings.EqualFold(colType.BaseType, "Tuple") || (len(text) >= 2 && text[0] == '(' && text[len(text)-1] == ')') {
			return scanTupleToSlice(elem, text, colType)
		}
		return scanArrayText(elem, text, colType)
	case reflect.Map:
		if strings.EqualFold(colType.BaseType, "JSON") {
			return json.Unmarshal(cell.data, dest)
		}
		return scanMapText(elem, text, colType)
	case reflect.Struct:
		// Support Tuple(...) columns scanned into a Go struct.
		if strings.EqualFold(colType.BaseType, "Tuple") || (len(text) >= 2 && text[0] == '(' && text[len(text)-1] == ')') {
			return scanTupleToStruct(elem, text, colType)
		}
		// Support JSON columns scanned directly into a Go struct.
		if strings.EqualFold(colType.BaseType, "JSON") || (len(text) > 0 && text[0] == '{') {
			return json.Unmarshal(cell.data, dest)
		}
	}

	return fmt.Errorf("unsupported destination type %T for %s", dest, colType.DatabaseType)
}

func parseBoolText(s string) (bool, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "true", "1", "t":
		return true, nil
	case "false", "0", "f":
		return false, nil
	default:
		return false, fmt.Errorf("cannot parse %q as bool", s)
	}
}

func parseFloatText(s string, bitSize int) (float64, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "nan", "+nan", "-nan":
		return math.NaN(), nil
	case "inf", "+inf", "infinity", "+infinity":
		return math.Inf(1), nil
	case "-inf", "-infinity":
		return math.Inf(-1), nil
	default:
		return strconv.ParseFloat(strings.TrimSpace(s), bitSize)
	}
}

// scanArrayText parses CoordinatorDB's array text format such as [1,2,3] or ['a','it\'s',NULL].
func scanArrayText(dstSlice reflect.Value, text string, colType ColumnType) error {
	trimmed := strings.TrimSpace(text)
	if len(trimmed) < 2 || trimmed[0] != '[' || trimmed[len(trimmed)-1] != ']' {
		return fmt.Errorf("invalid array literal %q", text)
	}
	inner := strings.TrimSpace(trimmed[1 : len(trimmed)-1])
	if inner == "" {
		dstSlice.Set(reflect.MakeSlice(dstSlice.Type(), 0, 0))
		return nil
	}
	items, err := splitCompositeItems(inner)
	if err != nil {
		return err
	}
	out := reflect.MakeSlice(dstSlice.Type(), len(items), len(items))
	elemType := dstSlice.Type().Elem()
	elemColType := ColumnType{BaseType: inferColTypeFromReflect(elemType)}
	if colType.ElementType != nil {
		elemColType = *colType.ElementType
	}
	for i, item := range items {
		cell := compositeItemToCell(item)
		if err := scanCell(out.Index(i).Addr().Interface(), cell, elemColType); err != nil {
			return fmt.Errorf("array index %d: %w", i, err)
		}
	}
	dstSlice.Set(out)
	return nil
}

// scanMapText parses CoordinatorDB's map text format such as {'a':1,'b':2}.
func scanMapText(dstMap reflect.Value, text string, colType ColumnType) error {
	trimmed := strings.TrimSpace(text)
	if len(trimmed) < 2 || trimmed[0] != '{' || trimmed[len(trimmed)-1] != '}' {
		return fmt.Errorf("invalid map literal %q", text)
	}
	inner := strings.TrimSpace(trimmed[1 : len(trimmed)-1])
	out := reflect.MakeMap(dstMap.Type())
	if inner == "" {
		dstMap.Set(out)
		return nil
	}
	entries, err := splitCompositeItems(inner)
	if err != nil {
		return err
	}
	keyType := dstMap.Type().Key()
	valType := dstMap.Type().Elem()
	keyColType := ColumnType{BaseType: inferColTypeFromReflect(keyType)}
	if colType.KeyType != nil {
		keyColType = *colType.KeyType
	}
	valColType := ColumnType{BaseType: inferColTypeFromReflect(valType)}
	if colType.ValueType != nil {
		valColType = *colType.ValueType
	}
	for _, entry := range entries {
		colon := findTopLevelColon(entry)
		if colon < 0 {
			return fmt.Errorf("invalid map entry %q", entry)
		}
		kRaw := strings.TrimSpace(entry[:colon])
		vRaw := strings.TrimSpace(entry[colon+1:])
		kPtr := reflect.New(keyType)
		vPtr := reflect.New(valType)
		if err := scanCell(kPtr.Interface(), compositeItemToCell(kRaw), keyColType); err != nil {
			return fmt.Errorf("map key %q: %w", kRaw, err)
		}
		if err := scanCell(vPtr.Interface(), compositeItemToCell(vRaw), valColType); err != nil {
			return fmt.Errorf("map value %q: %w", vRaw, err)
		}
		out.SetMapIndex(kPtr.Elem(), vPtr.Elem())
	}
	dstMap.Set(out)
	return nil
}

func scanTupleToSlice(dstSlice reflect.Value, text string, colType ColumnType) error {
	trimmed := strings.TrimSpace(text)
	if len(trimmed) < 2 || trimmed[0] != '(' || trimmed[len(trimmed)-1] != ')' {
		return fmt.Errorf("invalid tuple literal %q", text)
	}
	inner := strings.TrimSpace(trimmed[1 : len(trimmed)-1])
	if inner == "" {
		dstSlice.Set(reflect.MakeSlice(dstSlice.Type(), 0, 0))
		return nil
	}
	items, err := splitCompositeItems(inner)
	if err != nil {
		return err
	}
	out := reflect.MakeSlice(dstSlice.Type(), len(items), len(items))
	elemType := dstSlice.Type().Elem()
	for i, item := range items {
		ct := ColumnType{BaseType: inferColTypeFromReflect(elemType)}
		if i < len(colType.TupleTypes) {
			ct = colType.TupleTypes[i]
		}
		if err := scanCell(out.Index(i).Addr().Interface(), compositeItemToCell(item), ct); err != nil {
			return fmt.Errorf("tuple element %d: %w", i, err)
		}
	}
	dstSlice.Set(out)
	return nil
}

func scanTupleToStruct(elem reflect.Value, text string, colType ColumnType) error {
	trimmed := strings.TrimSpace(text)
	if len(trimmed) < 2 || trimmed[0] != '(' || trimmed[len(trimmed)-1] != ')' {
		return fmt.Errorf("invalid tuple literal %q", text)
	}
	inner := strings.TrimSpace(trimmed[1 : len(trimmed)-1])
	if inner == "" {
		return nil
	}
	items, err := splitCompositeItems(inner)
	if err != nil {
		return err
	}
	mapping := getStructMapping(elem.Type())
	// Match named tuple elements by name when all elements are named, otherwise positionally.
	named := len(colType.TupleTypes) == len(items)
	if named {
		for _, tt := range colType.TupleTypes {
			if tt.Name == "" {
				named = false
				break
			}
		}
	}
	if named {
		for i, item := range items {
			tt := colType.TupleTypes[i]
			fi, ok := mapping.lookup(tt.Name)
			if !ok {
				continue
			}
			fv := fieldByIndexAlloc(elem, fi.index)
			if err := scanCell(fv.Addr().Interface(), compositeItemToCell(item), tt); err != nil {
				return fmt.Errorf("tuple field %q: %w", tt.Name, err)
			}
		}
		return nil
	}
	if len(mapping.fields) < len(items) {
		return fmt.Errorf("struct %s has %d field(s), tuple has %d element(s)", elem.Type(), len(mapping.fields), len(items))
	}
	for i, item := range items {
		fi := mapping.fields[i]
		fv := fieldByIndexAlloc(elem, fi.index)
		ct := ColumnType{BaseType: inferColTypeFromReflect(fv.Type())}
		if i < len(colType.TupleTypes) {
			ct = colType.TupleTypes[i]
		}
		if err := scanCell(fv.Addr().Interface(), compositeItemToCell(item), ct); err != nil {
			return fmt.Errorf("tuple element %d into field %s: %w", i, fi.name, err)
		}
	}
	return nil
}

func splitCompositeItems(s string) ([]string, error) {
	var items []string
	depth := 0
	inQuote := false
	start := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		if inQuote {
			if c == '\\' && i+1 < len(s) {
				i++
			} else if c == '\'' {
				inQuote = false
			}
			continue
		}
		switch c {
		case '\'':
			inQuote = true
		case '[', '{', '(':
			depth++
		case ']', '}', ')':
			if depth > 0 {
				depth--
			}
		case ',':
			if depth == 0 {
				items = append(items, strings.TrimSpace(s[start:i]))
				start = i + 1
			}
		}
	}
	items = append(items, strings.TrimSpace(s[start:]))
	return items, nil
}

func findTopLevelColon(s string) int {
	depth := 0
	inQuote := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if inQuote {
			if c == '\\' && i+1 < len(s) {
				i++
			} else if c == '\'' {
				inQuote = false
			}
			continue
		}
		switch c {
		case '\'':
			inQuote = true
		case '[', '{', '(':
			depth++
		case ']', '}', ')':
			if depth > 0 {
				depth--
			}
		case ':':
			if depth == 0 {
				return i
			}
		}
	}
	return -1
}

func compositeItemToCell(item string) tsvCell {
	if item == "NULL" || item == `\N` {
		return tsvCell{isNull: true}
	}
	if len(item) >= 2 && item[0] == '\'' && item[len(item)-1] == '\'' {
		unquoted := unescapeTSVBytes([]byte(item[1:len(item)-1]), true)
		return tsvCell{data: unquoted}
	}
	return tsvCell{data: []byte(item)}
}

func inferColTypeFromReflect(t reflect.Type) string {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if t == typeTime {
		return "DateTime"
	}
	if t == typeDate {
		return "Date"
	}
	if t == typeDecimal {
		return "Decimal"
	}
	if t == typeBigInt {
		return "Int128"
	}
	if t == typeUUID {
		return "UUID"
	}
	if t == typeNetIPAddr {
		return "IPv6"
	}
	switch t.Kind() {
	case reflect.Bool:
		return "Bool"
	case reflect.Int64:
		return "Int64"
	case reflect.Uint64:
		return "UInt64"
	case reflect.Float32:
		return "Float32"
	case reflect.Float64:
		return "Float64"
	default:
		return "String"
	}
}

// convertAssign is used by Null[T].Scan to convert an arbitrary src value into *T.
func convertAssign[T any](dst *T, src any) error {
	if v, ok := src.(T); ok {
		*dst = v
		return nil
	}
	var cell tsvCell
	switch s := src.(type) {
	case nil:
		cell = tsvCell{isNull: true}
	case []byte:
		cell = tsvCell{data: s}
	case string:
		cell = tsvCell{data: []byte(s)}
	case time.Time:
		if tPtr, ok := any(dst).(*time.Time); ok {
			*tPtr = s
			return nil
		}
		cell = tsvCell{data: []byte(formatDateTimePlain(s))}
	default:
		cell = tsvCell{data: []byte(fmt.Sprint(s))}
	}
	return scanCell(dst, cell, ColumnType{BaseType: inferColTypeFromReflect(reflect.TypeOf(*dst))})
}

func toDriverValue(v any) (driver.Value, error) {
	if v == nil {
		return nil, nil
	}
	if valuer, ok := v.(driver.Valuer); ok {
		return valuer.Value()
	}
	switch val := v.(type) {
	case int64, float64, bool, []byte, string, time.Time:
		return val, nil
	case int:
		return int64(val), nil
	case int8:
		return int64(val), nil
	case int16:
		return int64(val), nil
	case int32:
		return int64(val), nil
	case uint:
		return strconv.FormatUint(uint64(val), 10), nil
	case uint8:
		return int64(val), nil
	case uint16:
		return int64(val), nil
	case uint32:
		return int64(val), nil
	case uint64:
		return strconv.FormatUint(val, 10), nil
	case float32:
		return float64(val), nil
	default:
		return fmt.Sprint(val), nil
	}
}

// --- Cached struct field mapping for ScanStruct and Batch.AppendStruct ---

type structFieldInfo struct {
	name      string
	colName   string
	index     []int
	omitEmpty bool
}

type structMapping struct {
	fields   []structFieldInfo
	byExact  map[string]structFieldInfo
	byLower  map[string]structFieldInfo
	bySnaked map[string]structFieldInfo
}

func (m *structMapping) lookup(col string) (structFieldInfo, bool) {
	if fi, ok := m.byExact[col]; ok {
		return fi, true
	}
	lower := strings.ToLower(col)
	if fi, ok := m.byLower[lower]; ok {
		return fi, true
	}
	if fi, ok := m.bySnaked[lower]; ok {
		return fi, true
	}
	return structFieldInfo{}, false
}

var structMappingCache sync.Map // map[reflect.Type]*structMapping

func getStructMapping(t reflect.Type) *structMapping {
	if cached, ok := structMappingCache.Load(t); ok {
		return cached.(*structMapping)
	}
	m := buildStructMapping(t)
	actual, _ := structMappingCache.LoadOrStore(t, m)
	return actual.(*structMapping)
}

func buildStructMapping(t reflect.Type) *structMapping {
	m := &structMapping{
		byExact:  make(map[string]structFieldInfo),
		byLower:  make(map[string]structFieldInfo),
		bySnaked: make(map[string]structFieldInfo),
	}
	collectStructFields(t, nil, m)
	return m
}

func collectStructFields(t reflect.Type, prefix []int, m *structMapping) {
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		if !f.IsExported() {
			continue
		}
		tag, ignored := parseStructTag(f)
		if ignored {
			continue
		}
		idx := make([]int, len(prefix)+1)
		copy(idx, prefix)
		idx[len(prefix)] = i

		// Flatten anonymous embedded structs (unless explicitly tagged or a value type like time.Time).
		if f.Anonymous && tag == "" {
			ft := f.Type
			if ft.Kind() == reflect.Pointer {
				ft = ft.Elem()
			}
			if ft.Kind() == reflect.Struct && !isScalarStructType(ft) {
				collectStructFields(ft, idx, m)
				continue
			}
		}

		colName := tag
		if colName == "" {
			colName = toSnakeCase(f.Name)
		}
		fi := structFieldInfo{
			name:    f.Name,
			colName: colName,
			index:   idx,
		}
		m.fields = append(m.fields, fi)
		if _, exists := m.byExact[colName]; !exists {
			m.byExact[colName] = fi
		}
		if _, exists := m.byLower[strings.ToLower(colName)]; !exists {
			m.byLower[strings.ToLower(colName)] = fi
		}
		if _, exists := m.byLower[strings.ToLower(f.Name)]; !exists {
			m.byLower[strings.ToLower(f.Name)] = fi
		}
		if snake := toSnakeCase(f.Name); snake != "" {
			if _, exists := m.bySnaked[snake]; !exists {
				m.bySnaked[snake] = fi
			}
		}
	}
}

func parseStructTag(f reflect.StructField) (string, bool) {
	for _, key := range []string{"cdb", "db"} {
		if raw, ok := f.Tag.Lookup(key); ok {
			if raw == "-" {
				return "", true
			}
			name := raw
			if comma := strings.IndexByte(raw, ','); comma >= 0 {
				name = raw[:comma]
			}
			name = strings.TrimSpace(name)
			if name != "" {
				return name, false
			}
		}
	}
	return "", false
}

func fieldByIndexAlloc(v reflect.Value, index []int) reflect.Value {
	for _, i := range index {
		if v.Kind() == reflect.Pointer {
			if v.IsNil() {
				v.Set(reflect.New(v.Type().Elem()))
			}
			v = v.Elem()
		}
		v = v.Field(i)
	}
	return v
}

func toSnakeCase(s string) string {
	var sb strings.Builder
	runes := []rune(s)
	for i, r := range runes {
		if unicode.IsUpper(r) {
			if i > 0 && (unicode.IsLower(runes[i-1]) || (i+1 < len(runes) && unicode.IsLower(runes[i+1]))) {
				sb.WriteByte('_')
			}
			sb.WriteRune(unicode.ToLower(r))
		} else {
			sb.WriteRune(r)
		}
	}
	return sb.String()
}

var (
	typeTime      = reflect.TypeOf(time.Time{})
	typeDecimal   = reflect.TypeOf(Decimal{})
	typeBigInt    = reflect.TypeOf(BigInt{})
	typeDate      = reflect.TypeOf(Date{})
	typeUUID      = reflect.TypeOf(UUID{})
	typeNetIPAddr = reflect.TypeOf(netip.Addr{})
	typeScanner   = reflect.TypeOf((*sql.Scanner)(nil)).Elem()
)

// isScalarStructType reports whether a struct type represents a single SQL column
// value (such as time.Time, Decimal, BigInt, Date, netip.Addr, Null[T], or
// sql.NullString) rather than a multi-column row struct.
func isScalarStructType(t reflect.Type) bool {
	if t == typeTime || t == typeDecimal || t == typeBigInt || t == typeDate || t == typeNetIPAddr {
		return true
	}
	if reflect.PointerTo(t).Implements(typeScanner) {
		return true
	}
	return false
}
