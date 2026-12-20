package coordinatordb

import (
	"encoding/json"
	"math/big"
	"testing"
	"time"
)

func TestParseColumnType(t *testing.T) {
	ct := ParseColumnType("price", "Nullable(Decimal(18, 4))")
	if !ct.Nullable || ct.BaseType != "Decimal" || ct.Precision != 18 || ct.Scale != 4 {
		t.Fatalf("unexpected Decimal ColumnType: %+v", ct)
	}

	lc := ParseColumnType("kind", "LowCardinality(Nullable(String))")
	if !lc.Nullable || lc.BaseType != "String" || !lc.stringTSVValue {
		t.Fatalf("unexpected LowCardinality String ColumnType: %+v", lc)
	}

	dt := ParseColumnType("ts", "DateTime64(6, 'UTC')")
	if dt.BaseType != "DateTime64" || dt.Scale != 6 || dt.Timezone == nil || dt.Timezone.String() != "UTC" {
		t.Fatalf("unexpected DateTime64 ColumnType: %+v", dt)
	}

	saf := ParseColumnType("total", "SimpleAggregateFunction(sum, UInt64)")
	if saf.BaseType != "UInt64" {
		t.Fatalf("unexpected SimpleAggregateFunction ColumnType: %+v", saf)
	}

	arrTZ := ParseColumnType("ts_arr", "Array(DateTime64(6, 'Asia/Tokyo'))")
	if arrTZ.BaseType != "Array" || arrTZ.ElementType == nil || arrTZ.ElementType.Timezone == nil || arrTZ.ElementType.Timezone.String() != "Asia/Tokyo" {
		t.Fatalf("unexpected Array(DateTime64) ColumnType: %+v", arrTZ)
	}

	var tsSlice []time.Time
	if err := scanCell(&tsSlice, tsvCell{data: []byte("['2026-12-19 09:00:00.000000']")}, arrTZ); err != nil {
		t.Fatalf("scanCell Array(DateTime64) failed: %v", err)
	}
	tokyo, _ := time.LoadLocation("Asia/Tokyo")
	wantTS := time.Date(2026, time.December, 19, 9, 0, 0, 0, tokyo)
	if len(tsSlice) != 1 || !tsSlice[0].Equal(wantTS) {
		t.Fatalf("expected %v, got %v", wantTS, tsSlice)
	}

	// JSON column scanned into map[string]any and Null[map[string]any] must use json.Unmarshal.
	jsonCol := ParseColumnType("meta", "Nullable(JSON)")
	var jsonMap map[string]any
	if err := scanCell(&jsonMap, tsvCell{data: []byte(`{"role":"admin","tier":3}`)}, jsonCol); err != nil {
		t.Fatalf("scanCell JSON->map failed: %v", err)
	}
	if jsonMap["role"] != "admin" || jsonMap["tier"] != float64(3) {
		t.Fatalf("unexpected JSON map: %#v", jsonMap)
	}
	var nullJSON Null[map[string]any]
	if err := scanCell(&nullJSON, tsvCell{data: []byte(`{"role":"owner","tier":9}`)}, jsonCol); err != nil {
		t.Fatalf("scanCell Nullable(JSON)->Null[map[string]any] failed: %v", err)
	}
	if !nullJSON.Valid || nullJSON.V["role"] != "owner" || nullJSON.V["tier"] != float64(9) {
		t.Fatalf("unexpected Null[map[string]any]: %+v", nullJSON)
	}
	if err := scanCell(&nullJSON, tsvCell{isNull: true}, jsonCol); err != nil || nullJSON.Valid {
		t.Fatalf("expected invalid Null[map[string]any] on NULL, got %+v err=%v", nullJSON, err)
	}

	// Null[[]time.Time] on Nullable(Array(DateTime64(6, 'Asia/Tokyo'))) must preserve inner Timezone!
	nullArrTZ := ParseColumnType("ts_arr", "Nullable(Array(DateTime64(6, 'Asia/Tokyo')))")
	var nullTS Null[[]time.Time]
	if err := scanCell(&nullTS, tsvCell{data: []byte("['2026-12-19 09:00:00.000000']")}, nullArrTZ); err != nil {
		t.Fatalf("scanCell Nullable(Array(DateTime64))->Null[[]time.Time] failed: %v", err)
	}
	if !nullTS.Valid || len(nullTS.V) != 1 || !nullTS.V[0].Equal(wantTS) {
		t.Fatalf("expected Null[[]time.Time]=[%v], got %+v", wantTS, nullTS)
	}

	// Tuple column scanned into struct.
	tupleCol := ParseColumnType("pair", "Tuple(name String, score Int64)")
	type Pair struct {
		Name  string `cdb:"name"`
		Score int64  `cdb:"score"`
	}
	var pair Pair
	if err := scanCell(&pair, tsvCell{data: []byte("('alice',42)")}, tupleCol); err != nil {
		t.Fatalf("scanCell Tuple->struct failed: %v", err)
	}
	if pair.Name != "alice" || pair.Score != 42 {
		t.Fatalf("unexpected Tuple struct: %+v", pair)
	}
}

func TestCustomTypes(t *testing.T) {
	t.Run("Decimal", func(t *testing.T) {
		d, err := ParseDecimal("12345.67890")
		if err != nil {
			t.Fatalf("ParseDecimal failed: %v", err)
		}
		if d.String() != "12345.67890" || d.IsZero() {
			t.Fatalf("unexpected Decimal: %q", d.String())
		}
		if f, err := d.Float64(); err != nil || f < 12345.67 {
			t.Fatalf("Decimal.Float64 failed: %v %v", f, err)
		}
		if r, ok := d.Rat(); !ok || r.Sign() <= 0 {
			t.Fatalf("Decimal.Rat failed")
		}
		if !(Decimal{}).IsZero() {
			t.Fatalf("zero Decimal should report IsZero")
		}
		data, err := json.Marshal(d)
		if err != nil || string(data) != `"12345.67890"` {
			t.Fatalf("unexpected Decimal JSON: %s, err=%v", data, err)
		}
		var d2 Decimal
		if err := json.Unmarshal(data, &d2); err != nil || d2.String() != "12345.67890" {
			t.Fatalf("Decimal JSON round-trip failed: %v, %q", err, d2.String())
		}
		if err := json.Unmarshal([]byte(`42.5`), &d2); err != nil || d2.String() != "42.5" {
			t.Fatalf("Decimal numeric JSON unmarshal failed: %v, %q", err, d2.String())
		}
		for _, src := range []any{nil, int64(-7), uint64(9), float64(1.25), []byte("3.14"), d} {
			if err := d2.Scan(src); err != nil {
				t.Fatalf("Decimal.Scan(%T) failed: %v", src, err)
			}
		}
	})

	t.Run("BigInt", func(t *testing.T) {
		huge := "340282366920938463463374607431768211455" // 2^128 - 1
		b, err := ParseBigInt(huge)
		if err != nil {
			t.Fatalf("ParseBigInt failed: %v", err)
		}
		if b.String() != huge {
			t.Fatalf("unexpected BigInt: %s", b.String())
		}
		expected, _ := new(big.Int).SetString(huge, 10)
		if b.Int().Cmp(expected) != 0 {
			t.Fatalf("BigInt.Int() mismatch")
		}
		if dv, err := b.Value(); err != nil || dv != huge {
			t.Fatalf("BigInt.Value failed: %v %v", dv, err)
		}
		j, err := json.Marshal(b)
		if err != nil || string(j) != `"`+huge+`"` {
			t.Fatalf("BigInt.MarshalJSON failed: %s %v", j, err)
		}
		var b2 BigInt
		if err := json.Unmarshal(j, &b2); err != nil || b2.String() != huge {
			t.Fatalf("BigInt.UnmarshalJSON failed: %s %v", b2.String(), err)
		}
		if err := json.Unmarshal([]byte(`123456`), &b2); err != nil || b2.String() != "123456" {
			t.Fatalf("BigInt numeric UnmarshalJSON failed: %s %v", b2.String(), err)
		}
		for _, src := range []any{nil, int64(-5), uint64(5), []byte("99"), expected, b} {
			if err := b2.Scan(src); err != nil {
				t.Fatalf("BigInt.Scan(%T) failed: %v", src, err)
			}
		}
	})

	t.Run("UUID", func(t *testing.T) {
		raw := "550e8400-e29b-41d4-a716-446655440000"
		u, err := ParseUUID(raw)
		if err != nil {
			t.Fatalf("ParseUUID failed: %v", err)
		}
		if u.String() != raw || u.IsZero() || !(UUID{}).IsZero() {
			t.Fatalf("unexpected UUID: %q", u.String())
		}
		if dv, err := u.Value(); err != nil || dv != raw {
			t.Fatalf("UUID.Value failed: %v %v", dv, err)
		}
		txt, err := u.MarshalText()
		if err != nil || string(txt) != raw {
			t.Fatalf("UUID.MarshalText failed: %s %v", txt, err)
		}
		var scanned UUID
		if err := scanned.UnmarshalText(txt); err != nil || scanned != u {
			t.Fatalf("UUID.UnmarshalText failed: %v", err)
		}
		if err := scanned.Scan(u[:]); err != nil || scanned != u {
			t.Fatalf("UUID.Scan(16 bytes) failed: %v", err)
		}
		if err := scanned.Scan(raw); err != nil || scanned != u {
			t.Fatalf("UUID.Scan(string) failed: %v", err)
		}
		if err := scanned.Scan(nil); err != nil || !scanned.IsZero() {
			t.Fatalf("UUID.Scan(nil) failed: %v", err)
		}
	})

	t.Run("Date", func(t *testing.T) {
		d, err := ParseDate("2026-12-19")
		if err != nil {
			t.Fatalf("ParseDate failed: %v", err)
		}
		if d.String() != "2026-12-19" || d.Year != 2026 || d.Month != time.December || d.Day != 19 {
			t.Fatalf("unexpected Date: %+v", d)
		}
		if !d.Time().Equal(time.Date(2026, time.December, 19, 0, 0, 0, 0, time.UTC)) {
			t.Fatalf("Date.Time mismatch: %v", d.Time())
		}
		if dv, err := d.Value(); err != nil || dv != "2026-12-19" {
			t.Fatalf("Date.Value failed: %v %v", dv, err)
		}
		txt, err := d.MarshalText()
		if err != nil || string(txt) != "2026-12-19" {
			t.Fatalf("Date.MarshalText failed: %s %v", txt, err)
		}
		var d2 Date
		if err := d2.UnmarshalText(txt); err != nil || d2 != d {
			t.Fatalf("Date.UnmarshalText failed: %v", err)
		}
		for _, src := range []any{nil, d, d.Time(), []byte("2026-12-19"), "2026-12-19"} {
			if err := d2.Scan(src); err != nil {
				t.Fatalf("Date.Scan(%T) failed: %v", src, err)
			}
		}
	})

	t.Run("Null[T]", func(t *testing.T) {
		n := NewNull("hello")
		b, err := json.Marshal(n)
		if err != nil || string(b) != `"hello"` {
			t.Fatalf("unexpected Null JSON: %s, %v", b, err)
		}
		if dv, err := n.Value(); err != nil || dv != "hello" {
			t.Fatalf("Null.Value failed: %v %v", dv, err)
		}
		var empty Null[string]
		if err := empty.Scan(nil); err != nil || empty.Valid {
			t.Fatalf("expected invalid Null on nil scan")
		}
		if dv, err := empty.Value(); err != nil || dv != nil {
			t.Fatalf("empty Null.Value expected nil, got %v %v", dv, err)
		}
		b, err = json.Marshal(empty)
		if err != nil || string(b) != "null" {
			t.Fatalf("expected JSON null, got %s", b)
		}
		if err := json.Unmarshal([]byte(`"decoded"`), &empty); err != nil || !empty.Valid || empty.V != "decoded" {
			t.Fatalf("Null.UnmarshalJSON failed: %+v %v", empty, err)
		}
		if err := json.Unmarshal([]byte(`null`), &empty); err != nil || empty.Valid {
			t.Fatalf("Null.UnmarshalJSON(null) failed: %+v %v", empty, err)
		}
		if err := empty.Scan("world"); err != nil || !empty.Valid || empty.V != "world" {
			t.Fatalf("unexpected Null scan result: %+v, err=%v", empty, err)
		}
	})
}
