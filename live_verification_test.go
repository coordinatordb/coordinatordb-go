package coordinatordb_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coordinatordb/coordinatordb-go"
)

func TestLive_Scenario1_PingAndMultiNodeFailover(t *testing.T) {
	srv := getLiveServer(t)
	ctx := context.Background()

	client, err := coordinatordb.Open(&coordinatordb.Options{Addr: srv.httpURL})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer client.Close()

	res, err := client.Ping(ctx)
	if err != nil {
		t.Fatalf("Ping failed: %v", err)
	}
	if !res.OK || res.Message != "Ok." || res.Latency <= 0 || res.Endpoint != srv.httpURL {
		t.Fatalf("unexpected PingResult: %+v (want OK=true, Message=\"Ok.\", Latency>0, Endpoint=%q)", res, srv.httpURL)
	}

	// Multi-endpoint failover: dead first host + live second node.
	deadPort, err := freeTCPPort()
	if err != nil {
		t.Fatalf("freeTCPPort failed: %v", err)
	}
	deadURL := fmt.Sprintf("http://127.0.0.1:%d", deadPort)

	failoverClient, err := coordinatordb.Open(&coordinatordb.Options{
		Addrs: []string{deadURL, srv.httpURL},
	})
	if err != nil {
		t.Fatalf("Open failoverClient failed: %v", err)
	}
	defer failoverClient.Close()

	fPing, err := failoverClient.Ping(ctx)
	if err != nil {
		t.Fatalf("failover Ping failed: %v", err)
	}
	if !fPing.OK || fPing.Message != "Ok." || fPing.Latency <= 0 || fPing.Endpoint != srv.httpURL {
		t.Fatalf("unexpected failover PingResult: %+v (want Endpoint=%q, Latency>0)", fPing, srv.httpURL)
	}

	// Subsequent Query and Exec succeed on the surviving endpoint.
	tbl := uniqueTable("go_failover")
	defer func() { _ = failoverClient.Exec(ctx, "DROP TABLE IF EXISTS "+tbl) }()

	if err := failoverClient.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (id UInt64, v String) ORDER BY id", tbl)); err != nil {
		t.Fatalf("failover Exec CREATE TABLE failed: %v", err)
	}
	if err := failoverClient.Exec(ctx, fmt.Sprintf("INSERT INTO %s VALUES (?, ?)", tbl), coordinatordb.WithArgs(1, "survived")); err != nil {
		t.Fatalf("failover Exec INSERT failed: %v", err)
	}
	got, err := coordinatordb.QueryOne[string](ctx, failoverClient, fmt.Sprintf("SELECT v FROM %s WHERE id = 1", tbl), coordinatordb.WithReadOnly())
	if err != nil || got != "survived" {
		t.Fatalf("failover Query failed: got=%q err=%v", got, err)
	}

	// Direct Exec failover without prior Ping (write dial failure fails over before sending bytes).
	directWriteClient, err := coordinatordb.Open(&coordinatordb.Options{
		Addrs: []string{deadURL, srv.httpURL},
	})
	if err != nil {
		t.Fatalf("Open directWriteClient failed: %v", err)
	}
	defer directWriteClient.Close()
	if err := directWriteClient.Exec(ctx, fmt.Sprintf("INSERT INTO %s VALUES (?, ?)", tbl), coordinatordb.WithArgs(2, "direct")); err != nil {
		t.Fatalf("direct Exec failover failed: %v", err)
	}
}

func TestLive_Scenario2_AuthAndReadOnlyEnforcement(t *testing.T) {
	srv := getLiveServer(t)
	if srv.binary == "" {
		t.Skip("requires local coordinator-db binary to spawn authenticated instance")
	}
	ctx := context.Background()

	password := "live-auth-s3cr3t!"
	sum := sha256.Sum256([]byte(password))
	usersXML := fmt.Sprintf(`<coordinator>
  <users>
    <user>
      <name>tester</name>
      <password_sha256>%s</password_sha256>
      <admin>true</admin>
    </user>
  </users>
</coordinator>
`, hex.EncodeToString(sum[:]))

	authSrv, err := spawnEphemeralServer(srv.binary, usersXML)
	if err != nil {
		t.Fatalf("spawnEphemeralServer failed: %v", err)
	}
	defer stopLiveServer(authSrv)

	// 1. Valid Basic Auth succeeds on Ping, Query, Exec.
	good, err := coordinatordb.Open(&coordinatordb.Options{
		Addr: authSrv.httpURL,
		Auth: coordinatordb.Auth{Username: "tester", Password: password},
	})
	if err != nil {
		t.Fatalf("Open good failed: %v", err)
	}
	defer good.Close()

	pingRes, err := good.Ping(ctx)
	if err != nil {
		t.Fatalf("valid auth Ping failed: %v", err)
	}
	if !pingRes.OK || pingRes.Message != "Ok." || pingRes.Latency <= 0 || pingRes.Endpoint != authSrv.httpURL {
		t.Fatalf("unexpected auth PingResult: %+v", pingRes)
	}

	tbl := uniqueTable("go_auth_ro")
	if err := good.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (id UInt64, name String) ORDER BY id", tbl)); err != nil {
		t.Fatalf("valid auth Exec CREATE TABLE failed: %v", err)
	}
	if err := good.Exec(ctx, fmt.Sprintf("INSERT INTO %s VALUES (1, 'seed')", tbl)); err != nil {
		t.Fatalf("valid auth Exec INSERT failed: %v", err)
	}
	gotName, err := coordinatordb.QueryOne[string](ctx, good, fmt.Sprintf("SELECT name FROM %s WHERE id = 1", tbl), coordinatordb.WithReadOnly())
	if err != nil || gotName != "seed" {
		t.Fatalf("valid auth Query failed: name=%q err=%v", gotName, err)
	}

	// 2. Wrong password -> *coordinatordb.Error with ErrCodeAuthenticationFailed (5008).
	bad, err := coordinatordb.Open(&coordinatordb.Options{
		Addr: authSrv.httpURL,
		Auth: coordinatordb.Auth{Username: "tester", Password: "wrong-password"},
	})
	if err != nil {
		t.Fatalf("Open bad failed: %v", err)
	}
	defer bad.Close()

	for _, tc := range []struct {
		name string
		fn   func() error
	}{
		{"Ping", func() error { _, e := bad.Ping(ctx); return e }},
		{"Query", func() error { _, e := coordinatordb.QueryOne[int64](ctx, bad, "SELECT 1"); return e }},
		{"Exec", func() error { return bad.Exec(ctx, "SELECT 1") }},
	} {
		err := tc.fn()
		var cdbErr *coordinatordb.Error
		if !errors.As(err, &cdbErr) || cdbErr.Code != coordinatordb.ErrCodeAuthenticationFailed || cdbErr.HTTPStatus != 401 {
			t.Fatalf("bad auth %s: expected *Error{Code:5008, HTTPStatus:401}, got %v", tc.name, err)
		}
	}

	// 3. Missing credentials -> *coordinatordb.Error with ErrCodeAuthenticationRequired (5007).
	anon, err := coordinatordb.Open(&coordinatordb.Options{Addr: authSrv.httpURL})
	if err != nil {
		t.Fatalf("Open anon failed: %v", err)
	}
	defer anon.Close()

	for _, tc := range []struct {
		name string
		fn   func() error
	}{
		{"Query", func() error { _, e := coordinatordb.QueryOne[int64](ctx, anon, "SELECT 1"); return e }},
		{"Exec", func() error { return anon.Exec(ctx, "SELECT 1") }},
	} {
		err := tc.fn()
		var cdbErr *coordinatordb.Error
		if !errors.As(err, &cdbErr) || cdbErr.Code != coordinatordb.ErrCodeAuthenticationRequired || cdbErr.HTTPStatus != 401 {
			t.Fatalf("missing auth %s: expected *Error{Code:5007, HTTPStatus:401}, got %v", tc.name, err)
		}
	}

	// 4. ReadOnly: true allows SELECT (GET) and rejects ALL mutating operations without modifying data.
	roClient, err := coordinatordb.Open(&coordinatordb.Options{
		Addr:     authSrv.httpURL,
		Auth:     coordinatordb.Auth{Username: "tester", Password: password},
		ReadOnly: true,
	})
	if err != nil {
		t.Fatalf("Open roClient failed: %v", err)
	}
	defer roClient.Close()

	if cnt, err := coordinatordb.QueryOne[uint64](ctx, roClient, fmt.Sprintf("SELECT count() FROM %s", tbl)); err != nil || cnt != 1 {
		t.Fatalf("ReadOnly SELECT failed: cnt=%d err=%v", cnt, err)
	}

	roChecks := []struct {
		name string
		fn   func() error
	}{
		{"CREATE TABLE", func() error { return roClient.Exec(ctx, "CREATE TABLE ro_blocked (id UInt64) ORDER BY id") }},
		{"INSERT", func() error { return roClient.Exec(ctx, fmt.Sprintf("INSERT INTO %s VALUES (2, 'bad')", tbl)) }},
		{"DROP TABLE", func() error { return roClient.Exec(ctx, "DROP TABLE "+tbl) }},
		{"PrepareBatch", func() error {
			_, e := roClient.PrepareBatch(ctx, fmt.Sprintf("INSERT INTO %s (id, name)", tbl))
			return e
		}},
		{"InsertReader", func() error {
			return roClient.InsertReader(ctx, "INSERT INTO "+tbl, coordinatordb.FormatJSONLines, strings.NewReader("{\"id\":3,\"name\":\"bad\"}\n"))
		}},
		{"INSERT RETURNING via Exec", func() error {
			return roClient.Exec(ctx, fmt.Sprintf("INSERT INTO %s VALUES (4, 'bad') RETURNING id", tbl))
		}},
		{"INSERT RETURNING via Query", func() error {
			rows, e := roClient.Query(ctx, fmt.Sprintf("INSERT INTO %s VALUES (5, 'bad') RETURNING id", tbl))
			if rows != nil {
				_ = rows.Close()
			}
			return e
		}},
	}
	for _, tc := range roChecks {
		err := tc.fn()
		if !errors.Is(err, coordinatordb.ErrCodeReadOnly) {
			t.Fatalf("ReadOnly %s: expected ErrCodeReadOnly (1017), got %v", tc.name, err)
		}
	}

	// Verify table was NEVER mutated!
	if cnt, err := coordinatordb.QueryOne[uint64](ctx, good, fmt.Sprintf("SELECT count() FROM %s", tbl)); err != nil || cnt != 1 {
		t.Fatalf("ReadOnly checks mutated table! expected count=1, got %d (err=%v)", cnt, err)
	}

	// Verify WithTxReadWrite() overrides ReadOnly: true on the client.
	if err := roClient.Tx(ctx, func(tx *coordinatordb.Tx) error {
		return tx.Exec(fmt.Sprintf("INSERT INTO %s VALUES (?, ?)", tbl), 10, "via_rw_tx")
	}, coordinatordb.WithTxReadWrite()); err != nil {
		t.Fatalf("WithTxReadWrite on ReadOnly client failed: %v", err)
	}
	if cnt, err := coordinatordb.QueryOne[uint64](ctx, good, fmt.Sprintf("SELECT count() FROM %s", tbl)); err != nil || cnt != 2 {
		t.Fatalf("expected count=2 after WithTxReadWrite, got %d (err=%v)", cnt, err)
	}
}

func TestLive_Scenario3_FullDataTypesAndDate32RoundTrip(t *testing.T) {
	srv := getLiveServer(t)
	ctx := context.Background()

	client, err := coordinatordb.Open(&coordinatordb.Options{Addr: srv.httpURL})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer client.Close()

	tbl := uniqueTable("go_full_types")
	defer func() { _ = client.Exec(ctx, "DROP TABLE IF EXISTS "+tbl) }()

	err = client.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE %s (
			id UInt64,
			i8 Int8, i16 Int16, i32 Int32, i64 Int64,
			u8 UInt8, u16 UInt16, u32 UInt32, u64 UInt64,
			i128 Int128, u128 UInt128, i256 Int256, u256 UInt256,
			f32 Float32, f64 Float64,
			dec12 Decimal(12, 2), dec38 Decimal(38, 10),
			b Bool,
			s String,
			ns Nullable(String),
			fs FixedString(8),
			d Date,
			d32 Date32,
			tm Time,
			tm64 Time64(6),
			dt DateTime('UTC'),
			dt64 DateTime64(6, 'UTC'),
			u UUID,
			ip4 IPv4,
			ip6 IPv6,
			en Enum8('active' = 1, 'paused' = 2),
			arr Array(String),
			mp Map(String, Int64),
			tup Tuple(String, Int64),
			js JSON
		) ORDER BY id
	`, tbl))
	if err != nil {
		t.Fatalf("CREATE TABLE failed: %v", err)
	}

	type Pair struct {
		Label string
		Score int64
	}
	type CompleteRow struct {
		ID    uint64                     `cdb:"id"`
		I8    int8                       `cdb:"i8"`
		I16   int16                      `cdb:"i16"`
		I32   int32                      `cdb:"i32"`
		I64   int64                      `cdb:"i64"`
		U8    uint8                      `cdb:"u8"`
		U16   uint16                     `cdb:"u16"`
		U32   uint32                     `cdb:"u32"`
		U64   uint64                     `cdb:"u64"`
		I128  coordinatordb.BigInt       `cdb:"i128"`
		U128  coordinatordb.BigInt       `cdb:"u128"`
		I256  coordinatordb.BigInt       `cdb:"i256"`
		U256  coordinatordb.BigInt       `cdb:"u256"`
		F32   float32                    `cdb:"f32"`
		F64   float64                    `cdb:"f64"`
		Dec12 coordinatordb.Decimal      `cdb:"dec12"`
		Dec38 coordinatordb.Decimal      `cdb:"dec38"`
		B     bool                       `cdb:"b"`
		S     string                     `cdb:"s"`
		NS    coordinatordb.Null[string] `cdb:"ns"`
		FS    []byte                     `cdb:"fs"`
		D     coordinatordb.Date         `cdb:"d"`
		D32   coordinatordb.Date         `cdb:"d32"`
		TM    string                     `cdb:"tm"`
		TM64  string                     `cdb:"tm64"`
		DT    time.Time                  `cdb:"dt"`
		DT64  time.Time                  `cdb:"dt64"`
		U     coordinatordb.UUID         `cdb:"u"`
		IP4   netip.Addr                 `cdb:"ip4"`
		IP6   netip.Addr                 `cdb:"ip6"`
		EN    string                     `cdb:"en"`
		Arr   []string                   `cdb:"arr"`
		MP    map[string]int64           `cdb:"mp"`
		Tup   Pair                       `cdb:"tup"`
		JS    map[string]any             `cdb:"js"`
	}

	i128Min, _ := coordinatordb.ParseBigInt("-170141183460469231731687303715884105728")
	u128Max, _ := coordinatordb.ParseBigInt("340282366920938463463374607431768211455")
	i256Neg, _ := coordinatordb.ParseBigInt("-57896044618658097711785492504343953926634992332820282019728792003956564819968")
	u256Max, _ := coordinatordb.ParseBigInt("115792089237316195423570985008687907853269984665640564039457584007913129639935")
	uid := coordinatordb.MustUUID("550e8400-e29b-41d4-a716-446655440000")
	ip4 := netip.MustParseAddr("10.20.30.40")
	ip6 := netip.MustParseAddr("2001:db8::abcd")
	trickyStr := "a\tb\nc\rd\\e'f\\N 🚀 日本語"
	trickyArr := []string{"a,b", "it's", "back\\slash", "tab\there", "new\nline", ""}

	// Row 1: pre-1970 Date32 (1950-05-15), pre-1970 DateTime64, literal "\N" in Nullable(String), NaN float64, padded FixedString(8)
	err = client.Exec(ctx, fmt.Sprintf(`
		INSERT INTO %s VALUES (
			?, ?, ?, ?, ?,
			?, ?, ?, ?,
			?, ?, ?, ?,
			?, ?,
			?, ?,
			?,
			?, ?, ?,
			?, ?,
			CAST(? AS Time), CAST(? AS Time64(6)),
			?, ?,
			?, ?, ?,
			?, ?, ?, (?, ?), ?
		)
	`, tbl), coordinatordb.WithArgs(
		uint64(1),
		int8(-128), int16(-32768), int32(-2147483648), int64(math.MinInt64),
		uint8(255), uint16(65535), uint32(4294967295), uint64(math.MaxUint64),
		i128Min, u128Max, i256Neg, u256Max,
		float32(3.5), math.NaN(),
		coordinatordb.MustDecimal("12345.67"), coordinatordb.MustDecimal("12345678901234567890123456.1234567891"),
		true,
		trickyStr, coordinatordb.NewNull(`\N`), "ABCD",
		coordinatordb.NewDate(2026, time.December, 20), coordinatordb.NewDate(1950, time.May, 15),
		"12:34:56", "-01:02:03.123456",
		time.Date(2026, time.December, 20, 12, 34, 56, 0, time.UTC),
		time.Date(1950, time.May, 15, 10, 20, 30, 123456000, time.UTC),
		uid, ip4, ip6,
		"active", trickyArr, map[string]int64{"k,1": 10, "it's": -20}, "hello, 'world'\\!", int64(42), `{"env":"prod","n":7}`,
	))
	if err != nil {
		t.Fatalf("INSERT row 1 failed: %v", err)
	}

	// Row 2: post-2149 Date32 (2200-01-01), post-2106 DateTime64 (nanos==0!), empty "" in String & Nullable(String), +Inf Float64, full 8-byte FixedString(8)
	err = client.Exec(ctx, fmt.Sprintf(`
		INSERT INTO %s VALUES (
			?, ?, ?, ?, ?,
			?, ?, ?, ?,
			?, ?, ?, ?,
			?, ?,
			?, ?,
			?,
			?, ?, ?,
			?, ?,
			CAST(? AS Time), CAST(? AS Time64(6)),
			?, ?,
			?, ?, ?,
			?, ?, ?, (?, ?), ?
		)
	`, tbl), coordinatordb.WithArgs(
		uint64(2),
		int8(127), int16(32767), int32(2147483647), int64(math.MaxInt64),
		uint8(0), uint16(0), uint32(0), uint64(0),
		coordinatordb.NewBigIntFromInt64(0), coordinatordb.NewBigIntFromUint64(0),
		coordinatordb.NewBigIntFromInt64(1), coordinatordb.NewBigIntFromUint64(2),
		float32(math.Inf(1)), math.Inf(1),
		coordinatordb.MustDecimal("-0.01"), coordinatordb.MustDecimal("-98765432109876543210987654.9876543219"),
		false,
		"", coordinatordb.NewNull(""), "12345678",
		coordinatordb.NewDate(1970, time.January, 1), coordinatordb.NewDate(2200, time.January, 1),
		"100:00:00", "23:59:59.999999",
		time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC),
		time.Date(2200, time.January, 1, 0, 0, 0, 0, time.UTC),
		uid, ip4, ip6,
		"paused", []string{}, map[string]int64{}, "", int64(-7), `{}`,
	))
	if err != nil {
		t.Fatalf("INSERT row 2 failed: %v", err)
	}

	// Row 3: SQL NULL in Nullable(String), -Inf Float64 and -Inf Float32
	err = client.Exec(ctx, fmt.Sprintf(`
		INSERT INTO %s VALUES (
			?, ?, ?, ?, ?,
			?, ?, ?, ?,
			?, ?, ?, ?,
			?, ?,
			?, ?,
			?,
			?, ?, ?,
			?, ?,
			CAST(? AS Time), CAST(? AS Time64(6)),
			?, ?,
			?, ?, ?,
			?, ?, ?, (?, ?), ?
		)
	`, tbl), coordinatordb.WithArgs(
		uint64(3),
		int8(0), int16(0), int32(0), int64(0),
		uint8(1), uint16(1), uint32(1), uint64(1),
		coordinatordb.NewBigIntFromInt64(1), coordinatordb.NewBigIntFromUint64(1),
		coordinatordb.NewBigIntFromInt64(1), coordinatordb.NewBigIntFromUint64(1),
		float32(math.Inf(-1)), math.Inf(-1),
		coordinatordb.MustDecimal("0.00"), coordinatordb.MustDecimal("0.0000000000"),
		true,
		`\N`, coordinatordb.NullOf[string](), "",
		coordinatordb.NewDate(2149, time.June, 6), coordinatordb.NewDate(1969, time.December, 31),
		"00:00:00", "00:00:00.000001",
		time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC),
		time.Date(1950, time.May, 15, 10, 20, 30, 0, time.UTC),
		uid, ip4, ip6,
		"active", []string{`\N`}, map[string]int64{"z": 0}, "ok", int64(0), `{"ok":true}`,
	))
	if err != nil {
		t.Fatalf("INSERT row 3 failed: %v", err)
	}

	rows, err := coordinatordb.QueryAll[CompleteRow](ctx, client, fmt.Sprintf("SELECT * FROM %s ORDER BY id", tbl), coordinatordb.WithReadOnly())
	if err != nil {
		t.Fatalf("QueryAll CompleteRow failed: %v", err)
	}
	if len(rows) != 3 {
		t.Fatalf("expected 3 rows, got %d", len(rows))
	}

	r1 := rows[0]
	if r1.I8 != -128 || r1.I16 != -32768 || r1.I32 != -2147483648 || r1.I64 != math.MinInt64 ||
		r1.U8 != 255 || r1.U16 != 65535 || r1.U32 != 4294967295 || r1.U64 != math.MaxUint64 {
		t.Fatalf("row1 int bounds mismatch: %+v", r1)
	}
	if r1.I128.String() != i128Min.String() || r1.U128.String() != u128Max.String() ||
		r1.I256.String() != i256Neg.String() || r1.U256.String() != u256Max.String() {
		t.Fatalf("row1 BigInt mismatch: i128=%s u128=%s i256=%s u256=%s", r1.I128, r1.U128, r1.I256, r1.U256)
	}
	if r1.F32 != 3.5 || !math.IsNaN(r1.F64) {
		t.Fatalf("row1 floats mismatch: f32=%v f64=%v", r1.F32, r1.F64)
	}
	if r1.Dec12.String() != "12345.67" || r1.Dec38.String() != "12345678901234567890123456.1234567891" {
		t.Fatalf("row1 decimals mismatch: dec12=%s dec38=%s", r1.Dec12, r1.Dec38)
	}
	if !r1.B || r1.S != trickyStr || !r1.NS.Valid || r1.NS.V != `\N` {
		t.Fatalf("row1 bool/string/nullable mismatch: b=%v s=%q ns=%+v", r1.B, r1.S, r1.NS)
	}
	if !bytes.Equal(r1.FS, []byte{'A', 'B', 'C', 'D', 0, 0, 0, 0}) {
		t.Fatalf("row1 FixedString(8) mismatch: got %x", r1.FS)
	}
	if r1.D.String() != "2026-12-20" || r1.D32.String() != "1950-05-15" {
		t.Fatalf("row1 Date/Date32 mismatch: d=%s d32=%s", r1.D, r1.D32)
	}
	if r1.TM != "12:34:56" || r1.TM64 != "-01:02:03.123456" {
		t.Fatalf("row1 Time/Time64 mismatch: tm=%q tm64=%q", r1.TM, r1.TM64)
	}
	if !r1.DT64.Equal(time.Date(1950, time.May, 15, 10, 20, 30, 123456000, time.UTC)) {
		t.Fatalf("row1 pre-1970 DateTime64 mismatch: %v", r1.DT64)
	}
	if r1.U != uid || r1.IP4 != ip4 || r1.IP6 != ip6 || r1.EN != "active" {
		t.Fatalf("row1 uuid/ip/enum mismatch: u=%s ip4=%v ip6=%v en=%q", r1.U, r1.IP4, r1.IP6, r1.EN)
	}
	if len(r1.Arr) != len(trickyArr) {
		t.Fatalf("row1 Array(String) len mismatch: got %#v want %#v", r1.Arr, trickyArr)
	}
	for i := range trickyArr {
		if r1.Arr[i] != trickyArr[i] {
			t.Fatalf("row1 Array(String)[%d] = %q, want %q", i, r1.Arr[i], trickyArr[i])
		}
	}
	if r1.MP["k,1"] != 10 || r1.MP["it's"] != -20 {
		t.Fatalf("row1 Map mismatch: %#v", r1.MP)
	}
	if r1.Tup.Label != "hello, 'world'\\!" || r1.Tup.Score != 42 {
		t.Fatalf("row1 Tuple mismatch: %+v", r1.Tup)
	}
	if r1.JS["env"] != "prod" || r1.JS["n"] != float64(7) {
		t.Fatalf("row1 JSON mismatch: %#v", r1.JS)
	}

	r2 := rows[1]
	if !math.IsInf(float64(r2.F32), 1) || !math.IsInf(r2.F64, 1) {
		t.Fatalf("row2 +Inf mismatch: f32=%v f64=%v", r2.F32, r2.F64)
	}
	if r2.S != "" || !r2.NS.Valid || r2.NS.V != "" {
		t.Fatalf("row2 empty Nullable(String) mismatch: s=%q ns=%+v", r2.S, r2.NS)
	}
	if string(r2.FS) != "12345678" || r2.D32.String() != "2200-01-01" {
		t.Fatalf("row2 FixedString/Date32 mismatch: fs=%q d32=%s", string(r2.FS), r2.D32)
	}
	if !r2.DT64.Equal(time.Date(2200, time.January, 1, 0, 0, 0, 0, time.UTC)) {
		t.Fatalf("row2 post-2106 DateTime64 mismatch: %v", r2.DT64)
	}
	if len(r2.Arr) != 0 || len(r2.MP) != 0 || r2.EN != "paused" || r2.TM != "100:00:00" || r2.TM64 != "23:59:59.999999" {
		t.Fatalf("row2 empty composites/enum/time mismatch: %+v", r2)
	}

	r3 := rows[2]
	if !math.IsInf(float64(r3.F32), -1) || !math.IsInf(r3.F64, -1) {
		t.Fatalf("row3 -Inf mismatch: f32=%v f64=%v", r3.F32, r3.F64)
	}
	if r3.S != `\N` || r3.NS.Valid {
		t.Fatalf("row3 literal \\N vs NULL mismatch: s=%q ns=%+v", r3.S, r3.NS)
	}
	if r3.D.String() != "2149-06-06" || r3.D32.String() != "1969-12-31" {
		t.Fatalf("row3 boundary dates mismatch: d=%s d32=%s", r3.D, r3.D32)
	}
	if !r3.DT64.Equal(time.Date(1950, time.May, 15, 10, 20, 30, 0, time.UTC)) {
		t.Fatalf("row3 pre-1970 DateTime64(nanos==0) mismatch: %v", r3.DT64)
	}

	// Explicitly verify Date32 pre-1970 & post-2149 with WithArgs (?) AND WithParam ({d:Date32}).
	for _, want := range []coordinatordb.Date{
		coordinatordb.NewDate(1950, time.May, 15),
		coordinatordb.NewDate(2200, time.January, 1),
	} {
		gotArg, err := coordinatordb.QueryOne[coordinatordb.Date](ctx, client, "SELECT ?", coordinatordb.WithArgs(want), coordinatordb.WithReadOnly())
		if err != nil || gotArg != want {
			t.Fatalf("WithArgs Date32(%s) = %s (err=%v)", want, gotArg, err)
		}
		gotParam, err := coordinatordb.QueryOne[coordinatordb.Date](ctx, client, "SELECT {d:Date32}", coordinatordb.WithParam("d", want), coordinatordb.WithReadOnly())
		if err != nil || gotParam != want {
			t.Fatalf("WithParam {d:Date32}(%s) = %s (err=%v)", want, gotParam, err)
		}
	}
}

func TestLive_Scenario4_ParamsBatchFormatsAndEarlyClose(t *testing.T) {
	srv := getLiveServer(t)
	ctx := context.Background()

	client, err := coordinatordb.Open(&coordinatordb.Options{Addr: srv.httpURL})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer client.Close()

	// 1. Typed named params, untyped :name with literal \N, positional ? ignoring quotes/comments/dollar-quotes.
	nullTyped, err := coordinatordb.QueryOne[coordinatordb.Null[string]](ctx, client,
		"SELECT {s:Nullable(String)}",
		coordinatordb.WithParam("s", nil),
		coordinatordb.WithReadOnly(),
	)
	if err != nil || nullTyped.Valid {
		t.Fatalf("typed Nullable(String) nil param expected NULL, got %+v err=%v", nullTyped, err)
	}

	untypedSlashN, err := coordinatordb.QueryOne[string](ctx, client,
		"SELECT :raw",
		coordinatordb.WithParam("raw", `\N`),
		coordinatordb.WithReadOnly(),
	)
	if err != nil || untypedSlashN != `\N` {
		t.Fatalf("untyped :raw with \\N must stay literal \"\\N\", got %q (err=%v)", untypedSlashN, err)
	}

	posSQL := `SELECT '?' AS q1, /* ? /* nested ? */ */ $$dollar ? quote$$ AS q2, $tag$tagged ? quote$tag$ AS q3, ? AS a, ? AS b -- trailing ?
# hash ? comment`
	type PosRes struct {
		Q1 string `cdb:"q1"`
		Q2 string `cdb:"q2"`
		Q3 string `cdb:"q3"`
		A  string `cdb:"a"`
		B  int64  `cdb:"b"`
	}
	pr, err := coordinatordb.QueryOne[PosRes](ctx, client, posSQL, coordinatordb.WithArgs("bound-a", int64(99)), coordinatordb.WithReadOnly())
	if err != nil || pr.Q1 != "?" || pr.Q2 != "dollar ? quote" || pr.Q3 != "tagged ? quote" || pr.A != "bound-a" || pr.B != 99 {
		t.Fatalf("positional '?' edge case mismatch: %+v err=%v", pr, err)
	}

	// 2. PrepareBatch >= 5,000 rows in BOTH FormatSQLValues AND FormatTSV with Array/Map/special chars/NULLs.
	batchTbl := uniqueTable("go_batch5k")
	defer func() { _ = client.Exec(ctx, "DROP TABLE IF EXISTS "+batchTbl) }()

	if err := client.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE %s (
			id UInt64,
			label Nullable(String),
			tags Array(String),
			attrs Map(String, Int64)
		) ORDER BY id
	`, batchTbl)); err != nil {
		t.Fatalf("CREATE TABLE batchTbl failed: %v", err)
	}

	const rowsPerFormat = 5_000

	// 2a. FormatSQLValues (default): 5,000 rows
	valBatch, err := client.PrepareBatch(ctx, fmt.Sprintf("INSERT INTO %s (id, label, tags, attrs)", batchTbl))
	if err != nil {
		t.Fatalf("PrepareBatch Values failed: %v", err)
	}
	defer valBatch.Abort()
	for i := uint64(1); i <= rowsPerFormat; i++ {
		var lbl any = fmt.Sprintf("val\trow'%d\\x", i)
		if i%10 == 0 {
			lbl = nil
		}
		if err := valBatch.Append(i, lbl, []string{"a,b", "it's", "c\\d"}, map[string]int64{"k": int64(i)}); err != nil {
			t.Fatalf("valBatch.Append %d failed: %v", i, err)
		}
	}
	if err := valBatch.Send(); err != nil {
		t.Fatalf("valBatch.Send failed: %v", err)
	}
	if valBatch.RowsSent() != rowsPerFormat {
		t.Fatalf("expected %d Values rows sent, got %d", rowsPerFormat, valBatch.RowsSent())
	}

	// 2b. FormatTSV: 5,000 rows including Array/Map/special chars/NULLs (including typed nil []byte(nil)!)
	tsvBatch, err := client.PrepareBatch(ctx,
		fmt.Sprintf("INSERT INTO %s (id, label, tags, attrs)", batchTbl),
		coordinatordb.WithBatchFormat(coordinatordb.FormatTSV),
	)
	if err != nil {
		t.Fatalf("PrepareBatch TSV failed: %v", err)
	}
	defer tsvBatch.Abort()
	for i := uint64(rowsPerFormat + 1); i <= 2*rowsPerFormat; i++ {
		var lbl any = fmt.Sprintf("tsv\trow'%d\\n", i)
		if i%10 == 0 {
			lbl = []byte(nil) // regression check: typed nil []byte must become SQL NULL, NOT literal "\N"!
		}
		if err := tsvBatch.Append(i, lbl, []string{"x,y", "it's", "back\\slash"}, map[string]int64{"m": int64(i)}); err != nil {
			t.Fatalf("tsvBatch.Append %d failed: %v", i, err)
		}
	}
	if err := tsvBatch.Send(); err != nil {
		t.Fatalf("tsvBatch.Send failed: %v", err)
	}
	if tsvBatch.RowsSent() != rowsPerFormat {
		t.Fatalf("expected %d TSV rows sent, got %d", rowsPerFormat, tsvBatch.RowsSent())
	}

	totalCnt, err := coordinatordb.QueryOne[uint64](ctx, client, fmt.Sprintf("SELECT count() FROM %s", batchTbl), coordinatordb.WithReadOnly())
	if err != nil || totalCnt != 2*rowsPerFormat {
		t.Fatalf("expected %d total batch rows, got %d (err=%v)", 2*rowsPerFormat, totalCnt, err)
	}
	nullCnt, err := coordinatordb.QueryOne[uint64](ctx, client, fmt.Sprintf("SELECT count() FROM %s WHERE label IS NULL", batchTbl), coordinatordb.WithReadOnly())
	if err != nil || nullCnt != 1000 {
		t.Fatalf("expected 1000 NULL label rows across Values+TSV batches, got %d (err=%v)", nullCnt, err)
	}

	type BatchRow struct {
		ID    uint64                     `cdb:"id"`
		Label coordinatordb.Null[string] `cdb:"label"`
		Tags  []string                   `cdb:"tags"`
		Attrs map[string]int64           `cdb:"attrs"`
	}
	sampleTSV, err := coordinatordb.QueryOne[BatchRow](ctx, client,
		fmt.Sprintf("SELECT * FROM %s WHERE id = %d", batchTbl, rowsPerFormat+1),
		coordinatordb.WithReadOnly(),
	)
	if err != nil || !sampleTSV.Label.Valid || sampleTSV.Label.V != fmt.Sprintf("tsv\trow'%d\\n", rowsPerFormat+1) ||
		len(sampleTSV.Tags) != 3 || sampleTSV.Tags[1] != "it's" || sampleTSV.Tags[2] != "back\\slash" ||
		sampleTSV.Attrs["m"] != int64(rowsPerFormat+1) {
		t.Fatalf("TSV sample row mismatch: %+v err=%v", sampleTSV, err)
	}

	// 3. Export & InsertReader round-trip across all 6 required formats.
	srcTbl := uniqueTable("go_fmt_src")
	defer func() { _ = client.Exec(ctx, "DROP TABLE IF EXISTS "+srcTbl) }()
	if err := client.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (id UInt64, name String, score Float64) ORDER BY id", srcTbl)); err != nil {
		t.Fatalf("CREATE TABLE srcTbl failed: %v", err)
	}
	if err := client.Exec(ctx, fmt.Sprintf("INSERT INTO %s VALUES (1, 'Alice', 98.5), (2, 'Bob', 87.25), (3, 'Carol', 91.0)", srcTbl)); err != nil {
		t.Fatalf("INSERT srcTbl failed: %v", err)
	}

	type Player struct {
		ID    uint64  `cdb:"id"`
		Name  string  `cdb:"name"`
		Score float64 `cdb:"score"`
	}
	formats := []coordinatordb.Format{
		coordinatordb.FormatParquet,
		coordinatordb.FormatCSVWithNames,
		coordinatordb.FormatJSONLines,
		coordinatordb.FormatTSVWithNamesAndTypes,
		coordinatordb.FormatArrowStream,
		coordinatordb.FormatXLSX,
	}
	for _, fmtName := range formats {
		t.Run("format_roundtrip/"+string(fmtName), func(t *testing.T) {
			dstTbl := uniqueTable("go_fmt_dst")
			defer func() { _ = client.Exec(ctx, "DROP TABLE IF EXISTS "+dstTbl) }()
			if err := client.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (id UInt64, name String, score Float64) ORDER BY id", dstTbl)); err != nil {
				t.Fatalf("CREATE TABLE %s failed: %v", dstTbl, err)
			}

			var buf bytes.Buffer
			n, err := client.Export(ctx, fmt.Sprintf("SELECT id, name, score FROM %s ORDER BY id", srcTbl), fmtName, &buf, coordinatordb.WithReadOnly())
			if err != nil || n == 0 {
				t.Fatalf("Export(%s) failed: n=%d err=%v", fmtName, n, err)
			}
			if err := client.InsertReader(ctx, "INSERT INTO "+dstTbl, fmtName, bytes.NewReader(buf.Bytes())); err != nil {
				t.Fatalf("InsertReader(%s) failed: %v", fmtName, err)
			}

			got, err := coordinatordb.QueryAll[Player](ctx, client, fmt.Sprintf("SELECT id, name, score FROM %s ORDER BY id", dstTbl), coordinatordb.WithReadOnly())
			if err != nil {
				t.Fatalf("QueryAll(%s) failed: %v", fmtName, err)
			}
			if len(got) != 3 || got[0] != (Player{1, "Alice", 98.5}) || got[1] != (Player{2, "Bob", 87.25}) || got[2] != (Player{3, "Carol", 91.0}) {
				t.Fatalf("format %s round-trip mismatch: %+v", fmtName, got)
			}
		})
	}

	// 4. Streaming >= 20,000 rows with early rows.Close() followed immediately by another query on the same client.
	earlyRows, err := client.Query(ctx, "SELECT number FROM numbers(25000)", coordinatordb.WithReadOnly())
	if err != nil {
		t.Fatalf("Query numbers(25000) failed: %v", err)
	}
	for i := 0; i < 10; i++ {
		if !earlyRows.Next() {
			_ = earlyRows.Close()
			t.Fatalf("expected row %d before early close", i)
		}
		var n uint64
		if err := earlyRows.Scan(&n); err != nil || n != uint64(i) {
			_ = earlyRows.Close()
			t.Fatalf("row %d mismatch: n=%d err=%v", i, n, err)
		}
	}
	if err := earlyRows.Close(); err != nil {
		t.Fatalf("early rows.Close failed: %v", err)
	}

	// Immediately follow up with another query on the same client (keep-alive must stay clean).
	afterVal, err := coordinatordb.QueryOne[int64](ctx, client, "SELECT 4242", coordinatordb.WithReadOnly())
	if err != nil || afterVal != 4242 {
		t.Fatalf("query immediately after early close failed: val=%d err=%v", afterVal, err)
	}
}

func TestLive_Scenario5_TxRetriesOnRealMVCCConflict(t *testing.T) {
	srv := getLiveServer(t)
	ctx := context.Background()

	client, err := coordinatordb.Open(&coordinatordb.Options{Addr: srv.httpURL})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer client.Close()

	tbl := uniqueTable("go_mvcc_conflict")
	defer func() { _ = client.Exec(ctx, "DROP TABLE IF EXISTS "+tbl) }()

	if err := client.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (id UInt64, balance Int64) ORDER BY id", tbl)); err != nil {
		t.Fatalf("CREATE TABLE failed: %v", err)
	}
	if err := client.Exec(ctx, fmt.Sprintf("INSERT INTO %s VALUES (1, 100)", tbl)); err != nil {
		t.Fatalf("INSERT seed failed: %v", err)
	}

	// Trigger a real live CoordinatorDB MVCC TRANSACTION_CONFLICT (1110, HTTP 409) on attempt 1
	// by committing a concurrent UPDATE to the same row before tx.Commit(), then verify
	// WithTxRetries automatically retries from BEGIN and commits cleanly on attempt 2.
	var attempts atomic.Int32
	err = client.Tx(ctx, func(tx *coordinatordb.Tx) error {
		n := attempts.Add(1)
		bal, err := coordinatordb.QueryOne[int64](ctx, tx, fmt.Sprintf("SELECT balance FROM %s WHERE id = 1", tbl))
		if err != nil {
			return err
		}
		if n == 1 {
			// Concurrent writer updates and commits row 1 while tx holds its older snapshot.
			if err := client.Exec(ctx, fmt.Sprintf("UPDATE %s SET balance = 200 WHERE id = 1", tbl)); err != nil {
				return fmt.Errorf("concurrent update failed: %w", err)
			}
		}
		return tx.Exec(fmt.Sprintf("UPDATE %s SET balance = ? WHERE id = 1", tbl), bal+50)
	}, coordinatordb.WithTxRetries(3), coordinatordb.WithTxRetryBackoff(10*time.Millisecond, 50*time.Millisecond))
	if err != nil {
		t.Fatalf("Tx with WithTxRetries failed on real MVCC conflict: %v", err)
	}
	if attempts.Load() != 2 {
		t.Fatalf("expected exactly 2 attempts (1 conflict + 1 retry), got %d", attempts.Load())
	}

	finalBal, err := coordinatordb.QueryOne[int64](ctx, client, fmt.Sprintf("SELECT balance FROM %s WHERE id = 1", tbl), coordinatordb.WithReadOnly())
	if err != nil || finalBal != 250 {
		t.Fatalf("expected final balance=250 (200 + 50 after retry), got %d (err=%v)", finalBal, err)
	}
}
