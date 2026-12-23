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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coordinatordb/coordinatordb-go"
)

func TestLive_Scenario1_PingAndMultiNodeFailover(t *testing.T) {
	srv := getLiveServer(t)
	ctx := context.Background()

	client, err := coordinatordb.NewClient(&coordinatordb.Options{Addr: srv.httpURL})
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	defer client.Close()

	res, err := client.Ping(ctx)
	if err != nil {
		t.Fatalf("Ping failed: %v", err)
	}
	if !res.OK || res.Message != "Ok." || res.Latency <= 0 || res.Endpoint != srv.httpURL {
		t.Fatalf("unexpected PingResult: %+v (want OK=true, Message=\"Ok.\", Latency>0, Endpoint=%q)", res, srv.httpURL)
	}

	deadPort, err := freeTCPPort()
	if err != nil {
		t.Fatalf("freeTCPPort failed: %v", err)
	}
	deadURL := fmt.Sprintf("http://127.0.0.1:%d", deadPort)

	failoverClient, err := coordinatordb.NewClient(&coordinatordb.Options{
		Addrs: []string{deadURL, srv.httpURL},
	})
	if err != nil {
		t.Fatalf("NewClient failoverClient failed: %v", err)
	}
	defer failoverClient.Close()

	fPing, err := failoverClient.Ping(ctx)
	if err != nil {
		t.Fatalf("failover Ping failed: %v", err)
	}
	if !fPing.OK || fPing.Message != "Ok." || fPing.Latency <= 0 || fPing.Endpoint != srv.httpURL {
		t.Fatalf("unexpected failover PingResult: %+v (want Endpoint=%q, Latency>0)", fPing, srv.httpURL)
	}

	tbl := uniqueTable("go_failover")
	defer func() { _, _ = failoverClient.Exec(ctx, "DROP TABLE IF EXISTS "+tbl) }()

	if _, err := failoverClient.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (id UInt64, v String) ORDER BY id", tbl)); err != nil {
		t.Fatalf("failover Exec CREATE TABLE failed: %v", err)
	}
	if _, err := failoverClient.Exec(ctx, fmt.Sprintf("INSERT INTO %s VALUES (?, ?)", tbl), coordinatordb.WithArgs(1, "survived")); err != nil {
		t.Fatalf("failover Exec INSERT failed: %v", err)
	}
	got, err := queryOneHelper[string](ctx, failoverClient, fmt.Sprintf("SELECT v FROM %s WHERE id = 1", tbl), coordinatordb.WithReadOnly())
	if err != nil || got != "survived" {
		t.Fatalf("failover Query failed: got=%q err=%v", got, err)
	}

	directWriteClient, err := coordinatordb.NewClient(&coordinatordb.Options{
		Addrs: []string{deadURL, srv.httpURL},
	})
	if err != nil {
		t.Fatalf("NewClient directWriteClient failed: %v", err)
	}
	defer directWriteClient.Close()
	if _, err := directWriteClient.Exec(ctx, fmt.Sprintf("INSERT INTO %s VALUES (?, ?)", tbl), coordinatordb.WithArgs(2, "direct")); err != nil {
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

	good, err := coordinatordb.NewClient(&coordinatordb.Options{
		Addr: authSrv.httpURL,
		Auth: coordinatordb.Auth{Username: "tester", Password: password},
	})
	if err != nil {
		t.Fatalf("NewClient good failed: %v", err)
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
	if _, err := good.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (id UInt64, name String) ORDER BY id", tbl)); err != nil {
		t.Fatalf("valid auth Exec CREATE TABLE failed: %v", err)
	}
	if _, err := good.Exec(ctx, fmt.Sprintf("INSERT INTO %s VALUES (1, 'seed')", tbl)); err != nil {
		t.Fatalf("valid auth Exec INSERT failed: %v", err)
	}
	gotName, err := queryOneHelper[string](ctx, good, fmt.Sprintf("SELECT name FROM %s WHERE id = 1", tbl), coordinatordb.WithReadOnly())
	if err != nil || gotName != "seed" {
		t.Fatalf("valid auth Query failed: name=%q err=%v", gotName, err)
	}

	// Wrong password -> *AuthenticationError + *Error{Code: 5008, HTTPStatus: 401}
	bad, err := coordinatordb.NewClient(&coordinatordb.Options{
		Addr: authSrv.httpURL,
		Auth: coordinatordb.Auth{Username: "tester", Password: "wrong-password"},
	})
	if err != nil {
		t.Fatalf("NewClient bad failed: %v", err)
	}
	defer bad.Close()

	for _, tc := range []struct {
		name string
		fn   func() error
	}{
		{"Ping", func() error { _, e := bad.Ping(ctx); return e }},
		{"Query", func() error { _, e := queryOneHelper[int64](ctx, bad, "SELECT 1"); return e }},
		{"Exec", func() error { _, e := bad.Exec(ctx, "SELECT 1"); return e }},
	} {
		err := tc.fn()
		var authErr *coordinatordb.AuthenticationError
		var cdbErr *coordinatordb.Error
		if !errors.As(err, &authErr) || !errors.As(err, &cdbErr) || cdbErr.Code != coordinatordb.ErrCodeAuthenticationFailed || cdbErr.HTTPStatus != 401 {
			t.Fatalf("bad auth %s: expected *AuthenticationError{Code:5008, HTTPStatus:401}, got %T:%v", tc.name, err, err)
		}
	}

	// Missing credentials -> *AuthenticationError + *Error{Code: 5007, HTTPStatus: 401}
	anon, err := coordinatordb.NewClient(&coordinatordb.Options{Addr: authSrv.httpURL})
	if err != nil {
		t.Fatalf("NewClient anon failed: %v", err)
	}
	defer anon.Close()

	for _, tc := range []struct {
		name string
		fn   func() error
	}{
		{"Query", func() error { _, e := queryOneHelper[int64](ctx, anon, "SELECT 1"); return e }},
		{"Exec", func() error { _, e := anon.Exec(ctx, "SELECT 1"); return e }},
	} {
		err := tc.fn()
		var authErr *coordinatordb.AuthenticationError
		var cdbErr *coordinatordb.Error
		if !errors.As(err, &authErr) || !errors.As(err, &cdbErr) || cdbErr.Code != coordinatordb.ErrCodeAuthenticationRequired || cdbErr.HTTPStatus != 401 {
			t.Fatalf("missing auth %s: expected *AuthenticationError{Code:5007, HTTPStatus:401}, got %T:%v", tc.name, err, err)
		}
	}

	// ReadOnly scoped clone allows SELECT (GET) and rejects ALL mutating operations with *PermissionError(1017)
	roClient := good.WithReadOnly()
	defer roClient.Close()

	if cnt, err := queryOneHelper[uint64](ctx, roClient, fmt.Sprintf("SELECT count() FROM %s", tbl)); err != nil || cnt != 1 {
		t.Fatalf("ReadOnly SELECT failed: cnt=%d err=%v", cnt, err)
	}

	roChecks := []struct {
		name string
		fn   func() error
	}{
		{"CREATE TABLE", func() error {
			_, e := roClient.Exec(ctx, "CREATE TABLE ro_blocked (id UInt64) ORDER BY id")
			return e
		}},
		{"INSERT", func() error {
			_, e := roClient.Exec(ctx, fmt.Sprintf("INSERT INTO %s VALUES (2, 'bad')", tbl))
			return e
		}},
		{"DROP TABLE", func() error { _, e := roClient.Exec(ctx, "DROP TABLE "+coordinatordb.QuoteIdentifier(tbl)); return e }},
		{"Batch", func() error {
			_, e := roClient.Batch(ctx, tbl, coordinatordb.WithBatchColumns("id", "name"))
			return e
		}},
		{"Insert", func() error {
			_, e := roClient.Insert(ctx, tbl, strings.NewReader("{\"id\":3,\"name\":\"bad\"}\n"), coordinatordb.WithInsertFormat(coordinatordb.FormatJSONLines))
			return e
		}},
		{"INSERT RETURNING via Exec", func() error {
			_, e := roClient.Exec(ctx, fmt.Sprintf("INSERT INTO %s VALUES (4, 'bad') RETURNING id", tbl))
			return e
		}},
		{"INSERT RETURNING via Query", func() error {
			res, e := roClient.Query(ctx, fmt.Sprintf("INSERT INTO %s VALUES (5, 'bad') RETURNING id", tbl))
			if res != nil {
				_ = res.Close()
			}
			return e
		}},
	}
	for _, tc := range roChecks {
		err := tc.fn()
		if !errors.Is(err, coordinatordb.ErrCodeReadOnly) || !coordinatordb.IsPermissionError(err) {
			t.Fatalf("ReadOnly %s: expected *PermissionError(ErrCodeReadOnly 1017), got %T:%v", tc.name, err, err)
		}
	}

	if cnt, err := queryOneHelper[uint64](ctx, good, fmt.Sprintf("SELECT count() FROM %s", tbl)); err != nil || cnt != 1 {
		t.Fatalf("ReadOnly checks mutated table! expected count=1, got %d (err=%v)", cnt, err)
	}

	if err := roClient.Transaction(ctx, func(tx *coordinatordb.Tx) error {
		_, err := tx.Exec(ctx, fmt.Sprintf("INSERT INTO %s VALUES (?, ?)", tbl), coordinatordb.WithArgs(10, "via_rw_tx"))
		return err
	}, coordinatordb.WithTxReadWrite()); err != nil {
		t.Fatalf("WithTxReadWrite on ReadOnly client failed: %v", err)
	}
	if cnt, err := queryOneHelper[uint64](ctx, good, fmt.Sprintf("SELECT count() FROM %s", tbl)); err != nil || cnt != 2 {
		t.Fatalf("expected count=2 after WithTxReadWrite, got %d (err=%v)", cnt, err)
	}
}

func TestLive_Scenario3_FullDataTypesAndDate32RoundTrip(t *testing.T) {
	srv := getLiveServer(t)
	ctx := context.Background()

	client, err := coordinatordb.NewClient(&coordinatordb.Options{Addr: srv.httpURL})
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	defer client.Close()

	tbl := uniqueTable("go_full_types")
	defer func() { _, _ = client.Exec(ctx, "DROP TABLE IF EXISTS "+tbl) }()

	_, err = client.Exec(ctx, fmt.Sprintf(`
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

	_, err = client.Exec(ctx, fmt.Sprintf(`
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

	_, err = client.Exec(ctx, fmt.Sprintf(`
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

	_, err = client.Exec(ctx, fmt.Sprintf(`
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

	rows, err := queryAllHelper[CompleteRow](ctx, client, fmt.Sprintf("SELECT * FROM %s ORDER BY id", tbl), coordinatordb.WithReadOnly())
	if err != nil {
		t.Fatalf("All[CompleteRow] failed: %v", err)
	}
	if len(rows) != 3 {
		t.Fatalf("expected 3 rows, got %d", len(rows))
	}

	r1 := rows[0]
	if r1.I8 != -128 || r1.I16 != -32768 || r1.I32 != -2147483648 || r1.I64 != math.MinInt64 ||
		r1.U8 != 255 || r1.U16 != 65535 || r1.U32 != 4294967295 || r1.U64 != math.MaxUint64 ||
		r1.I128.String() != i128Min.String() || r1.U128.String() != u128Max.String() ||
		r1.I256.String() != i256Neg.String() || r1.U256.String() != u256Max.String() ||
		r1.F32 != 3.5 || !math.IsNaN(r1.F64) ||
		r1.Dec12.String() != "12345.67" || r1.Dec38.String() != "12345678901234567890123456.1234567891" ||
		!r1.B || r1.S != trickyStr || !r1.NS.Valid || r1.NS.V != `\N` ||
		!bytes.Equal(r1.FS, []byte{'A', 'B', 'C', 'D', 0, 0, 0, 0}) ||
		r1.D.String() != "2026-12-20" || r1.D32.String() != "1950-05-15" ||
		r1.TM != "12:34:56" || r1.TM64 != "-01:02:03.123456" ||
		!r1.DT64.Equal(time.Date(1950, time.May, 15, 10, 20, 30, 123456000, time.UTC)) ||
		r1.U != uid || r1.IP4 != ip4 || r1.IP6 != ip6 || r1.EN != "active" ||
		r1.MP["k,1"] != 10 || r1.MP["it's"] != -20 ||
		r1.Tup.Label != "hello, 'world'\\!" || r1.Tup.Score != 42 ||
		r1.JS["env"] != "prod" || r1.JS["n"] != float64(7) {
		t.Fatalf("row1 mismatch: %+v", r1)
	}
	for i := range trickyArr {
		if r1.Arr[i] != trickyArr[i] {
			t.Fatalf("row1 Array(String)[%d] = %q, want %q", i, r1.Arr[i], trickyArr[i])
		}
	}

	r2 := rows[1]
	if !math.IsInf(float64(r2.F32), 1) || !math.IsInf(r2.F64, 1) ||
		r2.S != "" || !r2.NS.Valid || r2.NS.V != "" ||
		string(r2.FS) != "12345678" || r2.D32.String() != "2200-01-01" ||
		!r2.DT64.Equal(time.Date(2200, time.January, 1, 0, 0, 0, 0, time.UTC)) ||
		len(r2.Arr) != 0 || len(r2.MP) != 0 || r2.EN != "paused" || r2.TM != "100:00:00" || r2.TM64 != "23:59:59.999999" {
		t.Fatalf("row2 mismatch: %+v", r2)
	}

	r3 := rows[2]
	if !math.IsInf(float64(r3.F32), -1) || !math.IsInf(r3.F64, -1) ||
		r3.S != `\N` || r3.NS.Valid ||
		r3.D.String() != "2149-06-06" || r3.D32.String() != "1969-12-31" ||
		!r3.DT64.Equal(time.Date(1950, time.May, 15, 10, 20, 30, 0, time.UTC)) {
		t.Fatalf("row3 mismatch: %+v", r3)
	}

	for _, want := range []coordinatordb.Date{
		coordinatordb.NewDate(1950, time.May, 15),
		coordinatordb.NewDate(2200, time.January, 1),
	} {
		gotArg, err := queryOneHelper[coordinatordb.Date](ctx, client, "SELECT ?", coordinatordb.WithArgs(want), coordinatordb.WithReadOnly())
		if err != nil || gotArg != want {
			t.Fatalf("WithArgs Date32(%s) = %s (err=%v)", want, gotArg, err)
		}
		gotParam, err := queryOneHelper[coordinatordb.Date](ctx, client, "SELECT {d:Date32}", coordinatordb.WithParam("d", want), coordinatordb.WithReadOnly())
		if err != nil || gotParam != want {
			t.Fatalf("WithParam {d:Date32}(%s) = %s (err=%v)", want, gotParam, err)
		}
	}
}

func TestLive_Scenario4_ParamsBatchFormatsAndEarlyClose(t *testing.T) {
	srv := getLiveServer(t)
	ctx := context.Background()

	client, err := coordinatordb.NewClient(&coordinatordb.Options{Addr: srv.httpURL})
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	defer client.Close()

	nullTyped, err := queryOneHelper[coordinatordb.Null[string]](ctx, client,
		"SELECT {s:Nullable(String)}",
		coordinatordb.WithParam("s", nil),
		coordinatordb.WithReadOnly(),
	)
	if err != nil || nullTyped.Valid {
		t.Fatalf("typed Nullable(String) nil param expected NULL, got %+v err=%v", nullTyped, err)
	}

	untypedSlashN, err := queryOneHelper[string](ctx, client,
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
	pr, err := queryOneHelper[PosRes](ctx, client, posSQL, coordinatordb.WithArgs("bound-a", int64(99)), coordinatordb.WithReadOnly())
	if err != nil || pr.Q1 != "?" || pr.Q2 != "dollar ? quote" || pr.Q3 != "tagged ? quote" || pr.A != "bound-a" || pr.B != 99 {
		t.Fatalf("positional '?' edge case mismatch: %+v err=%v", pr, err)
	}

	batchTbl := uniqueTable("go_batch5k")
	defer func() { _, _ = client.Exec(ctx, "DROP TABLE IF EXISTS "+batchTbl) }()

	if _, err := client.Exec(ctx, fmt.Sprintf(`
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

	valBatch, err := client.Batch(ctx, batchTbl, coordinatordb.WithBatchColumns("id", "label", "tags", "attrs"))
	if err != nil {
		t.Fatalf("Batch Values failed: %v", err)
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
	if _, err := valBatch.Send(); err != nil {
		t.Fatalf("valBatch.Send failed: %v", err)
	}
	if valBatch.RowsSent() != rowsPerFormat {
		t.Fatalf("expected %d Values rows sent, got %d", rowsPerFormat, valBatch.RowsSent())
	}

	tsvBatch, err := client.Batch(ctx,
		batchTbl,
		coordinatordb.WithBatchColumns("id", "label", "tags", "attrs"),
		coordinatordb.WithBatchFormat(coordinatordb.FormatTSV),
	)
	if err != nil {
		t.Fatalf("Batch TSV failed: %v", err)
	}
	defer tsvBatch.Abort()
	for i := uint64(rowsPerFormat + 1); i <= 2*rowsPerFormat; i++ {
		var lbl any = fmt.Sprintf("tsv\trow'%d\\n", i)
		if i%10 == 0 {
			lbl = []byte(nil)
		}
		if err := tsvBatch.Append(i, lbl, []string{"x,y", "it's", "back\\slash"}, map[string]int64{"m": int64(i)}); err != nil {
			t.Fatalf("tsvBatch.Append %d failed: %v", i, err)
		}
	}
	if _, err := tsvBatch.Send(); err != nil {
		t.Fatalf("tsvBatch.Send failed: %v", err)
	}
	if tsvBatch.RowsSent() != rowsPerFormat {
		t.Fatalf("expected %d TSV rows sent, got %d", rowsPerFormat, tsvBatch.RowsSent())
	}

	totalCnt, err := queryOneHelper[uint64](ctx, client, fmt.Sprintf("SELECT count() FROM %s", batchTbl), coordinatordb.WithReadOnly())
	if err != nil || totalCnt != 2*rowsPerFormat {
		t.Fatalf("expected %d total batch rows, got %d (err=%v)", 2*rowsPerFormat, totalCnt, err)
	}
	nullCnt, err := queryOneHelper[uint64](ctx, client, fmt.Sprintf("SELECT count() FROM %s WHERE label IS NULL", batchTbl), coordinatordb.WithReadOnly())
	if err != nil || nullCnt != 1000 {
		t.Fatalf("expected 1000 NULL label rows across Values+TSV batches, got %d (err=%v)", nullCnt, err)
	}

	type BatchRow struct {
		ID    uint64                     `cdb:"id"`
		Label coordinatordb.Null[string] `cdb:"label"`
		Tags  []string                   `cdb:"tags"`
		Attrs map[string]int64           `cdb:"attrs"`
	}
	sampleTSV, err := queryOneHelper[BatchRow](ctx, client,
		fmt.Sprintf("SELECT * FROM %s WHERE id = %d", batchTbl, rowsPerFormat+1),
		coordinatordb.WithReadOnly(),
	)
	if err != nil || !sampleTSV.Label.Valid || sampleTSV.Label.V != fmt.Sprintf("tsv\trow'%d\\n", rowsPerFormat+1) ||
		len(sampleTSV.Tags) != 3 || sampleTSV.Tags[1] != "it's" || sampleTSV.Tags[2] != "back\\slash" ||
		sampleTSV.Attrs["m"] != int64(rowsPerFormat+1) {
		t.Fatalf("TSV sample row mismatch: %+v err=%v", sampleTSV, err)
	}

	// Export & Insert round-trip across all 6 formats.
	srcTbl := uniqueTable("go_fmt_src")
	defer func() { _, _ = client.Exec(ctx, "DROP TABLE IF EXISTS "+srcTbl) }()
	if _, err := client.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (id UInt64, name String, score Float64) ORDER BY id", srcTbl)); err != nil {
		t.Fatalf("CREATE TABLE srcTbl failed: %v", err)
	}
	if _, err := client.Exec(ctx, fmt.Sprintf("INSERT INTO %s VALUES (1, 'Alice', 98.5), (2, 'Bob', 87.25), (3, 'Carol', 91.0)", srcTbl)); err != nil {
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
			defer func() { _, _ = client.Exec(ctx, "DROP TABLE IF EXISTS "+dstTbl) }()
			if _, err := client.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (id UInt64, name String, score Float64) ORDER BY id", dstTbl)); err != nil {
				t.Fatalf("CREATE TABLE %s failed: %v", dstTbl, err)
			}

			exp, err := client.Export(ctx, fmt.Sprintf("SELECT id, name, score FROM %s ORDER BY id", srcTbl), fmtName, coordinatordb.WithReadOnly())
			if err != nil {
				t.Fatalf("Export(%s) failed: %v", fmtName, err)
			}
			raw, err := exp.Bytes()
			if err != nil || len(raw) == 0 {
				t.Fatalf("Export(%s).Bytes failed: len=%d err=%v", fmtName, len(raw), err)
			}
			if _, err := client.Insert(ctx, dstTbl, raw, coordinatordb.WithInsertFormat(fmtName)); err != nil {
				t.Fatalf("Insert(%s) failed: %v", fmtName, err)
			}

			got, err := queryAllHelper[Player](ctx, client, fmt.Sprintf("SELECT id, name, score FROM %s ORDER BY id", dstTbl), coordinatordb.WithReadOnly())
			if err != nil {
				t.Fatalf("All[Player](%s) failed: %v", fmtName, err)
			}
			if len(got) != 3 || got[0] != (Player{1, "Alice", 98.5}) || got[1] != (Player{2, "Bob", 87.25}) || got[2] != (Player{3, "Carol", 91.0}) {
				t.Fatalf("format %s round-trip mismatch: %+v", fmtName, got)
			}
		})
	}

	// Streaming >= 20,000 rows with early Close followed immediately by another query.
	earlyRes, err := client.Query(ctx, "SELECT number FROM numbers(25000)", coordinatordb.WithReadOnly())
	if err != nil {
		t.Fatalf("Query numbers(25000) failed: %v", err)
	}
	for i := 0; i < 10; i++ {
		if !earlyRes.Next() {
			_ = earlyRes.Close()
			t.Fatalf("expected row %d before early close", i)
		}
		var n uint64
		if err := earlyRes.Scan(&n); err != nil || n != uint64(i) {
			_ = earlyRes.Close()
			t.Fatalf("row %d mismatch: n=%d err=%v", i, n, err)
		}
	}
	if err := earlyRes.Close(); err != nil {
		t.Fatalf("early res.Close failed: %v", err)
	}

	afterVal, err := queryOneHelper[int64](ctx, client, "SELECT 4242", coordinatordb.WithReadOnly())
	if err != nil || afterVal != 4242 {
		t.Fatalf("query immediately after early close failed: val=%d err=%v", afterVal, err)
	}
}

func TestLive_Scenario5_TxRetriesOnRealMVCCConflict(t *testing.T) {
	srv := getLiveServer(t)
	ctx := context.Background()

	client, err := coordinatordb.NewClient(&coordinatordb.Options{Addr: srv.httpURL})
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	defer client.Close()

	tbl := uniqueTable("go_mvcc_conflict")
	defer func() { _, _ = client.Exec(ctx, "DROP TABLE IF EXISTS "+tbl) }()

	if _, err := client.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (id UInt64, balance Int64) ORDER BY id", tbl)); err != nil {
		t.Fatalf("CREATE TABLE failed: %v", err)
	}
	if _, err := client.Exec(ctx, fmt.Sprintf("INSERT INTO %s VALUES (1, 100)", tbl)); err != nil {
		t.Fatalf("INSERT seed failed: %v", err)
	}

	var attempts atomic.Int32
	err = client.Transaction(ctx, func(tx *coordinatordb.Tx) error {
		n := attempts.Add(1)
		bal, err := queryOneHelper[int64](ctx, tx, fmt.Sprintf("SELECT balance FROM %s WHERE id = 1", tbl))
		if err != nil {
			return err
		}
		if n == 1 {
			if _, err := client.Exec(ctx, fmt.Sprintf("UPDATE %s SET balance = 200 WHERE id = 1", tbl)); err != nil {
				return fmt.Errorf("concurrent update failed: %w", err)
			}
		}
		_, err = tx.Exec(ctx, fmt.Sprintf("UPDATE %s SET balance = ? WHERE id = 1", tbl), coordinatordb.WithArgs(bal+50))
		return err
	}, coordinatordb.WithTxRetries(3), coordinatordb.WithTxRetryBackoff(10*time.Millisecond, 50*time.Millisecond))
	if err != nil {
		t.Fatalf("Transaction with WithTxRetries failed on real MVCC conflict: %v", err)
	}
	if attempts.Load() != 2 {
		t.Fatalf("expected exactly 2 attempts (1 conflict + 1 retry), got %d", attempts.Load())
	}

	finalBal, err := queryOneHelper[int64](ctx, client, fmt.Sprintf("SELECT balance FROM %s WHERE id = 1", tbl), coordinatordb.WithReadOnly())
	if err != nil || finalBal != 250 {
		t.Fatalf("expected final balance=250 (200 + 50 after retry), got %d (err=%v)", finalBal, err)
	}
}

func TestLive_Scenario6_SettingsCompressionQueryIDAndGenericHelpers(t *testing.T) {
	srv := getLiveServer(t)
	ctx := context.Background()

	var hookMu sync.Mutex
	var seenBeforeQIDs, seenAfterQIDs []string

	client, err := coordinatordb.NewClient(&coordinatordb.Options{
		Addr:        srv.httpURL,
		Compression: true,
		Hooks: []coordinatordb.Hooks{{
			OnBeforeRequest: func(_ context.Context, ev coordinatordb.BeforeRequestEvent) {
				if ev.QueryID != "" {
					hookMu.Lock()
					seenBeforeQIDs = append(seenBeforeQIDs, ev.QueryID)
					hookMu.Unlock()
				}
			},
			OnAfterResponse: func(_ context.Context, ev coordinatordb.AfterResponseEvent) {
				if ev.QueryID != "" {
					hookMu.Lock()
					seenAfterQIDs = append(seenAfterQIDs, ev.QueryID)
					hookMu.Unlock()
				}
			},
		}},
	})
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	defer client.Close()

	tbl := uniqueTable("go_v2_features")
	defer func() { _, _ = client.Exec(ctx, "DROP TABLE IF EXISTS "+tbl) }()

	// 1. Exec with WithQueryID + Options.Compression=true against uncompressed CoordinatorDB server.
	execRes, err := client.Exec(ctx,
		fmt.Sprintf("CREATE TABLE %s (id UInt64, tag String, score Float64) ORDER BY id", tbl),
		coordinatordb.WithQueryID("live-ddl-1"),
	)
	if err != nil {
		t.Fatalf("CREATE TABLE failed: %v", err)
	}
	if execRes.QueryID != "live-ddl-1" || execRes.Meta().QueryID != "live-ddl-1" {
		t.Fatalf("unexpected ExecResult QueryID: %q", execRes.QueryID)
	}

	// 2. Scoped WithSetting (async_insert + wait_for_async_insert) + WithQueryID + WithCompression.
	asyncClient := client.
		WithSetting("async_insert", true).
		WithSettings(map[string]any{
			"wait_for_async_insert":        true,
			"async_insert_busy_timeout_ms": 50,
		}).
		WithCompression().
		WithQueryID("live-async-2")
	defer asyncClient.Close()

	type Metric struct {
		ID    uint64  `cdb:"id"`
		Tag   string  `cdb:"tag"`
		Score float64 `cdb:"score"`
	}

	insRes, err := asyncClient.Insert(ctx, tbl, []Metric{
		{ID: 1, Tag: "alpha", Score: 10.5},
		{ID: 2, Tag: "beta", Score: 20.25},
	})
	if err != nil {
		t.Fatalf("async Insert failed: %v", err)
	}
	if insRes.RowsSent != 2 || insRes.QueryID != "live-async-2" {
		t.Fatalf("unexpected InsertResult: %+v", insRes)
	}

	// Per-request Batch settings + QueryID override.
	batch, err := client.Batch(ctx, tbl,
		coordinatordb.WithBatchColumns("id", "tag", "score"),
		coordinatordb.WithBatchSetting("async_insert", true),
		coordinatordb.WithBatchSetting("wait_for_async_insert", true),
		coordinatordb.WithBatchQueryID("live-batch-3"),
	)
	if err != nil {
		t.Fatalf("Batch failed: %v", err)
	}
	defer batch.Abort()
	if err := batch.Append(uint64(3), "gamma", 30.75); err != nil {
		t.Fatalf("batch.Append failed: %v", err)
	}
	bRes, err := batch.Send()
	if err != nil {
		t.Fatalf("batch.Send failed: %v", err)
	}
	if bRes.RowsSent != 1 || bRes.QueryID != "live-batch-3" {
		t.Fatalf("unexpected Batch InsertResult: %+v", bRes)
	}

	// 3. Direct generic one-liners (QueryAll, QueryOne, QueryFirst, QueryScalar, QueryColumn) on Client.
	all, err := coordinatordb.QueryAll[Metric](ctx, asyncClient,
		fmt.Sprintf("SELECT id, tag, score FROM %s ORDER BY id", tbl),
		coordinatordb.WithReadOnly(),
		coordinatordb.WithQueryID("live-query-4"),
	)
	if err != nil {
		t.Fatalf("QueryAll failed: %v", err)
	}
	if len(all) != 3 || all[0] != (Metric{1, "alpha", 10.5}) || all[2] != (Metric{3, "gamma", 30.75}) {
		t.Fatalf("unexpected QueryAll rows: %+v", all)
	}

	one, err := coordinatordb.QueryOne[Metric](ctx, client,
		fmt.Sprintf("SELECT id, tag, score FROM %s WHERE id = ?", tbl),
		coordinatordb.WithArgs(2),
		coordinatordb.WithReadOnly(),
	)
	if err != nil || one != (Metric{2, "beta", 20.25}) {
		t.Fatalf("QueryOne mismatch: %+v err=%v", one, err)
	}

	first, ok, err := coordinatordb.QueryFirst[Metric](ctx, client,
		fmt.Sprintf("SELECT id, tag, score FROM %s ORDER BY id", tbl),
		coordinatordb.WithReadOnly(),
	)
	if err != nil || !ok || first.ID != 1 {
		t.Fatalf("QueryFirst mismatch: %+v ok=%v err=%v", first, ok, err)
	}

	_, ok, err = coordinatordb.QueryFirst[Metric](ctx, client,
		fmt.Sprintf("SELECT id, tag, score FROM %s WHERE id = 9999", tbl),
		coordinatordb.WithReadOnly(),
	)
	if err != nil || ok {
		t.Fatalf("QueryFirst(empty) mismatch: ok=%v err=%v", ok, err)
	}

	cnt, err := coordinatordb.QueryScalar[uint64](ctx, client,
		fmt.Sprintf("SELECT count() FROM %s", tbl),
		coordinatordb.WithReadOnly(),
	)
	if err != nil || cnt != 3 {
		t.Fatalf("QueryScalar mismatch: cnt=%d err=%v", cnt, err)
	}

	tags, err := coordinatordb.QueryColumn[string](ctx, client,
		fmt.Sprintf("SELECT id, tag FROM %s ORDER BY id", tbl),
		"tag",
		coordinatordb.WithReadOnly(),
	)
	if err != nil || len(tags) != 3 || tags[0] != "alpha" || tags[1] != "beta" || tags[2] != "gamma" {
		t.Fatalf("QueryColumn mismatch: %v err=%v", tags, err)
	}

	// 4. Scoped client with settings inherited into Session & Tx, verifying session_close=1 succeeds cleanly!
	err = asyncClient.Session(ctx, func(s *coordinatordb.Session) error {
		sessCnt, err := coordinatordb.QueryScalar[uint64](ctx, s, fmt.Sprintf("SELECT count() FROM %s", tbl))
		if err != nil || sessCnt != 3 {
			return fmt.Errorf("session QueryScalar: cnt=%d err=%w", sessCnt, err)
		}
		return s.Transaction(ctx, func(tx *coordinatordb.Tx) error {
			if _, err := tx.Exec(ctx, fmt.Sprintf("INSERT INTO %s VALUES (?, ?, ?)", tbl),
				coordinatordb.WithArgs(uint64(4), "delta", 40.0),
			); err != nil {
				return err
			}
			txRows, err := coordinatordb.QueryAll[Metric](ctx, tx, fmt.Sprintf("SELECT id, tag, score FROM %s ORDER BY id", tbl))
			if err != nil || len(txRows) != 4 || txRows[3].Tag != "delta" {
				return fmt.Errorf("tx QueryAll: %+v err=%w", txRows, err)
			}
			return nil
		})
	})
	if err != nil {
		t.Fatalf("Session/Tx with settings & compression failed: %v", err)
	}

	// 5. Verify QueryID was observed by hooks.
	hookMu.Lock()
	defer hookMu.Unlock()
	if len(seenBeforeQIDs) < 4 || len(seenAfterQIDs) < 4 {
		t.Fatalf("expected >=4 hook events with QueryID, got before=%v after=%v", seenBeforeQIDs, seenAfterQIDs)
	}
}

func TestLive_Scenario8_SQLBuilderAndSafeFragments(t *testing.T) {
	srv := getLiveServer(t)
	ctx := context.Background()

	client, err := coordinatordb.NewClient(&coordinatordb.Options{Addr: srv.httpURL})
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	defer client.Close()

	// 1. Dynamic table and column names with spaces and quotes via SQLIdent.
	rawTable := uniqueTable("go sql") + ` "quoted"`
	rawColID := "row id"
	rawColLabel := `user "label"`
	rawColScore := "score val"

	tblIdent, err := coordinatordb.SQLIdent(rawTable)
	if err != nil {
		t.Fatalf("SQLIdent(table) failed: %v", err)
	}
	idCol, err := coordinatordb.SQLIdent(rawColID)
	if err != nil {
		t.Fatalf("SQLIdent(idCol) failed: %v", err)
	}
	labelCol, err := coordinatordb.SQLIdent(rawColLabel)
	if err != nil {
		t.Fatalf("SQLIdent(labelCol) failed: %v", err)
	}
	scoreCol, err := coordinatordb.SQLIdent(rawColScore)
	if err != nil {
		t.Fatalf("SQLIdent(scoreCol) failed: %v", err)
	}

	dropSQL, err := coordinatordb.SQL("DROP TABLE IF EXISTS ?", tblIdent)
	if err != nil {
		t.Fatalf("build DROP SQL failed: %v", err)
	}
	defer func() { _, _ = client.Exec(ctx, dropSQL.SQL()) }()

	createSQL, err := coordinatordb.SQL(
		"CREATE TABLE ? (? UInt64, ? String, ? Decimal(12, 2)) ORDER BY ?",
		tblIdent, idCol, labelCol, scoreCol, idCol,
	)
	if err != nil {
		t.Fatalf("build CREATE SQL failed: %v", err)
	}
	if _, err := client.Exec(ctx, createSQL.SQL()); err != nil {
		t.Fatalf("CREATE TABLE with quoted idents failed: %v\nSQL: %s", err, createSQL.SQL())
	}

	// 2. Injection payloads round-tripped safely as literal values via SQL / SQLBuilder.
	inj1 := `'; DROP TABLE ` + tblIdent.SQL() + `; --`
	inj2 := `O'Reilly \' OR 1=1 --`
	inj3 := "line1\nline2\t\"quoted\"\\end"

	for _, row := range []struct {
		id    uint64
		label string
		score coordinatordb.Decimal
	}{
		{1, inj1, coordinatordb.MustDecimal("10.50")},
		{2, inj2, coordinatordb.MustDecimal("25.75")},
		{3, inj3, coordinatordb.MustDecimal("40.00")},
	} {
		insSQL, err := coordinatordb.SQL(
			"INSERT INTO ? (?, ?, ?) VALUES (?, ?, ?)",
			tblIdent, idCol, labelCol, scoreCol,
			row.id, row.label, row.score,
		)
		if err != nil {
			t.Fatalf("build INSERT SQL failed: %v", err)
		}
		if _, err := client.Exec(ctx, insSQL.SQL()); err != nil {
			t.Fatalf("INSERT row %d failed: %v\nSQL: %s", row.id, err, insSQL.SQL())
		}
	}

	type Item struct {
		ID    uint64                `cdb:"id"`
		Label string                `cdb:"label"`
		Score coordinatordb.Decimal `cdb:"score"`
	}

	// 3. SQLWhere empty returns all rows via SQLBuilder + QueryAll[T].
	allSQL, err := coordinatordb.NewSQLBuilder().
		Write("SELECT ? AS id, ? AS label, ? AS score FROM ", idCol, labelCol, scoreCol).
		WriteIdent(rawTable).
		WriteWhere(coordinatordb.SQLEmpty()).
		Write(" ORDER BY ?", idCol).
		SQL()
	if err != nil {
		t.Fatalf("build allSQL failed: %v", err)
	}
	allRows, err := coordinatordb.QueryAll[Item](ctx, client, allSQL, coordinatordb.WithReadOnly())
	if err != nil {
		t.Fatalf("QueryAll(allSQL) failed: %v\nSQL: %s", err, allSQL)
	}
	if len(allRows) != 3 || allRows[0].Label != inj1 || allRows[1].Label != inj2 || allRows[2].Label != inj3 {
		t.Fatalf("unexpected round-trip rows: %+v", allRows)
	}

	// 4. SQLListSlice in IN (...) + populated SQLWhere with nested SQLOr + SQLAnd.
	idList, err := coordinatordb.SQLListSlice([]uint64{1, 3})
	if err != nil {
		t.Fatalf("SQLListSlice failed: %v", err)
	}
	inCond, err := coordinatordb.SQL("? IN (?)", idCol, idList)
	if err != nil {
		t.Fatalf("build inCond failed: %v", err)
	}
	orCond1, _ := coordinatordb.SQL("? = ?", labelCol, inj1)
	orCond2, _ := coordinatordb.SQL("? >= ?", scoreCol, coordinatordb.MustDecimal("30.00"))
	filterSQL, err := coordinatordb.NewSQLBuilder().
		Write("SELECT ? AS id, ? AS label, ? AS score FROM ", idCol, labelCol, scoreCol).
		WriteIdent(rawTable).
		WriteWhere(inCond, coordinatordb.SQLEmpty(), coordinatordb.SQLOr(orCond1, orCond2)).
		Write(" ORDER BY ?", idCol).
		SQL()
	if err != nil {
		t.Fatalf("build filterSQL failed: %v", err)
	}
	filtered, err := coordinatordb.QueryAll[Item](ctx, client, filterSQL, coordinatordb.WithReadOnly())
	if err != nil {
		t.Fatalf("QueryAll(filterSQL) failed: %v\nSQL: %s", err, filterSQL)
	}
	if len(filtered) != 2 || filtered[0].ID != 1 || filtered[1].ID != 3 {
		t.Fatalf("unexpected filtered rows: %+v", filtered)
	}

	// 5. SQLBuilder inside Session and Tx (verifying read-your-own-writes + injection safety).
	err = client.Session(ctx, func(s *coordinatordb.Session) error {
		return s.Transaction(ctx, func(tx *coordinatordb.Tx) error {
			txInj := `tx'; DELETE FROM ` + tblIdent.SQL() + `; --`
			txIns, err := coordinatordb.NewSQLBuilder().
				Write("INSERT INTO ").WriteIdent(rawTable).
				Write(" (?, ?, ?) VALUES (", idCol, labelCol, scoreCol).
				WriteList(uint64(4), txInj, coordinatordb.MustDecimal("99.99")).
				WriteRaw(")").
				SQL()
			if err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, txIns); err != nil {
				return fmt.Errorf("tx.Exec(%s): %w", txIns, err)
			}

			matchCond, err := coordinatordb.SQL("? = ?", labelCol, txInj)
			if err != nil {
				return err
			}
			txQuery, err := coordinatordb.NewSQLBuilder().
				Write("SELECT ? AS id, ? AS label, ? AS score FROM ", idCol, labelCol, scoreCol).
				WriteIdent(rawTable).
				WriteWhere(matchCond).
				SQL()
			if err != nil {
				return err
			}
			txRows, err := coordinatordb.QueryAll[Item](ctx, tx, txQuery)
			if err != nil {
				return fmt.Errorf("tx QueryAll(%s): %w", txQuery, err)
			}
			if len(txRows) != 1 || txRows[0].ID != 4 || txRows[0].Label != txInj || txRows[0].Score.String() != "99.99" {
				return fmt.Errorf("unexpected tx rows: %+v", txRows)
			}
			return nil
		})
	})
	if err != nil {
		t.Fatalf("Session/Tx SQLBuilder failed: %v", err)
	}

	// Verify final row count after commit (confirming none of the injection payloads dropped/deleted data).
	countSQL, err := coordinatordb.SQL("SELECT count() FROM ?", tblIdent)
	if err != nil {
		t.Fatalf("countSQL failed: %v", err)
	}
	cnt, err := coordinatordb.QueryScalar[uint64](ctx, client, countSQL.SQL(), coordinatordb.WithReadOnly())
	if err != nil || cnt != 4 {
		t.Fatalf("final count mismatch: cnt=%d err=%v", cnt, err)
	}
}
