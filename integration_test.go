package coordinatordb_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coordinatordb/coordinatordb-go"
	"github.com/coordinatordb/coordinatordb-go/stdlib"
)

type liveServer struct {
	httpURL string
	binary  string
	cmd     *exec.Cmd
	dataDir string
}

var (
	sharedLiveOnce sync.Once
	sharedLive     *liveServer
	sharedLiveErr  error
)

func getLiveServer(t *testing.T) *liveServer {
	t.Helper()
	sharedLiveOnce.Do(func() {
		sharedLive, sharedLiveErr = startOrConnectSharedServer()
	})
	if sharedLiveErr != nil {
		t.Fatalf("failed to start live CoordinatorDB server: %v", sharedLiveErr)
	}
	if sharedLive == nil {
		t.Skip("no coordinator-db binary or COORDINATORDB_HTTP_URL available")
	}
	return sharedLive
}

func TestMain(m *testing.M) {
	code := m.Run()
	if sharedLive != nil && sharedLive.cmd != nil {
		stopLiveServer(sharedLive)
	}
	os.Exit(code)
}

func startOrConnectSharedServer() (*liveServer, error) {
	if ext := strings.TrimSpace(os.Getenv("COORDINATORDB_HTTP_URL")); ext != "" {
		if err := waitForHTTPPing(ext, 10*time.Second); err != nil {
			return nil, err
		}
		return &liveServer{httpURL: strings.TrimRight(ext, "/")}, nil
	}

	bin := resolveCoordinatorBinary()
	if bin == "" {
		return nil, nil
	}
	return spawnEphemeralServer(bin, "")
}

func resolveCoordinatorBinary() string {
	candidates := []string{
		strings.TrimSpace(os.Getenv("COORDINATORDB_BINARY")),
		filepath.Join("..", "database", "target", "release", "coordinator-db"),
		filepath.Join("..", "database", "target", "debug", "coordinator-db"),
	}
	for _, c := range candidates {
		if c == "" {
			continue
		}
		abs, err := filepath.Abs(c)
		if err != nil {
			continue
		}
		if info, err := os.Stat(abs); err == nil && !info.IsDir() && info.Mode()&0o111 != 0 {
			return abs
		}
	}
	if pathBin, err := exec.LookPath("coordinator-db"); err == nil {
		return pathBin
	}
	return ""
}

func spawnEphemeralServer(binary string, usersXML string) (*liveServer, error) {
	tcpPort, err := freeTCPPort()
	if err != nil {
		return nil, err
	}
	httpPort, err := freeTCPPort()
	if err != nil {
		return nil, err
	}
	dir, err := os.MkdirTemp("", "cdb-go-it-*")
	if err != nil {
		return nil, err
	}

	if usersXML != "" {
		if err := os.WriteFile(filepath.Join(dir, "users.xml"), []byte(usersXML), 0o600); err != nil {
			_ = os.RemoveAll(dir)
			return nil, err
		}
	}

	cfgXML := fmt.Sprintf(`<coordinator>
  <http>
    <enabled>true</enabled>
    <host>127.0.0.1</host>
    <port>%d</port>
  </http>
</coordinator>
`, httpPort)
	cfgPath := filepath.Join(dir, "config.xml")
	if err := os.WriteFile(cfgPath, []byte(cfgXML), 0o600); err != nil {
		_ = os.RemoveAll(dir)
		return nil, err
	}

	var logBuf bytes.Buffer
	cmd := exec.Command(
		binary,
		"serve",
		"--path", dir,
		"--addr", fmt.Sprintf("127.0.0.1:%d", tcpPort),
		"--config", cfgPath,
	)
	cmd.Stdout = &logBuf
	cmd.Stderr = &logBuf
	if err := cmd.Start(); err != nil {
		_ = os.RemoveAll(dir)
		return nil, fmt.Errorf("start coordinator-db: %w", err)
	}

	httpURL := fmt.Sprintf("http://127.0.0.1:%d", httpPort)
	if err := waitForHTTPPing(httpURL, 15*time.Second); err != nil {
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
		_ = os.RemoveAll(dir)
		return nil, fmt.Errorf("server failed to start: %w\nlogs:\n%s", err, logBuf.String())
	}

	return &liveServer{
		httpURL: httpURL,
		binary:  binary,
		cmd:     cmd,
		dataDir: dir,
	}, nil
}

func stopLiveServer(s *liveServer) {
	if s == nil {
		return
	}
	if s.cmd != nil && s.cmd.Process != nil {
		_ = s.cmd.Process.Signal(os.Interrupt)
		done := make(chan error, 1)
		go func() { done <- s.cmd.Wait() }()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			_ = s.cmd.Process.Kill()
			<-done
		}
	}
	if s.dataDir != "" {
		_ = os.RemoveAll(s.dataDir)
	}
}

func freeTCPPort() (int, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer ln.Close()
	return ln.Addr().(*net.TCPAddr).Port, nil
}

func waitForHTTPPing(baseURL string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	hc := &http.Client{Timeout: time.Second}
	pingURL := strings.TrimRight(baseURL, "/") + "/ping"
	for time.Now().Before(deadline) {
		resp, err := hc.Get(pingURL)
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return nil
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	return fmt.Errorf("timeout waiting for %s", pingURL)
}

func uniqueTable(prefix string) string {
	return fmt.Sprintf("%s_%d", prefix, time.Now().UnixNano())
}

func TestLive_PingAndServerVersion(t *testing.T) {
	srv := getLiveServer(t)
	ctx := context.Background()

	client, err := coordinatordb.Open(&coordinatordb.Options{
		Addr:     srv.httpURL,
		Database: "default",
	})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer client.Close()

	pingRes, err := client.Ping(ctx)
	if err != nil {
		t.Fatalf("Ping failed: %v", err)
	}
	if !pingRes.OK || pingRes.Message != "Ok." || pingRes.Latency < 0 || pingRes.Endpoint != srv.httpURL {
		t.Fatalf("unexpected PingResult: %+v (want Endpoint=%q)", pingRes, srv.httpURL)
	}

	ver, err := client.ServerVersion(ctx)
	if err != nil {
		t.Fatalf("ServerVersion failed: %v", err)
	}
	if strings.TrimSpace(ver) == "" {
		t.Fatalf("expected non-empty server version")
	}
	t.Logf("Connected to CoordinatorDB version %s at %s", ver, srv.httpURL)

	// OpenDSN should work identically.
	dsnClient, err := coordinatordb.OpenDSN(strings.Replace(srv.httpURL, "http://", "coordinatordb://", 1) + "/default?client_name=go-live-test")
	if err != nil {
		t.Fatalf("OpenDSN failed: %v", err)
	}
	defer dsnClient.Close()
	dsnPing, err := dsnClient.Ping(ctx)
	if err != nil {
		t.Fatalf("dsnClient.Ping failed: %v", err)
	}
	if !dsnPing.OK || dsnPing.Message != "Ok." || dsnPing.Latency < 0 || dsnPing.Endpoint != srv.httpURL {
		t.Fatalf("unexpected dsnClient PingResult: %+v (want Endpoint=%q)", dsnPing, srv.httpURL)
	}
}

func TestLive_AllDataTypesRoundTrip(t *testing.T) {
	srv := getLiveServer(t)
	ctx := context.Background()

	client, err := coordinatordb.Open(&coordinatordb.Options{Addr: srv.httpURL})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer client.Close()

	tbl := uniqueTable("go_types")
	defer func() { _ = client.Exec(ctx, "DROP TABLE IF EXISTS "+tbl) }()

	err = client.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE %s (
			id UInt64,
			b Bool,
			i8 Int8,
			i16 Int16,
			i32 Int32,
			i64 Int64,
			u8 UInt8,
			u16 UInt16,
			u32 UInt32,
			u64 UInt64,
			i128 Int128,
			u256 UInt256,
			f32 Float32,
			f64 Float64,
			dec Decimal(18, 4),
			dec38 Decimal(38, 10),
			s String,
			ns Nullable(String),
			lc LowCardinality(String),
			fs FixedString(4),
			d Date,
			dt DateTime('UTC'),
			dt64 DateTime64(6, 'UTC'),
			u UUID,
			ip4 IPv4,
			arr_i Array(Int64),
			arr_s Array(String),
			vec Array(Float32),
			mp Map(String, Int64),
			js JSON
		) ORDER BY id
	`, tbl))
	if err != nil {
		t.Fatalf("CREATE TABLE failed: %v", err)
	}

	type FullRow struct {
		ID    uint64                     `cdb:"id"`
		B     bool                       `cdb:"b"`
		I8    int8                       `cdb:"i8"`
		I16   int16                      `cdb:"i16"`
		I32   int32                      `cdb:"i32"`
		I64   int64                      `cdb:"i64"`
		U8    uint8                      `cdb:"u8"`
		U16   uint16                     `cdb:"u16"`
		U32   uint32                     `cdb:"u32"`
		U64   uint64                     `cdb:"u64"`
		I128  coordinatordb.BigInt       `cdb:"i128"`
		U256  coordinatordb.BigInt       `cdb:"u256"`
		F32   float32                    `cdb:"f32"`
		F64   float64                    `cdb:"f64"`
		Dec   coordinatordb.Decimal      `cdb:"dec"`
		Dec38 coordinatordb.Decimal      `cdb:"dec38"`
		S     string                     `cdb:"s"`
		NS    coordinatordb.Null[string] `cdb:"ns"`
		LC    string                     `cdb:"lc"`
		FS    string                     `cdb:"fs"`
		D     coordinatordb.Date         `cdb:"d"`
		DT    time.Time                  `cdb:"dt"`
		DT64  time.Time                  `cdb:"dt64"`
		U     coordinatordb.UUID         `cdb:"u"`
		IP4   string                     `cdb:"ip4"`
		ArrI  []int64                    `cdb:"arr_i"`
		ArrS  []string                   `cdb:"arr_s"`
		Vec   []float32                  `cdb:"vec"`
		MP    map[string]int64           `cdb:"mp"`
		JS    string                     `cdb:"js"`
	}

	sampleUUID := coordinatordb.MustUUID("550e8400-e29b-41d4-a716-446655440000")
	i128Val, _ := coordinatordb.ParseBigInt("-170141183460469231731687303715884105727")
	u256Val, _ := coordinatordb.ParseBigInt("115792089237316195423570985008687907853269984665640564039457584007913129639935")
	dtVal := time.Date(2026, time.December, 19, 12, 34, 56, 0, time.UTC)
	dt64Val := time.Date(2026, time.December, 19, 12, 34, 56, 123456000, time.UTC)
	trickyStr := "hello\tworld\nline2 'quoted' \\N emoji: 🚀"

	row1 := FullRow{
		ID:    1,
		B:     true,
		I8:    -128,
		I16:   -32768,
		I32:   -2147483648,
		I64:   -9223372036854775808,
		U8:    255,
		U16:   65535,
		U32:   4294967295,
		U64:   math.MaxUint64,
		I128:  i128Val,
		U256:  u256Val,
		F32:   3.25,
		F64:   -123456.789012,
		Dec:   coordinatordb.MustDecimal("9876543210.1234"),
		Dec38: coordinatordb.MustDecimal("12345678901234567890123456.1234567891"),
		S:     trickyStr,
		NS:    coordinatordb.NewNull(""), // explicit empty string on Nullable(String), NOT NULL!
		LC:    "purchase",
		FS:    "ABCD",
		D:     coordinatordb.NewDate(2026, time.December, 19),
		DT:    dtVal,
		DT64:  dt64Val,
		U:     sampleUUID,
		IP4:   "192.168.1.42",
		ArrI:  []int64{-5, 0, 42},
		ArrS:  []string{"alpha", "it's", "omega"},
		Vec:   []float32{0.25, 0.5, 0.75},
		MP:    map[string]int64{"ok": 100, "err": 2},
		JS:    `{"role":"admin","tier":3}`,
	}
	row2 := FullRow{
		ID:    2,
		B:     false,
		I8:    127,
		I16:   32767,
		I32:   2147483647,
		I64:   9223372036854775807,
		U8:    0,
		U16:   0,
		U32:   0,
		U64:   0,
		I128:  coordinatordb.NewBigIntFromInt64(0),
		U256:  coordinatordb.NewBigIntFromUint64(42),
		F32:   float32(math.Inf(1)),
		F64:   math.NaN(),
		Dec:   coordinatordb.MustDecimal("-0.0001"),
		Dec38: coordinatordb.MustDecimal("-98765432109876543210987654.9876543219"),
		S:     "",
		NS:    coordinatordb.NullOf[string](), // SQL NULL
		LC:    "signup",
		FS:    "WXYZ",
		D:     coordinatordb.NewDate(2020, time.January, 1),
		DT:    dtVal,
		DT64:  dt64Val,
		U:     sampleUUID,
		IP4:   "10.0.0.1",
		ArrI:  []int64{},
		ArrS:  []string{},
		Vec:   []float32{1.0, 0.0, 0.0},
		MP:    map[string]int64{},
		JS:    `{}`,
	}

	batch, err := client.PrepareBatch(ctx, fmt.Sprintf("INSERT INTO %s", tbl))
	if err != nil {
		t.Fatalf("PrepareBatch failed: %v", err)
	}
	defer batch.Abort()
	if err := batch.AppendStruct(&row1); err != nil {
		t.Fatalf("AppendStruct row1 failed: %v", err)
	}
	if err := batch.AppendStruct(&row2); err != nil {
		t.Fatalf("AppendStruct row2 failed: %v", err)
	}
	if err := batch.Send(); err != nil {
		t.Fatalf("batch.Send failed: %v", err)
	}

	got, err := coordinatordb.QueryAll[FullRow](ctx, client, fmt.Sprintf("SELECT * FROM %s ORDER BY id", tbl), coordinatordb.WithReadOnly())
	if err != nil {
		t.Fatalf("QueryAll failed: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("expected 2 rows, got %d", len(got))
	}

	r1 := got[0]
	if r1.ID != 1 || !r1.B || r1.I8 != -128 || r1.I64 != math.MinInt64 || r1.U64 != math.MaxUint64 {
		t.Fatalf("row1 integer/bool mismatch: %+v", r1)
	}
	if r1.I128.String() != i128Val.String() || r1.U256.String() != u256Val.String() {
		t.Fatalf("row1 BigInt mismatch: i128=%s u256=%s", r1.I128, r1.U256)
	}
	if r1.Dec.String() != "9876543210.1234" {
		t.Fatalf("row1 Decimal mismatch: %s", r1.Dec)
	}
	if r1.Dec38.String() != "12345678901234567890123456.1234567891" {
		t.Fatalf("row1 Decimal(38,10) mismatch: %s", r1.Dec38)
	}
	if r1.S != trickyStr {
		t.Fatalf("row1 tricky string mismatch:\ngot:  %q\nwant: %q", r1.S, trickyStr)
	}
	if !r1.NS.Valid || r1.NS.V != "" {
		t.Fatalf("row1 Nullable(String) empty string should be Valid=true, V=\"\"; got %+v", r1.NS)
	}
	if r1.LC != "purchase" || r1.FS != "ABCD" || r1.D.String() != "2026-12-19" {
		t.Fatalf("row1 string/date mismatch: lc=%q fs=%q d=%s", r1.LC, r1.FS, r1.D)
	}
	if !r1.DT.Equal(dtVal) || !r1.DT64.Equal(dt64Val) {
		t.Fatalf("row1 timestamps mismatch: dt=%v dt64=%v", r1.DT, r1.DT64)
	}
	if r1.U != sampleUUID || r1.IP4 != "192.168.1.42" {
		t.Fatalf("row1 uuid/ip mismatch: u=%s ip4=%q", r1.U, r1.IP4)
	}
	if len(r1.ArrI) != 3 || r1.ArrI[0] != -5 || r1.ArrI[2] != 42 {
		t.Fatalf("row1 ArrI mismatch: %#v", r1.ArrI)
	}
	if len(r1.ArrS) != 3 || r1.ArrS[1] != "it's" {
		t.Fatalf("row1 ArrS mismatch: %#v", r1.ArrS)
	}
	if len(r1.Vec) != 3 || r1.Vec[1] != 0.5 {
		t.Fatalf("row1 Vec mismatch: %#v", r1.Vec)
	}
	if r1.MP["ok"] != 100 || r1.MP["err"] != 2 {
		t.Fatalf("row1 Map mismatch: %#v", r1.MP)
	}

	r2 := got[1]
	if r2.NS.Valid {
		t.Fatalf("row2 expected NULL ns, got %+v", r2.NS)
	}
	if !math.IsInf(float64(r2.F32), 1) {
		t.Fatalf("row2 expected +Inf f32, got %v", r2.F32)
	}
	if !math.IsNaN(r2.F64) {
		t.Fatalf("row2 expected NaN f64, got %v", r2.F64)
	}
	if r2.Dec.String() != "-0.0001" {
		t.Fatalf("row2 Decimal mismatch: %s", r2.Dec)
	}

	// Verify Rows.Map() and Rows.Values() as well.
	rows, err := client.Query(ctx, fmt.Sprintf("SELECT id, lc, dec FROM %s ORDER BY id LIMIT 1", tbl))
	if err != nil {
		t.Fatalf("Query failed: %v", err)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatalf("expected 1 row")
	}
	m, err := rows.Map()
	if err != nil {
		t.Fatalf("Map failed: %v", err)
	}
	if m["id"] != uint64(1) || m["lc"] != "purchase" {
		t.Fatalf("unexpected row map: %#v", m)
	}
}

func TestLive_NamedAndPositionalParameters(t *testing.T) {
	srv := getLiveServer(t)
	ctx := context.Background()

	client, err := coordinatordb.Open(&coordinatordb.Options{Addr: srv.httpURL})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer client.Close()

	// Named typed parameters ({name:Type}) over HTTP GET
	sum, err := coordinatordb.QueryOne[int64](ctx, client,
		"SELECT {a:Int64} + {b:Int64} AS total",
		coordinatordb.WithParams(coordinatordb.Params{"a": 17, "b": 25}),
		coordinatordb.WithReadOnly(),
	)
	if err != nil || sum != 42 {
		t.Fatalf("named param query failed: sum=%d err=%v", sum, err)
	}

	// Positional '?' parameters with quotes/escapes
	out, err := coordinatordb.QueryOne[string](ctx, client,
		"SELECT concat(?, ' - ', ?) AS msg",
		coordinatordb.WithArgs("O'Reilly", "CoordinatorDB"),
	)
	if err != nil || out != "O'Reilly - CoordinatorDB" {
		t.Fatalf("positional param query failed: out=%q err=%v", out, err)
	}

	// QueryOne ErrNoRows and ErrTooManyRows
	_, err = coordinatordb.QueryOne[int64](ctx, client, "SELECT number FROM numbers(0)")
	if !errors.Is(err, coordinatordb.ErrNoRows) {
		t.Fatalf("expected ErrNoRows, got %v", err)
	}
	_, err = coordinatordb.QueryOne[int64](ctx, client, "SELECT number FROM numbers(3)")
	if !errors.Is(err, coordinatordb.ErrTooManyRows) {
		t.Fatalf("expected ErrTooManyRows, got %v", err)
	}
}

func TestLive_ReadOnlyEnforcement(t *testing.T) {
	srv := getLiveServer(t)
	ctx := context.Background()

	roClient, err := coordinatordb.Open(&coordinatordb.Options{
		Addr:     srv.httpURL,
		ReadOnly: true,
	})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer roClient.Close()

	// SELECT works on read-only client
	one, err := coordinatordb.QueryOne[uint8](ctx, roClient, "SELECT 1")
	if err != nil || one != 1 {
		t.Fatalf("SELECT on read-only client failed: one=%d err=%v", one, err)
	}

	// DDL fails with ErrCodeReadOnly
	tbl := uniqueTable("go_ro")
	err = roClient.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (id UInt64) ORDER BY id", tbl))
	if !errors.Is(err, coordinatordb.ErrCodeReadOnly) {
		t.Fatalf("expected ErrCodeReadOnly on DDL, got %v", err)
	}

	// WithReadWrite overrides ReadOnly for a single request
	if err := roClient.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (id UInt64) ORDER BY id", tbl), coordinatordb.WithReadWrite()); err != nil {
		t.Fatalf("WithReadWrite override failed: %v", err)
	}
	_ = roClient.Exec(ctx, "DROP TABLE IF EXISTS "+tbl, coordinatordb.WithReadWrite())
}

func TestLive_StreamingBatchInserts(t *testing.T) {
	srv := getLiveServer(t)
	ctx := context.Background()

	client, err := coordinatordb.Open(&coordinatordb.Options{Addr: srv.httpURL})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer client.Close()

	tbl := uniqueTable("go_batch")
	defer func() { _ = client.Exec(ctx, "DROP TABLE IF EXISTS "+tbl) }()

	if err := client.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (id UInt64, kind String, amount Decimal(12, 2)) ORDER BY (kind, id)", tbl)); err != nil {
		t.Fatalf("CREATE TABLE failed: %v", err)
	}

	// 1. Stream 10,000 rows in a single PrepareBatch (Values format)
	batch, err := client.PrepareBatch(ctx, fmt.Sprintf("INSERT INTO %s (id, kind, amount)", tbl))
	if err != nil {
		t.Fatalf("PrepareBatch failed: %v", err)
	}
	defer batch.Abort()

	const totalRows = 10_000
	for i := uint64(1); i <= totalRows; i++ {
		kind := "purchase"
		if i%2 == 0 {
			kind = "click"
		}
		if err := batch.Append(i, kind, coordinatordb.MustDecimal("2.50")); err != nil {
			t.Fatalf("Append row %d failed: %v", i, err)
		}
	}
	if err := batch.Send(); err != nil {
		t.Fatalf("batch.Send failed: %v", err)
	}
	if batch.RowsSent() != totalRows {
		t.Fatalf("expected RowsSent=%d, got %d", totalRows, batch.RowsSent())
	}

	// 2. AppendStruct with auto-flush WithBatchSize(250) and TSV format
	type Event struct {
		Amount coordinatordb.Decimal `cdb:"amount"`
		ID     uint64                `cdb:"id"`
		Kind   string                `cdb:"kind"`
	}
	tsvBatch, err := client.PrepareBatch(ctx,
		fmt.Sprintf("INSERT INTO %s (id, kind, amount)", tbl),
		coordinatordb.WithBatchSize(250),
		coordinatordb.WithBatchFormat(coordinatordb.FormatTSV),
	)
	if err != nil {
		t.Fatalf("PrepareBatch TSV failed: %v", err)
	}
	defer tsvBatch.Abort()

	for i := uint64(totalRows + 1); i <= totalRows+600; i++ {
		if err := tsvBatch.AppendStruct(&Event{
			ID:     i,
			Kind:   "tsv_event",
			Amount: coordinatordb.MustDecimal("1.00"),
		}); err != nil {
			t.Fatalf("AppendStruct TSV failed: %v", err)
		}
	}
	if err := tsvBatch.Send(); err != nil {
		t.Fatalf("tsvBatch.Send failed: %v", err)
	}
	if tsvBatch.RowsSent() != 600 {
		t.Fatalf("expected 600 TSV rows sent, got %d", tsvBatch.RowsSent())
	}

	// 3. Abort discards uncommitted rows
	aborted, err := client.PrepareBatch(ctx, fmt.Sprintf("INSERT INTO %s (id, kind, amount)", tbl))
	if err != nil {
		t.Fatalf("PrepareBatch abort test failed: %v", err)
	}
	_ = aborted.Append(uint64(999999), "should_not_commit", coordinatordb.MustDecimal("99.99"))
	if err := aborted.Abort(); err != nil {
		t.Fatalf("Abort failed: %v", err)
	}

	cnt, err := coordinatordb.QueryOne[uint64](ctx, client, fmt.Sprintf("SELECT count() FROM %s", tbl))
	if err != nil {
		t.Fatalf("count query failed: %v", err)
	}
	if cnt != totalRows+600 {
		t.Fatalf("expected %d rows, got %d", totalRows+600, cnt)
	}
}

func TestLive_ExportAndInsertReaderFormats(t *testing.T) {
	srv := getLiveServer(t)
	ctx := context.Background()

	client, err := coordinatordb.Open(&coordinatordb.Options{Addr: srv.httpURL})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer client.Close()

	srcTbl := uniqueTable("go_exp_src")
	dstTbl := uniqueTable("go_exp_dst")
	defer func() {
		_ = client.Exec(ctx, "DROP TABLE IF EXISTS "+srcTbl)
		_ = client.Exec(ctx, "DROP TABLE IF EXISTS "+dstTbl)
	}()

	for _, tbl := range []string{srcTbl, dstTbl} {
		if err := client.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (id UInt64, name String, score Float64) ORDER BY id", tbl)); err != nil {
			t.Fatalf("CREATE TABLE %s failed: %v", tbl, err)
		}
	}

	// Insert via JSONLines reader
	jsonlInput := "{\"id\":1,\"name\":\"Alice\",\"score\":98.5}\n{\"id\":2,\"name\":\"Bob\",\"score\":87.25}\n{\"id\":3,\"name\":\"Carol\",\"score\":91.0}\n"
	if err := client.InsertReader(ctx, "INSERT INTO "+srcTbl, coordinatordb.FormatJSONLines, strings.NewReader(jsonlInput)); err != nil {
		t.Fatalf("InsertReader JSONLines failed: %v", err)
	}

	// Export Parquet and verify PAR1 magic header/footer
	var parquetBuf bytes.Buffer
	n, err := client.Export(ctx, fmt.Sprintf("SELECT id, name, score FROM %s ORDER BY id", srcTbl), coordinatordb.FormatParquet, &parquetBuf, coordinatordb.WithReadOnly())
	if err != nil {
		t.Fatalf("Export Parquet failed: %v", err)
	}
	if n < 8 || string(parquetBuf.Bytes()[:4]) != "PAR1" || string(parquetBuf.Bytes()[n-4:]) != "PAR1" {
		t.Fatalf("invalid Parquet output: len=%d", n)
	}

	// Round-trip: stream exported Parquet directly into dstTbl via InsertReader!
	if err := client.InsertReader(ctx, "INSERT INTO "+dstTbl, coordinatordb.FormatParquet, bytes.NewReader(parquetBuf.Bytes())); err != nil {
		t.Fatalf("InsertReader Parquet failed: %v", err)
	}

	type Player struct {
		ID    uint64  `cdb:"id"`
		Name  string  `cdb:"name"`
		Score float64 `cdb:"score"`
	}
	players, err := coordinatordb.QueryAll[Player](ctx, client, fmt.Sprintf("SELECT id, name, score FROM %s ORDER BY id", dstTbl))
	if err != nil {
		t.Fatalf("QueryAll dstTbl failed: %v", err)
	}
	if len(players) != 3 || players[0].Name != "Alice" || players[2].Score != 91.0 {
		t.Fatalf("Parquet round-trip mismatch: %+v", players)
	}

	// Export XLSX (ZIP PK magic bytes), ArrowStream, CSVWithNames, JSONLines
	var xlsxBuf bytes.Buffer
	if _, err := client.Export(ctx, fmt.Sprintf("SELECT id, name, score FROM %s ORDER BY id", srcTbl), coordinatordb.FormatXLSX, &xlsxBuf); err != nil {
		t.Fatalf("Export XLSX failed: %v", err)
	}
	if xlsxBuf.Len() < 4 || string(xlsxBuf.Bytes()[:2]) != "PK" {
		t.Fatalf("invalid XLSX output: len=%d", xlsxBuf.Len())
	}

	var csvBuf bytes.Buffer
	if _, err := client.Export(ctx, fmt.Sprintf("SELECT id, name FROM %s ORDER BY id", srcTbl), coordinatordb.FormatCSVWithNames, &csvBuf); err != nil {
		t.Fatalf("Export CSVWithNames failed: %v", err)
	}
	if !strings.HasPrefix(csvBuf.String(), "\"id\",\"name\"\n") && !strings.HasPrefix(csvBuf.String(), "id,name\n") {
		t.Fatalf("unexpected CSV output: %q", csvBuf.String())
	}

	var arrowBuf bytes.Buffer
	if _, err := client.Export(ctx, fmt.Sprintf("SELECT id, name FROM %s ORDER BY id", srcTbl), coordinatordb.FormatArrowStream, &arrowBuf); err != nil {
		t.Fatalf("Export ArrowStream failed: %v", err)
	}
	if arrowBuf.Len() == 0 {
		t.Fatalf("expected non-empty ArrowStream output")
	}
}

func TestLive_TransactionsAndSavepoints(t *testing.T) {
	srv := getLiveServer(t)
	ctx := context.Background()

	client, err := coordinatordb.Open(&coordinatordb.Options{Addr: srv.httpURL})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer client.Close()

	tbl := uniqueTable("go_tx")
	defer func() { _ = client.Exec(ctx, "DROP TABLE IF EXISTS "+tbl) }()

	if err := client.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (id UInt64, note String) ORDER BY id", tbl)); err != nil {
		t.Fatalf("CREATE TABLE failed: %v", err)
	}

	// 1. Atomic commit with Savepoint + RollbackTo
	err = client.Tx(ctx, func(tx *coordinatordb.Tx) error {
		if err := tx.Exec(fmt.Sprintf("INSERT INTO %s VALUES (?, ?)", tbl), 1, "kept"); err != nil {
			return err
		}
		if err := tx.Savepoint("sp1"); err != nil {
			return err
		}
		if err := tx.Exec(fmt.Sprintf("INSERT INTO %s VALUES (?, ?)", tbl), 2, "rolled_back"); err != nil {
			return err
		}
		if err := tx.RollbackTo("sp1"); err != nil {
			return err
		}
		if err := tx.ReleaseSavepoint("sp1"); err != nil {
			return err
		}
		return tx.Exec(fmt.Sprintf("INSERT INTO %s VALUES (?, ?)", tbl), 3, "also_kept")
	})
	if err != nil {
		t.Fatalf("Tx with savepoint failed: %v", err)
	}

	ids, err := coordinatordb.QueryAll[uint64](ctx, client, fmt.Sprintf("SELECT id FROM %s ORDER BY id", tbl))
	if err != nil {
		t.Fatalf("QueryAll after Tx failed: %v", err)
	}
	if len(ids) != 2 || ids[0] != 1 || ids[1] != 3 {
		t.Fatalf("expected ids [1, 3], got %v", ids)
	}

	// 2. Callback error aborts without touching server
	sentinel := errors.New("abort locally")
	err = client.Tx(ctx, func(tx *coordinatordb.Tx) error {
		_ = tx.Exec(fmt.Sprintf("INSERT INTO %s VALUES (?, ?)", tbl), 99, "never")
		return sentinel
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("expected sentinel error, got %v", err)
	}

	// 3. Server error mid-transaction rolls back the whole transaction
	err = client.Tx(ctx, func(tx *coordinatordb.Tx) error {
		_ = tx.Exec(fmt.Sprintf("INSERT INTO %s VALUES (?, ?)", tbl), 100, "should_rollback")
		return tx.Exec("INSERT INTO nonexistent_table_xyz VALUES (1)")
	})
	if !errors.Is(err, coordinatordb.ErrCodeUnknownTable) {
		t.Fatalf("expected ErrCodeUnknownTable, got %v", err)
	}

	idsAfter, err := coordinatordb.QueryAll[uint64](ctx, client, fmt.Sprintf("SELECT id FROM %s ORDER BY id", tbl))
	if err != nil {
		t.Fatalf("QueryAll after failed Tx failed: %v", err)
	}
	if len(idsAfter) != 2 {
		t.Fatalf("expected failed Tx to roll back cleanly (2 rows), got %v", idsAfter)
	}
}

func TestLive_MultiDatabaseAndStructuredErrors(t *testing.T) {
	srv := getLiveServer(t)
	ctx := context.Background()

	client, err := coordinatordb.Open(&coordinatordb.Options{Addr: srv.httpURL})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer client.Close()

	dbName := uniqueTable("go_db")
	defer func() { _ = client.Exec(ctx, "DROP DATABASE IF EXISTS "+dbName) }()

	if err := client.Exec(ctx, "CREATE DATABASE "+dbName); err != nil {
		t.Fatalf("CREATE DATABASE failed: %v", err)
	}
	if err := client.Exec(ctx, "CREATE TABLE items (id UInt64) ORDER BY id", coordinatordb.WithDatabase(dbName)); err != nil {
		t.Fatalf("CREATE TABLE in custom DB failed: %v", err)
	}
	if err := client.Exec(ctx, "INSERT INTO items VALUES (42)", coordinatordb.WithDatabase(dbName)); err != nil {
		t.Fatalf("INSERT in custom DB failed: %v", err)
	}

	gotDB, err := coordinatordb.QueryOne[string](ctx, client, "SELECT current_database()", coordinatordb.WithDatabase(dbName))
	if err != nil || gotDB != dbName {
		t.Fatalf("expected current_database()=%q, got %q (err=%v)", dbName, gotDB, err)
	}

	// Structured engine errors
	_, err = coordinatordb.QueryOne[int64](ctx, client, "SELECT * FROM no_such_table_987654")
	if !errors.Is(err, coordinatordb.ErrCodeUnknownTable) || !coordinatordb.IsErrorCode(err, coordinatordb.ErrCodeUnknownTable) {
		t.Fatalf("expected ErrCodeUnknownTable, got %v", err)
	}

	err = client.Exec(ctx, "SELEC BAD SYNTAX")
	if !errors.Is(err, coordinatordb.ErrCodeSyntaxError) {
		t.Fatalf("expected ErrCodeSyntaxError, got %v", err)
	}
}

func TestLive_LargeStreamingAndEarlyClose(t *testing.T) {
	srv := getLiveServer(t)
	ctx := context.Background()

	client, err := coordinatordb.Open(&coordinatordb.Options{Addr: srv.httpURL})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer client.Close()

	// Stream 100,000 rows in O(1) memory
	rows, err := client.Query(ctx, "SELECT number FROM numbers(100000)", coordinatordb.WithReadOnly())
	if err != nil {
		t.Fatalf("Query numbers(100000) failed: %v", err)
	}
	var count uint64
	var sum uint64
	for rows.Next() {
		var n uint64
		if err := rows.Scan(&n); err != nil {
			_ = rows.Close()
			t.Fatalf("Scan failed at row %d: %v", count, err)
		}
		sum += n
		count++
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err: %v", err)
	}
	if err := rows.Close(); err != nil {
		t.Fatalf("rows.Close: %v", err)
	}
	const wantSum = uint64(99999 * 100000 / 2)
	if count != 100000 || sum != wantSum {
		t.Fatalf("expected count=100000 sum=%d, got count=%d sum=%d", wantSum, count, sum)
	}

	// Early close + context cancellation should cleanly terminate without blocking
	cancelCtx, cancel := context.WithCancel(ctx)
	earlyRows, err := client.Query(cancelCtx, "SELECT number FROM numbers(100000)")
	if err != nil {
		cancel()
		t.Fatalf("Query for early close failed: %v", err)
	}
	if !earlyRows.Next() {
		cancel()
		t.Fatalf("expected first row")
	}
	cancel()
	_ = earlyRows.Close()
}

func TestLive_VectorAndHybridSearch(t *testing.T) {
	srv := getLiveServer(t)
	ctx := context.Background()

	client, err := coordinatordb.Open(&coordinatordb.Options{Addr: srv.httpURL})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer client.Close()

	tbl := uniqueTable("go_hybrid")
	defer func() { _ = client.Exec(ctx, "DROP TABLE IF EXISTS "+tbl) }()

	err = client.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE %s (
			id UInt64,
			body String,
			embedding Array(Float32)
		) ORDER BY id
	`, tbl))
	if err != nil {
		t.Fatalf("CREATE TABLE failed: %v", err)
	}

	type Doc struct {
		ID        uint64    `cdb:"id"`
		Body      string    `cdb:"body"`
		Embedding []float32 `cdb:"embedding"`
	}
	batch, err := client.PrepareBatch(ctx, fmt.Sprintf("INSERT INTO %s (id, body, embedding)", tbl))
	if err != nil {
		t.Fatalf("PrepareBatch failed: %v", err)
	}
	defer batch.Abort()

	docs := []Doc{
		{ID: 1, Body: "columnar sql database written in rust", Embedding: []float32{0.9, 0.1, 0.0}},
		{ID: 2, Body: "vector search and hybrid bm25 retrieval", Embedding: []float32{0.1, 0.9, 0.0}},
		{ID: 3, Body: "italian pasta recipes for dinner", Embedding: []float32{0.0, 0.0, 1.0}},
	}
	for i := range docs {
		if err := batch.AppendStruct(&docs[i]); err != nil {
			t.Fatalf("AppendStruct doc failed: %v", err)
		}
	}
	if err := batch.Send(); err != nil {
		t.Fatalf("batch.Send failed: %v", err)
	}

	type ScoredDoc struct {
		ID   uint64  `cdb:"id"`
		Body string  `cdb:"body"`
		Dist float64 `cdb:"dist"`
	}
	queryVec := []float32{0.95, 0.05, 0.0}
	results, err := coordinatordb.QueryAll[ScoredDoc](ctx, client,
		fmt.Sprintf("SELECT id, body, cosine_distance(embedding, ?) AS dist FROM %s ORDER BY dist ASC LIMIT 2", tbl),
		coordinatordb.WithArgs(queryVec),
	)
	if err != nil {
		t.Fatalf("vector query failed: %v", err)
	}
	if len(results) != 2 || results[0].ID != 1 {
		t.Fatalf("unexpected vector search results: %+v", results)
	}
}

func TestLive_DatabaseSQLDriverFull(t *testing.T) {
	srv := getLiveServer(t)
	ctx := context.Background()

	// Test both stdlib.OpenDB(Options) and sql.Open("coordinatordb", dsn)
	db, err := stdlib.OpenDB(&coordinatordb.Options{
		Addr:     srv.httpURL,
		Database: "default",
	})
	if err != nil {
		t.Fatalf("stdlib.OpenDB failed: %v", err)
	}
	defer db.Close()
	db.SetMaxOpenConns(8)

	if err := db.PingContext(ctx); err != nil {
		t.Fatalf("db.PingContext failed: %v", err)
	}

	dsnDB, err := sql.Open("coordinatordb", srv.httpURL+"/default")
	if err != nil {
		t.Fatalf("sql.Open failed: %v", err)
	}
	defer dsnDB.Close()
	if err := dsnDB.PingContext(ctx); err != nil {
		t.Fatalf("dsnDB.PingContext failed: %v", err)
	}

	tbl := uniqueTable("go_sqldrv")
	defer func() { _, _ = db.ExecContext(ctx, "DROP TABLE IF EXISTS "+tbl) }()

	if _, err := db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id UInt64, title Nullable(String), price Decimal(12, 2)) ORDER BY id", tbl)); err != nil {
		t.Fatalf("CREATE TABLE failed: %v", err)
	}

	// PreparedStatement with positional '?' args
	stmt, err := db.PrepareContext(ctx, fmt.Sprintf("INSERT INTO %s VALUES (?, ?, ?)", tbl))
	if err != nil {
		t.Fatalf("PrepareContext failed: %v", err)
	}
	if _, err := stmt.ExecContext(ctx, uint64(1), "Book", coordinatordb.MustDecimal("15.50")); err != nil {
		t.Fatalf("stmt.ExecContext 1 failed: %v", err)
	}
	if _, err := stmt.ExecContext(ctx, uint64(math.MaxUint64), nil, coordinatordb.MustDecimal("99.95")); err != nil {
		t.Fatalf("stmt.ExecContext 2 failed: %v", err)
	}
	_ = stmt.Close()

	// Transaction commit + rollback
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx failed: %v", err)
	}
	if _, err := tx.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s VALUES (?, ?, ?)", tbl), 2, "Pen", coordinatordb.MustDecimal("3.25")); err != nil {
		t.Fatalf("tx.ExecContext failed: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("tx.Commit failed: %v", err)
	}

	txRb, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx rollback failed: %v", err)
	}
	_, _ = txRb.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s VALUES (?, ?, ?)", tbl), 3, "Ghost", coordinatordb.MustDecimal("1.00"))
	if err := txRb.Rollback(); err != nil {
		t.Fatalf("txRb.Rollback failed: %v", err)
	}

	// Query with sql.Named + ColumnTypes inspection
	rows, err := db.QueryContext(ctx,
		fmt.Sprintf("SELECT id, title, price FROM %s WHERE price >= {min:Decimal(12, 2)} ORDER BY id", tbl),
		sql.Named("min", coordinatordb.MustDecimal("3.00")),
	)
	if err != nil {
		t.Fatalf("QueryContext with sql.Named failed: %v", err)
	}
	defer rows.Close()

	cts, err := rows.ColumnTypes()
	if err != nil || len(cts) != 3 {
		t.Fatalf("ColumnTypes failed: %v", err)
	}
	if p, s, ok := cts[2].DecimalSize(); !ok || p != 12 || s != 2 {
		t.Fatalf("expected DecimalSize(12, 2), got (%d, %d, %v)", p, s, ok)
	}

	var gotIDs []uint64
	var gotTitles []sql.NullString
	var gotPrices []coordinatordb.Decimal
	for rows.Next() {
		var id uint64
		var title sql.NullString
		var price coordinatordb.Decimal
		if err := rows.Scan(&id, &title, &price); err != nil {
			t.Fatalf("rows.Scan failed: %v", err)
		}
		gotIDs = append(gotIDs, id)
		gotTitles = append(gotTitles, title)
		gotPrices = append(gotPrices, price)
	}
	if len(gotIDs) != 3 || gotIDs[0] != 1 || gotIDs[1] != 2 || gotIDs[2] != math.MaxUint64 {
		t.Fatalf("unexpected IDs from database/sql: %v", gotIDs)
	}
	if !gotTitles[0].Valid || gotTitles[0].String != "Book" || gotTitles[2].Valid {
		t.Fatalf("unexpected titles: %+v", gotTitles)
	}
	if gotPrices[2].String() != "99.95" {
		t.Fatalf("unexpected price: %s", gotPrices[2])
	}

	// Concurrent queries through database/sql pool (verified under -race)
	var wg sync.WaitGroup
	errCh := make(chan error, 16)
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			var n int
			if err := db.QueryRowContext(ctx, "SELECT ?", idx).Scan(&n); err != nil {
				errCh <- err
				return
			}
			if n != idx {
				errCh <- fmt.Errorf("got %d, want %d", n, idx)
			}
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent database/sql query failed: %v", err)
	}
}

func TestLive_AuthenticationWithUsersXML(t *testing.T) {
	srv := getLiveServer(t)
	if srv.binary == "" {
		t.Skip("requires local coordinator-db binary to spawn authenticated instance")
	}

	password := "s3cr3t-go-pass!"
	sum := sha256.Sum256([]byte(password))
	shaHex := hex.EncodeToString(sum[:])

	usersXML := fmt.Sprintf(`<coordinator>
  <users>
    <user>
      <name>analyst</name>
      <password_sha256>%s</password_sha256>
      <admin>true</admin>
    </user>
  </users>
</coordinator>
`, shaHex)

	authSrv, err := spawnEphemeralServer(srv.binary, usersXML)
	if err != nil {
		t.Fatalf("spawn authenticated server failed: %v", err)
	}
	defer stopLiveServer(authSrv)

	ctx := context.Background()

	// 1. Valid credentials
	goodClient, err := coordinatordb.Open(&coordinatordb.Options{
		Addr: authSrv.httpURL,
		Auth: coordinatordb.Auth{Username: "analyst", Password: password},
	})
	if err != nil {
		t.Fatalf("Open goodClient failed: %v", err)
	}
	defer goodClient.Close()

	goodPing, err := goodClient.Ping(ctx)
	if err != nil {
		t.Fatalf("authenticated Ping failed: %v", err)
	}
	if !goodPing.OK || goodPing.Message != "Ok." || goodPing.Latency < 0 || goodPing.Endpoint != authSrv.httpURL {
		t.Fatalf("unexpected authenticated PingResult: %+v (want Endpoint=%q)", goodPing, authSrv.httpURL)
	}
	user, err := coordinatordb.QueryOne[string](ctx, goodClient, "SELECT current_user()", coordinatordb.WithReadOnly())
	if err != nil || user != "analyst" {
		t.Fatalf("expected current_user()=analyst, got %q (err=%v)", user, err)
	}

	// 2. Wrong password -> ErrCodeAuthenticationFailed (401)
	badClient, err := coordinatordb.Open(&coordinatordb.Options{
		Addr: authSrv.httpURL,
		Auth: coordinatordb.Auth{Username: "analyst", Password: "wrong"},
	})
	if err != nil {
		t.Fatalf("Open badClient failed: %v", err)
	}
	defer badClient.Close()

	if badPing, err := badClient.Ping(ctx); !errors.Is(err, coordinatordb.ErrCodeAuthenticationFailed) || badPing.OK {
		t.Fatalf("expected ErrCodeAuthenticationFailed on bad Ping, got res=%+v err=%v", badPing, err)
	}

	// 3. No credentials -> ErrCodeAuthenticationRequired (401)
	anonClient, err := coordinatordb.Open(&coordinatordb.Options{
		Addr: authSrv.httpURL,
	})
	if err != nil {
		t.Fatalf("Open anonClient failed: %v", err)
	}
	defer anonClient.Close()

	_, err = coordinatordb.QueryOne[int64](ctx, anonClient, "SELECT 1")
	if !errors.Is(err, coordinatordb.ErrCodeAuthenticationRequired) {
		t.Fatalf("expected ErrCodeAuthenticationRequired, got %v", err)
	}
}

func TestLive_BinaryBytesStructEdgeCasesAndLifecycle(t *testing.T) {
	srv := getLiveServer(t)
	ctx := context.Background()

	client, err := coordinatordb.Open(&coordinatordb.Options{Addr: srv.httpURL})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}

	tbl := uniqueTable("go_edges")
	defer func() {
		c, err := coordinatordb.Open(&coordinatordb.Options{Addr: srv.httpURL})
		if err == nil {
			_ = c.Exec(ctx, "DROP TABLE IF EXISTS "+tbl)
			_ = c.Close()
		}
	}()

	if err := client.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE %s (
			id UInt64,
			payload String,
			label Nullable(String),
			rank Nullable(Int64)
		) ORDER BY id
	`, tbl)); err != nil {
		t.Fatalf("CREATE TABLE failed: %v", err)
	}

	rawBytes := []byte{0x00, 0x01, '\t', '\n', '\r', '\'', '\\', 0x7f, 0x80, 0xfe, 0xff}
	label := "embedded-ok"
	rank := int64(77)

	type BaseMeta struct {
		ID uint64 `cdb:"id"`
	}
	type Record struct {
		BaseMeta
		Payload []byte  `db:"payload"`
		Label   *string `cdb:"label"`
		Rank    *int64  `cdb:"rank"`
		Ignored string  `cdb:"-"`
	}

	batch, err := client.PrepareBatch(ctx, fmt.Sprintf("INSERT INTO %s (id, payload, label, rank)", tbl))
	if err != nil {
		t.Fatalf("PrepareBatch failed: %v", err)
	}
	defer batch.Abort()
	if err := batch.AppendStruct(&Record{
		BaseMeta: BaseMeta{ID: 1},
		Payload:  rawBytes,
		Label:    &label,
		Rank:     &rank,
		Ignored:  "must-not-be-sent",
	}); err != nil {
		t.Fatalf("AppendStruct 1 failed: %v", err)
	}
	if err := batch.AppendStruct(&Record{
		BaseMeta: BaseMeta{ID: 2},
		Payload:  []byte{},
		Label:    nil,
		Rank:     nil,
	}); err != nil {
		t.Fatalf("AppendStruct 2 failed: %v", err)
	}
	if err := batch.Send(); err != nil {
		t.Fatalf("batch.Send failed: %v", err)
	}

	// QueryRow.ScanStruct
	var r1 Record
	if err := client.QueryRow(ctx, fmt.Sprintf("SELECT id, payload, label, rank FROM %s WHERE id = ?", tbl), coordinatordb.WithArgs(1)).ScanStruct(&r1); err != nil {
		t.Fatalf("QueryRow.ScanStruct failed: %v", err)
	}
	if r1.ID != 1 || !bytes.Equal(r1.Payload, rawBytes) || r1.Label == nil || *r1.Label != label || r1.Rank == nil || *r1.Rank != 77 {
		t.Fatalf("unexpected r1: id=%d payload=%x label=%v rank=%v", r1.ID, r1.Payload, r1.Label, r1.Rank)
	}

	// QueryRow ErrNoRows
	var emptyRec Record
	if err := client.QueryRow(ctx, fmt.Sprintf("SELECT id, payload, label, rank FROM %s WHERE id = 999", tbl)).ScanStruct(&emptyRec); !errors.Is(err, coordinatordb.ErrNoRows) {
		t.Fatalf("expected ErrNoRows from QueryRow.ScanStruct, got %v", err)
	}

	// RowToStructByPos + CollectRows
	rows, err := client.Query(ctx, fmt.Sprintf("SELECT id, payload, label, rank FROM %s ORDER BY id", tbl))
	if err != nil {
		t.Fatalf("Query failed: %v", err)
	}
	recs, err := coordinatordb.CollectRows(rows, coordinatordb.RowToStructByPos[Record])
	if err != nil {
		t.Fatalf("CollectRows RowToStructByPos failed: %v", err)
	}
	if len(recs) != 2 || recs[1].Label != nil || recs[1].Rank != nil {
		t.Fatalf("unexpected positional records: %+v", recs)
	}

	// RowToMap + CollectOneRow
	rows2, err := client.Query(ctx, fmt.Sprintf("SELECT id, label FROM %s WHERE id = 1", tbl))
	if err != nil {
		t.Fatalf("Query 2 failed: %v", err)
	}
	m, err := coordinatordb.CollectOneRow(rows2, coordinatordb.RowToMap)
	if err != nil || m["id"] != uint64(1) || m["label"] != label {
		t.Fatalf("CollectOneRow(RowToMap) failed: m=%#v err=%v", m, err)
	}

	// Verify Client.Close() returns ErrClosed on all subsequent calls
	if err := client.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if closedPing, err := client.Ping(ctx); !errors.Is(err, coordinatordb.ErrClosed) || closedPing.OK {
		t.Fatalf("expected ErrClosed on Ping after Close, got res=%+v err=%v", closedPing, err)
	}
	if err := client.Exec(ctx, "SELECT 1"); !errors.Is(err, coordinatordb.ErrClosed) {
		t.Fatalf("expected ErrClosed on Exec after Close, got %v", err)
	}
	if _, err := client.Query(ctx, "SELECT 1"); !errors.Is(err, coordinatordb.ErrClosed) {
		t.Fatalf("expected ErrClosed on Query after Close, got %v", err)
	}
	if _, err := client.PrepareBatch(ctx, "INSERT INTO "+tbl); !errors.Is(err, coordinatordb.ErrClosed) {
		t.Fatalf("expected ErrClosed on PrepareBatch after Close, got %v", err)
	}
}

func TestLive_DatabaseSQLUseResetAndReadOnlyTx(t *testing.T) {
	srv := getLiveServer(t)
	ctx := context.Background()

	db, err := stdlib.OpenDBDSN(srv.httpURL + "/default")
	if err != nil {
		t.Fatalf("stdlib.OpenDBDSN failed: %v", err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)

	altDB := uniqueTable("go_sqldb")
	defer func() { _, _ = db.ExecContext(ctx, "DROP DATABASE IF EXISTS "+altDB) }()

	if _, err := db.ExecContext(ctx, "CREATE DATABASE "+altDB); err != nil {
		t.Fatalf("CREATE DATABASE failed: %v", err)
	}

	// Pin a conn, switch database via USE, verify current_database(), then close conn -> ResetSession restores default
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("db.Conn failed: %v", err)
	}
	if _, err := conn.ExecContext(ctx, "USE "+altDB); err != nil {
		_ = conn.Close()
		t.Fatalf("USE failed: %v", err)
	}
	var cur string
	if err := conn.QueryRowContext(ctx, "SELECT current_database()").Scan(&cur); err != nil || cur != altDB {
		_ = conn.Close()
		t.Fatalf("expected current_database()=%q, got %q (err=%v)", altDB, cur, err)
	}
	_ = conn.Close()

	// Next query on pooled conn must be reset back to "default"
	if err := db.QueryRowContext(ctx, "SELECT current_database()").Scan(&cur); err != nil || cur != "default" {
		t.Fatalf("expected ResetSession to restore default DB, got %q (err=%v)", cur, err)
	}

	// Read-only sql.Tx allows SELECT and rejects INSERT with ErrCodeReadOnly
	roTx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("BeginTx(ReadOnly) failed: %v", err)
	}
	var one int
	if err := roTx.QueryRowContext(ctx, "SELECT 1").Scan(&one); err != nil || one != 1 {
		_ = roTx.Rollback()
		t.Fatalf("SELECT in read-only tx failed: one=%d err=%v", one, err)
	}
	_, err = roTx.ExecContext(ctx, "CREATE TABLE should_fail_ro (id UInt64) ORDER BY id")
	if !errors.Is(err, coordinatordb.ErrCodeReadOnly) {
		_ = roTx.Rollback()
		t.Fatalf("expected ErrCodeReadOnly in read-only tx, got %v", err)
	}
	_ = roTx.Rollback()
}

func TestLive_FullTextBM25AndHybridSearch(t *testing.T) {
	srv := getLiveServer(t)
	ctx := context.Background()

	client, err := coordinatordb.Open(&coordinatordb.Options{Addr: srv.httpURL})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer client.Close()

	tbl := uniqueTable("go_bm25")
	defer func() { _ = client.Exec(ctx, "DROP TABLE IF EXISTS "+tbl) }()

	if err := client.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE %s (
			id UInt64,
			body String,
			embedding Array(Float32),
			INDEX idx_ft body TYPE full_text('simple')
		) ORDER BY id
	`, tbl)); err != nil {
		t.Fatalf("CREATE TABLE with full_text failed: %v", err)
	}

	batch, err := client.PrepareBatch(ctx, fmt.Sprintf("INSERT INTO %s (id, body, embedding)", tbl))
	if err != nil {
		t.Fatalf("PrepareBatch failed: %v", err)
	}
	defer batch.Abort()
	_ = batch.Append(uint64(1), "CoordinatorDB columnar SQL analytics engine with BM25 search", []float32{0.9, 0.1, 0.0})
	_ = batch.Append(uint64(2), "Vector similarity HNSW search and Reciprocal Rank Fusion", []float32{0.6, 0.4, 0.0})
	_ = batch.Append(uint64(3), "Fresh sourdough bread baking guide", []float32{0.0, 0.0, 1.0})
	if err := batch.Send(); err != nil {
		t.Fatalf("batch.Send failed: %v", err)
	}

	type Hit struct {
		ID    uint64  `cdb:"id"`
		Score float64 `cdb:"score"`
	}
	hits, err := coordinatordb.QueryAll[Hit](ctx, client,
		fmt.Sprintf("SELECT id, bm25(body, ?) AS score FROM %s ORDER BY score DESC LIMIT 2", tbl),
		coordinatordb.WithArgs("columnar BM25 search"),
		coordinatordb.WithReadOnly(),
	)
	if err != nil {
		t.Fatalf("BM25 query failed: %v", err)
	}
	if len(hits) == 0 || hits[0].ID != 1 {
		t.Fatalf("expected doc 1 as top BM25 hit, got %+v", hits)
	}
}

func TestLive_StatefulSessionAndInteractiveTx(t *testing.T) {
	srv := getLiveServer(t)
	ctx := context.Background()

	client, err := coordinatordb.Open(&coordinatordb.Options{
		Addr:           srv.httpURL,
		SessionTimeout: 60 * time.Second,
	})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer client.Close()

	tbl := uniqueTable("go_sess_tx")
	altDB := uniqueTable("go_sess_db")
	defer func() {
		_ = client.Exec(ctx, "DROP TABLE IF EXISTS "+tbl)
		_ = client.Exec(ctx, "DROP DATABASE IF EXISTS "+altDB)
	}()

	if err := client.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (id UInt64, note String) ORDER BY id", tbl)); err != nil {
		t.Fatalf("CREATE TABLE failed: %v", err)
	}
	if err := client.Exec(ctx, "CREATE DATABASE "+altDB); err != nil {
		t.Fatalf("CREATE DATABASE failed: %v", err)
	}

	// 1. Stateful Session: USE <db>, temporary table, PREPARE/EXECUTE/DEALLOCATE
	sess, err := client.NewSession(coordinatordb.WithSessionTimeout(60 * time.Second))
	if err != nil {
		t.Fatalf("NewSession failed: %v", err)
	}
	defer sess.Close(ctx)

	if err := sess.Exec(ctx, "USE "+altDB); err != nil {
		t.Fatalf("sess USE failed: %v", err)
	}
	gotDB, err := coordinatordb.QueryOne[string](ctx, sess, "SELECT current_database()")
	if err != nil || gotDB != altDB {
		t.Fatalf("expected session current_database()=%q, got %q (err=%v)", altDB, gotDB, err)
	}

	if err := sess.Exec(ctx, "CREATE TEMPORARY TABLE tmp_items (id UInt64, v String)"); err != nil {
		t.Fatalf("CREATE TEMPORARY TABLE failed: %v", err)
	}
	if err := sess.Exec(ctx, "INSERT INTO tmp_items VALUES (1, 'one'), (2, 'two')"); err != nil {
		t.Fatalf("INSERT tmp_items failed: %v", err)
	}
	tmpCnt, err := coordinatordb.QueryOne[uint64](ctx, sess, "SELECT count() FROM tmp_items")
	if err != nil || tmpCnt != 2 {
		t.Fatalf("expected 2 temp rows, got %d (err=%v)", tmpCnt, err)
	}

	if err := sess.Exec(ctx, "PREPARE add_nums AS SELECT $1 + $2 AS total"); err != nil {
		t.Fatalf("PREPARE failed: %v", err)
	}
	sum, err := coordinatordb.QueryOne[int64](ctx, sess, "EXECUTE add_nums(19, 23)")
	if err != nil || sum != 42 {
		t.Fatalf("EXECUTE prepared failed: sum=%d err=%v", sum, err)
	}
	if err := sess.Exec(ctx, "DEALLOCATE add_nums"); err != nil {
		t.Fatalf("DEALLOCATE failed: %v", err)
	}
	if err := sess.Close(ctx); err != nil {
		t.Fatalf("sess.Close failed: %v", err)
	}

	// 2. Interactive Client.BeginTx: read-your-own-writes + MVCC snapshot isolation + Tx.PrepareBatch
	tx, err := client.BeginTx(ctx)
	if err != nil {
		t.Fatalf("BeginTx failed: %v", err)
	}
	defer tx.Rollback(ctx)

	if !tx.InTransaction() {
		t.Fatalf("expected tx.InTransaction() == true after BeginTx")
	}
	if err := tx.Exec(fmt.Sprintf("INSERT INTO %s VALUES (?, ?)", tbl), 1, "uncommitted"); err != nil {
		t.Fatalf("tx.Exec failed: %v", err)
	}

	// Inside tx: sees row 1 immediately!
	inTxCnt, err := coordinatordb.QueryOne[uint64](ctx, tx, fmt.Sprintf("SELECT count() FROM %s", tbl))
	if err != nil || inTxCnt != 1 {
		t.Fatalf("expected read-your-own-writes count=1 inside tx, got %d (err=%v)", inTxCnt, err)
	}

	// Outside tx: MVCC snapshot isolation hides uncommitted row 1!
	outTxCnt, err := coordinatordb.QueryOne[uint64](ctx, client, fmt.Sprintf("SELECT count() FROM %s", tbl))
	if err != nil || outTxCnt != 0 {
		t.Fatalf("expected outside reader to see 0 rows before commit, got %d (err=%v)", outTxCnt, err)
	}

	// Stream a batch inside the open transaction
	txBatch, err := tx.PrepareBatch(ctx, fmt.Sprintf("INSERT INTO %s (id, note)", tbl))
	if err != nil {
		t.Fatalf("tx.PrepareBatch failed: %v", err)
	}
	_ = txBatch.Append(uint64(2), "from_batch")
	_ = txBatch.Append(uint64(3), "from_batch_2")
	if err := txBatch.Send(); err != nil {
		t.Fatalf("txBatch.Send failed: %v", err)
	}

	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("tx.Commit failed: %v", err)
	}

	// Now outside reader sees all 3 rows!
	afterCommitCnt, err := coordinatordb.QueryOne[uint64](ctx, client, fmt.Sprintf("SELECT count() FROM %s", tbl))
	if err != nil || afterCommitCnt != 3 {
		t.Fatalf("expected 3 rows after commit, got %d (err=%v)", afterCommitCnt, err)
	}

	// 3. Read-only transaction allows SELECT and rejects INSERT with ErrCodeReadOnly
	roTx, err := client.BeginTx(ctx, coordinatordb.WithTxReadOnly())
	if err != nil {
		t.Fatalf("BeginTx(ReadOnly) failed: %v", err)
	}
	defer roTx.Rollback(ctx)
	roCnt, err := coordinatordb.QueryOne[uint64](ctx, roTx, fmt.Sprintf("SELECT count() FROM %s", tbl))
	if err != nil || roCnt != 3 {
		t.Fatalf("SELECT in read-only tx failed: cnt=%d err=%v", roCnt, err)
	}
	if err := roTx.Exec(fmt.Sprintf("INSERT INTO %s VALUES (99, 'denied')", tbl)); !errors.Is(err, coordinatordb.ErrCodeReadOnly) {
		t.Fatalf("expected ErrCodeReadOnly in read-only tx, got %v", err)
	}
	_ = roTx.Rollback(ctx)

	// 4. Panic inside client.Tx rolls back automatically
	func() {
		defer func() {
			if r := recover(); r == nil {
				t.Fatalf("expected panic to propagate")
			}
		}()
		_ = client.Tx(ctx, func(tx *coordinatordb.Tx) error {
			if err := tx.Exec(fmt.Sprintf("INSERT INTO %s VALUES (777, 'panicked')", tbl)); err != nil {
				return err
			}
			panic("boom")
		})
	}()
	afterPanicCnt, err := coordinatordb.QueryOne[uint64](ctx, client, fmt.Sprintf("SELECT count() FROM %s", tbl))
	if err != nil || afterPanicCnt != 3 {
		t.Fatalf("expected panic rollback to leave 3 rows, got %d (err=%v)", afterPanicCnt, err)
	}
}

func TestLive_DatabaseSQLInteractiveTxAndMetadata(t *testing.T) {
	srv := getLiveServer(t)
	ctx := context.Background()

	db, err := stdlib.OpenDB(&coordinatordb.Options{Addr: srv.httpURL})
	if err != nil {
		t.Fatalf("OpenDB failed: %v", err)
	}
	defer db.Close()

	tbl := uniqueTable("go_sqlt_tx")
	defer func() { _, _ = db.ExecContext(ctx, "DROP TABLE IF EXISTS "+tbl) }()

	if _, err := db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id UInt64, code FixedString(4), price Decimal(12, 2)) ORDER BY id", tbl)); err != nil {
		t.Fatalf("CREATE TABLE failed: %v", err)
	}

	// LevelSerializable must be rejected
	if _, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable}); err == nil {
		t.Fatalf("expected LevelSerializable to fail")
	}

	// Interactive sql.Tx supports read-your-own-writes + sql.Named inside tx
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		t.Fatalf("BeginTx failed: %v", err)
	}
	if _, err := tx.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s VALUES (?, ?, ?)", tbl), 1, "ABCD", coordinatordb.MustDecimal("19.95")); err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx.ExecContext failed: %v", err)
	}

	// Read-your-own-writes with sql.Named inside the open sql.Tx!
	var cnt uint64
	if err := tx.QueryRowContext(ctx,
		fmt.Sprintf("SELECT count() FROM %s WHERE price >= {min:Decimal(12, 2)}", tbl),
		sql.Named("min", coordinatordb.MustDecimal("10.00")),
	).Scan(&cnt); err != nil || cnt != 1 {
		_ = tx.Rollback()
		t.Fatalf("read-your-own-writes in sql.Tx failed: cnt=%d err=%v", cnt, err)
	}

	// Outside reader sees 0 rows until commit
	var outsideCnt uint64
	if err := db.QueryRowContext(ctx, fmt.Sprintf("SELECT count() FROM %s", tbl)).Scan(&outsideCnt); err != nil || outsideCnt != 0 {
		_ = tx.Rollback()
		t.Fatalf("expected outside reader to see 0 rows, got %d (err=%v)", outsideCnt, err)
	}

	if err := tx.Commit(); err != nil {
		t.Fatalf("tx.Commit failed: %v", err)
	}

	// Verify ColumnTypes: UInt64 has no DecimalSize, FixedString(4) has Length=4, Decimal(12,2) has DecimalSize=(12,2)
	rows, err := db.QueryContext(ctx, fmt.Sprintf("SELECT id, code, price FROM %s", tbl))
	if err != nil {
		t.Fatalf("QueryContext failed: %v", err)
	}
	defer rows.Close()
	cts, err := rows.ColumnTypes()
	if err != nil || len(cts) != 3 {
		t.Fatalf("ColumnTypes failed: %v", err)
	}
	if _, _, ok := cts[0].DecimalSize(); ok {
		t.Fatalf("expected UInt64 DecimalSize ok=false")
	}
	if l, ok := cts[1].Length(); !ok || l != 4 {
		t.Fatalf("expected FixedString(4) Length=(4, true), got (%d, %v)", l, ok)
	}
	if p, s, ok := cts[2].DecimalSize(); !ok || p != 12 || s != 2 {
		t.Fatalf("expected Decimal(12, 2) DecimalSize=(12, 2, true), got (%d, %d, %v)", p, s, ok)
	}
}

type externalCountingTransport struct {
	inner coordinatordb.Transport
	calls *atomic.Int32
}

func (e *externalCountingTransport) Ping(ctx context.Context) (coordinatordb.PingResult, error) {
	e.calls.Add(1)
	return e.inner.Ping(ctx)
}
func (e *externalCountingTransport) Execute(ctx context.Context, req *coordinatordb.ExecuteRequest) (*coordinatordb.ExecuteResponse, error) {
	e.calls.Add(1)
	return e.inner.Execute(ctx, req)
}
func (e *externalCountingTransport) Insert(ctx context.Context, req *coordinatordb.InsertRequest) error {
	e.calls.Add(1)
	return e.inner.Insert(ctx, req)
}
func (e *externalCountingTransport) CloseSession(ctx context.Context, sessionID string) error {
	e.calls.Add(1)
	return e.inner.CloseSession(ctx, sessionID)
}
func (e *externalCountingTransport) Close() error {
	return e.inner.Close()
}

func TestLive_FixedEdgeCasesAndRichTypes(t *testing.T) {
	srv := getLiveServer(t)
	ctx := context.Background()

	var calls atomic.Int32
	client, err := coordinatordb.Open(&coordinatordb.Options{
		Addr: srv.httpURL,
		Retry: &coordinatordb.RetryPolicy{
			MaxRetries:     2,
			InitialBackoff: 10 * time.Millisecond,
		},
		WrapTransport: func(inner coordinatordb.Transport) coordinatordb.Transport {
			return &externalCountingTransport{inner: inner, calls: &calls}
		},
	})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer client.Close()

	tbl := uniqueTable("go_rich_edge")
	defer func() { _ = client.Exec(ctx, "DROP TABLE IF EXISTS "+tbl) }()

	if err := client.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE %s (
			id UInt64,
			ndec Nullable(Decimal(38, 10)),
			nbig Nullable(Int128),
			nuuid Nullable(UUID),
			ndate Nullable(Date),
			ip4 IPv4,
			ip6 IPv6,
			arr Array(Int64),
			mp Map(String, Int64),
			js JSON
		) ORDER BY id
	`, tbl)); err != nil {
		t.Fatalf("CREATE TABLE failed: %v", err)
	}

	type RichRow struct {
		ID    uint64                                    `cdb:"id"`
		NDec  coordinatordb.Null[coordinatordb.Decimal] `cdb:"ndec"`
		NBig  coordinatordb.Null[coordinatordb.BigInt]  `cdb:"nbig"`
		NUUID coordinatordb.Null[coordinatordb.UUID]    `cdb:"nuuid"`
		NDate coordinatordb.Null[coordinatordb.Date]    `cdb:"ndate"`
		IP4   netip.Addr                                `cdb:"ip4"`
		IP6   netip.Addr                                `cdb:"ip6"`
		Arr   []int64                                   `cdb:"arr"`
		MP    map[string]int64                          `cdb:"mp"`
		JS    map[string]any                            `cdb:"js"`
	}

	dec38 := coordinatordb.MustDecimal("12345678901234567890123456.1234567891")
	big128, _ := coordinatordb.ParseBigInt("-170141183460469231731687303715884105727")
	uid := coordinatordb.MustUUID("550e8400-e29b-41d4-a716-446655440000")
	dt := coordinatordb.NewDate(2026, time.December, 20)
	ip4 := netip.MustParseAddr("192.168.10.5")
	ip6 := netip.MustParseAddr("2001:db8::1")

	// 1. Insert with Null[Decimal(38,10)], Null[BigInt], Null[UUID], Null[Date] via positional '?'
	err = client.Exec(ctx,
		fmt.Sprintf("INSERT INTO %s VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", tbl),
		coordinatordb.WithArgs(
			uint64(1),
			coordinatordb.NewNull(dec38),
			coordinatordb.NewNull(big128),
			coordinatordb.NewNull(uid),
			coordinatordb.NewNull(dt),
			ip4,
			ip6,
			[]int64{10, 20, 30},
			map[string]int64{"alpha": 1, "beta": 2},
			`{"role":"admin","tier":3}`,
		),
	)
	if err != nil {
		t.Fatalf("INSERT row 1 failed: %v", err)
	}

	// 2. Insert Array + Map via FormatTSV streaming batch (previously broken via fmt.Sprint!)
	tsvBatch, err := client.PrepareBatch(ctx,
		fmt.Sprintf("INSERT INTO %s (id, ndec, nbig, nuuid, ndate, ip4, ip6, arr, mp, js)", tbl),
		coordinatordb.WithBatchFormat(coordinatordb.FormatTSV),
	)
	if err != nil {
		t.Fatalf("PrepareBatch TSV failed: %v", err)
	}
	defer tsvBatch.Abort()
	if err := tsvBatch.Append(
		uint64(2),
		coordinatordb.NullOf[coordinatordb.Decimal](),
		coordinatordb.NullOf[coordinatordb.BigInt](),
		coordinatordb.NullOf[coordinatordb.UUID](),
		coordinatordb.NullOf[coordinatordb.Date](),
		ip4,
		ip6,
		[]int64{-1, 0, 99},
		map[string]int64{"k": 7},
		`{"ok":true}`,
	); err != nil {
		t.Fatalf("tsvBatch.Append failed: %v", err)
	}
	if err := tsvBatch.Send(); err != nil {
		t.Fatalf("tsvBatch.Send failed: %v", err)
	}

	got, err := coordinatordb.QueryAll[RichRow](ctx, client, fmt.Sprintf("SELECT * FROM %s ORDER BY id", tbl), coordinatordb.WithReadOnly())
	if err != nil {
		t.Fatalf("QueryAll RichRow failed: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("expected 2 rows, got %d", len(got))
	}
	if !got[0].NDec.Valid || got[0].NDec.V.String() != dec38.String() {
		t.Fatalf("row1 NDec mismatch: %+v", got[0].NDec)
	}
	if !got[0].NBig.Valid || got[0].NBig.V.String() != big128.String() {
		t.Fatalf("row1 NBig mismatch: %+v", got[0].NBig)
	}
	if !got[0].NUUID.Valid || got[0].NUUID.V != uid || !got[0].NDate.Valid || got[0].NDate.V != dt {
		t.Fatalf("row1 NUUID/NDate mismatch: %+v %+v", got[0].NUUID, got[0].NDate)
	}
	if got[0].IP4 != ip4 || got[0].IP6 != ip6 {
		t.Fatalf("row1 IP mismatch: ip4=%v ip6=%v", got[0].IP4, got[0].IP6)
	}
	if got[0].JS["role"] != "admin" || got[0].JS["tier"] != float64(3) {
		t.Fatalf("row1 JSON->map[string]any mismatch: %#v", got[0].JS)
	}
	if got[1].NDec.Valid || got[1].NBig.Valid || got[1].NUUID.Valid || got[1].NDate.Valid {
		t.Fatalf("row2 expected NULLs, got %+v", got[1])
	}
	if len(got[1].Arr) != 3 || got[1].Arr[2] != 99 || got[1].MP["k"] != 7 {
		t.Fatalf("row2 TSV Array/Map mismatch: arr=%v mp=%v", got[1].Arr, got[1].MP)
	}

	// 3. Dollar-quoted string containing '?' with positional argument
	dq, err := coordinatordb.QueryOne[string](ctx, client,
		"SELECT concat($$question ? inside$$, ' - ', ?)",
		coordinatordb.WithArgs("ok"),
	)
	if err != nil || dq != "question ? inside - ok" {
		t.Fatalf("dollar-quoted query failed: dq=%q err=%v", dq, err)
	}

	// 4. Tuple scanned directly into a Go struct via QueryRow.Scan
	type Pair struct {
		Name  string
		Score int64
	}
	var pair Pair
	if err := client.QueryRow(ctx, "SELECT ('alice', 42)", coordinatordb.WithReadOnly()).Scan(&pair); err != nil || pair.Name != "alice" || pair.Score != 42 {
		t.Fatalf("Tuple scan failed: pair=%+v err=%v", pair, err)
	}

	// 5. Array(Int64) passed as named HTTP param (previously broken via fmt.Sprint!)
	arrLen, err := coordinatordb.QueryOne[uint64](ctx, client,
		"SELECT length({nums:Array(Int64)})",
		coordinatordb.WithParam("nums", []int64{10, 20, 30, 40}),
		coordinatordb.WithReadOnly(),
	)
	if err != nil || arrLen != 4 {
		t.Fatalf("Array WithParam failed: len=%d err=%v", arrLen, err)
	}

	if calls.Load() == 0 {
		t.Fatalf("expected WrapTransport to observe live calls")
	}
}

func TestLive_NullRichTypesSessionHelpersAndMultiEndpointFailover(t *testing.T) {
	srv := getLiveServer(t)
	ctx := context.Background()

	// 1. Multi-host DSN failover: dead port first, live server second!
	deadPort, err := freeTCPPort()
	if err != nil {
		t.Fatalf("freeTCPPort: %v", err)
	}
	liveHostPort := strings.TrimPrefix(srv.httpURL, "http://")
	multiDSN := fmt.Sprintf("coordinatordb://127.0.0.1:%d,%s/default", deadPort, liveHostPort)
	client, err := coordinatordb.OpenDSN(multiDSN)
	if err != nil {
		t.Fatalf("OpenDSN multi-host failed: %v", err)
	}
	defer client.Close()

	pingRes, err := client.Ping(ctx)
	if err != nil {
		t.Fatalf("multi-host Ping failover failed: %v", err)
	}
	if !pingRes.OK || pingRes.Message != "Ok." || pingRes.Latency < 0 || pingRes.Endpoint != srv.httpURL {
		t.Fatalf("unexpected failover PingResult: %+v (want Endpoint=%q)", pingRes, srv.httpURL)
	}

	tbl := uniqueTable("go_null_rich")
	defer func() { _ = client.Exec(ctx, "DROP TABLE IF EXISTS "+tbl) }()

	if err := client.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE %s (
			id UInt64,
			njson Nullable(JSON),
			note String
		) ORDER BY id
	`, tbl)); err != nil {
		t.Fatalf("CREATE TABLE failed: %v", err)
	}

	// 2. Session.InsertReader + Session.Export + Session.Tx + SavepointContext + ErrSessionBusy
	sess, err := client.NewSession(coordinatordb.WithSessionTimeout(60 * time.Second))
	if err != nil {
		t.Fatalf("NewSession failed: %v", err)
	}
	defer sess.Close(ctx)

	if err := sess.Tx(ctx, func(tx *coordinatordb.Tx) error {
		if err := tx.Exec(fmt.Sprintf("INSERT INTO %s VALUES (?, ?, ?)", tbl), 1, `{"env":"prod","count":5}`, "kept"); err != nil {
			return err
		}
		if err := tx.SavepointContext(ctx, "sp_ctx"); err != nil {
			return err
		}
		if err := tx.Exec(fmt.Sprintf("INSERT INTO %s VALUES (?, ?, ?)", tbl), 2, nil, "rolled_back"); err != nil {
			return err
		}
		if err := tx.RollbackToContext(ctx, "sp_ctx"); err != nil {
			return err
		}
		return tx.ReleaseSavepointContext(ctx, "sp_ctx")
	}, coordinatordb.WithTxRetries(2)); err != nil {
		t.Fatalf("sess.Tx failed: %v", err)
	}

	if err := sess.InsertReader(ctx, "INSERT INTO "+tbl, coordinatordb.FormatJSONLines,
		strings.NewReader("{\"id\":2,\"njson\":null,\"note\":\"from_jsonl\"}\n"),
	); err != nil {
		t.Fatalf("sess.InsertReader failed: %v", err)
	}

	var exported bytes.Buffer
	if _, err := sess.Export(ctx, fmt.Sprintf("SELECT id, note FROM %s ORDER BY id", tbl), coordinatordb.FormatJSONLines, &exported); err != nil {
		t.Fatalf("sess.Export failed: %v", err)
	}
	if !strings.Contains(exported.String(), `"from_jsonl"`) {
		t.Fatalf("unexpected sess.Export output: %q", exported.String())
	}

	// Active stream guard on live Session
	openRows, err := sess.Query(ctx, fmt.Sprintf("SELECT id, njson, note FROM %s ORDER BY id", tbl))
	if err != nil {
		t.Fatalf("sess.Query failed: %v", err)
	}
	if err := sess.Exec(ctx, "SELECT 1"); !errors.Is(err, coordinatordb.ErrSessionBusy) {
		_ = openRows.Close()
		t.Fatalf("expected ErrSessionBusy while Rows is open on live Session, got %v", err)
	}

	type NullJSONRow struct {
		ID    uint64                             `cdb:"id"`
		NJSON coordinatordb.Null[map[string]any] `cdb:"njson"`
		Note  string                             `cdb:"note"`
	}
	rowsData, err := coordinatordb.CollectRows(openRows, coordinatordb.RowToStructByName[NullJSONRow])
	if err != nil {
		t.Fatalf("CollectRows NullJSONRow failed: %v", err)
	}
	if len(rowsData) != 2 {
		t.Fatalf("expected 2 rows, got %d", len(rowsData))
	}
	if !rowsData[0].NJSON.Valid || rowsData[0].NJSON.V["env"] != "prod" || rowsData[0].NJSON.V["count"] != float64(5) {
		t.Fatalf("row0 Null[map[string]any] mismatch: %+v", rowsData[0].NJSON)
	}
	if rowsData[1].NJSON.Valid {
		t.Fatalf("row1 expected NULL njson, got %+v", rowsData[1].NJSON)
	}

	// Session is free again after CollectRows closed openRows
	if err := sess.Exec(ctx, "SELECT 1"); err != nil {
		t.Fatalf("expected sess.Exec to succeed after Rows closed, got %v", err)
	}
}
