package coordinatordb

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestClientMockHTTPFlows(t *testing.T) {
	ctx := context.Background()

	var mu sync.Mutex
	var lastMethod, lastQuery, lastBody, lastAuth, lastUA, lastProxyHdr string
	var sessionClosed bool
	var requestCount atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestCount.Add(1)
		b, _ := io.ReadAll(r.Body)

		mu.Lock()
		lastMethod = r.Method
		lastQuery = r.URL.RawQuery
		lastAuth = r.Header.Get("Authorization")
		lastUA = r.Header.Get("User-Agent")
		lastProxyHdr = r.Header.Get("X-Proxy-Token")
		lastBody = string(b)
		if r.URL.Query().Get("session_close") == "1" {
			sessionClosed = true
		}
		mu.Unlock()

		if r.URL.Path == "/ping" || (r.Method == http.MethodGet && r.URL.Query().Get("query") == "") {
			_, _ = w.Write([]byte("Ok.\n"))
			return
		}
		if r.URL.Query().Get("session_close") == "1" {
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.URL.Query().Get("session_id") != "" {
			sqlText := strings.TrimSpace(string(b))
			if sqlText == "" {
				sqlText = strings.TrimSpace(r.URL.Query().Get("query"))
			}
			upper := strings.ToUpper(sqlText)
			if strings.HasPrefix(upper, "BEGIN") || strings.HasPrefix(upper, "INSERT") || strings.HasPrefix(upper, "SAVEPOINT") || strings.HasPrefix(upper, "RELEASE") || strings.HasPrefix(upper, "ROLLBACK TO") {
				w.Header().Set("X-CoordinatorDB-In-Transaction", "1")
				w.WriteHeader(http.StatusOK)
				return
			}
			if strings.HasPrefix(upper, "COMMIT") || strings.HasPrefix(upper, "ROLLBACK") {
				w.Header().Set("X-CoordinatorDB-In-Transaction", "0")
				w.WriteHeader(http.StatusOK)
				return
			}
			w.Header().Set("X-CoordinatorDB-In-Transaction", "1")
			w.Header().Set("Content-Type", "text/tab-separated-values; charset=UTF-8; header=present")
			_, _ = w.Write([]byte("cnt\nUInt64\n1\n"))
			return
		}
		if strings.Contains(string(b), "FAIL_TABLE") {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte("CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: Unknown table missing"))
			return
		}
		if strings.HasPrefix(r.URL.Query().Get("query"), "INSERT INTO") {
			w.WriteHeader(http.StatusOK)
			return
		}
		if strings.Contains(string(b), "FORMAT json_lines") || strings.Contains(r.URL.Query().Get("query"), "FORMAT json_lines") {
			w.Header().Set("Content-Type", "application/x-ndjson; charset=UTF-8")
			_, _ = w.Write([]byte("{\"id\":1}\n{\"id\":2}\n"))
			return
		}
		w.Header().Set("Content-Type", "text/tab-separated-values; charset=UTF-8; header=present")
		_, _ = w.Write([]byte("id\tkind\tamount\nUInt64\tString\tDecimal(12, 2)\n1\tpurchase\t19.99\n2\tsignup\t0.00\n"))
	}))
	defer srv.Close()

	client, err := NewClient(&Options{
		Addr:       srv.URL,
		Database:   "shop",
		Auth:       Auth{Username: "analyst", Password: "secret"},
		ClientName: "test-agent/1.0",
		Headers:    map[string]string{"X-Proxy-Token": "tok-123"},
	})
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	defer client.Close()

	// Ping with credentials hits "/"
	if client.IsClosed() || client.Transport() == nil {
		t.Fatalf("expected open client with non-nil transport")
	}
	pingRes, err := client.Ping(ctx)
	if err != nil {
		t.Fatalf("Ping failed: %v", err)
	}
	if !pingRes.OK || pingRes.Message != "Ok." || pingRes.Latency < 0 || pingRes.Endpoint != srv.URL {
		t.Fatalf("unexpected PingResult: %+v (want Endpoint=%q)", pingRes, srv.URL)
	}
	if lastAuth == "" || lastUA != "test-agent/1.0" || lastProxyHdr != "tok-123" {
		t.Fatalf("unexpected headers: auth=%q ua=%q proxy=%q", lastAuth, lastUA, lastProxyHdr)
	}

	// Query + All[Event] + ResponseMeta
	type Event struct {
		ID     uint64  `cdb:"id"`
		Kind   string  `cdb:"kind"`
		Amount Decimal `cdb:"amount"`
	}
	qRes, err := client.Query(ctx,
		"SELECT id, kind, amount FROM events WHERE id >= {min:UInt64}",
		WithParam("min", 1),
		WithReadOnly(),
	)
	if err != nil {
		t.Fatalf("Query failed: %v", err)
	}
	if qRes.Meta().Endpoint != srv.URL || qRes.Meta().HTTPStatus != 200 || qRes.Meta().InTransaction != nil {
		t.Fatalf("unexpected QueryResult Meta: %+v", qRes.Meta())
	}
	events, err := All[Event](qRes)
	if err != nil {
		t.Fatalf("All[Event] failed: %v", err)
	}
	if lastMethod != http.MethodGet {
		t.Fatalf("expected GET for WithReadOnly, got %s", lastMethod)
	}
	if !strings.Contains(lastQuery, "database=shop") || !strings.Contains(lastQuery, "param_min=1") {
		t.Fatalf("unexpected query string: %s", lastQuery)
	}
	if len(events) != 2 || events[0].ID != 1 || events[0].Kind != "purchase" || events[0].Amount.String() != "19.99" {
		t.Fatalf("unexpected events: %+v", events)
	}

	// Column[T] by name and by 0-based index, plus First[T] and AllMaps
	qRes2, err := client.Query(ctx, "SELECT id, kind, amount FROM events")
	if err != nil {
		t.Fatalf("Query 2 failed: %v", err)
	}
	kinds, err := Column[string](qRes2, "kind")
	if err != nil || len(kinds) != 2 || kinds[0] != "purchase" || kinds[1] != "signup" {
		t.Fatalf("Column[string](kind) failed: %v err=%v", kinds, err)
	}

	qRes3, err := client.Query(ctx, "SELECT id, kind, amount FROM events")
	if err != nil {
		t.Fatalf("Query 3 failed: %v", err)
	}
	ids, err := Column[uint64](qRes3, 0)
	if err != nil || len(ids) != 2 || ids[0] != 1 || ids[1] != 2 {
		t.Fatalf("Column[uint64](0) failed: %v err=%v", ids, err)
	}

	qRes4, err := client.Query(ctx, "SELECT id, kind, amount FROM events")
	if err != nil {
		t.Fatalf("Query 4 failed: %v", err)
	}
	firstEv, ok, err := First[Event](qRes4)
	if err != nil || !ok || firstEv.ID != 1 {
		t.Fatalf("First[Event] failed: ev=%+v ok=%v err=%v", firstEv, ok, err)
	}

	qRes5, err := client.Query(ctx, "SELECT id, kind, amount FROM events")
	if err != nil {
		t.Fatalf("Query 5 failed: %v", err)
	}
	maps, err := qRes5.AllMaps()
	if err != nil || len(maps) != 2 || maps[1]["kind"] != "signup" {
		t.Fatalf("AllMaps failed: %#v err=%v", maps, err)
	}

	// Query rejects incompatible WithFormat
	if _, err := client.Query(ctx, "SELECT 1", WithFormat(FormatJSONLines)); err == nil {
		t.Fatalf("expected Query with FormatJSONLines to return an error")
	}

	// Typed server error (*SQLError + *Error + ErrCodeUnknownTable)
	_, err = client.Exec(ctx, "SELECT * FROM FAIL_TABLE")
	if !errors.Is(err, ErrCodeUnknownTable) || !IsSQLError(err) {
		t.Fatalf("expected *SQLError with ErrCodeUnknownTable, got %T: %v", err, err)
	}

	// Export -> *ExportResult (Bytes, WriteTo, SaveTo, Meta)
	exp1, err := client.Export(ctx, "SELECT id FROM events", FormatJSONLines)
	if err != nil {
		t.Fatalf("Export failed: %v", err)
	}
	if exp1.Format() != FormatJSONLines || exp1.Meta().Endpoint != srv.URL || exp1.Meta().HTTPStatus != 200 {
		t.Fatalf("unexpected ExportResult metadata: fmt=%q meta=%+v", exp1.Format(), exp1.Meta())
	}
	expBytes, err := exp1.Bytes()
	if err != nil || !strings.Contains(string(expBytes), `{"id":1}`) {
		t.Fatalf("ExportResult.Bytes failed: err=%v body=%q", err, string(expBytes))
	}

	exp2, err := client.Export(ctx, "SELECT id FROM events", FormatJSONLines)
	if err != nil {
		t.Fatalf("Export 2 failed: %v", err)
	}
	var wtBuf bytes.Buffer
	n, err := exp2.WriteTo(&wtBuf)
	if err != nil || n == 0 || !strings.Contains(wtBuf.String(), `{"id":2}`) {
		t.Fatalf("ExportResult.WriteTo failed: n=%d err=%v body=%q", n, err, wtBuf.String())
	}

	exp3, err := client.Export(ctx, "SELECT id FROM events", FormatJSONLines)
	if err != nil {
		t.Fatalf("Export 3 failed: %v", err)
	}
	outPath := filepath.Join(t.TempDir(), "out.ndjson")
	saved, err := exp3.SaveTo(outPath)
	if err != nil || saved == 0 {
		t.Fatalf("ExportResult.SaveTo failed: saved=%d err=%v", saved, err)
	}
	fileBytes, err := os.ReadFile(outPath)
	if err != nil || !strings.Contains(string(fileBytes), `{"id":1}`) {
		t.Fatalf("saved export file mismatch: %q err=%v", string(fileBytes), err)
	}

	// Streaming Batch with table name, WithBatchColumns, auto-flush batchSize=2, AppendMap, Send() -> *InsertResult
	batch, err := client.Batch(ctx, "events", WithBatchColumns("id", "kind", "amount"), WithBatchSize(2))
	if err != nil {
		t.Fatalf("Batch failed: %v", err)
	}
	defer batch.Abort()

	for i := uint64(1); i <= 4; i++ {
		if err := batch.AppendStruct(&Event{ID: i, Kind: "ev", Amount: MustDecimal("1.50")}); err != nil {
			t.Fatalf("AppendStruct %d failed: %v", i, err)
		}
	}
	if err := batch.AppendMap(map[string]any{"id": uint64(5), "kind": "map_ev", "amount": MustDecimal("2.50")}); err != nil {
		t.Fatalf("AppendMap failed: %v", err)
	}
	insertRes, err := batch.Send()
	if err != nil {
		t.Fatalf("Send failed: %v", err)
	}
	if insertRes.RowsSent != 5 || insertRes.Batches != 3 || insertRes.Meta().Endpoint != srv.URL || insertRes.Meta().HTTPStatus != 200 {
		t.Fatalf("unexpected InsertResult: %+v", insertRes)
	}

	// Insert with structs, maps, [][]any, io.Reader, []byte, string
	insStructs, err := client.Insert(ctx, "events", []Event{{ID: 1, Kind: "a", Amount: MustDecimal("1.00")}})
	if err != nil || insStructs.RowsSent != 1 {
		t.Fatalf("Insert([]Event) failed: %+v err=%v", insStructs, err)
	}
	insMaps, err := client.Insert(ctx, "events", []map[string]any{{"id": 1, "kind": "b"}})
	if err != nil || insMaps.RowsSent != 1 {
		t.Fatalf("Insert([]map) failed: %+v err=%v", insMaps, err)
	}
	insRows, err := client.Insert(ctx, "events", [][]any{{1, "c", MustDecimal("2.00")}}, WithInsertColumns("id", "kind", "amount"))
	if err != nil || insRows.RowsSent != 1 {
		t.Fatalf("Insert([][]any) failed: %+v err=%v", insRows, err)
	}
	insReader, err := client.Insert(ctx, "events", strings.NewReader("{\"id\":1}\n"), WithInsertFormat(FormatJSONLines))
	if err != nil || insReader.Batches != 1 {
		t.Fatalf("Insert(io.Reader) failed: %+v err=%v", insReader, err)
	}
	insBytes, err := client.Insert(ctx, "events", []byte("{\"id\":2}\n"), WithInsertFormat(FormatJSONLines))
	if err != nil || insBytes.Batches != 1 {
		t.Fatalf("Insert([]byte) failed: %+v err=%v", insBytes, err)
	}
	insStr, err := client.Insert(ctx, "events", "{\"id\":3}\n", WithInsertFormat(FormatJSONLines))
	if err != nil || insStr.Batches != 1 {
		t.Fatalf("Insert(string) failed: %+v err=%v", insStr, err)
	}

	// Interactive stateful HTTP session Transaction with WithSavepoint and read-your-own-writes
	err = client.Transaction(ctx, func(tx *Tx) error {
		if !tx.InTransaction() {
			t.Fatalf("expected tx.InTransaction() == true")
		}
		execRes, err := tx.Exec(ctx, "INSERT INTO events VALUES (?, ?, ?)", WithArgs(10, "buy", MustDecimal("9.99")))
		if err != nil {
			return err
		}
		if execRes.Meta().InTransaction == nil || !*execRes.Meta().InTransaction {
			t.Fatalf("expected ExecResult InTransaction=true inside tx, got %+v", execRes.Meta())
		}
		qRes, err := tx.Query(ctx, "SELECT count() FROM events")
		if err != nil {
			return err
		}
		cnt, err := Scalar[uint64](qRes)
		if err != nil || cnt != 1 {
			return errors.New("expected read-your-own-writes count=1")
		}
		return tx.WithSavepoint("sp1", func(tx *Tx) error {
			_, err := tx.Exec(ctx, "INSERT INTO events VALUES (11, 'sp', 1.00)")
			return err
		})
	})
	if err != nil {
		t.Fatalf("Transaction failed: %v", err)
	}
	mu.Lock()
	closed := sessionClosed
	mu.Unlock()
	if !closed {
		t.Fatalf("expected Transaction to close stateful server session via session_close=1")
	}
	_ = lastBody
}

func TestScopedClonesSharedTransportAndNonOwningClose(t *testing.T) {
	ctx := context.Background()

	var mu sync.Mutex
	var seen []struct {
		method string
		db     string
		hdr    string
	}
	var newConns atomic.Int32

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen = append(seen, struct {
			method string
			db     string
			hdr    string
		}{
			method: r.Method,
			db:     r.URL.Query().Get("database"),
			hdr:    r.Header.Get("X-Tenant"),
		})
		mu.Unlock()
		w.Header().Set("Content-Type", "text/tab-separated-values; charset=UTF-8; header=present")
		_, _ = w.Write([]byte("n\nUInt64\n1\n"))
	}))
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			newConns.Add(1)
		}
	}
	srv.Start()
	defer srv.Close()

	root, err := NewClient(&Options{
		Addr:     srv.URL,
		Database: "default",
		Headers:  map[string]string{"x-tenant": "root"},
	})
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	defer root.Close()

	// Derive immutable scoped clone with different DB, ReadOnly, case-insensitive header override, timeout, and hook.
	var cloneHookCalls atomic.Int32
	clone := root.
		WithDatabase("analytics").
		WithReadOnly().
		WithHeader("X-Tenant", "acme").
		WithTimeout(5 * time.Second).
		WithHook(Hooks{
			OnAfterResponse: func(_ context.Context, _ AfterResponseEvent) {
				cloneHookCalls.Add(1)
			},
		})

	// Verify immutability: root config is untouched.
	if root.Config().Database != "default" || root.Config().ReadOnly || root.Config().Headers["x-tenant"] != "root" || len(root.Config().Hooks) != 0 {
		t.Fatalf("parent client mutated by With* clones: %+v", root.Config())
	}
	if clone.Config().Database != "analytics" || !clone.Config().ReadOnly || clone.Config().Headers["X-Tenant"] != "acme" || len(clone.Config().Hooks) != 1 {
		t.Fatalf("unexpected clone config: %+v", clone.Config())
	}
	if clone.Transport() != root.Transport() {
		t.Fatalf("expected scoped clone to share the exact same Transport instance")
	}

	// Execute on root and clone — both share the exact same underlying HTTP keep-alive connection pool!
	r1, err := root.Query(ctx, "SELECT 1")
	if err != nil {
		t.Fatalf("root.Query failed: %v", err)
	}
	if _, err := Scalar[uint64](r1); err != nil {
		t.Fatalf("Scalar r1: %v", err)
	}

	r2, err := clone.Query(ctx, "SELECT 1")
	if err != nil {
		t.Fatalf("clone.Query failed: %v", err)
	}
	if _, err := Scalar[uint64](r2); err != nil {
		t.Fatalf("Scalar r2: %v", err)
	}

	if cloneHookCalls.Load() != 1 {
		t.Fatalf("expected clone hook to fire once (not on root), got %d", cloneHookCalls.Load())
	}

	// Closing scoped clone MUST NOT close root's shared transport!
	if err := clone.Close(); err != nil {
		t.Fatalf("clone.Close failed: %v", err)
	}
	if !clone.IsClosed() || root.IsClosed() {
		t.Fatalf("expected clone.IsClosed()=true and root.IsClosed()=false, got clone=%v root=%v", clone.IsClosed(), root.IsClosed())
	}
	if _, err := clone.Query(ctx, "SELECT 1"); !errors.Is(err, ErrClosed) {
		t.Fatalf("expected ErrClosed on closed clone, got %v", err)
	}

	// Root still works cleanly on the SAME keep-alive connection!
	r3, err := root.Query(ctx, "SELECT 1")
	if err != nil {
		t.Fatalf("root.Query after clone.Close failed: %v", err)
	}
	if _, err := Scalar[uint64](r3); err != nil {
		t.Fatalf("Scalar r3: %v", err)
	}
	if newConns.Load() != 1 {
		t.Fatalf("expected root and clone to share 1 keep-alive connection, opened %d", newConns.Load())
	}

	mu.Lock()
	defer mu.Unlock()
	if len(seen) != 3 {
		t.Fatalf("expected 3 requests, got %d", len(seen))
	}
	if seen[0].db != "default" || seen[0].method != http.MethodPost || seen[0].hdr != "root" {
		t.Fatalf("unexpected req 0: %+v", seen[0])
	}
	if seen[1].db != "analytics" || seen[1].method != http.MethodGet || seen[1].hdr != "acme" {
		t.Fatalf("unexpected req 1: %+v", seen[1])
	}
	if seen[2].db != "default" || seen[2].hdr != "root" {
		t.Fatalf("unexpected req 2: %+v", seen[2])
	}
}

func TestHooksOrderingRedactionAndPanicSafety(t *testing.T) {
	ctx := context.Background()
	var events []string
	var sawAuthRedacted bool
	var mu sync.Mutex

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/ping" {
			_, _ = w.Write([]byte("Ok.\n"))
			return
		}
		if strings.Contains(r.URL.RawQuery, "BAD") {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte("CoordinatorDB::Exception [code=1001 name=SYNTAX_ERROR]: bad"))
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	base, err := NewClient(&Options{
		Addr:    srv.URL,
		Headers: map[string]string{"Authorization": "Basic secret-token", "X-App": "demo"},
		Hooks: []Hooks{
			{
				OnBeforeRequest: func(_ context.Context, ev BeforeRequestEvent) {
					mu.Lock()
					events = append(events, "before1")
					sawAuthRedacted = ev.Headers["Authorization"] == "[REDACTED]" && ev.Headers["X-App"] == "demo"
					mu.Unlock()
				},
				OnAfterResponse: func(_ context.Context, ev AfterResponseEvent) {
					mu.Lock()
					events = append(events, "after1")
					mu.Unlock()
					panic("hook panic must not break client")
				},
				OnError: func(_ context.Context, ev ErrorEvent) {
					mu.Lock()
					events = append(events, "err1")
					mu.Unlock()
					panic("error hook panic must not break client")
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	defer base.Close()

	c := base.WithHook(Hooks{
		OnBeforeRequest: func(_ context.Context, _ BeforeRequestEvent) {
			mu.Lock()
			events = append(events, "before2")
			mu.Unlock()
		},
		OnAfterResponse: func(_ context.Context, _ AfterResponseEvent) {
			mu.Lock()
			events = append(events, "after2")
			mu.Unlock()
		},
		OnError: func(_ context.Context, _ ErrorEvent) {
			mu.Lock()
			events = append(events, "err2")
			mu.Unlock()
		},
	})

	if _, err := c.Exec(ctx, "CREATE TABLE ok (id UInt64)"); err != nil {
		t.Fatalf("Exec failed: %v", err)
	}
	if _, err := c.Exec(ctx, "BAD", WithReadOnly()); !IsSQLError(err) {
		t.Fatalf("expected SQLError, got %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if !sawAuthRedacted {
		t.Fatalf("expected Authorization header to be redacted in BeforeRequestEvent")
	}
	want := []string{"before1", "before2", "after1", "after2", "before1", "before2", "err1", "err2"}
	if strings.Join(events, ",") != strings.Join(want, ",") {
		t.Fatalf("hook order mismatch: got %v, want %v", events, want)
	}
}

func TestWithRawStringsVersionAndSafeQuoting(t *testing.T) {
	ctx := context.Background()

	var mu sync.Mutex
	var queries []string
	rawPayload := []byte{0x00, 0x01, 'A', 0xfe, 0xff}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query().Get("query")
		if q == "" {
			b, _ := io.ReadAll(r.Body)
			q = string(b)
		}
		mu.Lock()
		queries = append(queries, q)
		mu.Unlock()

		w.Header().Set("Content-Type", "text/tab-separated-values; charset=UTF-8; header=present")
		switch {
		case strings.HasPrefix(q, "SELECT version()"):
			_, _ = w.Write([]byte("version()\nString\n2.0.0\n"))
		case strings.HasPrefix(q, "INSERT INTO"):
			w.WriteHeader(http.StatusOK)
		default:
			var buf bytes.Buffer
			buf.WriteString("payload\tlabel\tnum\nString\tNullable(String)\tUInt64\n")
			buf.Write(appendTSVEscaped(nil, rawPayload))
			buf.WriteString("\t\\N\t7\n")
			_, _ = w.Write(buf.Bytes())
		}
	}))
	defer srv.Close()

	client, err := Connect(srv.URL + "/default")
	if err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	defer client.Close()

	// Version()
	ver, err := client.Version(ctx)
	if err != nil || ver != "2.0.0" {
		t.Fatalf("Version failed: %q err=%v", ver, err)
	}

	// Default client decodes String as string in Map() / Scalar()
	resStr, err := client.Query(ctx, "SELECT payload, label, num FROM bin")
	if err != nil {
		t.Fatalf("Query default failed: %v", err)
	}
	mStr, err := resStr.OneMap()
	if err != nil {
		t.Fatalf("OneMap default failed: %v", err)
	}
	if _, ok := mStr["payload"].(string); !ok {
		t.Fatalf("expected string payload by default, got %T", mStr["payload"])
	}

	// Immutable WithRawStrings() clone decodes String as lossless []byte without mutating parent
	rawClient := client.WithRawStrings()
	if client.Config().RawStrings || !rawClient.Config().RawStrings {
		t.Fatalf("WithRawStrings mutated parent or did not set clone config: parent=%v clone=%v", client.Config().RawStrings, rawClient.Config().RawStrings)
	}
	resRaw, err := rawClient.Query(ctx, "SELECT payload, label, num FROM bin")
	if err != nil {
		t.Fatalf("Query rawClient failed: %v", err)
	}
	mRaw, err := resRaw.OneMap()
	if err != nil {
		t.Fatalf("OneMap rawClient failed: %v", err)
	}
	gotBytes, ok := mRaw["payload"].([]byte)
	if !ok || !bytes.Equal(gotBytes, rawPayload) {
		t.Fatalf("expected []byte %x from WithRawStrings(), got %T (%v)", rawPayload, mRaw["payload"], mRaw["payload"])
	}
	if mRaw["label"] != nil || mRaw["num"] != uint64(7) {
		t.Fatalf("unexpected non-string columns with WithRawStrings(): %#v", mRaw)
	}

	// Per-request WithRawStrings(false) overrides Client.WithRawStrings()
	resOverride, err := rawClient.Query(ctx, "SELECT payload, label, num FROM bin", WithRawStrings(false))
	if err != nil {
		t.Fatalf("Query WithRawStrings(false) failed: %v", err)
	}
	scalarVal, err := resOverride.Scalar()
	if err != nil {
		t.Fatalf("Scalar WithRawStrings(false) failed: %v", err)
	}
	if _, ok := scalarVal.(string); !ok {
		t.Fatalf("expected string when overridden with WithRawStrings(false), got %T", scalarVal)
	}

	// Safe identifier quoting in Insert & Batch
	malicious := `evil\"; DROP TABLE x; --`
	wantQuoted := QuoteIdentifier(malicious)
	if _, err := client.Insert(ctx, malicious, [][]any{{1}}, WithInsertColumns("id")); err != nil {
		t.Fatalf("Insert with malicious table name failed: %v", err)
	}
	mu.Lock()
	lastQ := queries[len(queries)-1]
	mu.Unlock()
	if !strings.Contains(lastQ, wantQuoted) {
		t.Fatalf("Insert did not safely quote identifier: %q (want %q)", lastQ, wantQuoted)
	}
}

func TestScopedSessionTypedHelpersAndCleanup(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	var stmts []string
	var closed atomic.Bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("session_close") == "1" {
			closed.Store(true)
			w.WriteHeader(http.StatusOK)
			return
		}
		b, _ := io.ReadAll(r.Body)
		sql := strings.TrimSpace(string(b))
		mu.Lock()
		stmts = append(stmts, sql)
		mu.Unlock()
		w.Header().Set("X-CoordinatorDB-In-Transaction", "0")
		if strings.HasPrefix(sql, "EXECUTE ") {
			w.Header().Set("Content-Type", "text/tab-separated-values; charset=UTF-8; header=present")
			_, _ = w.Write([]byte("total\nInt64\n42\n"))
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	client, err := NewClient(&Options{Addr: srv.URL})
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	defer client.Close()

	err = client.Session(ctx, func(s *Session) error {
		if s.IsClosed() {
			t.Fatalf("expected s.IsClosed() == false inside Session")
		}
		if _, err := s.UseDatabase(ctx, "analytics"); err != nil {
			return err
		}
		if _, err := s.Set(ctx, "max_threads", 4); err != nil {
			return err
		}
		if _, err := s.Prepare(ctx, "add_pair", "SELECT $1 + $2"); err != nil {
			return err
		}
		res, err := s.ExecutePrepared(ctx, "add_pair", 19, 23)
		if err != nil {
			return err
		}
		got, err := Scalar[int64](res)
		if err != nil || got != 42 {
			t.Fatalf("ExecutePrepared got=%d err=%v", got, err)
		}
		_, err = s.Deallocate(ctx, "add_pair")
		return err
	})
	if err != nil {
		t.Fatalf("client.Session failed: %v", err)
	}
	if !closed.Load() {
		t.Fatalf("expected client.Session to close session automatically")
	}

	mu.Lock()
	defer mu.Unlock()
	if len(stmts) != 5 ||
		stmts[0] != `USE "analytics"` ||
		stmts[1] != `SET "max_threads" = 4` ||
		stmts[2] != `PREPARE "add_pair" AS SELECT $1 + $2` ||
		!strings.HasPrefix(stmts[3], `EXECUTE "add_pair"(19, 23)`) ||
		stmts[4] != `DEALLOCATE PREPARE "add_pair"` {
		t.Fatalf("unexpected session helper SQL sequence: %#v", stmts)
	}
}

func TestClientDisablesRedirects(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/other", http.StatusFound)
	}))
	defer srv.Close()

	client, err := NewClient(&Options{Addr: srv.URL})
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	defer client.Close()

	pingRes, err := client.Ping(context.Background())
	if pingRes != nil {
		t.Fatalf("expected nil PingResult on redirect error, got %+v", pingRes)
	}
	var cdbErr *Error
	if !errors.As(err, &cdbErr) || cdbErr.HTTPStatus != http.StatusFound {
		t.Fatalf("expected HTTP 302 error without following redirect, got %v", err)
	}
}

func TestClientRetryPolicyOnlyRetriesSafeReads(t *testing.T) {
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := attempts.Add(1)
		if n < 3 {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("CoordinatorDB::Exception [code=6003 name=TOO_MANY_QUERIES]: busy"))
			return
		}
		w.Header().Set("Content-Type", "text/tab-separated-values; charset=UTF-8; header=present")
		_, _ = w.Write([]byte("n\nUInt8\n7\n"))
	}))
	defer srv.Close()

	client, err := NewClient(&Options{
		Addr: srv.URL,
		Retry: &RetryPolicy{
			MaxRetries:     3,
			InitialBackoff: 5 * time.Millisecond,
			MaxBackoff:     20 * time.Millisecond,
		},
	})
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	defer client.Close()

	// ReadOnly GET succeeds after 2 retries.
	res, err := client.Query(context.Background(), "SELECT 7", WithReadOnly())
	if err != nil {
		t.Fatalf("expected retry success, got err=%v", err)
	}
	val, err := Scalar[uint8](res)
	if err != nil || val != 7 {
		t.Fatalf("expected val=7, got val=%d err=%v", val, err)
	}
	if attempts.Load() != 3 {
		t.Fatalf("expected 3 attempts, got %d", attempts.Load())
	}

	// Mutating POST must NOT retry automatically.
	attempts.Store(0)
	_, err = client.Exec(context.Background(), "INSERT INTO t VALUES (1)")
	if !errors.Is(err, ErrCodeTooManyQueries) || !IsRateLimitError(err) {
		t.Fatalf("expected *RateLimitError(ErrCodeTooManyQueries) on POST, got %T: %v", err, err)
	}
	if attempts.Load() != 1 {
		t.Fatalf("expected POST to execute once without retry, got %d", attempts.Load())
	}
}

func TestClientSingleRowQueryReusesKeepAliveConnection(t *testing.T) {
	var newConns atomic.Int32
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/tab-separated-values; charset=UTF-8; header=present")
		_, _ = w.Write([]byte("n\nUInt64\n42\n"))
	}))
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			newConns.Add(1)
		}
	}
	srv.Start()
	defer srv.Close()

	client, err := NewClient(&Options{Addr: srv.URL})
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	defer client.Close()

	for i := 0; i < 5; i++ {
		res, err := client.Query(context.Background(), "SELECT 42")
		if err != nil {
			t.Fatalf("Query %d failed: %v", i, err)
		}
		n, err := One[uint64](res)
		if err != nil || n != 42 {
			t.Fatalf("One %d failed: n=%d err=%v", i, n, err)
		}
	}
	if newConns.Load() != 1 {
		t.Fatalf("expected single-row Query to reuse 1 keep-alive connection across 5 calls, opened %d", newConns.Load())
	}
}

func TestClientHTTPSCustomCAAndMTLS(t *testing.T) {
	caKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "Test CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create CA cert: %v", err)
	}
	caCert, _ := x509.ParseCertificate(caDER)
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})

	issue := func(serial int64, cn string, isServer bool) (tls.Certificate, []byte, []byte) {
		k, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(serial),
			Subject:      pkix.Name{CommonName: cn},
			NotBefore:    time.Now().Add(-time.Hour),
			NotAfter:     time.Now().Add(time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature,
		}
		if isServer {
			tmpl.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
			tmpl.IPAddresses = []net.IP{net.ParseIP("127.0.0.1")}
		} else {
			tmpl.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, &k.PublicKey, caKey)
		if err != nil {
			t.Fatalf("create cert %s: %v", cn, err)
		}
		keyDER, _ := x509.MarshalECPrivateKey(k)
		cPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
		kPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
		pair, err := tls.X509KeyPair(cPEM, kPEM)
		if err != nil {
			t.Fatalf("load keypair %s: %v", cn, err)
		}
		return pair, cPEM, kPEM
	}

	srvPair, _, _ := issue(2, "127.0.0.1", true)
	_, cliCertPEM, cliKeyPEM := issue(3, "client-1", false)

	caPool := x509.NewCertPool()
	caPool.AppendCertsFromPEM(caPEM)

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("Ok.\n"))
	}))
	srv.TLS = &tls.Config{
		Certificates: []tls.Certificate{srvPair},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    caPool,
	}
	srv.StartTLS()
	defer srv.Close()

	client, err := NewClient(&Options{
		Addr: srv.URL,
		TLS: &TLSOptions{
			Enabled:       true,
			CAPEM:         caPEM,
			ClientCertPEM: cliCertPEM,
			ClientKeyPEM:  cliKeyPEM,
		},
	})
	if err != nil {
		t.Fatalf("NewClient mTLS failed: %v", err)
	}
	defer client.Close()

	pingRes, err := client.Ping(context.Background())
	if err != nil {
		t.Fatalf("mTLS Ping failed: %v", err)
	}
	if !pingRes.OK || pingRes.Message != "Ok." || pingRes.Latency < 0 || pingRes.Endpoint != srv.URL {
		t.Fatalf("unexpected mTLS PingResult: %+v (want Endpoint=%q)", pingRes, srv.URL)
	}
}

type countingTransport struct {
	inner Transport
	calls atomic.Int32
}

func (c *countingTransport) Ping(ctx context.Context) (PingResult, error) {
	c.calls.Add(1)
	return c.inner.Ping(ctx)
}

func (c *countingTransport) Execute(ctx context.Context, req *ExecuteRequest) (*ExecuteResponse, error) {
	c.calls.Add(1)
	return c.inner.Execute(ctx, req)
}

func (c *countingTransport) Insert(ctx context.Context, req *InsertRequest) (*InsertResponse, error) {
	c.calls.Add(1)
	return c.inner.Insert(ctx, req)
}

func (c *countingTransport) CloseSession(ctx context.Context, sessionID string) error {
	c.calls.Add(1)
	return c.inner.CloseSession(ctx, sessionID)
}

func (c *countingTransport) Close() error {
	return c.inner.Close()
}

func TestCustomTransportExtensibility(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("Ok.\n"))
	}))
	defer srv.Close()

	baseTr, err := NewHTTPTransport(&Options{Addr: srv.URL})
	if err != nil {
		t.Fatalf("NewHTTPTransport failed: %v", err)
	}
	wrapped := &countingTransport{inner: baseTr}

	client, err := NewClient(&Options{
		Addr:      srv.URL,
		Transport: wrapped,
	})
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	defer client.Close()

	pingRes, err := client.Ping(context.Background())
	if err != nil {
		t.Fatalf("Ping failed: %v", err)
	}
	if !pingRes.OK || pingRes.Message != "Ok." || pingRes.Latency < 0 || pingRes.Endpoint != srv.URL {
		t.Fatalf("unexpected PingResult: %+v (want Endpoint=%q)", pingRes, srv.URL)
	}
	if wrapped.calls.Load() != 1 {
		t.Fatalf("expected 1 transport call, got %d", wrapped.calls.Load())
	}

	var wrapCalls atomic.Int32
	client2, err := NewClient(&Options{
		Addr: srv.URL,
		WrapTransport: func(inner Transport) Transport {
			ct := &countingTransport{inner: inner}
			wrapCalls.Add(1)
			return ct
		},
	})
	if err != nil {
		t.Fatalf("NewClient with WrapTransport failed: %v", err)
	}
	defer client2.Close()
	pingRes2, err := client2.Ping(context.Background())
	if err != nil {
		t.Fatalf("client2.Ping failed: %v", err)
	}
	if !pingRes2.OK || pingRes2.Message != "Ok." || pingRes2.Latency < 0 || pingRes2.Endpoint != srv.URL {
		t.Fatalf("unexpected client2 PingResult: %+v (want Endpoint=%q)", pingRes2, srv.URL)
	}
	if wrapCalls.Load() != 1 {
		t.Fatalf("expected WrapTransport to be called once")
	}
}

func TestSessionActiveStreamGuard(t *testing.T) {
	ctx := context.Background()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("session_close") == "1" {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.Header().Set("X-CoordinatorDB-In-Transaction", "0")
		w.Header().Set("Content-Type", "text/tab-separated-values; charset=UTF-8; header=present")
		_, _ = w.Write([]byte("n\nUInt64\n1\n2\n"))
	}))
	defer srv.Close()

	client, err := NewClient(&Options{Addr: srv.URL})
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	defer client.Close()

	sess, err := client.OpenSession()
	if err != nil {
		t.Fatalf("OpenSession failed: %v", err)
	}
	defer sess.Close(ctx)

	res, err := sess.Query(ctx, "SELECT number FROM numbers(2)")
	if err != nil {
		t.Fatalf("sess.Query failed: %v", err)
	}
	if _, err := sess.Exec(ctx, "SELECT 1"); !errors.Is(err, ErrSessionBusy) {
		t.Fatalf("expected ErrSessionBusy while QueryResult is open, got %v", err)
	}
	if _, err := sess.Query(ctx, "SELECT 1"); !errors.Is(err, ErrSessionBusy) {
		t.Fatalf("expected ErrSessionBusy on concurrent Query, got %v", err)
	}
	if err := res.Close(); err != nil {
		t.Fatalf("res.Close failed: %v", err)
	}
	if _, err := sess.Exec(ctx, "SELECT 1"); err != nil {
		t.Fatalf("expected Exec to succeed after res.Close(), got %v", err)
	}
	if err := sess.Close(ctx); err != nil {
		t.Fatalf("sess.Close failed: %v", err)
	}
	if !sess.IsClosed() {
		t.Fatalf("expected sess.IsClosed() == true after Close")
	}
}

func TestTxRetriesOnConflict(t *testing.T) {
	ctx := context.Background()
	var commitAttempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("session_close") == "1" {
			w.WriteHeader(http.StatusOK)
			return
		}
		b, _ := io.ReadAll(r.Body)
		sql := strings.ToUpper(strings.TrimSpace(string(b)))
		switch {
		case strings.HasPrefix(sql, "BEGIN"):
			w.Header().Set("X-CoordinatorDB-In-Transaction", "1")
			w.WriteHeader(http.StatusOK)
		case strings.HasPrefix(sql, "COMMIT"):
			if commitAttempts.Add(1) < 3 {
				w.Header().Set("X-CoordinatorDB-In-Transaction", "0")
				w.WriteHeader(http.StatusConflict)
				_, _ = w.Write([]byte("CoordinatorDB::Exception [code=1110 name=TRANSACTION_CONFLICT]: conflict"))
				return
			}
			w.Header().Set("X-CoordinatorDB-In-Transaction", "0")
			w.WriteHeader(http.StatusOK)
		case strings.HasPrefix(sql, "ROLLBACK"):
			w.Header().Set("X-CoordinatorDB-In-Transaction", "0")
			w.WriteHeader(http.StatusOK)
		case strings.Contains(sql, "NON_RETRYABLE"):
			w.Header().Set("X-CoordinatorDB-In-Transaction", "1")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte("CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: nope"))
		default:
			w.Header().Set("X-CoordinatorDB-In-Transaction", "1")
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer srv.Close()

	client, err := NewClient(&Options{Addr: srv.URL})
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	defer client.Close()

	var runs atomic.Int32
	err = client.Transaction(ctx, func(tx *Tx) error {
		runs.Add(1)
		_, err := tx.Exec(ctx, "INSERT INTO accounts VALUES (1)")
		return err
	}, WithTxRetries(3), WithTxRetryBackoff(2*time.Millisecond, 10*time.Millisecond))
	if err != nil {
		t.Fatalf("expected Transaction with retries to succeed, got %v", err)
	}
	if runs.Load() != 3 || commitAttempts.Load() != 3 {
		t.Fatalf("expected 3 attempts, got runs=%d commits=%d", runs.Load(), commitAttempts.Load())
	}

	runs.Store(0)
	err = client.Transaction(ctx, func(tx *Tx) error {
		runs.Add(1)
		_, err := tx.Exec(ctx, "INSERT INTO NON_RETRYABLE VALUES (1)")
		return err
	}, WithTxRetries(3), WithTxRetryBackoff(2*time.Millisecond, 10*time.Millisecond))
	if !errors.Is(err, ErrCodeUnknownTable) {
		t.Fatalf("expected ErrCodeUnknownTable, got %v", err)
	}
	if runs.Load() != 1 {
		t.Fatalf("expected non-conflict error to run once, got %d", runs.Load())
	}
}

func TestMultiEndpointFailoverAndSessionPinning(t *testing.T) {
	ctx := context.Background()

	var node0Hits atomic.Int32
	node0 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		node0Hits.Add(1)
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte("CoordinatorDB::Exception [code=5010 name=NOT_METASTORE_LEADER]: not leader"))
	}))
	defer node0.Close()

	var node1Hits atomic.Int32
	var node1Closed atomic.Bool
	node1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		node1Hits.Add(1)
		if r.URL.Path == "/ping" {
			_, _ = w.Write([]byte("Ok.\n"))
			return
		}
		if r.URL.Query().Get("session_close") == "1" {
			node1Closed.Store(true)
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.URL.Query().Get("session_id") != "" {
			b, _ := io.ReadAll(r.Body)
			sql := strings.ToUpper(strings.TrimSpace(string(b)))
			if strings.HasPrefix(sql, "COMMIT") || strings.HasPrefix(sql, "ROLLBACK") {
				w.Header().Set("X-CoordinatorDB-In-Transaction", "0")
			} else {
				w.Header().Set("X-CoordinatorDB-In-Transaction", "1")
			}
			w.WriteHeader(http.StatusOK)
			return
		}
		w.Header().Set("Content-Type", "text/tab-separated-values; charset=UTF-8; header=present")
		_, _ = w.Write([]byte("ok\nUInt8\n1\n"))
	}))
	defer node1.Close()

	deadLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	deadAddr := deadLn.Addr().String()
	_ = deadLn.Close()

	client, err := NewClient(&Options{
		Addrs: []string{
			"http://" + deadAddr,
			node0.URL,
			node1.URL,
		},
	})
	if err != nil {
		t.Fatalf("NewClient multi-endpoint failed: %v", err)
	}
	defer client.Close()

	// 1. Ping fails over dead -> node0 (NOT_METASTORE_LEADER) -> node1 (OK)
	pingRes, err := client.Ping(ctx)
	if err != nil {
		t.Fatalf("Ping failover failed: %v", err)
	}
	if !pingRes.OK || pingRes.Message != "Ok." || pingRes.Latency < 0 || pingRes.Endpoint != node1.URL {
		t.Fatalf("unexpected failover PingResult: %+v (want Endpoint=%q)", pingRes, node1.URL)
	}
	if node0Hits.Load() != 1 || node1Hits.Load() != 1 {
		t.Fatalf("expected failover path node0=1 node1=1, got node0=%d node1=%d", node0Hits.Load(), node1Hits.Load())
	}

	// 2. Subsequent query stays sticky on node1 and reports node1 in ResponseMeta.Endpoint
	qRes, err := client.Query(ctx, "SELECT 1", WithReadOnly())
	if err != nil {
		t.Fatalf("sticky Query failed: %v", err)
	}
	if qRes.Meta().Endpoint != node1.URL {
		t.Fatalf("expected ResponseMeta.Endpoint=%q, got %q", node1.URL, qRes.Meta().Endpoint)
	}
	v, err := One[uint8](qRes)
	if err != nil || v != 1 {
		t.Fatalf("sticky One failed: v=%d err=%v", v, err)
	}
	if node0Hits.Load() != 1 {
		t.Fatalf("expected sticky routing on node1 without hitting node0 again, got node0=%d", node0Hits.Load())
	}

	// 3. Stateful Transaction pins to node1 and sends session_close=1 to node1
	err = client.Transaction(ctx, func(tx *Tx) error {
		_, err := tx.Exec(ctx, "INSERT INTO events VALUES (1)")
		return err
	})
	if err != nil {
		t.Fatalf("Transaction on failover cluster failed: %v", err)
	}
	if !node1Closed.Load() {
		t.Fatalf("expected session_close=1 to be sent to pinned node1")
	}

	// 4. ConnectionError on unreachable single node reports DialFailed=true
	deadClient, err := NewClient(&Options{Addr: "http://" + deadAddr})
	if err != nil {
		t.Fatalf("NewClient dead failed: %v", err)
	}
	defer deadClient.Close()
	_, err = deadClient.Ping(ctx)
	var connErr *ConnectionError
	if !errors.As(err, &connErr) || !connErr.DialFailed {
		t.Fatalf("expected ConnectionError with DialFailed=true, got %T: %v", err, err)
	}
}

func TestPingResultEdgeCasesAndRetries(t *testing.T) {
	ctx := context.Background()

	var lastPath string
	emptySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lastPath = r.URL.Path
		w.WriteHeader(http.StatusOK)
	}))
	defer emptySrv.Close()

	c1, err := NewClient(&Options{
		Addr:       emptySrv.URL,
		PathPrefix: "/prefix",
	})
	if err != nil {
		t.Fatalf("NewClient c1 failed: %v", err)
	}
	res, err := c1.Ping(ctx)
	if err != nil {
		t.Fatalf("c1.Ping failed: %v", err)
	}
	wantEndpoint := emptySrv.URL + "/prefix"
	if lastPath != "/prefix/ping" {
		t.Fatalf("expected /prefix/ping, got %q", lastPath)
	}
	if !res.OK || res.Message != "Ok." || res.Latency < 0 || res.Endpoint != wantEndpoint {
		t.Fatalf("unexpected empty-body PingResult: %+v (want Endpoint=%q)", res, wantEndpoint)
	}
	if err := c1.Close(); err != nil {
		t.Fatalf("c1.Close failed: %v", err)
	}
	if closedRes, err := c1.Ping(ctx); !errors.Is(err, ErrClosed) || closedRes != nil {
		t.Fatalf("expected ErrClosed and nil PingResult after Close, got res=%+v err=%v", closedRes, err)
	}

	var attempts atomic.Int32
	retrySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if attempts.Add(1) < 3 {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("CoordinatorDB::Exception [code=6004 name=TOO_MANY_CONNECTIONS]: busy"))
			return
		}
		_, _ = w.Write([]byte("  Ok.\r\n"))
	}))
	defer retrySrv.Close()

	c2, err := NewClient(&Options{
		Addr: retrySrv.URL,
		Retry: &RetryPolicy{
			MaxRetries:     3,
			InitialBackoff: 2 * time.Millisecond,
			MaxBackoff:     10 * time.Millisecond,
		},
	})
	if err != nil {
		t.Fatalf("NewClient c2 failed: %v", err)
	}
	defer c2.Close()

	res2, err := c2.Ping(ctx)
	if err != nil {
		t.Fatalf("c2.Ping with retry failed: %v", err)
	}
	if attempts.Load() != 3 {
		t.Fatalf("expected 3 ping attempts, got %d", attempts.Load())
	}
	if !res2.OK || res2.Message != "Ok." || res2.Latency < 0 || res2.Endpoint != retrySrv.URL {
		t.Fatalf("unexpected retry PingResult: %+v (want Endpoint=%q)", res2, retrySrv.URL)
	}
}

func TestVariant3APISurface(t *testing.T) {
	exportedMethods := func(typ reflect.Type) []string {
		var out []string
		for i := 0; i < typ.NumMethod(); i++ {
			m := typ.Method(i)
			if m.IsExported() {
				out = append(out, m.Name)
			}
		}
		sort.Strings(out)
		return out
	}

	wantClient := []string{
		"Batch",
		"BeginTransaction",
		"Close",
		"Config",
		"Exec",
		"Export",
		"Insert",
		"IsClosed",
		"OpenSession",
		"Ping",
		"Query",
		"Session",
		"Transaction",
		"Transport",
		"Version",
		"WithCompression",
		"WithDatabase",
		"WithHeader",
		"WithHeaders",
		"WithHook",
		"WithQueryID",
		"WithRawStrings",
		"WithReadOnly",
		"WithSetting",
		"WithSettings",
		"WithTimeout",
	}
	gotClient := exportedMethods(reflect.TypeOf((*Client)(nil)))
	if strings.Join(gotClient, ",") != strings.Join(wantClient, ",") {
		t.Fatalf("*Client exported method surface mismatch:\ngot:  %v\nwant: %v", gotClient, wantClient)
	}

	wantSession := []string{
		"Batch",
		"BeginTransaction",
		"Close",
		"Deallocate",
		"Exec",
		"ExecutePrepared",
		"Export",
		"ID",
		"InTransaction",
		"Insert",
		"IsClosed",
		"Prepare",
		"Query",
		"Set",
		"Transaction",
		"UseDatabase",
	}
	gotSession := exportedMethods(reflect.TypeOf((*Session)(nil)))
	if strings.Join(gotSession, ",") != strings.Join(wantSession, ",") {
		t.Fatalf("*Session exported method surface mismatch:\ngot:  %v\nwant: %v", gotSession, wantSession)
	}

	wantTx := []string{
		"Batch",
		"Commit",
		"Exec",
		"Export",
		"InTransaction",
		"Insert",
		"Query",
		"ReleaseSavepoint",
		"ReleaseSavepointContext",
		"Rollback",
		"RollbackTo",
		"RollbackToContext",
		"Savepoint",
		"SavepointContext",
		"SessionID",
		"WithSavepoint",
		"WithSavepointContext",
	}
	gotTx := exportedMethods(reflect.TypeOf((*Tx)(nil)))
	if strings.Join(gotTx, ",") != strings.Join(wantTx, ",") {
		t.Fatalf("*Tx exported method surface mismatch:\ngot:  %v\nwant: %v", gotTx, wantTx)
	}
}
