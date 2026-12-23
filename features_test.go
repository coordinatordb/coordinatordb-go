package coordinatordb

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestPerQuerySettings_ValidationAndFormatting(t *testing.T) {
	ctx := context.Background()

	reserved := []string{
		"",
		"   ",
		" leading",
		"trailing ",
		"bad\nname",
		"bad\rname",
		"bad\x00name",
		"bad name",
		"query",
		"QUERY",
		"database",
		"Database",
		"session_id",
		"session_timeout",
		"session_check",
		"session_close",
		"param_x",
		"PARAM_foo",
	}

	for _, key := range reserved {
		if _, err := NewClient(&Options{Settings: map[string]any{key: 1}}); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("NewClient with reserved setting %q: got err=%v, want ErrInvalidConfig", key, err)
		}
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/tab-separated-values; charset=UTF-8; header=present")
		_, _ = w.Write([]byte("x\nInt64\n1\n"))
	}))
	defer srv.Close()

	base, err := NewClient(&Options{Addr: srv.URL})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer base.Close()

	for _, key := range reserved {
		scoped := base.WithSetting(key, "1")
		if _, err := scoped.Query(ctx, "SELECT 1"); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("scoped.Query(%q): got %v, want ErrInvalidConfig", key, err)
		}
		if _, err := scoped.Exec(ctx, "SELECT 1"); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("scoped.Exec(%q): got %v, want ErrInvalidConfig", key, err)
		}
		if _, err := scoped.Export(ctx, "SELECT 1", FormatJSONLines); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("scoped.Export(%q): got %v, want ErrInvalidConfig", key, err)
		}
		if _, err := scoped.Insert(ctx, "t", strings.NewReader("{}\n"), WithInsertFormat(FormatJSONLines)); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("scoped.Insert(%q): got %v, want ErrInvalidConfig", key, err)
		}
		if _, err := scoped.Batch(ctx, "t"); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("scoped.Batch(%q): got %v, want ErrInvalidConfig", key, err)
		}
		if _, err := base.Query(ctx, "SELECT 1", WithSetting(key, "1")); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("Query WithSetting(%q): got %v, want ErrInvalidConfig", key, err)
		}
		if _, err := base.Insert(ctx, "t", [][]any{{1}}, WithInsertSetting(key, "1")); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("Insert WithInsertSetting(%q): got %v, want ErrInvalidConfig", key, err)
		}
		if _, err := base.Batch(ctx, "t", WithBatchSetting(key, "1")); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("Batch WithBatchSetting(%q): got %v, want ErrInvalidConfig", key, err)
		}
	}

	// Reject nil and non-finite float setting values.
	for _, badVal := range []any{nil, math.NaN(), math.Inf(1), math.Inf(-1), float32(math.NaN())} {
		if _, err := base.Query(ctx, "SELECT 1", WithSetting("max_threads", badVal)); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("Query WithSetting bad value %v: got %v, want ErrInvalidConfig", badVal, err)
		}
	}

	// Verify exact value formatting rules.
	type myInt int32
	formatted, err := mergeAndFormatSettings(map[string]any{
		"b_true":  true,
		"b_false": false,
		"i":       -42,
		"u":       uint64(123456),
		"f":       1.25,
		"s":       "hello world",
		"custom":  myInt(7),
	}, map[string]any{
		"b_true": false, // per-request override wins
	})
	if err != nil {
		t.Fatalf("mergeAndFormatSettings: %v", err)
	}
	want := map[string]string{
		"b_true":  "0",
		"b_false": "0",
		"i":       "-42",
		"u":       "123456",
		"f":       "1.25",
		"s":       "hello world",
		"custom":  "7",
	}
	for k, wv := range want {
		if formatted[k] != wv {
			t.Fatalf("setting %q = %q, want %q", k, formatted[k], wv)
		}
	}
}

func TestPerQuerySettings_WireEncodingAndSessionClose(t *testing.T) {
	ctx := context.Background()

	type capturedReq struct {
		method string
		query  url.Values
	}
	var mu sync.Mutex
	var captured []capturedReq

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		captured = append(captured, capturedReq{method: r.Method, query: r.URL.Query()})
		mu.Unlock()

		if r.URL.Query().Get("session_close") == "1" {
			// CoordinatorDB rejects session_close=1 with any query settings.
			for k := range r.URL.Query() {
				if k != "session_id" && k != "session_close" {
					w.WriteHeader(http.StatusBadRequest)
					_, _ = w.Write([]byte("CoordinatorDB::Exception [code=1012 name=INVALID_ARGUMENT]: unexpected param on session_close: " + k))
					return
				}
			}
			w.WriteHeader(http.StatusOK)
			return
		}

		if r.URL.Query().Get("session_id") != "" {
			body, _ := io.ReadAll(r.Body)
			upper := strings.ToUpper(strings.TrimSpace(string(body)))
			if strings.HasPrefix(upper, "BEGIN") || strings.HasPrefix(upper, "INSERT") {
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
		}

		if strings.HasPrefix(r.URL.Query().Get("query"), "INSERT INTO") {
			_, _ = io.Copy(io.Discard, r.Body)
			w.WriteHeader(http.StatusOK)
			return
		}

		w.Header().Set("Content-Type", "text/tab-separated-values; charset=UTF-8; header=present")
		_, _ = w.Write([]byte("v\nInt64\n42\n"))
	}))
	defer srv.Close()

	root, err := NewClient(&Options{Addr: srv.URL})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer root.Close()

	scoped := root.
		WithSetting("async_insert", true).
		WithSettings(map[string]any{
			"wait_for_async_insert":        true,
			"async_insert_busy_timeout_ms": 50,
		})

	// Closing scoped clone must NOT close root transport.
	sibling := scoped.WithSetting("max_threads", 4)
	if err := sibling.Close(); err != nil {
		t.Fatalf("sibling.Close: %v", err)
	}
	if root.IsClosed() || scoped.IsClosed() {
		t.Fatal("closing scoped clone must not close root or sibling")
	}

	// 1. GET query with per-request override winning over client-scoped setting.
	val, err := QueryScalar[int64](ctx, scoped, "SELECT 42",
		WithReadOnly(),
		WithSetting("wait_for_async_insert", false),
		WithSettings(map[string]any{"max_execution_time": 15}),
	)
	if err != nil || val != 42 {
		t.Fatalf("QueryScalar: val=%d err=%v", val, err)
	}

	// 2. POST Exec inherits client-scoped settings.
	if _, err := scoped.Exec(ctx, "SELECT 1"); err != nil {
		t.Fatalf("Exec: %v", err)
	}

	// 3. Streaming raw Insert with per-request InsertOption override.
	if _, err := scoped.Insert(ctx, "events",
		strings.NewReader("{\"id\":1}\n"),
		WithInsertFormat(FormatJSONLines),
		WithInsertSetting("async_insert_busy_timeout_ms", 125),
	); err != nil {
		t.Fatalf("Insert raw: %v", err)
	}

	// 4. Streaming Batch with BatchOption override.
	batch, err := scoped.Batch(ctx, "events",
		WithBatchColumns("id"),
		WithBatchSetting("async_insert_busy_timeout_ms", 200),
	)
	if err != nil {
		t.Fatalf("Batch: %v", err)
	}
	if err := batch.Append(1); err != nil {
		t.Fatalf("batch.Append: %v", err)
	}
	if _, err := batch.Send(); err != nil {
		t.Fatalf("batch.Send: %v", err)
	}

	// 5. Session + Tx inherit client-scoped settings, and session_close=1 MUST NOT emit settings.
	if err := scoped.Session(ctx, func(s *Session) error {
		return s.Transaction(ctx, func(tx *Tx) error {
			_, err := QueryScalar[int64](ctx, tx, "SELECT 42")
			return err
		})
	}); err != nil {
		t.Fatalf("Session/Tx: %v", err)
	}

	// 6. Parent root client was NOT mutated by scoped.WithSetting.
	if _, err := root.Exec(ctx, "SELECT 1"); err != nil {
		t.Fatalf("root.Exec: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()

	if len(captured) < 8 {
		t.Fatalf("expected at least 8 captured requests, got %d", len(captured))
	}

	// Req 0: GET query with override wait_for_async_insert=0, max_execution_time=15.
	r0 := captured[0]
	if r0.method != http.MethodGet ||
		r0.query.Get("async_insert") != "1" ||
		r0.query.Get("wait_for_async_insert") != "0" ||
		r0.query.Get("async_insert_busy_timeout_ms") != "50" ||
		r0.query.Get("max_execution_time") != "15" {
		t.Fatalf("req 0 mismatch: %+v", r0)
	}
	if len(r0.query["wait_for_async_insert"]) != 1 {
		t.Fatalf("expected single wait_for_async_insert param, got %v", r0.query["wait_for_async_insert"])
	}

	// Req 1: POST Exec.
	r1 := captured[1]
	if r1.method != http.MethodPost || r1.query.Get("async_insert") != "1" || r1.query.Get("wait_for_async_insert") != "1" {
		t.Fatalf("req 1 mismatch: %+v", r1)
	}

	// Req 2: Raw Insert override.
	r2 := captured[2]
	if r2.query.Get("async_insert") != "1" || r2.query.Get("async_insert_busy_timeout_ms") != "125" {
		t.Fatalf("req 2 mismatch: %+v", r2)
	}

	// Req 3: Batch override.
	r3 := captured[3]
	if r3.query.Get("async_insert") != "1" || r3.query.Get("async_insert_busy_timeout_ms") != "200" {
		t.Fatalf("req 3 mismatch: %+v", r3)
	}

	// Find session_close=1 and verify ZERO settings on it, and verify in-tx SELECT had inherited settings.
	foundSessionClose := false
	foundInTxSetting := false
	for _, r := range captured[4 : len(captured)-1] {
		if r.query.Get("session_close") == "1" {
			foundSessionClose = true
			if r.query.Get("async_insert") != "" || r.query.Get("wait_for_async_insert") != "" {
				t.Fatalf("session_close=1 leaked settings: %v", r.query)
			}
		} else if r.query.Get("session_id") != "" && r.query.Get("async_insert") == "1" {
			foundInTxSetting = true
		}
	}
	if !foundSessionClose || !foundInTxSetting {
		t.Fatalf("expected session_close=%v and in-tx setting=%v", foundSessionClose, foundInTxSetting)
	}

	// Last request: root client must have NO async_insert setting.
	last := captured[len(captured)-1]
	if last.query.Get("async_insert") != "" {
		t.Fatalf("root client unexpectedly inherited scoped setting: %v", last.query)
	}
}

func TestCompression_GzipAndUncompressedResponses(t *testing.T) {
	ctx := context.Background()

	var mu sync.Mutex
	var acceptEncodings []string
	var mode atomic.Int32 // 0=gzip, 1=uncompressed, 2=gzip error, 3=corrupt gzip

	gzipBytes := func(s string) []byte {
		var buf bytes.Buffer
		gw := gzip.NewWriter(&buf)
		_, _ = gw.Write([]byte(s))
		_ = gw.Close()
		return buf.Bytes()
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		acceptEncodings = append(acceptEncodings, r.Header.Get("Accept-Encoding"))
		mu.Unlock()

		switch mode.Load() {
		case 0:
			w.Header().Set("Content-Encoding", "gzip")
			if strings.Contains(r.URL.RawQuery, "json_lines") {
				w.Header().Set("Content-Type", "application/x-ndjson")
				_, _ = w.Write(gzipBytes("{\"n\":1}\n{\"n\":2}\n"))
				return
			}
			w.Header().Set("Content-Type", "text/tab-separated-values; charset=UTF-8; header=present")
			_, _ = w.Write(gzipBytes("id\tname\nUInt64\tString\n1\talice\n2\tbob\n"))
		case 1:
			// Uncompressed CoordinatorDB response even when Accept-Encoding: gzip was sent.
			w.Header().Set("Content-Type", "text/tab-separated-values; charset=UTF-8; header=present")
			_, _ = w.Write([]byte("id\tname\nUInt64\tString\n10\tplain\n"))
		case 2:
			w.Header().Set("Content-Encoding", "gzip")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write(gzipBytes("CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: missing gzip table"))
		case 3:
			w.Header().Set("Content-Encoding", "gzip")
			w.Header().Set("Content-Type", "text/tab-separated-values; charset=UTF-8; header=present")
			_, _ = w.Write([]byte("not-valid-gzip-bytes"))
		}
	}))
	defer srv.Close()

	// Default client (Compression: false) must NOT send Accept-Encoding: gzip.
	plainClient, err := NewClient(&Options{Addr: srv.URL})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer plainClient.Close()

	mode.Store(1)
	if _, err := plainClient.Exec(ctx, "SELECT 1"); err != nil {
		t.Fatalf("plain Exec: %v", err)
	}
	mu.Lock()
	if len(acceptEncodings) != 1 || acceptEncodings[0] != "" {
		mu.Unlock()
		t.Fatalf("expected no Accept-Encoding when Compression=false, got %v", acceptEncodings)
	}
	acceptEncodings = nil
	mu.Unlock()

	// Scoped WithCompression() sends Accept-Encoding: gzip and transparently decompresses Query, Exec, Export.
	gzipClient := plainClient.WithCompression()
	if !gzipClient.Config().Compression {
		t.Fatal("expected Config().Compression == true")
	}

	mode.Store(0)
	type User struct {
		ID   uint64 `cdb:"id"`
		Name string `cdb:"name"`
	}
	users, err := QueryAll[User](ctx, gzipClient, "SELECT id, name FROM users", WithReadOnly())
	if err != nil {
		t.Fatalf("gzip QueryAll: %v", err)
	}
	if len(users) != 2 || users[0] != (User{1, "alice"}) || users[1] != (User{2, "bob"}) {
		t.Fatalf("unexpected gzip users: %+v", users)
	}

	if _, err := gzipClient.Exec(ctx, "SELECT 1"); err != nil {
		t.Fatalf("gzip Exec: %v", err)
	}

	exp, err := gzipClient.Export(ctx, "SELECT 1", FormatJSONLines, WithReadOnly())
	if err != nil {
		t.Fatalf("gzip Export: %v", err)
	}
	raw, err := exp.Bytes()
	if err != nil || string(raw) != "{\"n\":1}\n{\"n\":2}\n" {
		t.Fatalf("gzip Export.Bytes: raw=%q err=%v", string(raw), err)
	}

	// Uncompressed server response with Compression=true must work seamlessly.
	mode.Store(1)
	plainUsers, err := QueryAll[User](ctx, gzipClient, "SELECT id, name FROM users", WithReadOnly())
	if err != nil || len(plainUsers) != 1 || plainUsers[0] != (User{10, "plain"}) {
		t.Fatalf("uncompressed fallback with Compression=true failed: %+v err=%v", plainUsers, err)
	}

	// Gzipped error response parses structured CoordinatorDB error cleanly.
	mode.Store(2)
	_, err = gzipClient.Query(ctx, "SELECT * FROM missing")
	if !errors.Is(err, ErrCodeUnknownTable) {
		t.Fatalf("expected ErrCodeUnknownTable on gzipped error response, got %v", err)
	}

	// Corrupt gzip stream propagates error instead of silently returning empty result.
	mode.Store(3)
	if _, err := gzipClient.Query(ctx, "SELECT 1"); err == nil {
		t.Fatal("expected error on corrupt gzip response")
	}

	// Verify Accept-Encoding: gzip was sent on every compressed-client call.
	mu.Lock()
	for i, ae := range acceptEncodings {
		if ae != "gzip" {
			t.Fatalf("request %d Accept-Encoding = %q, want \"gzip\"", i, ae)
		}
	}
	mu.Unlock()

	// Options.Compression = true also enables compression, and WithCompression(false) disables it.
	optClient, err := NewClient(&Options{Addr: srv.URL, Compression: true})
	if err != nil {
		t.Fatalf("NewClient(Compression:true): %v", err)
	}
	defer optClient.Close()
	disabled := optClient.WithCompression(false)
	if disabled.Config().Compression {
		t.Fatal("expected WithCompression(false) to disable compression")
	}
}

func TestQueryCorrelationID_HeaderMetaAndHooks(t *testing.T) {
	ctx := context.Background()

	var echoHeader atomic.Bool
	var lastReceivedQID atomic.Value

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		qid := r.Header.Get("X-CoordinatorDB-Query-Id")
		lastReceivedQID.Store(qid)
		if echoHeader.Load() {
			w.Header().Set("X-CoordinatorDB-Query-Id", "server-echoed-99")
		}
		if strings.Contains(r.URL.RawQuery, "FAIL_ERR") || strings.Contains(r.URL.RawQuery, "fail_err") {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte("CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: missing"))
			return
		}
		if strings.HasPrefix(r.URL.Query().Get("query"), "INSERT INTO") {
			_, _ = io.Copy(io.Discard, r.Body)
			w.WriteHeader(http.StatusOK)
			return
		}
		w.Header().Set("Content-Type", "text/tab-separated-values; charset=UTF-8; header=present")
		_, _ = w.Write([]byte("n\nInt64\n7\n"))
	}))
	defer srv.Close()

	var mu sync.Mutex
	var beforeQIDs, afterQIDs, errorQIDs []string

	client, err := NewClient(&Options{
		Addr: srv.URL,
		Hooks: []Hooks{{
			OnBeforeRequest: func(_ context.Context, ev BeforeRequestEvent) {
				mu.Lock()
				beforeQIDs = append(beforeQIDs, ev.QueryID)
				mu.Unlock()
			},
			OnAfterResponse: func(_ context.Context, ev AfterResponseEvent) {
				mu.Lock()
				afterQIDs = append(afterQIDs, ev.QueryID)
				mu.Unlock()
			},
			OnError: func(_ context.Context, ev ErrorEvent) {
				mu.Lock()
				errorQIDs = append(errorQIDs, ev.QueryID)
				mu.Unlock()
			},
		}},
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer client.Close()

	// Validation: reject empty, whitespace, CR, LF, NUL.
	for _, bad := range []string{"", "   ", "a\nb", "a\rb", "a\x00b"} {
		if _, err := client.WithQueryID(bad).Query(ctx, "SELECT 1"); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("WithQueryID(%q) client: got %v, want ErrInvalidConfig", bad, err)
		}
		if _, err := client.Query(ctx, "SELECT 1", WithQueryID(bad)); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("WithQueryID(%q) req: got %v, want ErrInvalidConfig", bad, err)
		}
		if _, err := client.Insert(ctx, "t", strings.NewReader("{}\n"), WithInsertFormat(FormatJSONLines), WithInsertQueryID(bad)); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("WithInsertQueryID(%q): got %v, want ErrInvalidConfig", bad, err)
		}
		if _, err := client.Batch(ctx, "t", WithBatchQueryID(bad)); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("WithBatchQueryID(%q): got %v, want ErrInvalidConfig", bad, err)
		}
	}

	scoped := client.WithQueryID("client-qid-1")

	// 1. Server does NOT echo header -> ResponseMeta.QueryID falls back to sent ID.
	qRes, err := scoped.Query(ctx, "SELECT 7", WithReadOnly())
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	_ = qRes.Close()
	if qRes.Meta().QueryID != "client-qid-1" || lastReceivedQID.Load() != "client-qid-1" {
		t.Fatalf("QueryID mismatch: meta=%q wire=%v", qRes.Meta().QueryID, lastReceivedQID.Load())
	}

	// 2. Per-request override + server echo -> ResponseMeta.QueryID prefers server-echoed ID.
	echoHeader.Store(true)
	execRes, err := scoped.Exec(ctx, "SELECT 7", WithQueryID("req-qid-2"))
	if err != nil {
		t.Fatalf("Exec: %v", err)
	}
	if lastReceivedQID.Load() != "req-qid-2" {
		t.Fatalf("expected wire header req-qid-2, got %v", lastReceivedQID.Load())
	}
	if execRes.QueryID != "server-echoed-99" || execRes.Meta().QueryID != "server-echoed-99" {
		t.Fatalf("expected server-echoed QueryID, got %q", execRes.QueryID)
	}

	// 3. Insert & Batch propagate QueryID.
	echoHeader.Store(false)
	insRes, err := scoped.Insert(ctx, "events", [][]any{{1}}, WithInsertQueryID("ins-qid-3"))
	if err != nil {
		t.Fatalf("Insert: %v", err)
	}
	if insRes.QueryID != "ins-qid-3" || insRes.Meta().QueryID != "ins-qid-3" || lastReceivedQID.Load() != "ins-qid-3" {
		t.Fatalf("Insert QueryID mismatch: res=%q wire=%v", insRes.QueryID, lastReceivedQID.Load())
	}

	// 4. Error response captures QueryID in ErrorEvent (preferring server echo).
	echoHeader.Store(true)
	if _, err := scoped.Query(ctx, "SELECT * FROM FAIL_ERR", WithReadOnly(), WithQueryID("err-qid-4")); !errors.Is(err, ErrCodeUnknownTable) {
		t.Fatalf("expected ErrCodeUnknownTable, got %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(beforeQIDs) < 4 || beforeQIDs[0] != "client-qid-1" || beforeQIDs[1] != "req-qid-2" || beforeQIDs[2] != "ins-qid-3" || beforeQIDs[3] != "err-qid-4" {
		t.Fatalf("unexpected beforeQIDs: %v", beforeQIDs)
	}
	if len(afterQIDs) < 3 || afterQIDs[0] != "client-qid-1" || afterQIDs[1] != "server-echoed-99" || afterQIDs[2] != "ins-qid-3" {
		t.Fatalf("unexpected afterQIDs: %v", afterQIDs)
	}
	if len(errorQIDs) != 1 || errorQIDs[0] != "server-echoed-99" {
		t.Fatalf("unexpected errorQIDs: %v", errorQIDs)
	}
}

func TestParseRetryAfter_Unit(t *testing.T) {
	now := time.Date(2026, time.October, 21, 7, 27, 0, 0, time.UTC)

	cases := []struct {
		header string
		want   time.Duration
		ok     bool
	}{
		{"0", 0, true},
		{"5", 5 * time.Second, true},
		{" 120 ", 120 * time.Second, true},
		{"Wed, 21 Oct 2026 07:28:00 GMT", 60 * time.Second, true},
		{"Wed, 21 Oct 2026 07:26:00 GMT", 0, true}, // past date clamps to 0
		{"Wednesday, 21-Oct-26 07:27:30 GMT", 30 * time.Second, true},
		{"Wed Oct 21 07:27:15 2026", 15 * time.Second, true},
		{"-1", 0, false},
		{"+5", 0, false},
		{"1.5", 0, false},
		{"abc", 0, false},
		{"", 0, false},
		{"   ", 0, false},
	}

	for _, tc := range cases {
		got, ok := ParseRetryAfter(tc.header, now)
		if ok != tc.ok || got != tc.want {
			t.Fatalf("ParseRetryAfter(%q) = (%v, %v), want (%v, %v)", tc.header, got, ok, tc.want, tc.ok)
		}
	}
}

func TestRetryTransport_RetryAfterHonoredAndBounded(t *testing.T) {
	t.Run("honors Retry-After capped by MaxBackoff", func(t *testing.T) {
		var attempts atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if attempts.Add(1) == 1 {
				w.Header().Set("Retry-After", "5") // 5s > MaxBackoff (120ms)
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte("CoordinatorDB::Exception [code=6003 name=TOO_MANY_QUERIES]: busy"))
				return
			}
			w.Header().Set("Content-Type", "text/tab-separated-values; charset=UTF-8; header=present")
			_, _ = w.Write([]byte("x\nInt64\n1\n"))
		}))
		defer srv.Close()

		client, err := NewClient(&Options{
			Addr: srv.URL,
			Retry: &RetryPolicy{
				MaxRetries:     2,
				InitialBackoff: 10 * time.Millisecond,
				MaxBackoff:     120 * time.Millisecond,
			},
		})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		defer client.Close()

		started := time.Now()
		v, err := QueryScalar[int64](context.Background(), client, "SELECT 1", WithReadOnly())
		elapsed := time.Since(started)
		if err != nil || v != 1 {
			t.Fatalf("QueryScalar failed: v=%d err=%v", v, err)
		}
		if attempts.Load() != 2 {
			t.Fatalf("expected 2 attempts, got %d", attempts.Load())
		}
		// Must have waited roughly MaxBackoff (~120ms), not 10ms and not 5s.
		if elapsed < 90*time.Millisecond || elapsed > 1*time.Second {
			t.Fatalf("unexpected retry delay elapsed=%v (want ~120ms)", elapsed)
		}
	})

	t.Run("never sleeps past caller context deadline", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Retry-After", "60")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("CoordinatorDB::Exception [code=6003 name=TOO_MANY_QUERIES]: busy"))
		}))
		defer srv.Close()

		client, err := NewClient(&Options{
			Addr: srv.URL,
			Retry: &RetryPolicy{
				MaxRetries:     3,
				InitialBackoff: 10 * time.Millisecond,
				MaxBackoff:     5 * time.Second,
			},
		})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		defer client.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 75*time.Millisecond)
		defer cancel()

		started := time.Now()
		_, err = client.Query(ctx, "SELECT 1", WithReadOnly())
		elapsed := time.Since(started)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected context.DeadlineExceeded, got %v", err)
		}
		if elapsed > 400*time.Millisecond {
			t.Fatalf("slept past caller context deadline: elapsed=%v", elapsed)
		}
	})

	t.Run("exposes RetryAfter on ServerError", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Retry-After", "17")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("CoordinatorDB::Exception [code=6003 name=TOO_MANY_QUERIES]: busy"))
		}))
		defer srv.Close()

		client, err := NewClient(&Options{Addr: srv.URL})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		defer client.Close()

		_, err = client.Query(context.Background(), "SELECT 1", WithReadOnly())
		var rlErr *RateLimitError
		var srvErr *Error
		if !errors.As(err, &rlErr) || !errors.As(err, &srvErr) {
			t.Fatalf("expected *RateLimitError / *Error, got %T: %v", err, err)
		}
		if rlErr.RetryAfter != 17*time.Second || srvErr.RetryAfter != 17*time.Second {
			t.Fatalf("RetryAfter = %v, want 17s", srvErr.RetryAfter)
		}
	})
}

func TestEndpointHealthTracker_Unit(t *testing.T) {
	now := time.Date(2026, time.October, 21, 10, 0, 0, 0, time.UTC)
	tracker := newEndpointHealthTracker(3, 5*time.Second)
	tracker.nowFunc = func() time.Time { return now }

	// Initially all healthy in ring order from start.
	got := tracker.candidates(1)
	if len(got) != 3 || got[0] != 1 || got[1] != 2 || got[2] != 0 {
		t.Fatalf("initial candidates(1) = %v, want [1 2 0]", got)
	}

	// Mark node 0 unhealthy (default 5s) -> skipped completely when healthy nodes exist.
	tracker.recordFailure(0, 0)
	got = tracker.candidates(0)
	if len(got) != 2 || got[0] != 1 || got[1] != 2 {
		t.Fatalf("candidates(0) with node 0 down = %v, want [1 2]", got)
	}

	// Mark node 1 unhealthy with RetryAfter=10s (> 5s) and node 2 with RetryAfter=2s (< 5s, so uses 5s).
	now = now.Add(1 * time.Second)
	tracker.recordFailure(1, 10*time.Second) // expires at T+11s
	now = now.Add(1 * time.Second)
	tracker.recordFailure(2, 2*time.Second) // expires at T+7s (node 0 expires at T+5s!)

	// ALL endpoints in cooldown -> half-open probe picks soonest expiring first: [0 (T+5s), 2 (T+7s), 1 (T+11s)].
	got = tracker.candidates(1)
	if len(got) != 3 || got[0] != 0 || got[1] != 2 || got[2] != 1 {
		t.Fatalf("all-cooled candidates = %v, want [0 2 1]", got)
	}

	// Success on node 0 clears its cooldown and failure counter immediately.
	tracker.recordSuccess(0)
	got = tracker.candidates(1)
	if len(got) != 1 || got[0] != 0 {
		t.Fatalf("after node 0 recovery, candidates = %v, want [0]", got)
	}
	if tracker.states[0].consecutiveFailures != 0 || !tracker.states[0].unhealthyUntil.IsZero() {
		t.Fatalf("expected node 0 health reset, got %+v", tracker.states[0])
	}

	// Advance clock past T+11s -> all healthy again.
	now = now.Add(20 * time.Second)
	got = tracker.candidates(0)
	if len(got) != 3 || got[0] != 0 || got[1] != 1 || got[2] != 2 {
		t.Fatalf("after cooldown expiry, candidates = %v, want [0 1 2]", got)
	}
}

func TestEndpointCooldown_HTTPFailoverAndHalfOpenRecovery(t *testing.T) {
	ctx := context.Background()

	t.Run("skips cooled-down dead node with zero wasted dials", func(t *testing.T) {
		var node1Hits, node2Hits atomic.Int32
		srv1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			node1Hits.Add(1)
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("CoordinatorDB::Exception [code=5010 name=NOT_METASTORE_LEADER]: not leader"))
		}))
		defer srv1.Close()

		srv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			node2Hits.Add(1)
			w.Header().Set("Content-Type", "text/tab-separated-values; charset=UTF-8; header=present")
			_, _ = w.Write([]byte("v\nInt64\n2\n"))
		}))
		defer srv2.Close()

		client, err := NewClient(&Options{
			Addrs:            []string{srv1.URL, srv2.URL},
			FailoverCooldown: 5 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		defer client.Close()

		for i := 0; i < 5; i++ {
			v, err := QueryScalar[int64](ctx, client, "SELECT 2", WithReadOnly())
			if err != nil || v != 2 {
				t.Fatalf("iter %d: v=%d err=%v", i, v, err)
			}
		}
		if node1Hits.Load() != 1 {
			t.Fatalf("expected dead node1 to receive exactly 1 hit before cooldown, got %d", node1Hits.Load())
		}
		if node2Hits.Load() != 5 {
			t.Fatalf("expected healthy node2 to handle all 5 requests, got %d", node2Hits.Load())
		}
	})

	t.Run("half-open probes soonest-expiring endpoint when all in cooldown", func(t *testing.T) {
		var node1Healthy atomic.Bool
		var node1Hits, node2Hits atomic.Int32

		srv1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			node1Hits.Add(1)
			if !node1Healthy.Load() {
				w.Header().Set("Retry-After", "1") // expires sooner (1s)
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte("CoordinatorDB::Exception [code=6003 name=TOO_MANY_QUERIES]: busy1"))
				return
			}
			w.Header().Set("Content-Type", "text/tab-separated-values; charset=UTF-8; header=present")
			_, _ = w.Write([]byte("v\nInt64\n1\n"))
		}))
		defer srv1.Close()

		srv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			node2Hits.Add(1)
			w.Header().Set("Retry-After", "30") // expires much later (30s)
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("CoordinatorDB::Exception [code=6003 name=TOO_MANY_QUERIES]: busy2"))
		}))
		defer srv2.Close()

		client, err := NewClient(&Options{
			Addrs:            []string{srv1.URL, srv2.URL},
			FailoverCooldown: 500 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		defer client.Close()

		// Request 1: both fail -> node1 cooled down for 1s, node2 cooled down for 30s.
		if _, err := client.Query(ctx, "SELECT 1", WithReadOnly()); err == nil {
			t.Fatal("expected initial request to fail when both nodes return 503")
		}
		if node1Hits.Load() != 1 || node2Hits.Load() != 1 {
			t.Fatalf("expected 1 hit each on initial failure, got node1=%d node2=%d", node1Hits.Load(), node2Hits.Load())
		}

		// Bring node1 back up while BOTH are still in cooldown.
		node1Healthy.Store(true)

		// Request 2: ALL endpoints in cooldown -> half-open probe picks node1 FIRST (1s < 30s) and recovers immediately!
		v, err := QueryScalar[int64](ctx, client, "SELECT 1", WithReadOnly())
		if err != nil || v != 1 {
			t.Fatalf("half-open recovery failed: v=%d err=%v", v, err)
		}
		if node1Hits.Load() != 2 || node2Hits.Load() != 1 {
			t.Fatalf("expected half-open probe to hit node1 only (node1=2, node2=1), got node1=%d node2=%d", node1Hits.Load(), node2Hits.Load())
		}
	})

	t.Run("pinned stateful session never hops nodes mid-session", func(t *testing.T) {
		var node1Fail atomic.Bool
		var node2Hits atomic.Int32

		srv1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Query().Get("session_close") == "1" {
				w.WriteHeader(http.StatusOK)
				return
			}
			if node1Fail.Load() {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte("CoordinatorDB::Exception [code=5010 name=NOT_METASTORE_LEADER]: lost leader"))
				return
			}
			w.Header().Set("X-CoordinatorDB-In-Transaction", "1")
			w.WriteHeader(http.StatusOK)
		}))
		defer srv1.Close()

		srv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			node2Hits.Add(1)
			w.Header().Set("X-CoordinatorDB-In-Transaction", "1")
			w.WriteHeader(http.StatusOK)
		}))
		defer srv2.Close()

		client, err := NewClient(&Options{
			Addrs:            []string{srv1.URL, srv2.URL},
			FailoverCooldown: 5 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		defer client.Close()

		sess, err := client.OpenSession()
		if err != nil {
			t.Fatalf("OpenSession: %v", err)
		}
		defer sess.Close(ctx)

		// Pin session on node1.
		if _, err := sess.Exec(ctx, "BEGIN"); err != nil {
			t.Fatalf("BEGIN: %v", err)
		}
		node1Fail.Store(true)

		// Subsequent statement on pinned session must fail on node1 instead of hopping to node2.
		if _, err := sess.Exec(ctx, "SELECT 1"); !IsClusterFailoverError(err) {
			t.Fatalf("expected ClusterFailoverError on pinned session, got %v", err)
		}
		if node2Hits.Load() != 0 {
			t.Fatalf("pinned session hopped to node2 (%d hits)!", node2Hits.Load())
		}
	})

	t.Run("skips closed TCP port after first dial failure", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("net.Listen: %v", err)
		}
		deadAddr := "http://" + ln.Addr().String()
		_ = ln.Close()

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte("Ok.\n"))
		}))
		defer srv.Close()

		client, err := NewClient(&Options{Addrs: []string{deadAddr, srv.URL}})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		defer client.Close()

		res, err := client.Ping(ctx)
		if err != nil || !res.OK || res.Endpoint != srv.URL {
			t.Fatalf("Ping failover failed: res=%+v err=%v", res, err)
		}
		// Default cooldown for multi-host should be 5s and dead endpoint 0 should be marked unhealthy.
		ht := client.Transport().(*httpTransport)
		if ht.health.cooldown != DefaultFailoverCooldown {
			t.Fatalf("default multi-host cooldown = %v, want %v", ht.health.cooldown, DefaultFailoverCooldown)
		}
		if cands := ht.health.candidates(0); len(cands) != 1 || cands[0] != 1 {
			t.Fatalf("expected dead endpoint 0 to be skipped in candidates(0), got %v", cands)
		}
	})

	t.Run("DSN failover_cooldown=0 disables cooldown", func(t *testing.T) {
		opts, err := ParseDSN("coordinatordb://node1:24702,node2:24702/default?failover_cooldown=0")
		if err != nil {
			t.Fatalf("ParseDSN: %v", err)
		}
		cfg, err := opts.normalize()
		if err != nil {
			t.Fatalf("normalize: %v", err)
		}
		if cfg.failoverCooldown != 0 {
			t.Fatalf("expected failoverCooldown=0 when DSN failover_cooldown=0, got %v", cfg.failoverCooldown)
		}
	})
}

func TestDirectGenericQueryHelpers_ClientSessionTx(t *testing.T) {
	ctx := context.Background()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		sqlText := string(body)
		if sqlText == "" {
			sqlText = r.URL.Query().Get("query")
		}
		if r.URL.Query().Get("session_close") == "1" {
			w.WriteHeader(http.StatusOK)
			return
		}
		upper := strings.ToUpper(strings.TrimSpace(sqlText))
		if strings.HasPrefix(upper, "BEGIN") {
			w.Header().Set("X-CoordinatorDB-In-Transaction", "1")
			w.WriteHeader(http.StatusOK)
			return
		}
		if strings.HasPrefix(upper, "COMMIT") || strings.HasPrefix(upper, "ROLLBACK") {
			w.Header().Set("X-CoordinatorDB-In-Transaction", "0")
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.URL.Query().Get("session_id") != "" {
			w.Header().Set("X-CoordinatorDB-In-Transaction", "1")
		}
		w.Header().Set("Content-Type", "text/tab-separated-values; charset=UTF-8; header=present")
		switch {
		case strings.Contains(sqlText, "EMPTY"):
			_, _ = w.Write([]byte("id\tname\nUInt64\tString\n"))
		case strings.Contains(sqlText, "SINGLE"):
			_, _ = w.Write([]byte("id\tname\nUInt64\tString\n42\tonly\n"))
		default:
			_, _ = w.Write([]byte("id\tname\nUInt64\tString\n1\talpha\n2\tbeta\n"))
		}
	}))
	defer srv.Close()

	client, err := NewClient(&Options{Addr: srv.URL})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer client.Close()

	type Item struct {
		ID   uint64 `cdb:"id"`
		Name string `cdb:"name"`
	}

	verifyExec := func(name string, exec Executor) {
		t.Helper()

		all, err := QueryAll[Item](ctx, exec, "SELECT id, name FROM items")
		if err != nil || len(all) != 2 || all[0] != (Item{1, "alpha"}) || all[1] != (Item{2, "beta"}) {
			t.Fatalf("%s QueryAll: got %+v err=%v", name, all, err)
		}

		one, err := QueryOne[Item](ctx, exec, "SELECT id, name FROM SINGLE")
		if err != nil || one != (Item{42, "only"}) {
			t.Fatalf("%s QueryOne: got %+v err=%v", name, one, err)
		}

		if _, err := QueryOne[Item](ctx, exec, "SELECT id, name FROM EMPTY"); !errors.Is(err, ErrNoRows) {
			t.Fatalf("%s QueryOne(EMPTY): got %v, want ErrNoRows", name, err)
		}
		if _, err := QueryOne[Item](ctx, exec, "SELECT id, name FROM items"); !errors.Is(err, ErrTooManyRows) {
			t.Fatalf("%s QueryOne(multi): got %v, want ErrTooManyRows", name, err)
		}

		first, ok, err := QueryFirst[Item](ctx, exec, "SELECT id, name FROM items")
		if err != nil || !ok || first != (Item{1, "alpha"}) {
			t.Fatalf("%s QueryFirst: got %+v ok=%v err=%v", name, first, ok, err)
		}
		_, ok, err = QueryFirst[Item](ctx, exec, "SELECT id, name FROM EMPTY")
		if err != nil || ok {
			t.Fatalf("%s QueryFirst(EMPTY): got ok=%v err=%v", name, ok, err)
		}

		scalar, err := QueryScalar[uint64](ctx, exec, "SELECT id FROM SINGLE")
		if err != nil || scalar != 42 {
			t.Fatalf("%s QueryScalar: got %d err=%v", name, scalar, err)
		}

		names, err := QueryColumn[string](ctx, exec, "SELECT id, name FROM items", "name")
		if err != nil || len(names) != 2 || names[0] != "alpha" || names[1] != "beta" {
			t.Fatalf("%s QueryColumn(name): got %v err=%v", name, names, err)
		}
		ids, err := QueryColumn[uint64](ctx, exec, "SELECT id, name FROM items", 0)
		if err != nil || len(ids) != 2 || ids[0] != 1 || ids[1] != 2 {
			t.Fatalf("%s QueryColumn(0): got %v err=%v", name, ids, err)
		}
	}

	verifyExec("Client", client)

	if err := client.Session(ctx, func(s *Session) error {
		verifyExec("Session", s)
		return s.Transaction(ctx, func(tx *Tx) error {
			verifyExec("Tx", tx)
			return nil
		})
	}); err != nil {
		t.Fatalf("Session/Tx verifyExec: %v", err)
	}

	// Nil executor returns ErrInvalidConfig.
	if _, err := QueryAll[Item](ctx, nil, "SELECT 1"); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("QueryAll(nil): got %v, want ErrInvalidConfig", err)
	}
	if _, err := QueryOne[Item](ctx, nil, "SELECT 1"); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("QueryOne(nil): got %v, want ErrInvalidConfig", err)
	}
	if _, _, err := QueryFirst[Item](ctx, nil, "SELECT 1"); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("QueryFirst(nil): got %v, want ErrInvalidConfig", err)
	}
	if _, err := QueryScalar[int64](ctx, nil, "SELECT 1"); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("QueryScalar(nil): got %v, want ErrInvalidConfig", err)
	}
	if _, err := QueryColumn[int64](ctx, nil, "SELECT 1", 0); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("QueryColumn(nil): got %v, want ErrInvalidConfig", err)
	}
}
