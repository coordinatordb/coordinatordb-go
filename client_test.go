package coordinatordb

import (
	"bytes"
	"context"
	"encoding/pem"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestClientMockHTTPFlows(t *testing.T) {
	ctx := context.Background()

	var lastMethod, lastQuery, lastBody, lastAuth, lastUA string
	var requestCount atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestCount.Add(1)
		lastMethod = r.Method
		lastQuery = r.URL.RawQuery
		lastAuth = r.Header.Get("Authorization")
		lastUA = r.Header.Get("User-Agent")
		b, _ := io.ReadAll(r.Body)
		lastBody = string(b)

		if r.URL.Path == "/ping" || (r.Method == http.MethodGet && r.URL.Query().Get("query") == "") {
			_, _ = w.Write([]byte("Ok.\n"))
			return
		}
		if strings.Contains(lastBody, "FAIL_TABLE") {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte("CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: Unknown table missing"))
			return
		}
		if strings.HasPrefix(r.URL.Query().Get("query"), "INSERT INTO") {
			w.WriteHeader(http.StatusOK)
			return
		}
		if strings.Contains(lastBody, "FORMAT json_lines") || strings.Contains(r.URL.Query().Get("query"), "FORMAT json_lines") {
			_, _ = w.Write([]byte("{\"id\":1}\n{\"id\":2}\n"))
			return
		}
		_, _ = w.Write([]byte("id\tkind\tamount\nUInt64\tString\tDecimal(12, 2)\n1\tpurchase\t19.99\n2\tsignup\t0.00\n"))
	}))
	defer srv.Close()

	client, err := Open(&Options{
		Addr:       srv.URL,
		Database:   "shop",
		Auth:       Auth{Username: "analyst", Password: "secret"},
		ClientName: "test-agent/1.0",
	})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer client.Close()

	// Ping with credentials hits "/"
	if err := client.Ping(ctx); err != nil {
		t.Fatalf("Ping failed: %v", err)
	}
	if lastAuth == "" || lastUA != "test-agent/1.0" {
		t.Fatalf("unexpected headers: auth=%q ua=%q", lastAuth, lastUA)
	}

	// Generic QueryAll with WithReadOnly + WithParam
	type Event struct {
		ID     uint64  `cdb:"id"`
		Kind   string  `cdb:"kind"`
		Amount Decimal `cdb:"amount"`
	}
	events, err := QueryAll[Event](ctx, client,
		"SELECT id, kind, amount FROM events WHERE id >= {min:UInt64}",
		WithParam("min", 1),
		WithReadOnly(),
	)
	if err != nil {
		t.Fatalf("QueryAll failed: %v", err)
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

	// Structured engine error
	err = client.Exec(ctx, "SELECT * FROM FAIL_TABLE")
	if !errors.Is(err, ErrCodeUnknownTable) {
		t.Fatalf("expected ErrCodeUnknownTable, got %v", err)
	}

	// Export
	var exported bytes.Buffer
	n, err := client.Export(ctx, "SELECT id FROM events", FormatJSONLines, &exported)
	if err != nil || n == 0 || !strings.Contains(exported.String(), `{"id":1}`) {
		t.Fatalf("Export failed: n=%d err=%v body=%q", n, err, exported.String())
	}

	// Streaming PrepareBatch with auto-flush batchSize=2
	batch, err := client.PrepareBatch(ctx, "INSERT INTO events (id, kind, amount)", WithBatchSize(2))
	if err != nil {
		t.Fatalf("PrepareBatch failed: %v", err)
	}
	defer batch.Abort()

	for i := uint64(1); i <= 5; i++ {
		if err := batch.AppendStruct(&Event{ID: i, Kind: "ev", Amount: MustDecimal("1.50")}); err != nil {
			t.Fatalf("AppendStruct %d failed: %v", i, err)
		}
	}
	if err := batch.Send(); err != nil {
		t.Fatalf("Send failed: %v", err)
	}
	if batch.RowsSent() != 5 {
		t.Fatalf("expected 5 rows sent, got %d", batch.RowsSent())
	}

	// Atomic Tx
	err = client.Tx(ctx, func(tx *Tx) error {
		if err := tx.Exec("INSERT INTO events VALUES (?, ?, ?)", 10, "buy", MustDecimal("9.99")); err != nil {
			return err
		}
		if err := tx.Savepoint("sp1"); err != nil {
			return err
		}
		return tx.ReleaseSavepoint("sp1")
	})
	if err != nil {
		t.Fatalf("Tx failed: %v", err)
	}
	if !strings.HasPrefix(lastBody, "BEGIN;\n") || !strings.HasSuffix(lastBody, "COMMIT;") {
		t.Fatalf("unexpected Tx SQL body:\n%s", lastBody)
	}
}

func TestClientHTTPSCustomCA(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("Ok.\n"))
	}))
	defer srv.Close()

	caPEM := pem.EncodeToMemory(&pem.Block{
		Type:  "CERTIFICATE",
		Bytes: srv.Certificate().Raw,
	})

	client, err := Open(&Options{
		Addr: srv.URL,
		TLS: &TLSOptions{
			Enabled: true,
			CAPEM:   caPEM,
		},
	})
	if err != nil {
		t.Fatalf("Open HTTPS client failed: %v", err)
	}
	defer client.Close()

	if err := client.Ping(context.Background()); err != nil {
		t.Fatalf("HTTPS Ping with custom CA failed: %v", err)
	}
}

type countingTransport struct {
	inner Transport
	calls atomic.Int32
}

func (c *countingTransport) Ping(ctx context.Context) error {
	c.calls.Add(1)
	return c.inner.Ping(ctx)
}

func (c *countingTransport) Execute(ctx context.Context, req *ExecuteRequest) (*ExecuteResponse, error) {
	c.calls.Add(1)
	return c.inner.Execute(ctx, req)
}

func (c *countingTransport) Insert(ctx context.Context, req *InsertRequest) error {
	c.calls.Add(1)
	return c.inner.Insert(ctx, req)
}

func (c *countingTransport) Close() error {
	return c.inner.Close()
}

func TestCustomTransportExtensibility(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("Ok.\n"))
	}))
	defer srv.Close()

	baseCfg, err := (&Options{Addr: srv.URL}).normalize()
	if err != nil {
		t.Fatalf("normalize failed: %v", err)
	}
	wrapped := &countingTransport{inner: newHTTPTransport(baseCfg)}

	client, err := Open(&Options{
		Addr:      srv.URL,
		Transport: wrapped,
	})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer client.Close()

	if err := client.Ping(context.Background()); err != nil {
		t.Fatalf("Ping failed: %v", err)
	}
	if wrapped.calls.Load() != 1 {
		t.Fatalf("expected 1 transport call, got %d", wrapped.calls.Load())
	}
}
