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
			upper := strings.ToUpper(strings.TrimSpace(string(b)))
			if strings.HasPrefix(upper, "BEGIN") || strings.HasPrefix(upper, "INSERT") || strings.HasPrefix(upper, "SAVEPOINT") || strings.HasPrefix(upper, "RELEASE") {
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
			_, _ = w.Write([]byte("{\"id\":1}\n{\"id\":2}\n"))
			return
		}
		w.Header().Set("Content-Type", "text/tab-separated-values; charset=UTF-8; header=present")
		_, _ = w.Write([]byte("id\tkind\tamount\nUInt64\tString\tDecimal(12, 2)\n1\tpurchase\t19.99\n2\tsignup\t0.00\n"))
	}))
	defer srv.Close()

	client, err := Open(&Options{
		Addr:       srv.URL,
		Database:   "shop",
		Auth:       Auth{Username: "analyst", Password: "secret"},
		ClientName: "test-agent/1.0",
		Headers:    map[string]string{"X-Proxy-Token": "tok-123"},
	})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer client.Close()

	// Ping with credentials hits "/"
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

	// Query rejects incompatible WithFormat
	if _, err := client.Query(ctx, "SELECT 1", WithFormat(FormatJSONLines)); err == nil {
		t.Fatalf("expected Query with FormatJSONLines to return an error")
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

	// Interactive stateful HTTP session Tx with read-your-own-writes
	err = client.Tx(ctx, func(tx *Tx) error {
		if !tx.InTransaction() {
			t.Fatalf("expected tx.InTransaction() == true")
		}
		if err := tx.Exec("INSERT INTO events VALUES (?, ?, ?)", 10, "buy", MustDecimal("9.99")); err != nil {
			return err
		}
		cnt, err := QueryOne[uint64](ctx, tx, "SELECT count() FROM events")
		if err != nil || cnt != 1 {
			return errors.New("expected read-your-own-writes count=1")
		}
		if err := tx.Savepoint("sp1"); err != nil {
			return err
		}
		return tx.ReleaseSavepoint("sp1")
	})
	if err != nil {
		t.Fatalf("Tx failed: %v", err)
	}
	mu.Lock()
	closed := sessionClosed
	mu.Unlock()
	if !closed {
		t.Fatalf("expected Tx to close stateful server session via session_close=1")
	}
	_ = lastBody
}

func TestClientDisablesRedirects(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/other", http.StatusFound)
	}))
	defer srv.Close()

	client, err := Open(&Options{Addr: srv.URL})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer client.Close()

	pingRes, err := client.Ping(context.Background())
	if pingRes.OK || pingRes.Endpoint != "" {
		t.Fatalf("expected zero PingResult on redirect error, got %+v", pingRes)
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

	client, err := Open(&Options{
		Addr: srv.URL,
		Retry: &RetryPolicy{
			MaxRetries:     3,
			InitialBackoff: 5 * time.Millisecond,
			MaxBackoff:     20 * time.Millisecond,
		},
	})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer client.Close()

	// ReadOnly GET succeeds after 2 retries.
	val, err := QueryOne[uint8](context.Background(), client, "SELECT 7", WithReadOnly())
	if err != nil || val != 7 {
		t.Fatalf("expected retry success val=7, got val=%d err=%v", val, err)
	}
	if attempts.Load() != 3 {
		t.Fatalf("expected 3 attempts, got %d", attempts.Load())
	}

	// Mutating POST must NOT retry automatically.
	attempts.Store(0)
	err = client.Exec(context.Background(), "INSERT INTO t VALUES (1)")
	if !errors.Is(err, ErrCodeTooManyQueries) {
		t.Fatalf("expected ErrCodeTooManyQueries on POST, got %v", err)
	}
	if attempts.Load() != 1 {
		t.Fatalf("expected POST to execute once without retry, got %d", attempts.Load())
	}
}

func TestClientQueryRowReusesKeepAliveConnection(t *testing.T) {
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

	client, err := Open(&Options{Addr: srv.URL})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer client.Close()

	for i := 0; i < 5; i++ {
		var n uint64
		if err := client.QueryRow(context.Background(), "SELECT 42").Scan(&n); err != nil || n != 42 {
			t.Fatalf("QueryRow %d failed: n=%d err=%v", i, n, err)
		}
	}
	if newConns.Load() != 1 {
		t.Fatalf("expected QueryRow to reuse 1 keep-alive connection across 5 calls, opened %d", newConns.Load())
	}
}

func TestClientHTTPSCustomCAAndMTLS(t *testing.T) {
	// Generate a self-signed CA + server cert + client cert for mTLS verification.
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

	client, err := Open(&Options{
		Addr: srv.URL,
		TLS: &TLSOptions{
			Enabled:       true,
			CAPEM:         caPEM,
			ClientCertPEM: cliCertPEM,
			ClientKeyPEM:  cliKeyPEM,
		},
	})
	if err != nil {
		t.Fatalf("Open mTLS client failed: %v", err)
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

func (c *countingTransport) Insert(ctx context.Context, req *InsertRequest) error {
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

	// 1. Exported NewHTTPTransport constructor
	baseTr, err := NewHTTPTransport(&Options{Addr: srv.URL})
	if err != nil {
		t.Fatalf("NewHTTPTransport failed: %v", err)
	}
	wrapped := &countingTransport{inner: baseTr}

	client, err := Open(&Options{
		Addr:      srv.URL,
		Transport: wrapped,
	})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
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

	// 2. Options.WrapTransport middleware hook
	var wrapCalls atomic.Int32
	client2, err := Open(&Options{
		Addr: srv.URL,
		WrapTransport: func(inner Transport) Transport {
			ct := &countingTransport{inner: inner}
			wrapCalls.Add(1)
			return ct
		},
	})
	if err != nil {
		t.Fatalf("Open with WrapTransport failed: %v", err)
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

	client, err := Open(&Options{Addr: srv.URL})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer client.Close()

	sess, err := client.NewSession()
	if err != nil {
		t.Fatalf("NewSession failed: %v", err)
	}
	defer sess.Close(ctx)

	rows, err := sess.Query(ctx, "SELECT number FROM numbers(2)")
	if err != nil {
		t.Fatalf("sess.Query failed: %v", err)
	}
	// While rows is open, another statement on the same session must return ErrSessionBusy.
	if err := sess.Exec(ctx, "SELECT 1"); !errors.Is(err, ErrSessionBusy) {
		t.Fatalf("expected ErrSessionBusy while Rows is open, got %v", err)
	}
	if _, err := sess.Query(ctx, "SELECT 1"); !errors.Is(err, ErrSessionBusy) {
		t.Fatalf("expected ErrSessionBusy on concurrent Query, got %v", err)
	}
	if err := rows.Close(); err != nil {
		t.Fatalf("rows.Close failed: %v", err)
	}
	// Once closed, the session is free again.
	if err := sess.Exec(ctx, "SELECT 1"); err != nil {
		t.Fatalf("expected Exec to succeed after rows.Close(), got %v", err)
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

	client, err := Open(&Options{Addr: srv.URL})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer client.Close()

	var runs atomic.Int32
	err = client.Tx(ctx, func(tx *Tx) error {
		runs.Add(1)
		return tx.Exec("INSERT INTO accounts VALUES (1)")
	}, WithTxRetries(3), WithTxRetryBackoff(2*time.Millisecond, 10*time.Millisecond))
	if err != nil {
		t.Fatalf("expected Tx with retries to succeed, got %v", err)
	}
	if runs.Load() != 3 || commitAttempts.Load() != 3 {
		t.Fatalf("expected 3 attempts, got runs=%d commits=%d", runs.Load(), commitAttempts.Load())
	}

	// Non-conflict error must NOT retry.
	runs.Store(0)
	err = client.Tx(ctx, func(tx *Tx) error {
		runs.Add(1)
		return tx.Exec("INSERT INTO NON_RETRYABLE VALUES (1)")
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

	// Node 0: returns NOT_METASTORE_LEADER (5010)
	var node0Hits atomic.Int32
	node0 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		node0Hits.Add(1)
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte("CoordinatorDB::Exception [code=5010 name=NOT_METASTORE_LEADER]: not leader"))
	}))
	defer node0.Close()

	// Node 1: healthy leader node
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

	// Dead port (dial failure) + follower node0 + healthy leader node1
	deadLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	deadAddr := deadLn.Addr().String()
	_ = deadLn.Close()

	client, err := Open(&Options{
		Addrs: []string{
			"http://" + deadAddr,
			node0.URL,
			node1.URL,
		},
	})
	if err != nil {
		t.Fatalf("Open multi-endpoint client failed: %v", err)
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

	// 2. Subsequent query stays sticky on node1 (no extra hits to node0)
	v, err := QueryOne[uint8](ctx, client, "SELECT 1", WithReadOnly())
	if err != nil || v != 1 {
		t.Fatalf("sticky QueryOne failed: v=%d err=%v", v, err)
	}
	if node0Hits.Load() != 1 {
		t.Fatalf("expected sticky routing on node1 without hitting node0 again, got node0=%d", node0Hits.Load())
	}

	// 3. Stateful Tx pins to node1 and sends session_close=1 to node1
	err = client.Tx(ctx, func(tx *Tx) error {
		return tx.Exec("INSERT INTO events VALUES (1)")
	})
	if err != nil {
		t.Fatalf("Tx on failover cluster failed: %v", err)
	}
	if !node1Closed.Load() {
		t.Fatalf("expected session_close=1 to be sent to pinned node1")
	}
}

func TestPingResultEdgeCasesAndRetries(t *testing.T) {
	ctx := context.Background()

	// 1. Empty 200 OK body defaults Message to "Ok." and PathPrefix is included in Endpoint.
	var lastPath string
	emptySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lastPath = r.URL.Path
		w.WriteHeader(http.StatusOK)
	}))
	defer emptySrv.Close()

	c1, err := Open(&Options{
		Addr:       emptySrv.URL,
		PathPrefix: "/prefix",
	})
	if err != nil {
		t.Fatalf("Open c1 failed: %v", err)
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
	if closedRes, err := c1.Ping(ctx); !errors.Is(err, ErrClosed) || closedRes != (PingResult{}) {
		t.Fatalf("expected ErrClosed and zero PingResult after Close, got res=%+v err=%v", closedRes, err)
	}

	// 2. RetryPolicy retries transient 503 on Ping and returns trimmed body on success.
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

	c2, err := Open(&Options{
		Addr: retrySrv.URL,
		Retry: &RetryPolicy{
			MaxRetries:     3,
			InitialBackoff: 2 * time.Millisecond,
			MaxBackoff:     10 * time.Millisecond,
		},
	})
	if err != nil {
		t.Fatalf("Open c2 failed: %v", err)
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
