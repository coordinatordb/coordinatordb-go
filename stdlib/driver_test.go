package stdlib_test

import (
	"context"
	"database/sql"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/coordinatordb/coordinatordb-go"
	"github.com/coordinatordb/coordinatordb-go/stdlib"
)

func TestStdlibDriverUnit(t *testing.T) {
	ctx := context.Background()

	var mu sync.Mutex
	var lastDB, lastParamMin string
	var txBodies []string
	var sessionClosed bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		if db := r.URL.Query().Get("database"); db != "" {
			lastDB = db
		}
		if pm := r.URL.Query().Get("param_min"); pm != "" {
			lastParamMin = pm
		}
		if r.URL.Query().Get("session_close") == "1" {
			sessionClosed = true
		}
		if r.URL.Query().Get("session_id") != "" && r.URL.Query().Get("session_close") != "1" {
			txBodies = append(txBodies, strings.TrimSpace(string(b)))
		}
		mu.Unlock()

		if r.URL.Path == "/ping" {
			_, _ = w.Write([]byte("Ok.\n"))
			return
		}
		if r.URL.Query().Get("session_close") == "1" {
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.URL.Query().Get("session_id") != "" {
			upper := strings.ToUpper(strings.TrimSpace(string(b)))
			if strings.HasPrefix(upper, "COMMIT") || strings.HasPrefix(upper, "ROLLBACK") {
				w.Header().Set("X-CoordinatorDB-In-Transaction", "0")
			} else {
				w.Header().Set("X-CoordinatorDB-In-Transaction", "1")
			}
			w.WriteHeader(http.StatusOK)
			return
		}
		if strings.Contains(r.URL.Query().Get("query"), "SELECT 1") {
			w.Header().Set("Content-Type", "text/tab-separated-values; charset=UTF-8; header=present")
			_, _ = w.Write([]byte("1\nUInt8\n1\n"))
			return
		}
		w.Header().Set("Content-Type", "text/tab-separated-values; charset=UTF-8; header=present")
		_, _ = w.Write([]byte("id\tname\tprice\tcode\nUInt64\tNullable(String)\tDecimal(12, 2)\tFixedString(4)\n7\tKeyboard\t129.50\tABCD\n"))
	}))
	defer srv.Close()

	db, err := stdlib.OpenDB(&coordinatordb.Options{
		Addr:     srv.URL,
		Database: "default",
	})
	if err != nil {
		t.Fatalf("stdlib.OpenDB failed: %v", err)
	}
	defer db.Close()

	if err := db.PingContext(ctx); err != nil {
		t.Fatalf("PingContext failed: %v", err)
	}

	// Verify sql.Open("coordinatordb", dsn), stdlib.OpenDBDSN, stdlib.Connector, and stdlib.Driver all work.
	if stdlib.Driver() == nil {
		t.Fatalf("stdlib.Driver() returned nil")
	}
	dsnDB, err := sql.Open(stdlib.DriverName, srv.URL+"/default")
	if err != nil {
		t.Fatalf("sql.Open failed: %v", err)
	}
	defer dsnDB.Close()
	if err := dsnDB.PingContext(ctx); err != nil {
		t.Fatalf("dsnDB.PingContext failed: %v", err)
	}

	dsnDB2, err := stdlib.OpenDBDSN(srv.URL + "/default")
	if err != nil {
		t.Fatalf("stdlib.OpenDBDSN failed: %v", err)
	}
	defer dsnDB2.Close()
	if err := dsnDB2.PingContext(ctx); err != nil {
		t.Fatalf("dsnDB2.PingContext failed: %v", err)
	}

	connFactory, err := stdlib.Connector(&coordinatordb.Options{Addr: srv.URL})
	if err != nil {
		t.Fatalf("stdlib.Connector failed: %v", err)
	}
	connDB := sql.OpenDB(connFactory)
	defer connDB.Close()
	if err := connDB.PingContext(ctx); err != nil {
		t.Fatalf("connDB.PingContext failed: %v", err)
	}

	// Query with sql.Named + ColumnTypes metadata inspection.
	rows, err := db.QueryContext(ctx,
		"SELECT id, name, price, code FROM products WHERE price >= {min:Decimal(12, 2)}",
		sql.Named("min", coordinatordb.MustDecimal("10.00")),
	)
	if err != nil {
		t.Fatalf("QueryContext failed: %v", err)
	}
	defer rows.Close()

	if lastParamMin != "10.00" {
		t.Fatalf("expected param_min=10.00, got %q", lastParamMin)
	}
	colTypes, err := rows.ColumnTypes()
	if err != nil || len(colTypes) != 4 {
		t.Fatalf("ColumnTypes failed: len=%d err=%v", len(colTypes), err)
	}
	// DecimalSize must return ok=false for non-Decimal columns (UInt64) and ok=true for Decimal.
	if _, _, ok := colTypes[0].DecimalSize(); ok {
		t.Fatalf("expected UInt64 DecimalSize() ok=false")
	}
	if colTypes[2].DatabaseTypeName() != "Decimal(12, 2)" {
		t.Fatalf("unexpected DB type name: %q", colTypes[2].DatabaseTypeName())
	}
	if p, s, ok := colTypes[2].DecimalSize(); !ok || p != 12 || s != 2 {
		t.Fatalf("unexpected DecimalSize: p=%d s=%d ok=%v", p, s, ok)
	}
	if n, ok := colTypes[3].Length(); !ok || n != 4 {
		t.Fatalf("expected FixedString(4) Length()=(4, true), got (%d, %v)", n, ok)
	}
	if nullable, ok := colTypes[1].Nullable(); !ok || !nullable {
		t.Fatalf("expected name column to be nullable")
	}

	if !rows.Next() {
		t.Fatalf("expected 1 row")
	}
	var (
		id    uint64
		name  sql.NullString
		price coordinatordb.Decimal
		code  string
	)
	if err := rows.Scan(&id, &name, &price, &code); err != nil {
		t.Fatalf("Scan failed: %v", err)
	}
	if id != 7 || !name.Valid || name.String != "Keyboard" || price.String() != "129.50" || code != "ABCD" {
		t.Fatalf("unexpected row: id=%d name=%+v price=%s code=%q", id, name, price, code)
	}

	// USE database switches conn target database.
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("db.Conn failed: %v", err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, "USE analytics"); err != nil {
		t.Fatalf("USE analytics failed: %v", err)
	}
	if lastDB != "analytics" {
		t.Fatalf("expected database=analytics, got %q", lastDB)
	}

	// Unsupported isolation level is rejected explicitly.
	if _, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable}); err == nil {
		t.Fatalf("expected LevelSerializable to be rejected")
	}

	// Transaction uses stateful HTTP session (BEGIN -> INSERT -> COMMIT -> session_close=1).
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		t.Fatalf("BeginTx failed: %v", err)
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO products VALUES (?, ?, ?)", 1, "Mouse", 25.0); err != nil {
		t.Fatalf("tx.ExecContext failed: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("tx.Commit failed: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(txBodies) != 3 || txBodies[0] != "BEGIN" || !strings.HasPrefix(txBodies[1], "INSERT INTO products") || txBodies[2] != "COMMIT" {
		t.Fatalf("unexpected stateful tx sequence: %#v", txBodies)
	}
	if !sessionClosed {
		t.Fatalf("expected session_close=1 on tx.Commit")
	}
}
