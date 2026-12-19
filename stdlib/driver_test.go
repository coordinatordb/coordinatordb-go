package stdlib_test

import (
	"context"
	"database/sql"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/coordinatordb/coordinatordb-go"
	"github.com/coordinatordb/coordinatordb-go/stdlib"
)

func TestStdlibDriverUnit(t *testing.T) {
	ctx := context.Background()

	var lastDB, lastBody, lastParamMin string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lastDB = r.URL.Query().Get("database")
		lastParamMin = r.URL.Query().Get("param_min")
		b, _ := io.ReadAll(r.Body)
		lastBody = string(b)

		if r.URL.Path == "/ping" {
			_, _ = w.Write([]byte("Ok.\n"))
			return
		}
		if strings.HasPrefix(lastBody, "BEGIN;") {
			w.WriteHeader(http.StatusOK)
			return
		}
		if strings.Contains(r.URL.Query().Get("query"), "SELECT 1") {
			_, _ = w.Write([]byte("1\nUInt8\n1\n"))
			return
		}
		_, _ = w.Write([]byte("id\tname\tprice\nUInt64\tNullable(String)\tDecimal(12, 2)\n7\tKeyboard\t129.50\n"))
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

	// Verify sql.Open("coordinatordb", dsn) registration works too.
	dsnDB, err := sql.Open(stdlib.DriverName, srv.URL+"/default")
	if err != nil {
		t.Fatalf("sql.Open failed: %v", err)
	}
	defer dsnDB.Close()
	if err := dsnDB.PingContext(ctx); err != nil {
		t.Fatalf("dsnDB.PingContext failed: %v", err)
	}

	// Query with sql.Named + ColumnTypes metadata inspection.
	rows, err := db.QueryContext(ctx,
		"SELECT id, name, price FROM products WHERE price >= {min:Decimal(12, 2)}",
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
	if err != nil || len(colTypes) != 3 {
		t.Fatalf("ColumnTypes failed: len=%d err=%v", len(colTypes), err)
	}
	if colTypes[2].DatabaseTypeName() != "Decimal(12, 2)" {
		t.Fatalf("unexpected DB type name: %q", colTypes[2].DatabaseTypeName())
	}
	if p, s, ok := colTypes[2].DecimalSize(); !ok || p != 12 || s != 2 {
		t.Fatalf("unexpected DecimalSize: p=%d s=%d ok=%v", p, s, ok)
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
	)
	if err := rows.Scan(&id, &name, &price); err != nil {
		t.Fatalf("Scan failed: %v", err)
	}
	if id != 7 || !name.Valid || name.String != "Keyboard" || price.String() != "129.50" {
		t.Fatalf("unexpected row: id=%d name=%+v price=%s", id, name, price)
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

	// Transaction Commit submits BEGIN; ...; COMMIT;
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx failed: %v", err)
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO products VALUES (?, ?, ?)", 1, "Mouse", 25.0); err != nil {
		t.Fatalf("tx.ExecContext failed: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("tx.Commit failed: %v", err)
	}
	if !strings.HasPrefix(lastBody, "BEGIN;") || !strings.HasSuffix(lastBody, "COMMIT;") {
		t.Fatalf("unexpected committed tx body: %q", lastBody)
	}
}
