package stdlib_test

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coordinatordb/coordinatordb-go"
	"github.com/coordinatordb/coordinatordb-go/stdlib"
)

func resolveStdlibLiveBinary() string {
	candidates := []string{
		strings.TrimSpace(os.Getenv("COORDINATORDB_BINARY")),
		filepath.Join("..", "..", "database", "target", "release", "coordinator-db"),
		filepath.Join("..", "..", "database", "target", "debug", "coordinator-db"),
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
	return ""
}

func spawnStdlibLiveServer(t *testing.T) string {
	t.Helper()
	if ext := strings.TrimSpace(os.Getenv("COORDINATORDB_HTTP_URL")); ext != "" {
		return strings.TrimRight(ext, "/")
	}
	bin := resolveStdlibLiveBinary()
	if bin == "" {
		t.Skip("no coordinator-db binary or COORDINATORDB_HTTP_URL available")
	}

	freePort := func() int {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen ephemeral port: %v", err)
		}
		defer ln.Close()
		return ln.Addr().(*net.TCPAddr).Port
	}

	tcpPort := freePort()
	httpPort := freePort()
	dir := t.TempDir()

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
		t.Fatalf("write config.xml: %v", err)
	}

	var logs bytes.Buffer
	cmd := exec.Command(
		bin,
		"serve",
		"--path", dir,
		"--addr", fmt.Sprintf("127.0.0.1:%d", tcpPort),
		"--config", cfgPath,
	)
	cmd.Stdout = &logs
	cmd.Stderr = &logs
	if err := cmd.Start(); err != nil {
		t.Fatalf("start coordinator-db: %v", err)
	}
	t.Cleanup(func() {
		if cmd.Process != nil {
			_ = cmd.Process.Signal(os.Interrupt)
			done := make(chan error, 1)
			go func() { done <- cmd.Wait() }()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				_ = cmd.Process.Kill()
				<-done
			}
		}
	})

	httpURL := fmt.Sprintf("http://127.0.0.1:%d", httpPort)
	deadline := time.Now().Add(15 * time.Second)
	hc := &http.Client{Timeout: time.Second}
	for time.Now().Before(deadline) {
		resp, err := hc.Get(httpURL + "/ping")
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return httpURL
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("coordinator-db failed to start at %s\nlogs:\n%s", httpURL, logs.String())
	return ""
}

func TestLive_StdlibFull(t *testing.T) {
	httpURL := spawnStdlibLiveServer(t)
	ctx := context.Background()

	// Verify driver.Pinger preservation on raw driver.Conn.
	connector, err := stdlib.Connector(&coordinatordb.Options{Addr: httpURL})
	if err != nil {
		t.Fatalf("stdlib.Connector failed: %v", err)
	}
	rawConn, err := connector.Connect(ctx)
	if err != nil {
		t.Fatalf("connector.Connect failed: %v", err)
	}
	pinger, ok := rawConn.(driver.Pinger)
	if !ok {
		_ = rawConn.Close()
		t.Fatalf("expected stdlib driver.Conn to implement database/sql/driver.Pinger")
	}
	if err := pinger.Ping(ctx); err != nil {
		_ = rawConn.Close()
		t.Fatalf("driver.Pinger.Ping failed: %v", err)
	}
	_ = rawConn.Close()
	if closer, ok := connector.(interface{ Close() error }); ok {
		_ = closer.Close()
	}

	// Open via both stdlib.OpenDB and sql.Open("coordinatordb", dsn).
	db, err := stdlib.OpenDB(&coordinatordb.Options{
		Addr:     httpURL,
		Database: "default",
	})
	if err != nil {
		t.Fatalf("stdlib.OpenDB failed: %v", err)
	}
	defer db.Close()

	dsn := strings.Replace(httpURL, "http://", "coordinatordb://", 1) + "/default"
	dsnDB, err := sql.Open(stdlib.DriverName, dsn)
	if err != nil {
		t.Fatalf("sql.Open failed: %v", err)
	}
	defer dsnDB.Close()

	if err := db.PingContext(ctx); err != nil {
		t.Fatalf("db.PingContext failed: %v", err)
	}
	if err := dsnDB.PingContext(ctx); err != nil {
		t.Fatalf("dsnDB.PingContext failed: %v", err)
	}

	tbl := fmt.Sprintf("stdlib_live_%d", time.Now().UnixNano())
	defer func() { _, _ = db.ExecContext(ctx, "DROP TABLE IF EXISTS "+tbl) }()

	if _, err := db.ExecContext(ctx, fmt.Sprintf(`
		CREATE TABLE %s (
			id UInt64,
			name Nullable(String),
			code FixedString(6),
			price Decimal(12, 2),
			born Date32
		) ORDER BY id
	`, tbl)); err != nil {
		t.Fatalf("CREATE TABLE failed: %v", err)
	}

	// Positional '?' with pre-1970 and post-2149 Date32 values.
	if _, err := db.ExecContext(ctx,
		fmt.Sprintf("INSERT INTO %s VALUES (?, ?, ?, ?, ?)", tbl),
		uint64(1), "Ada", "ADA123", coordinatordb.MustDecimal("49.95"), coordinatordb.NewDate(1950, time.May, 15),
	); err != nil {
		t.Fatalf("INSERT 1 failed: %v", err)
	}
	if _, err := db.ExecContext(ctx,
		fmt.Sprintf("INSERT INTO %s VALUES (?, ?, ?, ?, ?)", tbl),
		uint64(2), nil, "FUT999", coordinatordb.MustDecimal("120.00"), coordinatordb.NewDate(2200, time.January, 1),
	); err != nil {
		t.Fatalf("INSERT 2 failed: %v", err)
	}

	// QueryRowContext + positional '?'
	var born1 coordinatordb.Date
	if err := dsnDB.QueryRowContext(ctx, fmt.Sprintf("SELECT born FROM %s WHERE id = ?", tbl), 1).Scan(&born1); err != nil {
		t.Fatalf("QueryRowContext failed: %v", err)
	}
	if born1.String() != "1950-05-15" {
		t.Fatalf("expected 1950-05-15, got %s", born1)
	}

	// QueryContext + sql.Named + ColumnTypes()
	rows, err := db.QueryContext(ctx,
		fmt.Sprintf("SELECT id, name, code, price, born FROM %s WHERE born >= {min_d:Date32} ORDER BY id", tbl),
		sql.Named("min_d", coordinatordb.NewDate(1950, time.January, 1)),
	)
	if err != nil {
		t.Fatalf("QueryContext with sql.Named failed: %v", err)
	}
	defer rows.Close()

	cts, err := rows.ColumnTypes()
	if err != nil || len(cts) != 5 {
		t.Fatalf("ColumnTypes failed: len=%d err=%v", len(cts), err)
	}
	if cts[0].DatabaseTypeName() != "UInt64" {
		t.Fatalf("col0 type=%q", cts[0].DatabaseTypeName())
	}
	if nullable, ok := cts[1].Nullable(); !ok || !nullable {
		t.Fatalf("col1 expected nullable=true, got (%v, %v)", nullable, ok)
	}
	if length, ok := cts[2].Length(); !ok || length != 6 {
		t.Fatalf("col2 expected FixedString(6) Length=(6,true), got (%d, %v)", length, ok)
	}
	if p, s, ok := cts[3].DecimalSize(); !ok || p != 12 || s != 2 {
		t.Fatalf("col3 expected Decimal(12,2), got (%d, %d, %v)", p, s, ok)
	}
	if cts[4].DatabaseTypeName() != "Date32" {
		t.Fatalf("col4 type=%q, want Date32", cts[4].DatabaseTypeName())
	}

	var dates []string
	for rows.Next() {
		var (
			id    uint64
			name  sql.NullString
			code  string
			price coordinatordb.Decimal
			born  coordinatordb.Date
		)
		if err := rows.Scan(&id, &name, &code, &price, &born); err != nil {
			t.Fatalf("rows.Scan failed: %v", err)
		}
		dates = append(dates, born.String())
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err: %v", err)
	}
	if len(dates) != 2 || dates[0] != "1950-05-15" || dates[1] != "2200-01-01" {
		t.Fatalf("unexpected Date32 rows from stdlib: %v", dates)
	}

	// BeginTx: commit, rollback, and read-only enforcement.
	txCommit, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		t.Fatalf("BeginTx commit failed: %v", err)
	}
	if _, err := txCommit.ExecContext(ctx,
		fmt.Sprintf("INSERT INTO %s VALUES (?, ?, ?, ?, ?)", tbl),
		uint64(3), "Committed", "CMT001", coordinatordb.MustDecimal("10.00"), coordinatordb.NewDate(2026, time.December, 20),
	); err != nil {
		_ = txCommit.Rollback()
		t.Fatalf("txCommit.ExecContext failed: %v", err)
	}
	if err := txCommit.Commit(); err != nil {
		t.Fatalf("txCommit.Commit failed: %v", err)
	}

	txRollback, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx rollback failed: %v", err)
	}
	if _, err := txRollback.ExecContext(ctx,
		fmt.Sprintf("INSERT INTO %s VALUES (?, ?, ?, ?, ?)", tbl),
		uint64(4), "RolledBack", "RBK001", coordinatordb.MustDecimal("1.00"), coordinatordb.NewDate(2026, time.December, 20),
	); err != nil {
		_ = txRollback.Rollback()
		t.Fatalf("txRollback.ExecContext failed: %v", err)
	}
	if err := txRollback.Rollback(); err != nil {
		t.Fatalf("txRollback.Rollback failed: %v", err)
	}

	roTx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("BeginTx ReadOnly failed: %v", err)
	}
	var cnt uint64
	if err := roTx.QueryRowContext(ctx, fmt.Sprintf("SELECT count() FROM %s", tbl)).Scan(&cnt); err != nil || cnt != 3 {
		_ = roTx.Rollback()
		t.Fatalf("expected count=3 in roTx, got %d (err=%v)", cnt, err)
	}
	if _, err := roTx.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s VALUES (5, 'No', 'NO0001', 1.00, to_date('2026-01-01'))", tbl)); !errors.Is(err, coordinatordb.ErrCodeReadOnly) {
		_ = roTx.Rollback()
		t.Fatalf("expected ErrCodeReadOnly in roTx, got %v", err)
	}
	if err := roTx.Rollback(); err != nil {
		t.Fatalf("roTx.Rollback failed: %v", err)
	}

	// USE <db> tracking and ResetSession.
	altDB := fmt.Sprintf("stdlib_alt_%d", time.Now().UnixNano())
	defer func() { _, _ = db.ExecContext(ctx, "DROP DATABASE IF EXISTS "+altDB) }()
	if _, err := db.ExecContext(ctx, "CREATE DATABASE "+altDB); err != nil {
		t.Fatalf("CREATE DATABASE failed: %v", err)
	}

	db.SetMaxOpenConns(1)
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("db.Conn failed: %v", err)
	}
	if _, err := conn.ExecContext(ctx, "USE "+altDB); err != nil {
		_ = conn.Close()
		t.Fatalf("USE altDB failed: %v", err)
	}
	var curDB string
	if err := conn.QueryRowContext(ctx, "SELECT current_database()").Scan(&curDB); err != nil || curDB != altDB {
		_ = conn.Close()
		t.Fatalf("expected current_database()=%q, got %q (err=%v)", altDB, curDB, err)
	}
	_ = conn.Close()

	// Pooled conn resets back to "default" via ResetSession.
	if err := db.QueryRowContext(ctx, "SELECT current_database()").Scan(&curDB); err != nil || curDB != "default" {
		t.Fatalf("expected default database after ResetSession, got %q (err=%v)", curDB, err)
	}
}
