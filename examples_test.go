package coordinatordb_test

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/coordinatordb/coordinatordb-go"
)

func ExampleNewClient() {
	cdb, err := coordinatordb.NewClient(&coordinatordb.Options{
		Addr:     "127.0.0.1:24702",
		Database: "default",
		Auth: coordinatordb.Auth{
			Username: "analyst",
			Password: "secret",
		},
		ConnectTimeout: 5 * time.Second,
		QueryTimeout:   30 * time.Second,
	})
	if err != nil {
		log.Fatal(err)
	}
	defer cdb.Close()
}

func ExampleConnect() {
	cdb, err := coordinatordb.Connect("coordinatordb://analyst:secret@127.0.0.1:24702/analytics")
	if err != nil {
		log.Fatal(err)
	}
	defer cdb.Close()
}

func ExampleAll() {
	cdb, err := coordinatordb.Connect("coordinatordb://127.0.0.1:24702/default")
	if err != nil {
		log.Fatal(err)
	}
	defer cdb.Close()

	type EventStats struct {
		Kind  string                `cdb:"kind"`
		Rows  uint64                `cdb:"rows"`
		Total coordinatordb.Decimal `cdb:"total"`
	}

	ctx := context.Background()
	analytics := cdb.WithDatabase("analytics").WithReadOnly().WithTimeout(5 * time.Second)
	res, err := analytics.Query(ctx,
		`SELECT kind, count() AS rows, sum(amount) AS total
		 FROM events
		 WHERE amount >= {min:Float64}
		 GROUP BY kind
		 ORDER BY kind`,
		coordinatordb.WithParam("min", 10.0),
	)
	if err != nil {
		log.Fatal(err)
	}
	stats, err := coordinatordb.All[EventStats](res)
	if err != nil {
		log.Fatal(err)
	}
	for _, s := range stats {
		fmt.Printf("%s: %d rows, total=%s\n", s.Kind, s.Rows, s.Total)
	}
}

func ExampleClient_Batch() {
	cdb, err := coordinatordb.Connect("coordinatordb://127.0.0.1:24702/default")
	if err != nil {
		log.Fatal(err)
	}
	defer cdb.Close()

	ctx := context.Background()
	batch, err := cdb.Batch(ctx, "events",
		coordinatordb.WithBatchColumns("id", "kind", "amount"),
		coordinatordb.WithBatchSize(10_000),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer batch.Abort()

	for i := uint64(1); i <= 1_000; i++ {
		if err := batch.Append(i, "purchase", coordinatordb.MustDecimal("19.99")); err != nil {
			log.Fatal(err)
		}
	}
	insertRes, err := batch.Send()
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("inserted %d rows in %d batch(es)\n", insertRes.RowsSent, insertRes.Batches)
}

func ExampleClient_Export() {
	cdb, err := coordinatordb.Connect("coordinatordb://127.0.0.1:24702/default")
	if err != nil {
		log.Fatal(err)
	}
	defer cdb.Close()

	exp, err := cdb.WithReadOnly().Export(
		context.Background(),
		"SELECT id, kind, amount FROM events ORDER BY id",
		coordinatordb.FormatParquet,
	)
	if err != nil {
		log.Fatal(err)
	}
	defer exp.Close()

	if _, err := exp.SaveTo("/tmp/events.parquet"); err != nil {
		log.Fatal(err)
	}
}

func ExampleClient_Transaction() {
	cdb, err := coordinatordb.Connect("coordinatordb://127.0.0.1:24702/default")
	if err != nil {
		log.Fatal(err)
	}
	defer cdb.Close()

	ctx := context.Background()
	err = cdb.Transaction(ctx, func(tx *coordinatordb.Tx) error {
		if _, err := tx.Exec(ctx, "INSERT INTO events VALUES (?, ?, ?)",
			coordinatordb.WithArgs(1, "purchase", coordinatordb.MustDecimal("49.50")),
		); err != nil {
			return err
		}
		return tx.WithSavepoint("audit", func(tx *coordinatordb.Tx) error {
			_, err := tx.Exec(ctx, "INSERT INTO audit_log VALUES (?, ?)", coordinatordb.WithArgs(1, "created"))
			return err
		})
	}, coordinatordb.WithTxRetries(3))
	if err != nil {
		log.Fatal(err)
	}
}

func ExampleQueryAll() {
	cdb, err := coordinatordb.Connect("coordinatordb://127.0.0.1:24702/default")
	if err != nil {
		log.Fatal(err)
	}
	defer cdb.Close()

	type EventStats struct {
		Kind  string                `cdb:"kind"`
		Rows  uint64                `cdb:"rows"`
		Total coordinatordb.Decimal `cdb:"total"`
	}

	ctx := context.Background()
	analytics := cdb.
		WithDatabase("analytics").
		WithReadOnly().
		WithTimeout(5 * time.Second).
		WithCompression().
		WithQueryID("analytics-report-1")

	stats, err := coordinatordb.QueryAll[EventStats](ctx, analytics,
		`SELECT kind, count() AS rows, sum(amount) AS total
		 FROM events
		 WHERE amount >= {min:Float64}
		 GROUP BY kind
		 ORDER BY kind`,
		coordinatordb.WithParam("min", 10.0),
	)
	if err != nil {
		log.Fatal(err)
	}
	for _, s := range stats {
		fmt.Printf("%s: %d rows, total=%s\n", s.Kind, s.Rows, s.Total)
	}
}

func ExampleClient_WithSetting() {
	cdb, err := coordinatordb.Connect("coordinatordb://127.0.0.1:24702/default")
	if err != nil {
		log.Fatal(err)
	}
	defer cdb.Close()

	ctx := context.Background()
	asyncWriter := cdb.
		WithSetting("async_insert", true).
		WithSettings(map[string]any{
			"wait_for_async_insert":        true,
			"async_insert_busy_timeout_ms": 50,
		})
	defer asyncWriter.Close() // Non-owning close; root pool stays open.

	_, err = asyncWriter.Insert(ctx, "events", [][]any{{1, "click"}},
		coordinatordb.WithInsertColumns("id", "kind"),
	)
	if err != nil {
		log.Fatal(err)
	}
}

func ExampleClient_WithCompression() {
	cdb, err := coordinatordb.Connect("coordinatordb://127.0.0.1:24702/default")
	if err != nil {
		log.Fatal(err)
	}
	defer cdb.Close()

	// Sends Accept-Encoding: gzip and transparently stream-decompresses
	// Content-Encoding: gzip responses without breaking uncompressed servers.
	compressed := cdb.WithDatabase("analytics").WithReadOnly().WithCompression()
	defer compressed.Close()

	res, err := compressed.Query(context.Background(), "SELECT count() FROM events")
	if err != nil {
		log.Fatal(err)
	}
	total, err := coordinatordb.Scalar[uint64](res)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(total)
}

func ExampleClient_WithQueryID() {
	cdb, err := coordinatordb.Connect("coordinatordb://127.0.0.1:24702/default")
	if err != nil {
		log.Fatal(err)
	}
	defer cdb.Close()

	traced := cdb.WithQueryID("report-daily-42")
	defer traced.Close()

	res, err := traced.Query(context.Background(), "SELECT count() FROM events", coordinatordb.WithReadOnly())
	if err != nil {
		log.Fatal(err)
	}
	defer res.Close()
	fmt.Println("query id:", res.Meta().QueryID)
}

func ExampleSQL() {
	tbl, err := coordinatordb.SQLIdent("analytics", "events")
	if err != nil {
		log.Fatal(err)
	}
	ids, err := coordinatordb.SQLListSlice([]uint64{10, 20, 30})
	if err != nil {
		log.Fatal(err)
	}
	q, err := coordinatordb.SQL(
		"SELECT id, kind FROM ? WHERE id IN (?) AND kind = ?",
		tbl, ids, "O'Reilly",
	)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(q.SQL())
	// Output:
	// SELECT id, kind FROM "analytics"."events" WHERE id IN (10, 20, 30) AND kind = 'O\'Reilly'
}

func ExampleSQLBuilder() {
	kindCond, err := coordinatordb.SQL("kind = ?", "purchase")
	if err != nil {
		log.Fatal(err)
	}
	minCond, err := coordinatordb.SQL("amount >= ?", coordinatordb.MustDecimal("19.99"))
	if err != nil {
		log.Fatal(err)
	}

	query, err := coordinatordb.NewSQLBuilder().
		Write("SELECT id, kind, amount FROM ").
		WriteIdent("analytics", "events").
		WriteWhere(kindCond, minCond).
		Write(" ORDER BY ").WriteIdent("id").
		Write(" LIMIT ?", 50).
		SQL()
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(query)
	// Output:
	// SELECT id, kind, amount FROM "analytics"."events" WHERE (kind = 'purchase') AND (amount >= CAST('19.99' AS Decimal(4, 2))) ORDER BY "id" LIMIT 50
}

func ExampleSQLWhere() {
	statusFilter, _ := coordinatordb.SQL("status = ?", "active")
	orFilter := coordinatordb.SQLOr(
		coordinatordb.SQLRaw("priority = 1"),
		coordinatordb.SQLRaw("escalated = true"),
	)
	emptyFilter := coordinatordb.SQLEmpty()

	fmt.Println(coordinatordb.SQLWhere(statusFilter, emptyFilter, orFilter))
	fmt.Printf("empty=%q\n", coordinatordb.SQLWhere(emptyFilter))
	// Output:
	// WHERE (status = 'active') AND ((priority = 1) OR (escalated = true))
	// empty=""
}

func ExampleSQLListSlice() {
	tags, err := coordinatordb.SQLListSlice([]string{"alpha", "it's", "omega"})
	if err != nil {
		log.Fatal(err)
	}
	q, err := coordinatordb.SQL("SELECT id FROM events WHERE tag IN (?)", tags)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(q.SQL())
	// Output:
	// SELECT id FROM events WHERE tag IN ('alpha', 'it\'s', 'omega')
}

func ExampleOpenDB() {
	db, err := coordinatordb.OpenDB(&coordinatordb.Options{
		Addr:     "127.0.0.1:24702",
		Database: "default",
	})
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()
}
