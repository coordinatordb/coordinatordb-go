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
