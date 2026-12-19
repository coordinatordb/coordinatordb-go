package coordinatordb_test

import (
	"bytes"
	"context"
	"fmt"
	"log"
	"time"

	"github.com/coordinatordb/coordinatordb-go"
)

func ExampleOpen() {
	client, err := coordinatordb.Open(&coordinatordb.Options{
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
	defer client.Close()
}

func ExampleQueryAll() {
	client, err := coordinatordb.Open(&coordinatordb.Options{Addr: "127.0.0.1:24702"})
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	type KindSummary struct {
		Kind  string                `cdb:"kind"`
		Rows  uint64                `cdb:"rows"`
		Total coordinatordb.Decimal `cdb:"total"`
	}

	ctx := context.Background()
	summaries, err := coordinatordb.QueryAll[KindSummary](ctx, client,
		`SELECT kind, count() AS rows, sum(amount) AS total
		 FROM events
		 WHERE amount >= {min:Float64}
		 GROUP BY kind
		 ORDER BY kind`,
		coordinatordb.WithParam("min", 10.0),
		coordinatordb.WithReadOnly(),
	)
	if err != nil {
		log.Fatal(err)
	}
	for _, s := range summaries {
		fmt.Printf("%s: %d rows, total=%s\n", s.Kind, s.Rows, s.Total)
	}
}

func ExampleClient_PrepareBatch() {
	client, err := coordinatordb.Open(&coordinatordb.Options{Addr: "127.0.0.1:24702"})
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	ctx := context.Background()
	batch, err := client.PrepareBatch(ctx,
		"INSERT INTO events (id, kind, amount)",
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
	if err := batch.Send(); err != nil {
		log.Fatal(err)
	}
}

func ExampleClient_Export() {
	client, err := coordinatordb.Open(&coordinatordb.Options{Addr: "127.0.0.1:24702"})
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	var buf bytes.Buffer
	_, err = client.Export(
		context.Background(),
		"SELECT id, kind, amount FROM events ORDER BY id",
		coordinatordb.FormatParquet,
		&buf,
		coordinatordb.WithReadOnly(),
	)
	if err != nil {
		log.Fatal(err)
	}
}

func ExampleClient_Tx() {
	client, err := coordinatordb.Open(&coordinatordb.Options{Addr: "127.0.0.1:24702"})
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	err = client.Tx(context.Background(), func(tx *coordinatordb.Tx) error {
		if err := tx.Exec("INSERT INTO events VALUES (?, ?, ?)", 1, "purchase", coordinatordb.MustDecimal("49.50")); err != nil {
			return err
		}
		return tx.Exec("INSERT INTO audit_log VALUES (?, ?)", 1, "created")
	})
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
