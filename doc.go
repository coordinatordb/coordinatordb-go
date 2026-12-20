// Package coordinatordb provides the official, zero-dependency Go client and
// database/sql driver for CoordinatorDB.
//
// The package exposes two complementary, strongly-typed APIs over a single
// extensible transport layer:
//
//   - Native Client ([Client]): idiomatic Go API with compile-time autocomplete,
//     generic row collectors ([QueryAll], [QueryOne], [CollectRows]), O(1)-memory
//     streaming rows ([Rows]), high-throughput streaming batch inserts ([Batch]),
//     stateful HTTP sessions ([Session]), interactive MVCC transactions ([Tx]),
//     and direct streaming import/export across all 22 CoordinatorDB formats
//     ([Client.Export], [Client.InsertReader]).
//   - Standard library driver ([OpenDB], [Connector], and the
//     github.com/coordinatordb/coordinatordb-go/stdlib package): full
//     [database/sql] compatibility for sqlx, goose, GORM, and existing Go code.
//
// # Quick Start
//
// Open a client with typed [Options] (recommended for IDE autocomplete) or a DSN:
//
//	client, err := coordinatordb.Open(&coordinatordb.Options{
//		Addr:     "127.0.0.1:24702",
//		Database: "default",
//		Auth: coordinatordb.Auth{
//			Username: "analyst",
//			Password: "secret",
//		},
//	})
//	if err != nil {
//		log.Fatal(err)
//	}
//	defer client.Close()
//
//	type KindStats struct {
//		Kind  string                `cdb:"kind"`
//		Rows  uint64                `cdb:"rows"`
//		Total coordinatordb.Decimal `cdb:"total"`
//	}
//
//	stats, err := coordinatordb.QueryAll[KindStats](ctx, client,
//		`SELECT kind, count() AS rows, sum(amount) AS total
//		 FROM events
//		 WHERE amount >= {min:Float64}
//		 GROUP BY kind
//		 ORDER BY kind`,
//		coordinatordb.WithParam("min", 10.0),
//		coordinatordb.WithReadOnly(),
//	)
//
// # Streaming Batch Inserts
//
// Use [Client.PrepareBatch] to stream large inserts into MergeColumns tables
// without creating excessive parts:
//
//	batch, err := client.PrepareBatch(ctx, "INSERT INTO events (id, kind, amount)")
//	if err != nil {
//		return err
//	}
//	defer batch.Abort()
//
//	for i := uint64(1); i <= 10_000; i++ {
//		if err := batch.Append(i, "purchase", 19.99); err != nil {
//			return err
//		}
//	}
//	if err := batch.Send(); err != nil {
//		return err
//	}
//
// # Standard database/sql Usage
//
// Importing this package (or github.com/coordinatordb/coordinatordb-go/stdlib)
// registers the "coordinatordb" SQL driver automatically:
//
//	db, err := coordinatordb.OpenDB(&coordinatordb.Options{
//		Addr:     "127.0.0.1:24702",
//		Database: "analytics",
//	})
package coordinatordb
