// Package coordinatordb provides the official, zero-dependency Go client and
// database/sql driver for CoordinatorDB.
//
// The package exposes two complementary, strongly-typed APIs over a single
// extensible transport layer:
//
//   - Native v2 Client ([Connect], [NewClient]): Immutable scoped client
//     modifiers ([Client.WithDatabase], [Client.WithReadOnly],
//     [Client.WithTimeout], [Client.WithHeaders], [Client.WithHeader],
//     [Client.WithHook], [Client.WithRawStrings]) sharing a single underlying
//     HTTP connection pool, paired with the unified 5-method [Executor]
//     interface ([Client.Query], [Client.Exec], [Client.Insert], [Client.Batch],
//     [Client.Export]) implemented identically by [*Client], [*Session], and
//     [*Tx]. Includes scoped sessions ([Client.Session], [Client.OpenSession]),
//     ACID MVCC Snapshot Isolation transactions with savepoints and conflict
//     retries ([Client.Transaction], [Client.BeginTransaction]), health/info
//     ([Client.Ping], [Client.Version]), rich result objects carrying
//     [ResponseMeta] ([QueryResult], [ExecResult], [InsertResult],
//     [ExportResult], [PingResult]), ergonomic Go generics ([All], [One],
//     [First], [Scalar], [Column]), typed server error subtypes
//     ([AuthenticationError], [PermissionError], [TransactionConflictError],
//     [ConstraintViolationError], [RateLimitError], [ClusterFailoverError],
//     [SQLError], [ConnectionError]), lifecycle observability hooks ([Hooks]),
//     and streaming import/export across all 23 CoordinatorDB formats.
//   - Standard library driver ([OpenDB], [OpenDBDSN], [Connector], and the
//     github.com/coordinatordb/coordinatordb-go/stdlib package): full
//     [database/sql] compatibility for sqlx, goose, GORM, and existing Go code.
//
// # Quick Start
//
// Connect with a 1-line DSN ([Connect]) or typed [Options] ([NewClient]):
//
//	cdb, err := coordinatordb.Connect("coordinatordb://analyst:secret@127.0.0.1:24702/app")
//	if err != nil {
//		log.Fatal(err)
//	}
//	defer cdb.Close()
//
//	type KindStats struct {
//		Kind  string                `cdb:"kind"`
//		Rows  uint64                `cdb:"rows"`
//		Total coordinatordb.Decimal `cdb:"total"`
//	}
//
//	analytics := cdb.WithDatabase("analytics").WithReadOnly().WithTimeout(5 * time.Second)
//	res, err := analytics.Query(ctx,
//		`SELECT kind, count() AS rows, sum(amount) AS total
//		 FROM events
//		 WHERE amount >= {min:Decimal(12, 2)}
//		 GROUP BY kind
//		 ORDER BY kind`,
//		coordinatordb.WithParam("min", coordinatordb.MustDecimal("10.00")),
//	)
//	if err != nil {
//		log.Fatal(err)
//	}
//	stats, err := coordinatordb.All[KindStats](res)
//
// # Streaming Batch Inserts
//
// Use [Client.Batch] (or [Session.Batch] / [Tx.Batch]) to stream large inserts
// into MergeColumns tables in O(1) memory without creating excessive parts:
//
//	batch, err := cdb.Batch(ctx, "events",
//		coordinatordb.WithBatchColumns("id", "kind", "amount"),
//		coordinatordb.WithBatchSize(5_000),
//	)
//	if err != nil {
//		return err
//	}
//	defer batch.Abort()
//
//	for i := uint64(1); i <= 10_000; i++ {
//		if err := batch.Append(i, "purchase", coordinatordb.MustDecimal("19.99")); err != nil {
//			return err
//		}
//	}
//	insertRes, err := batch.Send()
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
