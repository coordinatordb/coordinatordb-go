// Package stdlib provides database/sql registration and helpers for CoordinatorDB.
//
// Importing this package registers the "coordinatordb" SQL driver with
// [database/sql]:
//
//	import (
//		"database/sql"
//		_ "github.com/coordinatordb/coordinatordb-go/stdlib"
//	)
//
//	db, err := sql.Open("coordinatordb", "coordinatordb://analyst:secret@127.0.0.1:24702/analytics")
//
// For typed IDE autocomplete when configuring the connection pool, use [OpenDB]
// or [coordinatordb.OpenDB]:
//
//	db, err := stdlib.OpenDB(&coordinatordb.Options{
//		Addr:     "127.0.0.1:24702",
//		Database: "analytics",
//		Auth:     coordinatordb.Auth{Username: "analyst", Password: "secret"},
//	})
package stdlib
