package stdlib

import (
	"database/sql"
	"database/sql/driver"

	"github.com/coordinatordb/coordinatordb-go"
)

// DriverName is the name registered with [database/sql] ("coordinatordb").
const DriverName = coordinatordb.DriverName

// Driver returns the CoordinatorDB [database/sql/driver.Driver] implementation.
func Driver() driver.Driver {
	return coordinatordb.Driver()
}

// Connector creates a [database/sql/driver.Connector] from strongly-typed [*coordinatordb.Options].
func Connector(opts *coordinatordb.Options) (driver.Connector, error) {
	return coordinatordb.Connector(opts)
}

// OpenDB opens a standard [*database/sql.DB] configured via strongly-typed [*coordinatordb.Options].
func OpenDB(opts *coordinatordb.Options) (*sql.DB, error) {
	return coordinatordb.OpenDB(opts)
}

// OpenDBDSN parses a CoordinatorDB DSN and opens a standard [*database/sql.DB].
func OpenDBDSN(dsn string) (*sql.DB, error) {
	return coordinatordb.OpenDBDSN(dsn)
}
