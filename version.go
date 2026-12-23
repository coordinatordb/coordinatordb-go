package coordinatordb

// Version is the semantic version of the coordinatordb-go client library.
const Version = "2.0.0"

// defaultClientName returns the default User-Agent header reported to
// CoordinatorDB's system.client_connections table.
func defaultClientName() string {
	return "coordinatordb-go/" + Version
}
