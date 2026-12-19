package coordinatordb

import (
	"fmt"
	"strings"
)

// Tx collects statements for an atomic CoordinatorDB MVCC Snapshot Isolation
// transaction executed via [Client.Tx].
//
// Over CoordinatorDB's stateless HTTP interface, all queued statements execute
// inside a single "BEGIN; ...; COMMIT;" POST request so the transaction is
// guaranteed to either commit completely or roll back cleanly.
type Tx struct {
	stmts []string
}

// Exec queues a SQL statement (with optional positional '?' arguments) inside
// the transaction.
func (tx *Tx) Exec(sqlText string, args ...any) error {
	bound, err := bindPositional(sqlText, args)
	if err != nil {
		return err
	}
	cleaned := strings.TrimSpace(stripTrailingSemicolons(bound))
	if cleaned == "" {
		return fmt.Errorf("coordinatordb: empty statement in transaction")
	}
	tx.stmts = append(tx.stmts, cleaned)
	return nil
}

// Savepoint queues a "SAVEPOINT <name>" statement.
func (tx *Tx) Savepoint(name string) error {
	return tx.Exec("SAVEPOINT " + quoteIdentifier(name))
}

// RollbackTo queues a "ROLLBACK TO SAVEPOINT <name>" statement.
func (tx *Tx) RollbackTo(name string) error {
	return tx.Exec("ROLLBACK TO SAVEPOINT " + quoteIdentifier(name))
}

// ReleaseSavepoint queues a "RELEASE SAVEPOINT <name>" statement.
func (tx *Tx) ReleaseSavepoint(name string) error {
	return tx.Exec("RELEASE SAVEPOINT " + quoteIdentifier(name))
}

// Len returns the number of statements queued in this transaction.
func (tx *Tx) Len() int {
	return len(tx.stmts)
}

func (tx *Tx) buildSQL() string {
	var sb strings.Builder
	sb.WriteString("BEGIN;\n")
	for _, stmt := range tx.stmts {
		sb.WriteString(stmt)
		sb.WriteString(";\n")
	}
	sb.WriteString("COMMIT;")
	return sb.String()
}

func quoteIdentifier(name string) string {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" {
		return `""`
	}
	escaped := strings.ReplaceAll(trimmed, `"`, `""`)
	return `"` + escaped + `"`
}
