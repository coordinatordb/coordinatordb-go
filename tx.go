package coordinatordb

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

// Tx represents an interactive CoordinatorDB MVCC Snapshot Isolation
// transaction backed by a stateful HTTP session.
//
// Tx implements the unified 5-method [Executor] interface ([Tx.Query],
// [Tx.Exec], [Tx.Insert], [Tx.Batch], [Tx.Export]) supporting writes,
// read-your-own-writes queries, streaming batches, and exports inside the
// transaction, alongside savepoints ([Tx.Savepoint], [Tx.WithSavepoint],
// [Tx.RollbackTo], [Tx.ReleaseSavepoint]) and transaction control
// ([Tx.Commit], [Tx.Rollback]).
//
// Start a transaction via [Client.Transaction] / [Session.Transaction]
// (automatic commit/rollback and conflict retries) or
// [Client.BeginTransaction] / [Session.BeginTransaction].
//
// Example:
//
//	err := cdb.Transaction(ctx, func(tx *coordinatordb.Tx) error {
//		if _, err := tx.Exec(ctx, "INSERT INTO events VALUES (?, ?)",
//			coordinatordb.WithArgs(1, "purchase"),
//		); err != nil {
//			return err
//		}
//		return tx.WithSavepoint("audit", func(tx *coordinatordb.Tx) error {
//			_, err := tx.Exec(ctx, "INSERT INTO audit_log VALUES (?)", coordinatordb.WithArgs(1))
//			return err
//		})
//	}, coordinatordb.WithTxRetries(3))
type Tx struct {
	session     *Session
	ownsSession bool
	ctx         context.Context
	readOnly    bool
	timeout     time.Duration
	headers     map[string]string

	mu   sync.Mutex
	done bool
}

func validateTxIsolation(level string) error {
	if strings.TrimSpace(level) == "" {
		return nil
	}
	norm := strings.ToUpper(strings.Join(strings.Fields(strings.NewReplacer("_", " ", "-", " ").Replace(level)), " "))
	switch norm {
	case "DEFAULT", "REPEATABLE READ", "SNAPSHOT":
		return nil
	default:
		return fmt.Errorf("%w: unsupported transaction isolation level %q (CoordinatorDB supports MVCC Snapshot Isolation / REPEATABLE READ)", ErrInvalidConfig, level)
	}
}

func startTxOnSession(
	ctx context.Context,
	session *Session,
	ownsSession bool,
	readOnly bool,
	timeout time.Duration,
	headers map[string]string,
) (*Tx, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	beginSQL := "BEGIN"
	if readOnly {
		beginSQL = "BEGIN READ ONLY"
	}
	var opts []RequestOption
	if timeout > 0 {
		opts = append(opts, WithTimeout(timeout))
	}
	if len(headers) > 0 {
		opts = append(opts, WithHeaders(headers))
	}
	// BEGIN itself must always be sent via POST even on a read-only session.
	opts = append(opts, WithReadWrite())

	if _, err := session.Exec(ctx, beginSQL, opts...); err != nil {
		if ownsSession {
			_ = session.Close(context.Background())
		}
		return nil, err
	}

	return &Tx{
		session:     session,
		ownsSession: ownsSession,
		ctx:         ctx,
		readOnly:    readOnly,
		timeout:     timeout,
		headers:     cloneStringMap(headers),
	}, nil
}

func runTxWithRetries(
	ctx context.Context,
	cfg txConfig,
	begin func() (*Tx, error),
	fn func(tx *Tx) error,
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	policy := RetryPolicy{
		MaxRetries:     cfg.maxRetries,
		InitialBackoff: cfg.retryInitialBackoff,
		MaxBackoff:     cfg.retryMaxBackoff,
	}
	if policy.InitialBackoff <= 0 {
		policy.InitialBackoff = 50 * time.Millisecond
	}
	if policy.MaxBackoff <= 0 {
		policy.MaxBackoff = 2 * time.Second
	}
	if policy.MaxBackoff < policy.InitialBackoff {
		policy.MaxBackoff = policy.InitialBackoff
	}

	var err error
	for attempt := 0; attempt <= cfg.maxRetries; attempt++ {
		if attempt > 0 {
			if sleepErr := sleepBackoffForError(ctx, policy, attempt, err); sleepErr != nil {
				return sleepErr
			}
		}
		var tx *Tx
		tx, err = begin()
		if err != nil {
			if IsTransactionConflictError(err) && attempt < cfg.maxRetries {
				continue
			}
			return err
		}
		err = runTxCallback(ctx, tx, fn)
		if err == nil || !IsTransactionConflictError(err) {
			return err
		}
	}
	return err
}

func runTxCallback(ctx context.Context, tx *Tx, fn func(tx *Tx) error) (retErr error) {
	defer func() {
		if p := recover(); p != nil {
			_ = tx.Rollback(context.Background())
			panic(p)
		}
	}()

	if err := fn(tx); err != nil {
		_ = tx.Rollback(context.Background())
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		_ = tx.Rollback(context.Background())
		return err
	}
	return nil
}

// SessionID returns the CoordinatorDB HTTP session_id backing this transaction.
func (tx *Tx) SessionID() string {
	return tx.session.ID()
}

// InTransaction reports whether this transaction is still active on the server.
func (tx *Tx) InTransaction() bool {
	tx.mu.Lock()
	done := tx.done
	tx.mu.Unlock()
	if done {
		return false
	}
	return tx.session.InTransaction()
}

// Exec executes a DDL/DML SQL statement inside this transaction and drains
// the HTTP response body so mid-stream HTTP 200 errors are always surfaced.
func (tx *Tx) Exec(ctx context.Context, sqlText string, opts ...RequestOption) (*ExecResult, error) {
	if err := tx.checkOpen(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(stripTrailingSemicolons(sqlText)) == "" {
		return nil, fmt.Errorf("%w: empty statement in transaction", ErrInvalidConfig)
	}
	return tx.session.Exec(ctx, sqlText, tx.mergeRequestOpts(opts, false)...)
}

// Query executes a result-producing SQL query inside this transaction (with
// read-your-own-writes MVCC visibility) and returns an O(1)-memory streaming
// [*QueryResult].
func (tx *Tx) Query(ctx context.Context, sqlText string, opts ...RequestOption) (*QueryResult, error) {
	if err := tx.checkOpen(); err != nil {
		return nil, err
	}
	return tx.session.Query(ctx, sqlText, tx.mergeRequestOpts(opts, false)...)
}

// Export streams a query result inside this transaction in any CoordinatorDB
// output [Format], returning [*ExportResult].
func (tx *Tx) Export(ctx context.Context, sqlText string, format Format, opts ...RequestOption) (*ExportResult, error) {
	if err := tx.checkOpen(); err != nil {
		return nil, err
	}
	return tx.session.Export(ctx, sqlText, format, tx.mergeRequestOpts(opts, false)...)
}

// Insert inserts row slices or raw formatted payloads into table inside this
// transaction (quoting table safely via [QuoteIdentifier]).
func (tx *Tx) Insert(ctx context.Context, table string, data any, opts ...InsertOption) (*InsertResult, error) {
	if err := tx.checkOpen(); err != nil {
		return nil, err
	}
	cfg := applyInsertOptions(opts)
	if tx.readOnly && (cfg.readOnly == nil || *cfg.readOnly) {
		return nil, newReadOnlyError("Cannot execute INSERT inside a read-only transaction")
	}
	merged := make([]InsertOption, 0, len(opts)+2)
	if tx.timeout > 0 {
		merged = append(merged, WithInsertTimeout(tx.timeout))
	}
	if len(tx.headers) > 0 {
		merged = append(merged, WithInsertHeaders(tx.headers))
	}
	merged = append(merged, opts...)
	return insertData(ctx, tx, tx.session.rawInsert, table, data, merged)
}

// Batch starts a streaming row-by-row [*Batch] insert bound to this transaction.
func (tx *Tx) Batch(ctx context.Context, target string, opts ...BatchOption) (*Batch, error) {
	if err := tx.checkOpen(); err != nil {
		return nil, err
	}
	if tx.readOnly {
		return nil, newReadOnlyError("Cannot prepare batch INSERT inside a read-only transaction")
	}
	merged := make([]BatchOption, 0, len(opts)+2)
	if tx.timeout > 0 {
		merged = append(merged, WithBatchTimeout(tx.timeout))
	}
	if len(tx.headers) > 0 {
		merged = append(merged, WithBatchHeaders(tx.headers))
	}
	merged = append(merged, opts...)
	return tx.session.Batch(ctx, target, merged...)
}

// Savepoint creates a named savepoint ("SAVEPOINT <name>") inside the transaction.
func (tx *Tx) Savepoint(name string) error {
	return tx.SavepointContext(tx.ctx, name)
}

// SavepointContext creates a named savepoint using an explicit context.
func (tx *Tx) SavepointContext(ctx context.Context, name string) error {
	if strings.TrimSpace(name) == "" {
		return fmt.Errorf("%w: savepoint name cannot be empty", ErrInvalidConfig)
	}
	_, err := tx.Exec(ctx, "SAVEPOINT "+QuoteIdentifier(name), WithReadWrite())
	return err
}

// RollbackTo rolls back changes made after the named savepoint ("ROLLBACK TO SAVEPOINT <name>").
func (tx *Tx) RollbackTo(name string) error {
	return tx.RollbackToContext(tx.ctx, name)
}

// RollbackToContext rolls back changes to a named savepoint using an explicit context.
func (tx *Tx) RollbackToContext(ctx context.Context, name string) error {
	if strings.TrimSpace(name) == "" {
		return fmt.Errorf("%w: savepoint name cannot be empty", ErrInvalidConfig)
	}
	_, err := tx.Exec(ctx, "ROLLBACK TO SAVEPOINT "+QuoteIdentifier(name), WithReadWrite())
	return err
}

// ReleaseSavepoint releases a named savepoint ("RELEASE SAVEPOINT <name>").
func (tx *Tx) ReleaseSavepoint(name string) error {
	return tx.ReleaseSavepointContext(tx.ctx, name)
}

// ReleaseSavepointContext releases a named savepoint using an explicit context.
func (tx *Tx) ReleaseSavepointContext(ctx context.Context, name string) error {
	if strings.TrimSpace(name) == "" {
		return fmt.Errorf("%w: savepoint name cannot be empty", ErrInvalidConfig)
	}
	_, err := tx.Exec(ctx, "RELEASE SAVEPOINT "+QuoteIdentifier(name), WithReadWrite())
	return err
}

// WithSavepoint executes fn inside a named savepoint using the transaction's
// base context: creates SAVEPOINT <name>, invokes fn(tx), releases the
// savepoint on success, or rolls back to the savepoint on error or panic.
func (tx *Tx) WithSavepoint(name string, fn func(tx *Tx) error) error {
	return tx.WithSavepointContext(tx.ctx, name, fn)
}

// WithSavepointContext executes fn inside a named savepoint with an explicit
// context: creates SAVEPOINT <name>, invokes fn(tx), releases the savepoint on
// success, or rolls back to the savepoint on error or panic.
func (tx *Tx) WithSavepointContext(ctx context.Context, name string, fn func(tx *Tx) error) error {
	if strings.TrimSpace(name) == "" {
		return fmt.Errorf("%w: savepoint name cannot be empty", ErrInvalidConfig)
	}
	if fn == nil {
		return errors.New("coordinatordb: WithSavepoint callback is nil")
	}
	if err := tx.SavepointContext(ctx, name); err != nil {
		return err
	}
	defer func() {
		if p := recover(); p != nil {
			_ = tx.RollbackToContext(context.Background(), name)
			panic(p)
		}
	}()
	if err := fn(tx); err != nil {
		_ = tx.RollbackToContext(context.Background(), name)
		return err
	}
	return tx.ReleaseSavepointContext(ctx, name)
}

// Commit commits the transaction on CoordinatorDB and closes the underlying
// HTTP session if owned by this transaction.
func (tx *Tx) Commit(ctx context.Context) error {
	tx.mu.Lock()
	if tx.done {
		tx.mu.Unlock()
		return ErrClosed
	}
	tx.mu.Unlock()

	if ctx == nil {
		ctx = tx.ctx
	}
	_, commitErr := tx.session.Exec(ctx, "COMMIT", tx.mergeRequestOpts(nil, true)...)
	if commitErr == nil || tx.ownsSession {
		tx.mu.Lock()
		tx.done = true
		tx.mu.Unlock()
	}
	if tx.ownsSession {
		_ = tx.session.Close(context.Background())
	}
	return commitErr
}

// Rollback rolls back the transaction on CoordinatorDB and closes the
// underlying HTTP session if owned by this transaction.
//
// Safe to call in a defer after [Client.BeginTransaction] or
// [Session.BeginTransaction]; it is a no-op once [Tx.Commit] or [Tx.Rollback]
// has already completed.
func (tx *Tx) Rollback(ctx context.Context) error {
	tx.mu.Lock()
	if tx.done {
		tx.mu.Unlock()
		return nil
	}
	tx.done = true
	tx.mu.Unlock()

	if ctx == nil {
		ctx = context.Background()
	}
	var rbErr error
	if tx.session.InTransaction() {
		_, rbErr = tx.session.Exec(ctx, "ROLLBACK", tx.mergeRequestOpts(nil, true)...)
		// Ignore INVALID_TRANSACTION_STATE if the server already aborted/expired the tx.
		if errors.Is(rbErr, ErrCodeInvalidTransactionState) {
			rbErr = nil
		}
	}
	if tx.ownsSession {
		_ = tx.session.Close(context.Background())
	}
	return rbErr
}

func (tx *Tx) checkOpen() error {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.done {
		return ErrClosed
	}
	return nil
}

func (tx *Tx) mergeRequestOpts(opts []RequestOption, forcePOST bool) []RequestOption {
	out := make([]RequestOption, 0, len(opts)+3)
	if tx.timeout > 0 {
		out = append(out, WithTimeout(tx.timeout))
	}
	if len(tx.headers) > 0 {
		out = append(out, WithHeaders(tx.headers))
	}
	if forcePOST {
		out = append(out, WithReadWrite())
	} else if tx.readOnly {
		out = append(out, WithReadOnly())
	}
	out = append(out, opts...)
	return out
}

// QuoteIdentifier safely quotes a CoordinatorDB SQL identifier (table, column,
// database, setting, savepoint, or prepared statement name) with double quotes.
//
// CoordinatorDB's lexer interprets backslash escapes inside "..." identifiers,
// so both '\' and '"' are escaped to prevent identifier breakout and SQL
// injection. For dot-qualified identifiers and composable queries, see
// [SQLIdent].
//
// Example:
//
//	coordinatordb.QuoteIdentifier(`my "weird"\col`) // -> `"my ""weird""\\col"`
func QuoteIdentifier(name string) string {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" {
		return `""`
	}
	escaped := strings.ReplaceAll(trimmed, `\`, `\\`)
	escaped = strings.ReplaceAll(escaped, `"`, `""`)
	return `"` + escaped + `"`
}
