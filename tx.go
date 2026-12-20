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
// Statements execute immediately on the server inside the open transaction,
// supporting read-your-own-writes ([Tx.Query], [Tx.QueryRow], [QueryAll],
// [QueryOne]), streaming batch inserts ([Tx.PrepareBatch]), savepoints
// ([Tx.Savepoint], [Tx.RollbackTo], [Tx.ReleaseSavepoint]), and read-only
// snapshots ([WithTxReadOnly]).
//
// Start a transaction with [Client.Tx] (automatic commit/rollback),
// [Client.BeginTx], or [Session.BeginTx].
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
	var opts []QueryOption
	if timeout > 0 {
		opts = append(opts, WithTimeout(timeout))
	}
	if len(headers) > 0 {
		opts = append(opts, WithHeaders(headers))
	}
	// BEGIN itself must always be sent via POST even on a read-only session.
	opts = append(opts, WithReadWrite())

	if err := session.Exec(ctx, beginSQL, opts...); err != nil {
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
			if sleepErr := sleepBackoff(ctx, policy, attempt); sleepErr != nil {
				return sleepErr
			}
		}
		var tx *Tx
		tx, err = begin()
		if err != nil {
			if errors.Is(err, ErrCodeTransactionConflict) && attempt < cfg.maxRetries {
				continue
			}
			return err
		}
		err = runTxCallback(ctx, tx, fn)
		if err == nil || !errors.Is(err, ErrCodeTransactionConflict) {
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

// Exec executes a SQL statement (with optional positional '?' arguments)
// immediately inside the transaction using the transaction's base context.
func (tx *Tx) Exec(sqlText string, args ...any) error {
	var opts []QueryOption
	if len(args) > 0 {
		opts = append(opts, WithArgs(args...))
	}
	return tx.ExecContext(tx.ctx, sqlText, opts...)
}

// ExecContext executes a SQL statement immediately inside the transaction with
// an explicit context and [QueryOption]s (named parameters, positional args,
// timeout, or custom headers).
func (tx *Tx) ExecContext(ctx context.Context, query string, opts ...QueryOption) error {
	if err := tx.checkOpen(); err != nil {
		return err
	}
	if strings.TrimSpace(stripTrailingSemicolons(query)) == "" {
		return fmt.Errorf("coordinatordb: empty statement in transaction")
	}
	return tx.session.Exec(ctx, query, tx.mergeQueryOpts(opts, false)...)
}

// Query executes a SQL query immediately inside the transaction (seeing
// uncommitted writes made earlier in the same transaction) and returns a
// streaming [*Rows] cursor. Implements [Querier] for use with [QueryAll] and
// [QueryOne].
func (tx *Tx) Query(ctx context.Context, query string, opts ...QueryOption) (*Rows, error) {
	if err := tx.checkOpen(); err != nil {
		return nil, err
	}
	return tx.session.Query(ctx, query, tx.mergeQueryOpts(opts, false)...)
}

// QueryRow executes a query expected to return at most one row inside the transaction.
func (tx *Tx) QueryRow(ctx context.Context, query string, opts ...QueryOption) *Row {
	rows, err := tx.Query(ctx, query, opts...)
	if err != nil {
		return &Row{err: err}
	}
	return &Row{rows: rows}
}

// PrepareBatch starts a streaming batch INSERT participating in this transaction.
func (tx *Tx) PrepareBatch(ctx context.Context, insertSQL string, opts ...BatchOption) (*Batch, error) {
	if err := tx.checkOpen(); err != nil {
		return nil, err
	}
	if tx.readOnly {
		return nil, &Error{
			Code:       ErrCodeReadOnly,
			Name:       "READ_ONLY",
			Message:    "Cannot prepare batch INSERT inside a read-only transaction",
			HTTPStatus: 403,
		}
	}
	merged := make([]BatchOption, 0, len(opts)+len(tx.headers)+1)
	if tx.timeout > 0 {
		merged = append(merged, WithBatchTimeout(tx.timeout))
	}
	for k, v := range tx.headers {
		merged = append(merged, WithBatchHeader(k, v))
	}
	merged = append(merged, opts...)
	return tx.session.PrepareBatch(ctx, insertSQL, merged...)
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
	return tx.ExecContext(ctx, "SAVEPOINT "+quoteIdentifier(name), WithReadWrite())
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
	return tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT "+quoteIdentifier(name), WithReadWrite())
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
	return tx.ExecContext(ctx, "RELEASE SAVEPOINT "+quoteIdentifier(name), WithReadWrite())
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
	commitErr := tx.session.Exec(ctx, "COMMIT", tx.mergeQueryOpts(nil, true)...)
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
// Safe to call in a defer after [Client.BeginTx]; it is a no-op once [Tx.Commit]
// or [Tx.Rollback] has already completed.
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
		rbErr = tx.session.Exec(ctx, "ROLLBACK", tx.mergeQueryOpts(nil, true)...)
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

func (tx *Tx) mergeQueryOpts(opts []QueryOption, forcePOST bool) []QueryOption {
	out := make([]QueryOption, 0, len(opts)+3)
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

func quoteIdentifier(name string) string {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" {
		return `""`
	}
	// CoordinatorDB's lexer interprets backslash escapes inside "..." identifiers,
	// so both '\' and '"' must be escaped to prevent identifier breakout / SQL injection.
	escaped := strings.ReplaceAll(trimmed, `\`, `\\`)
	escaped = strings.ReplaceAll(escaped, `"`, `""`)
	return `"` + escaped + `"`
}
