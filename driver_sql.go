package coordinatordb

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strings"
	"time"
)

// DriverName is the name registered with [database/sql.Register].
const DriverName = "coordinatordb"

func init() {
	sql.Register(DriverName, &sqlDriver{})
}

// Driver returns the CoordinatorDB [database/sql/driver.Driver] implementation.
func Driver() driver.Driver {
	return &sqlDriver{}
}

// Connector creates a [database/sql/driver.Connector] from strongly-typed [*Options]
// for use with [database/sql.OpenDB].
func Connector(opts *Options) (driver.Connector, error) {
	client, err := Open(opts)
	if err != nil {
		return nil, err
	}
	return &sqlConnector{
		driver: &sqlDriver{},
		client: client,
	}, nil
}

// OpenDB opens a standard [*database/sql.DB] connection pool configured via
// strongly-typed [*Options] (providing full IDE autocomplete).
func OpenDB(opts *Options) (*sql.DB, error) {
	conn, err := Connector(opts)
	if err != nil {
		return nil, err
	}
	return sql.OpenDB(conn), nil
}

// OpenDBDSN parses a CoordinatorDB DSN and returns a standard [*database/sql.DB].
func OpenDBDSN(dsn string) (*sql.DB, error) {
	opts, err := ParseDSN(dsn)
	if err != nil {
		return nil, err
	}
	return OpenDB(opts)
}

type sqlDriver struct{}

var (
	_ driver.Driver        = (*sqlDriver)(nil)
	_ driver.DriverContext = (*sqlDriver)(nil)
)

func (d *sqlDriver) Open(dsn string) (driver.Conn, error) {
	connector, err := d.OpenConnector(dsn)
	if err != nil {
		return nil, err
	}
	return connector.Connect(context.Background())
}

func (d *sqlDriver) OpenConnector(dsn string) (driver.Connector, error) {
	opts, err := ParseDSN(dsn)
	if err != nil {
		return nil, err
	}
	return Connector(opts)
}

type sqlConnector struct {
	driver *sqlDriver
	client *Client
}

var (
	_ driver.Connector = (*sqlConnector)(nil)
	_ io.Closer        = (*sqlConnector)(nil)
)

func (c *sqlConnector) Connect(_ context.Context) (driver.Conn, error) {
	if c.client.closed.Load() {
		return nil, driver.ErrBadConn
	}
	return &sqlConn{
		client:   c.client,
		database: c.client.cfg.database,
	}, nil
}

func (c *sqlConnector) Driver() driver.Driver {
	return c.driver
}

func (c *sqlConnector) Close() error {
	return c.client.Close()
}

type sqlConn struct {
	client   *Client
	database string
	closed   bool
	activeTx *sqlTx
}

var (
	_ driver.Conn               = (*sqlConn)(nil)
	_ driver.ConnPrepareContext = (*sqlConn)(nil)
	_ driver.ConnBeginTx        = (*sqlConn)(nil)
	_ driver.ExecerContext      = (*sqlConn)(nil)
	_ driver.QueryerContext     = (*sqlConn)(nil)
	_ driver.Pinger             = (*sqlConn)(nil)
	_ driver.NamedValueChecker  = (*sqlConn)(nil)
	_ driver.SessionResetter    = (*sqlConn)(nil)
	_ driver.Validator          = (*sqlConn)(nil)
)

func (c *sqlConn) Ping(ctx context.Context) error {
	if c.closed || c.client.closed.Load() {
		return driver.ErrBadConn
	}
	_, err := c.client.Ping(ctx)
	return err
}

func (c *sqlConn) IsValid() bool {
	return !c.closed && !c.client.closed.Load()
}

func (c *sqlConn) ResetSession(ctx context.Context) error {
	if c.closed || c.client.closed.Load() {
		return driver.ErrBadConn
	}
	if c.activeTx != nil {
		_ = c.activeTx.Rollback()
		c.activeTx = nil
	}
	c.database = c.client.cfg.database
	return nil
}

func (c *sqlConn) Close() error {
	if c.activeTx != nil {
		_ = c.activeTx.Rollback()
		c.activeTx = nil
	}
	c.closed = true
	return nil
}

func (c *sqlConn) Prepare(query string) (driver.Stmt, error) {
	return c.PrepareContext(context.Background(), query)
}

func (c *sqlConn) PrepareContext(_ context.Context, query string) (driver.Stmt, error) {
	if c.closed {
		return nil, driver.ErrBadConn
	}
	return &sqlStmt{
		conn:     c,
		query:    query,
		numInput: len(splitPlaceholders(query)) - 1,
	}, nil
}

func (c *sqlConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *sqlConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if c.closed || c.client.closed.Load() {
		return nil, driver.ErrBadConn
	}
	if c.activeTx != nil {
		return nil, errors.New("coordinatordb: nested transactions are not supported; use SAVEPOINT instead")
	}

	// CoordinatorDB provides MVCC Snapshot Isolation (REPEATABLE READ).
	switch sql.IsolationLevel(opts.Isolation) {
	case sql.LevelDefault, sql.LevelRepeatableRead, sql.LevelSnapshot:
		// supported
	default:
		return nil, fmt.Errorf("coordinatordb: unsupported transaction isolation level %s (CoordinatorDB supports MVCC Snapshot Isolation / RepeatableRead)", sql.IsolationLevel(opts.Isolation))
	}

	txOpts := []TxOption{WithTxDatabase(c.database)}
	if opts.ReadOnly {
		txOpts = append(txOpts, WithTxReadOnly())
	}

	tx, err := c.client.BeginTx(ctx, txOpts...)
	if err != nil {
		return nil, err
	}
	stx := &sqlTx{
		conn:     c,
		ctx:      ctx,
		tx:       tx,
		readOnly: opts.ReadOnly || c.client.cfg.readOnly,
	}
	c.activeTx = stx
	return stx, nil
}

func (c *sqlConn) CheckNamedValue(_ *driver.NamedValue) error {
	// Accept all native CoordinatorDB types, pointers, slices, Valuers, and stdlib scalars.
	return nil
}

func (c *sqlConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if c.closed {
		return nil, driver.ErrBadConn
	}

	if c.activeTx != nil {
		if c.activeTx.readOnly && !isTransactionBoundary(query) {
			return nil, &Error{
				Code:       ErrCodeReadOnly,
				Name:       "READ_ONLY",
				Message:    "Cannot execute write statement inside read-only transaction",
				HTTPStatus: 403,
			}
		}
		opts, boundSQL, err := c.buildQueryOpts(query, args, false)
		if err != nil {
			return nil, err
		}
		if err := c.activeTx.tx.ExecContext(ctx, boundSQL, opts...); err != nil {
			return nil, err
		}
		if dbName, ok := parseUseDatabase(boundSQL); ok {
			c.database = dbName
		}
		return driver.RowsAffected(0), nil
	}

	if dbName, ok := parseUseDatabase(query); ok {
		if err := c.client.Exec(ctx, "SELECT 1", WithDatabase(dbName), WithReadOnly()); err != nil {
			return nil, err
		}
		c.database = dbName
		return driver.RowsAffected(0), nil
	}

	opts, boundSQL, err := c.buildQueryOpts(query, args, true)
	if err != nil {
		return nil, err
	}
	if err := c.client.Exec(ctx, boundSQL, opts...); err != nil {
		return nil, err
	}
	return driver.RowsAffected(0), nil
}

func (c *sqlConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if c.closed {
		return nil, driver.ErrBadConn
	}

	if c.activeTx != nil {
		opts, boundSQL, err := c.buildQueryOpts(query, args, false)
		if err != nil {
			return nil, err
		}
		rows, err := c.activeTx.tx.Query(ctx, boundSQL, opts...)
		if err != nil {
			return nil, err
		}
		return &sqlRows{rows: rows}, nil
	}

	opts, boundSQL, err := c.buildQueryOpts(query, args, true)
	if err != nil {
		return nil, err
	}
	rows, err := c.client.Query(ctx, boundSQL, opts...)
	if err != nil {
		return nil, err
	}
	return &sqlRows{rows: rows}, nil
}

func (c *sqlConn) buildQueryOpts(query string, args []driver.NamedValue, includeDatabase bool) ([]QueryOption, string, error) {
	var opts []QueryOption
	if includeDatabase {
		opts = append(opts, WithDatabase(c.database))
	}
	var positional []any
	named := make(Params)
	for _, nv := range args {
		if nv.Name != "" {
			named[nv.Name] = nv.Value
		} else {
			positional = append(positional, nv.Value)
		}
	}
	if len(named) > 0 {
		opts = append(opts, WithParams(named))
	}
	boundSQL, err := bindPositional(query, positional)
	if err != nil {
		return nil, "", err
	}
	return opts, boundSQL, nil
}

type sqlStmt struct {
	conn     *sqlConn
	query    string
	numInput int
	closed   bool
}

var (
	_ driver.Stmt              = (*sqlStmt)(nil)
	_ driver.StmtExecContext   = (*sqlStmt)(nil)
	_ driver.StmtQueryContext  = (*sqlStmt)(nil)
	_ driver.NamedValueChecker = (*sqlStmt)(nil)
)

func (s *sqlStmt) Close() error {
	s.closed = true
	return nil
}

func (s *sqlStmt) NumInput() int {
	// Return -1 so database/sql allows mixing positional '?' and sql.Named arguments;
	// placeholder count validation is performed by bindPositional.
	return -1
}

func (s *sqlStmt) CheckNamedValue(_ *driver.NamedValue) error {
	return nil
}

func (s *sqlStmt) Exec(args []driver.Value) (driver.Result, error) {
	return s.ExecContext(context.Background(), valuesToNamedValues(args))
}

func (s *sqlStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	if s.closed {
		return nil, ErrClosed
	}
	return s.conn.ExecContext(ctx, s.query, args)
}

func (s *sqlStmt) Query(args []driver.Value) (driver.Rows, error) {
	return s.QueryContext(context.Background(), valuesToNamedValues(args))
}

func (s *sqlStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	if s.closed {
		return nil, ErrClosed
	}
	return s.conn.QueryContext(ctx, s.query, args)
}

func valuesToNamedValues(vals []driver.Value) []driver.NamedValue {
	out := make([]driver.NamedValue, len(vals))
	for i, v := range vals {
		out[i] = driver.NamedValue{Ordinal: i + 1, Value: v}
	}
	return out
}

type sqlTx struct {
	conn     *sqlConn
	ctx      context.Context
	tx       *Tx
	readOnly bool
	done     bool
}

var _ driver.Tx = (*sqlTx)(nil)

func (t *sqlTx) Commit() error {
	if t.done {
		return ErrClosed
	}
	t.done = true
	t.conn.activeTx = nil
	return t.tx.Commit(t.ctx)
}

func (t *sqlTx) Rollback() error {
	if t.done {
		return nil
	}
	t.done = true
	t.conn.activeTx = nil
	return t.tx.Rollback(context.Background())
}

type sqlRows struct {
	rows *Rows
}

var (
	_ driver.Rows                           = (*sqlRows)(nil)
	_ driver.RowsColumnTypeDatabaseTypeName = (*sqlRows)(nil)
	_ driver.RowsColumnTypeLength           = (*sqlRows)(nil)
	_ driver.RowsColumnTypeNullable         = (*sqlRows)(nil)
	_ driver.RowsColumnTypePrecisionScale   = (*sqlRows)(nil)
	_ driver.RowsColumnTypeScanType         = (*sqlRows)(nil)
)

func (r *sqlRows) Columns() []string {
	return r.rows.Columns()
}

func (r *sqlRows) Close() error {
	return r.rows.Close()
}

func (r *sqlRows) Next(dest []driver.Value) error {
	if !r.rows.Next() {
		if err := r.rows.Err(); err != nil {
			return err
		}
		return io.EOF
	}
	for i := range dest {
		if i >= len(r.rows.colTypes) {
			dest[i] = nil
			continue
		}
		val, err := decodeCellForDriverValue(r.rows.cells[i], r.rows.colTypes[i])
		if err != nil {
			return fmt.Errorf("coordinatordb: column %d (%q): %w", i, r.rows.columns[i], err)
		}
		dest[i] = val
	}
	return nil
}

func (r *sqlRows) ColumnTypeDatabaseTypeName(index int) string {
	if index < 0 || index >= len(r.rows.colTypes) {
		return ""
	}
	return r.rows.colTypes[index].DatabaseType
}

func (r *sqlRows) ColumnTypeLength(index int) (length int64, ok bool) {
	if index < 0 || index >= len(r.rows.colTypes) {
		return 0, false
	}
	ct := r.rows.colTypes[index]
	if strings.EqualFold(ct.BaseType, "FixedString") && ct.Precision > 0 {
		return int64(ct.Precision), true
	}
	return 0, false
}

func (r *sqlRows) ColumnTypeNullable(index int) (nullable, ok bool) {
	if index < 0 || index >= len(r.rows.colTypes) {
		return false, false
	}
	return r.rows.colTypes[index].Nullable, true
}

func (r *sqlRows) ColumnTypePrecisionScale(index int) (precision, scale int64, ok bool) {
	if index < 0 || index >= len(r.rows.colTypes) {
		return 0, 0, false
	}
	ct := r.rows.colTypes[index]
	if !strings.EqualFold(ct.BaseType, "Decimal") || ct.Precision == 0 {
		return 0, 0, false
	}
	return int64(ct.Precision), int64(ct.Scale), true
}

func (r *sqlRows) ColumnTypeScanType(index int) reflect.Type {
	if index < 0 || index >= len(r.rows.colTypes) {
		return reflect.TypeOf(new(any)).Elem()
	}
	return r.rows.colTypes[index].GoType()
}

// decodeCellForDriverValue produces a legal database/sql/driver.Value
// (int64, float64, bool, []byte, string, time.Time, or nil).
func decodeCellForDriverValue(cell tsvCell, colType ColumnType) (driver.Value, error) {
	if cell.isNull {
		return nil, nil
	}
	text := string(cell.data)
	switch strings.ToUpper(colType.BaseType) {
	case "NOTHING":
		return nil, nil
	case "BOOL":
		return parseBoolText(text)
	case "INT8", "INT16", "INT32", "INT64", "UINT8", "UINT16", "UINT32":
		return parseInt64Driver(text)
	case "UINT64":
		// UInt64 values > math.MaxInt64 cannot fit in int64; return string so uint64/BigInt scans stay exact.
		if v, err := parseInt64Driver(text); err == nil {
			return v, nil
		}
		return text, nil
	case "FLOAT16", "BFLOAT16", "FLOAT32", "FLOAT64":
		return parseFloatText(text, 64)
	case "DATETIME", "DATETIME64":
		return parseDateTime(text, colType.Timezone)
	case "DATE", "DATE32":
		if d, err := ParseDate(text); err == nil {
			return d.Time(), nil
		}
		return text, nil
	case "STRING", "FIXEDSTRING":
		// Return string for UTF-8 strings and preserve raw bytes if callers scan into []byte.
		return text, nil
	default:
		return text, nil
	}
}

func parseInt64Driver(text string) (int64, error) {
	var v int64
	if err := scanCell(&v, tsvCell{data: []byte(text)}, ColumnType{BaseType: "Int64"}); err != nil {
		return 0, err
	}
	return v, nil
}

// Ensure time import is always referenced clearly.
var _ = time.UTC
