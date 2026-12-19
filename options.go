package coordinatordb

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

// Default connection parameters matching CoordinatorDB server defaults.
const (
	DefaultHost           = "127.0.0.1"
	DefaultHTTPPort       = 24702
	DefaultHTTPSPort      = 443
	DefaultDatabase       = "default"
	DefaultConnectTimeout = 10 * time.Second
)

// Protocol selects the wire transport used by [Client].
type Protocol string

const (
	// ProtocolHTTP connects to CoordinatorDB's HTTP/HTTPS SQL interface (default port 24702).
	ProtocolHTTP Protocol = "http"
)

// Auth holds credentials for HTTP Basic authentication against CoordinatorDB's users.xml.
type Auth struct {
	// Username is the CoordinatorDB user name (empty for anonymous local access).
	Username string

	// Password is the user's password.
	Password string
}

// TLSOptions configures HTTPS / TLS verification when connecting to CoordinatorDB
// through an HTTPS reverse proxy or TLS-enabled endpoint.
type TLSOptions struct {
	// Enabled forces HTTPS even when Addr does not include an "https://" scheme.
	Enabled bool

	// CAFile is the path to a PEM-encoded CA certificate bundle for custom or self-signed proxies.
	CAFile string

	// CAPEM is an in-memory PEM-encoded CA certificate bundle.
	CAPEM []byte

	// InsecureSkipVerify disables TLS certificate verification.
	// Use only for local development proxies.
	InsecureSkipVerify bool

	// Config overrides the generated [*tls.Config] when non-nil.
	Config *tls.Config
}

// Options configures a CoordinatorDB [Client] or [database/sql.DB] connection.
//
// Using a struct literal gives full IDE autocomplete and inline documentation
// for every connection parameter.
type Options struct {
	// Addr is the server address in "host:port", "host", "http://host:port", or
	// "https://host:port" form. Defaults to "127.0.0.1:24702".
	Addr string

	// Protocol selects the underlying transport. Defaults to [ProtocolHTTP].
	Protocol Protocol

	// Database is the default target database for queries. Defaults to "default".
	Database string

	// Auth holds optional username/password credentials.
	Auth Auth

	// TLS configures HTTPS and custom CA verification.
	TLS *TLSOptions

	// ConnectTimeout bounds TCP dialing and TLS handshakes.
	// Defaults to [DefaultConnectTimeout] (10s). Negative disables the dial timeout.
	ConnectTimeout time.Duration

	// QueryTimeout is the default per-query timeout (0 means no timeout beyond ctx).
	QueryTimeout time.Duration

	// ReadOnly forces queries to execute over HTTP GET so CoordinatorDB enforces
	// read-only execution (returning ErrCodeReadOnly on writes or DDL).
	ReadOnly bool

	// PathPrefix is an optional URL path prefix when CoordinatorDB is mounted
	// behind an HTTPS reverse proxy (for example "/coordinatordb").
	PathPrefix string

	// ClientName customizes the User-Agent header recorded in system.client_connections.
	// Defaults to "coordinatordb-go/<version>".
	ClientName string

	// MaxIdleConns controls the HTTP connection pool's maximum idle connections.
	// Defaults to 64.
	MaxIdleConns int

	// MaxConnsPerHost bounds concurrent connections to the CoordinatorDB server.
	// Zero means unlimited.
	MaxConnsPerHost int

	// IdleConnTimeout is the maximum time an idle pooled connection stays open.
	// Defaults to 90s.
	IdleConnTimeout time.Duration

	// HTTPClient optionally supplies a custom [*http.Client] for the HTTP transport.
	// When set, TLS/timeout/pool settings on Options are not applied to it.
	HTTPClient *http.Client

	// Transport optionally supplies a custom [Transport] implementation (for
	// instrumentation, retries, testing, or future wire protocols).
	Transport Transport
}

// Clone returns a deep copy of Options with defaults applied.
func (o *Options) Clone() *Options {
	if o == nil {
		return &Options{}
	}
	cp := *o
	if o.TLS != nil {
		tlsCopy := *o.TLS
		if o.TLS.CAPEM != nil {
			tlsCopy.CAPEM = append([]byte(nil), o.TLS.CAPEM...)
		}
		if o.TLS.Config != nil {
			tlsCopy.Config = o.TLS.Config.Clone()
		}
		cp.TLS = &tlsCopy
	}
	return &cp
}

// normalizedConfig is the validated, immutable internal representation of Options.
type normalizedConfig struct {
	scheme          string
	host            string
	port            int
	database        string
	username        string
	password        string
	tlsConfig       *tls.Config
	connectTimeout  time.Duration
	queryTimeout    time.Duration
	readOnly        bool
	pathPrefix      string
	clientName      string
	maxIdleConns    int
	maxConnsPerHost int
	idleConnTimeout time.Duration
	httpClient      *http.Client
}

func (o *Options) normalize() (*normalizedConfig, error) {
	opts := o.Clone()
	if opts.Protocol == "" {
		opts.Protocol = ProtocolHTTP
	}
	if opts.Protocol != ProtocolHTTP {
		return nil, fmt.Errorf("%w: unsupported protocol %q", ErrInvalidConfig, opts.Protocol)
	}

	addr := strings.TrimSpace(opts.Addr)
	if addr == "" {
		addr = fmt.Sprintf("%s:%d", DefaultHost, DefaultHTTPPort)
	}

	scheme := "http"
	var host string
	var port int
	var pathPrefix string

	if strings.Contains(addr, "://") {
		u, err := url.Parse(addr)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid Addr %q: %v", ErrInvalidConfig, addr, err)
		}
		switch strings.ToLower(u.Scheme) {
		case "http", "coordinatordb", "coordinatordb+http":
			scheme = "http"
		case "https", "coordinatordb+https":
			scheme = "https"
		default:
			return nil, fmt.Errorf("%w: unsupported Addr scheme %q", ErrInvalidConfig, u.Scheme)
		}
		host = u.Hostname()
		if p := u.Port(); p != "" {
			parsed, err := strconv.Atoi(p)
			if err != nil || parsed <= 0 || parsed > 65535 {
				return nil, fmt.Errorf("%w: invalid port %q", ErrInvalidConfig, p)
			}
			port = parsed
		}
		if u.User != nil {
			if opts.Auth.Username == "" {
				opts.Auth.Username = u.User.Username()
			}
			if opts.Auth.Password == "" {
				if pw, ok := u.User.Password(); ok {
					opts.Auth.Password = pw
				}
			}
		}
		if u.Path != "" && u.Path != "/" {
			pathPrefix = u.Path
		}
	} else {
		h, p, err := splitHostPortDefault(addr)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid Addr %q: %v", ErrInvalidConfig, addr, err)
		}
		host = h
		port = p
	}

	if opts.TLS != nil && (opts.TLS.Enabled || opts.TLS.CAFile != "" || len(opts.TLS.CAPEM) > 0 || opts.TLS.Config != nil || opts.TLS.InsecureSkipVerify) {
		scheme = "https"
	}

	if host == "" {
		host = DefaultHost
	}
	if port == 0 {
		if scheme == "https" {
			port = DefaultHTTPSPort
		} else {
			port = DefaultHTTPPort
		}
	}

	database := strings.TrimSpace(opts.Database)
	if database == "" {
		database = DefaultDatabase
	}

	if opts.PathPrefix != "" {
		pathPrefix = opts.PathPrefix
	}
	pathPrefix = normalizePathPrefix(pathPrefix)

	connectTimeout := opts.ConnectTimeout
	if connectTimeout == 0 {
		connectTimeout = DefaultConnectTimeout
	} else if connectTimeout < 0 {
		connectTimeout = 0
	}

	if opts.QueryTimeout < 0 {
		return nil, fmt.Errorf("%w: QueryTimeout must be >= 0", ErrInvalidConfig)
	}

	clientName := strings.TrimSpace(opts.ClientName)
	if clientName == "" {
		clientName = defaultClientName()
	}

	maxIdleConns := opts.MaxIdleConns
	if maxIdleConns <= 0 {
		maxIdleConns = 64
	}

	idleConnTimeout := opts.IdleConnTimeout
	if idleConnTimeout <= 0 {
		idleConnTimeout = 90 * time.Second
	}

	var tlsCfg *tls.Config
	if scheme == "https" && opts.HTTPClient == nil {
		var err error
		tlsCfg, err = buildTLSConfig(opts.TLS)
		if err != nil {
			return nil, err
		}
	}

	return &normalizedConfig{
		scheme:          scheme,
		host:            host,
		port:            port,
		database:        database,
		username:        opts.Auth.Username,
		password:        opts.Auth.Password,
		tlsConfig:       tlsCfg,
		connectTimeout:  connectTimeout,
		queryTimeout:    opts.QueryTimeout,
		readOnly:        opts.ReadOnly,
		pathPrefix:      pathPrefix,
		clientName:      clientName,
		maxIdleConns:    maxIdleConns,
		maxConnsPerHost: opts.MaxConnsPerHost,
		idleConnTimeout: idleConnTimeout,
		httpClient:      opts.HTTPClient,
	}, nil
}

func (c *normalizedConfig) baseURL() string {
	hostPort := net.JoinHostPort(c.host, strconv.Itoa(c.port))
	return c.scheme + "://" + hostPort + c.pathPrefix
}

func (c *normalizedConfig) hasCredentials() bool {
	return c.username != "" || c.password != ""
}

func buildTLSConfig(opts *TLSOptions) (*tls.Config, error) {
	if opts == nil {
		return &tls.Config{MinVersion: tls.VersionTLS12}, nil
	}
	if opts.Config != nil {
		return opts.Config.Clone(), nil
	}
	cfg := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: opts.InsecureSkipVerify,
	}
	if opts.CAFile != "" || len(opts.CAPEM) > 0 {
		pool := x509.NewCertPool()
		if opts.CAFile != "" {
			pemBytes, err := os.ReadFile(opts.CAFile)
			if err != nil {
				return nil, fmt.Errorf("%w: failed to read TLS CA file %q: %v", ErrInvalidConfig, opts.CAFile, err)
			}
			if !pool.AppendCertsFromPEM(pemBytes) {
				return nil, fmt.Errorf("%w: no valid PEM certificates found in %q", ErrInvalidConfig, opts.CAFile)
			}
		}
		if len(opts.CAPEM) > 0 {
			if !pool.AppendCertsFromPEM(opts.CAPEM) {
				return nil, fmt.Errorf("%w: no valid PEM certificates found in CAPEM", ErrInvalidConfig)
			}
		}
		cfg.RootCAs = pool
	}
	return cfg, nil
}

func splitHostPortDefault(addr string) (string, int, error) {
	if strings.HasPrefix(addr, "[") {
		if strings.HasSuffix(addr, "]") {
			return strings.Trim(addr, "[]"), 0, nil
		}
		h, pStr, err := net.SplitHostPort(addr)
		if err != nil {
			return "", 0, err
		}
		p, err := strconv.Atoi(pStr)
		if err != nil || p <= 0 || p > 65535 {
			return "", 0, fmt.Errorf("invalid port %q", pStr)
		}
		return h, p, nil
	}
	// If there is exactly one colon, treat it as host:port.
	if strings.Count(addr, ":") == 1 {
		h, pStr, err := net.SplitHostPort(addr)
		if err != nil {
			return "", 0, err
		}
		p, err := strconv.Atoi(pStr)
		if err != nil || p <= 0 || p > 65535 {
			return "", 0, fmt.Errorf("invalid port %q", pStr)
		}
		return h, p, nil
	}
	return addr, 0, nil
}

func normalizePathPrefix(prefix string) string {
	trimmed := strings.TrimSpace(prefix)
	if trimmed == "" || trimmed == "/" {
		return ""
	}
	if !strings.HasPrefix(trimmed, "/") {
		trimmed = "/" + trimmed
	}
	return strings.TrimRight(trimmed, "/")
}

// ParseDSN parses a CoordinatorDB connection URL into strongly-typed [*Options].
//
// Supported URL forms:
//
//	coordinatordb://[user[:password]@]host[:port][/database][?key=value&...]
//	http://[user[:password]@]host[:port][/database][?key=value&...]
//	https://[user[:password]@]host[:port][/database][?key=value&...]
//
// Supported query parameters:
//   - user, username
//   - password
//   - database, db
//   - ssl, tls (true/false)
//   - sslCa, tls_ca (path to PEM CA file)
//   - sslVerify, ssl_verify (true/false)
//   - connectTimeout, connect_timeout (Go duration like "5s" or milliseconds like "5000")
//   - queryTimeout, query_timeout, socketTimeout (Go duration or milliseconds)
//   - readOnly, read_only (true/false)
//   - pathPrefix, path_prefix
//   - clientName, client_name
func ParseDSN(dsn string) (*Options, error) {
	trimmed := strings.TrimSpace(dsn)
	if trimmed == "" {
		return nil, fmt.Errorf("%w: empty DSN", ErrInvalidConfig)
	}
	if !strings.Contains(trimmed, "://") {
		trimmed = "coordinatordb://" + trimmed
	}

	u, err := url.Parse(trimmed)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid DSN: %v", ErrInvalidConfig, err)
	}

	scheme := strings.ToLower(u.Scheme)
	var useHTTPS bool
	switch scheme {
	case "coordinatordb", "http", "coordinatordb+http":
		useHTTPS = false
	case "https", "coordinatordb+https":
		useHTTPS = true
	default:
		return nil, fmt.Errorf("%w: unsupported DSN scheme %q", ErrInvalidConfig, u.Scheme)
	}

	host := u.Hostname()
	if host == "" {
		host = DefaultHost
	}
	port := 0
	if p := u.Port(); p != "" {
		parsed, err := strconv.Atoi(p)
		if err != nil || parsed <= 0 || parsed > 65535 {
			return nil, fmt.Errorf("%w: invalid port %q", ErrInvalidConfig, p)
		}
		port = parsed
	}

	opts := &Options{
		Protocol: ProtocolHTTP,
		Database: DefaultDatabase,
	}

	if u.User != nil {
		opts.Auth.Username = u.User.Username()
		if pw, ok := u.User.Password(); ok {
			opts.Auth.Password = pw
		}
	}

	if p := strings.Trim(u.Path, "/"); p != "" {
		if strings.Contains(p, "/") {
			return nil, fmt.Errorf("%w: database path must be a single segment, got %q (use path_prefix for reverse-proxy prefixes)", ErrInvalidConfig, u.Path)
		}
		opts.Database = p
	}

	var tlsOpts TLSOptions
	tlsTouched := useHTTPS
	tlsOpts.Enabled = useHTTPS

	q := u.Query()
	for rawKey, vals := range q {
		if len(vals) == 0 {
			continue
		}
		val := vals[len(vals)-1]
		switch strings.ToLower(rawKey) {
		case "user", "username":
			opts.Auth.Username = val
		case "password":
			opts.Auth.Password = val
		case "database", "db":
			opts.Database = val
		case "ssl", "tls":
			b, err := parseBoolOption(rawKey, val)
			if err != nil {
				return nil, err
			}
			tlsOpts.Enabled = b
			tlsTouched = tlsTouched || b
		case "sslca", "tls_ca", "ssl_ca":
			tlsOpts.CAFile = val
			tlsOpts.Enabled = true
			tlsTouched = true
		case "sslverify", "ssl_verify":
			b, err := parseBoolOption(rawKey, val)
			if err != nil {
				return nil, err
			}
			tlsOpts.InsecureSkipVerify = !b
			tlsTouched = true
		case "connecttimeout", "connect_timeout":
			d, err := parseDurationOption(rawKey, val)
			if err != nil {
				return nil, err
			}
			opts.ConnectTimeout = d
		case "querytimeout", "query_timeout", "sockettimeout", "socket_timeout":
			d, err := parseDurationOption(rawKey, val)
			if err != nil {
				return nil, err
			}
			opts.QueryTimeout = d
		case "readonly", "read_only":
			b, err := parseBoolOption(rawKey, val)
			if err != nil {
				return nil, err
			}
			opts.ReadOnly = b
		case "pathprefix", "path_prefix":
			opts.PathPrefix = val
		case "clientname", "client_name":
			opts.ClientName = val
		default:
			return nil, fmt.Errorf("%w: unknown DSN parameter %q", ErrInvalidConfig, rawKey)
		}
	}

	if tlsTouched {
		opts.TLS = &tlsOpts
	}

	if port == 0 {
		if tlsOpts.Enabled {
			port = DefaultHTTPSPort
		} else {
			port = DefaultHTTPPort
		}
	}

	addrScheme := "http"
	if tlsOpts.Enabled {
		addrScheme = "https"
	}
	opts.Addr = fmt.Sprintf("%s://%s", addrScheme, net.JoinHostPort(host, strconv.Itoa(port)))

	if _, err := opts.normalize(); err != nil {
		return nil, err
	}
	return opts, nil
}

func parseBoolOption(key, val string) (bool, error) {
	switch strings.ToLower(strings.TrimSpace(val)) {
	case "1", "true", "yes", "on":
		return true, nil
	case "0", "false", "no", "off":
		return false, nil
	default:
		return false, fmt.Errorf("%w: invalid boolean for %q: %q", ErrInvalidConfig, key, val)
	}
}

func parseDurationOption(key, val string) (time.Duration, error) {
	trimmed := strings.TrimSpace(val)
	if trimmed == "" {
		return 0, nil
	}
	if ms, err := strconv.ParseInt(trimmed, 10, 64); err == nil {
		if ms < 0 {
			return 0, fmt.Errorf("%w: %q must be >= 0", ErrInvalidConfig, key)
		}
		return time.Duration(ms) * time.Millisecond, nil
	}
	d, err := time.ParseDuration(trimmed)
	if err != nil || d < 0 {
		return 0, fmt.Errorf("%w: invalid duration for %q: %q", ErrInvalidConfig, key, val)
	}
	return d, nil
}

// Params is a map of named SQL bind parameters sent to CoordinatorDB as
// HTTP param_<name> query parameters (matching {name:Type}, :name, or @name).
type Params map[string]any

// QueryOption customizes a single query, exec, or export call.
//
// Type "coordinatordb.With" in your editor to inspect all available options.
type QueryOption func(*queryConfig)

type queryConfig struct {
	database string
	readOnly *bool
	params   map[string]any
	args     []any
	timeout  time.Duration
	format   Format
}

func applyQueryOptions(opts []QueryOption) queryConfig {
	var cfg queryConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return cfg
}

// WithDatabase overrides the target database for a single request.
func WithDatabase(database string) QueryOption {
	return func(c *queryConfig) {
		c.database = database
	}
}

// WithReadOnly executes the statement over HTTP GET so CoordinatorDB enforces
// read-only semantics (rejecting writes or DDL with [ErrCodeReadOnly]).
func WithReadOnly() QueryOption {
	return func(c *queryConfig) {
		v := true
		c.readOnly = &v
	}
}

// WithReadWrite explicitly sends the statement over HTTP POST, overriding
// [Options.ReadOnly] for a single request.
func WithReadWrite() QueryOption {
	return func(c *queryConfig) {
		v := false
		c.readOnly = &v
	}
}

// WithParam binds a single named SQL parameter (for {name:Type}, :name, or @name).
// Values are passed natively via CoordinatorDB's param_<name> HTTP parameter.
func WithParam(name string, value any) QueryOption {
	return func(c *queryConfig) {
		if c.params == nil {
			c.params = make(map[string]any, 4)
		}
		c.params[name] = value
	}
}

// WithParams binds multiple named SQL parameters from a [Params] map.
func WithParams(params Params) QueryOption {
	return func(c *queryConfig) {
		if len(params) == 0 {
			return
		}
		if c.params == nil {
			c.params = make(map[string]any, len(params))
		}
		for k, v := range params {
			c.params[k] = v
		}
	}
}

// WithArgs binds positional ? placeholders safely as CoordinatorDB SQL literals.
func WithArgs(args ...any) QueryOption {
	return func(c *queryConfig) {
		c.args = append(c.args, args...)
	}
}

// WithTimeout sets a per-request execution timeout in addition to the caller's context.
func WithTimeout(d time.Duration) QueryOption {
	return func(c *queryConfig) {
		c.timeout = d
	}
}

// WithFormat overrides the CoordinatorDB output format for raw streaming queries.
func WithFormat(format Format) QueryOption {
	return func(c *queryConfig) {
		c.format = format
	}
}

// BatchOption configures a streaming [Batch] created via [Client.PrepareBatch].
type BatchOption func(*batchConfig)

type batchConfig struct {
	database  string
	batchSize int
	timeout   time.Duration
	format    Format
}

func applyBatchOptions(opts []BatchOption) batchConfig {
	cfg := batchConfig{
		format: FormatSQLValues,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return cfg
}

// WithBatchDatabase overrides the target database for a [Batch].
func WithBatchDatabase(database string) BatchOption {
	return func(c *batchConfig) {
		c.database = database
	}
}

// WithBatchSize automatically flushes the batch every n rows (0 disables auto-flush
// and streams all appended rows in a single INSERT request on [Batch.Send]).
func WithBatchSize(rows int) BatchOption {
	return func(c *batchConfig) {
		c.batchSize = rows
	}
}

// WithBatchTimeout sets a per-flush timeout for [Batch.Flush] and [Batch.Send].
func WithBatchTimeout(d time.Duration) BatchOption {
	return func(c *batchConfig) {
		c.timeout = d
	}
}

// WithBatchFormat selects the wire format used to stream batch rows.
// Defaults to [FormatSQLValues] for exact SQL literal and NULL fidelity;
// [FormatTSV] is also supported for raw tab-delimited streaming.
func WithBatchFormat(format Format) BatchOption {
	return func(c *batchConfig) {
		if format != "" {
			c.format = format
		}
	}
}
