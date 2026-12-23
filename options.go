package coordinatordb

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Default connection parameters matching CoordinatorDB server defaults.
const (
	DefaultHost             = "127.0.0.1"
	DefaultHTTPPort         = 24702
	DefaultHTTPSPort        = 443
	DefaultDatabase         = "default"
	DefaultConnectTimeout   = 10 * time.Second
	DefaultSessionTimeout   = 60 * time.Second
	DefaultFailoverCooldown = 5 * time.Second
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

// TLSOptions configures HTTPS / TLS verification and optional mTLS client
// certificates when connecting to CoordinatorDB through an HTTPS reverse proxy
// or TLS-enabled endpoint.
type TLSOptions struct {
	// Enabled forces HTTPS even when Addr does not include an "https://" scheme.
	Enabled bool

	// CAFile is the path to a PEM-encoded CA certificate bundle for custom or self-signed proxies.
	CAFile string

	// CAPEM is an in-memory PEM-encoded CA certificate bundle.
	CAPEM []byte

	// ClientCertFile is the path to a PEM-encoded client certificate for mTLS.
	ClientCertFile string

	// ClientKeyFile is the path to a PEM-encoded client private key for mTLS.
	ClientKeyFile string

	// ClientCertPEM is an in-memory PEM-encoded client certificate for mTLS.
	ClientCertPEM []byte

	// ClientKeyPEM is an in-memory PEM-encoded client private key for mTLS.
	ClientKeyPEM []byte

	// InsecureSkipVerify disables TLS certificate verification.
	// Use only for local development proxies. Does not by itself enable HTTPS
	// when connecting over plain http://.
	InsecureSkipVerify bool

	// Config overrides the generated [*tls.Config] when non-nil.
	Config *tls.Config
}

// Options configures a CoordinatorDB [Client] or [database/sql.DB] connection.
//
// Using a struct literal gives full IDE autocomplete and inline documentation
// for every connection parameter.
type Options struct {
	// Addr is the primary server address in "host:port", "host", "http://host:port",
	// or "https://host:port" form. Defaults to "127.0.0.1:24702".
	//
	// Note: if Addr includes a URL path (e.g. "https://proxy.example.com/cdb"),
	// it is treated as PathPrefix when PathPrefix is empty; use [ParseDSN] /
	// [Connect] when passing a "/database" DSN path.
	Addr string

	// Addrs specifies multiple CoordinatorDB cluster endpoints for automatic
	// failover (e.g. []string{"node1:24702", "node2:24702", "node3:24702"}).
	// When both Addr and Addrs are set, Addr is tried first unless already in Addrs.
	// Stateful HTTP sessions pin to the node that created them.
	Addrs []string

	// Protocol selects the underlying transport. Defaults to [ProtocolHTTP].
	Protocol Protocol

	// Database is the default target database for queries. Defaults to "default".
	Database string

	// Auth holds optional username/password credentials.
	Auth Auth

	// TLS configures HTTPS, custom CA verification, and optional mTLS.
	TLS *TLSOptions

	// ConnectTimeout bounds TCP dialing and TLS handshakes.
	// Defaults to [DefaultConnectTimeout] (10s). Negative disables the dial timeout.
	ConnectTimeout time.Duration

	// QueryTimeout is the default per-query timeout (0 means no timeout beyond ctx).
	QueryTimeout time.Duration

	// SessionTimeout is the default server-side idle timeout for stateful HTTP
	// sessions created by [Client.Session], [Client.OpenSession],
	// [Client.Transaction], [Client.BeginTransaction], and
	// [database/sql.DB.BeginTx]. Defaults to [DefaultSessionTimeout] (60s).
	SessionTimeout time.Duration

	// ReadOnly forces queries to execute over HTTP GET (and transactions to use
	// BEGIN READ ONLY) so CoordinatorDB enforces read-only execution.
	ReadOnly bool

	// RawStrings decodes String and FixedString(N) columns as lossless []byte
	// in dynamic value APIs ([QueryResult.Values], [QueryResult.Map],
	// [QueryResult.AllMaps], [QueryResult.OneMap], [QueryResult.FirstMap],
	// [QueryResult.Scalar], and scanning into *any). Can also be toggled per
	// scoped clone via [Client.WithRawStrings] or per call via [WithRawStrings].
	RawStrings bool

	// Compression enables optional HTTP response compression by sending
	// "Accept-Encoding: gzip" on execute/export requests and transparently
	// decompressing "Content-Encoding: gzip" response streams using stdlib
	// compress/gzip (without breaking uncompressed CoordinatorDB responses).
	// Can also be toggled per scoped clone via [Client.WithCompression].
	Compression bool

	// FailoverCooldown configures the health-aware endpoint cooldown circuit
	// breaker duration when multiple endpoints are configured. When an endpoint
	// fails with a failover-eligible error, it is skipped for
	// max(FailoverCooldown, RetryAfter) while healthy endpoints remain
	// available, falling back to a half-open probe of the soonest-expiring
	// endpoint if all endpoints are in cooldown.
	//
	// Defaults to [DefaultFailoverCooldown] (5s) when multiple endpoints are
	// configured. Set to a negative duration (or DSN failover_cooldown=0) to
	// disable endpoint cooldown.
	FailoverCooldown time.Duration

	// Settings specifies default per-query CoordinatorDB SETTINGS emitted as
	// URL query parameters (&<name>=<val>) on execute and insert requests
	// (never on session_close=1). Can be extended or overridden per scoped
	// clone ([Client.WithSetting], [Client.WithSettings]) or per request
	// ([WithSetting], [WithSettings], [WithInsertSetting], [WithBatchSetting]).
	Settings map[string]any

	// PathPrefix is an optional URL path prefix when CoordinatorDB is mounted
	// behind an HTTPS reverse proxy (for example "/coordinatordb").
	PathPrefix string

	// ClientName customizes the User-Agent header recorded in system.client_connections.
	// Defaults to "coordinatordb-go/<version>".
	ClientName string

	// Headers specifies extra HTTP headers sent on every request (for example
	// reverse-proxy auth headers such as CF-Access-Client-Id or X-API-Key).
	Headers map[string]string

	// Retry optionally enables automatic retries with exponential backoff and
	// jitter for safe/idempotent requests (Ping and ReadOnly GET queries) on
	// retryable server errors or transient network failures.
	Retry *RetryPolicy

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
	// When set, TLS/timeout/pool/redirect settings on Options are not applied to it.
	HTTPClient *http.Client

	// Transport optionally supplies a custom [Transport] implementation (for
	// mocks or alternative wire protocols).
	Transport Transport

	// WrapTransport optionally wraps the constructed [Transport] (either
	// Options.Transport or the built-in HTTP transport) for middleware such as
	// OpenTelemetry tracing, metrics, logging, or custom retry logic.
	WrapTransport func(Transport) Transport

	// Hooks registers lifecycle observability callbacks invoked before requests,
	// after successful responses, and on errors. Additional hooks can be attached
	// immutably via [Client.WithHook].
	Hooks []Hooks
}

// Clone returns a deep copy of Options.
func (o *Options) Clone() *Options {
	if o == nil {
		return &Options{}
	}
	cp := *o
	if o.Addrs != nil {
		cp.Addrs = append([]string(nil), o.Addrs...)
	}
	if o.TLS != nil {
		tlsCopy := *o.TLS
		if o.TLS.CAPEM != nil {
			tlsCopy.CAPEM = append([]byte(nil), o.TLS.CAPEM...)
		}
		if o.TLS.ClientCertPEM != nil {
			tlsCopy.ClientCertPEM = append([]byte(nil), o.TLS.ClientCertPEM...)
		}
		if o.TLS.ClientKeyPEM != nil {
			tlsCopy.ClientKeyPEM = append([]byte(nil), o.TLS.ClientKeyPEM...)
		}
		if o.TLS.Config != nil {
			tlsCopy.Config = o.TLS.Config.Clone()
		}
		cp.TLS = &tlsCopy
	}
	if o.Headers != nil {
		cp.Headers = make(map[string]string, len(o.Headers))
		for k, v := range o.Headers {
			cp.Headers[k] = v
		}
	}
	if o.Settings != nil {
		cp.Settings = make(map[string]any, len(o.Settings))
		for k, v := range o.Settings {
			cp.Settings[k] = v
		}
	}
	if o.Retry != nil {
		retryCopy := *o.Retry
		cp.Retry = &retryCopy
	}
	if o.Hooks != nil {
		cp.Hooks = append([]Hooks(nil), o.Hooks...)
	}
	return &cp
}

type endpointConfig struct {
	scheme     string
	host       string
	port       int
	pathPrefix string
}

func (e endpointConfig) baseURL() string {
	hostPort := net.JoinHostPort(e.host, strconv.Itoa(e.port))
	return e.scheme + "://" + hostPort + e.pathPrefix
}

// normalizedConfig is the validated, immutable internal representation of Options.
type normalizedConfig struct {
	scheme           string
	host             string
	port             int
	endpoints        []endpointConfig
	database         string
	username         string
	password         string
	tlsConfig        *tls.Config
	connectTimeout   time.Duration
	queryTimeout     time.Duration
	sessionTimeout   time.Duration
	readOnly         bool
	rawStrings       bool
	compression      bool
	failoverCooldown time.Duration
	settings         map[string]any
	queryID          string
	queryIDSet       bool
	pathPrefix       string
	clientName       string
	headers          map[string]string
	maxIdleConns     int
	maxConnsPerHost  int
	idleConnTimeout  time.Duration
	httpClient       *http.Client
}

func (o *Options) normalize() (*normalizedConfig, error) {
	opts := o.Clone()
	if opts.Protocol == "" {
		opts.Protocol = ProtocolHTTP
	}
	if opts.Protocol != ProtocolHTTP {
		return nil, fmt.Errorf("%w: unsupported protocol %q", ErrInvalidConfig, opts.Protocol)
	}

	rawAddrs := make([]string, 0, len(opts.Addrs)+1)
	if trimmed := strings.TrimSpace(opts.Addr); trimmed != "" {
		rawAddrs = append(rawAddrs, trimmed)
	}
	for _, a := range opts.Addrs {
		trimmed := strings.TrimSpace(a)
		if trimmed == "" {
			continue
		}
		dup := false
		for _, existing := range rawAddrs {
			if existing == trimmed {
				dup = true
				break
			}
		}
		if !dup {
			rawAddrs = append(rawAddrs, trimmed)
		}
	}
	if len(rawAddrs) == 0 {
		rawAddrs = []string{fmt.Sprintf("%s:%d", DefaultHost, DefaultHTTPPort)}
	}

	forceHTTPS := opts.TLS != nil && (opts.TLS.Enabled ||
		opts.TLS.CAFile != "" || len(opts.TLS.CAPEM) > 0 ||
		opts.TLS.ClientCertFile != "" || len(opts.TLS.ClientCertPEM) > 0 ||
		opts.TLS.ClientKeyFile != "" || len(opts.TLS.ClientKeyPEM) > 0 ||
		opts.TLS.Config != nil)

	endpoints := make([]endpointConfig, 0, len(rawAddrs))
	anyHTTPS := forceHTTPS
	for _, addr := range rawAddrs {
		ep, userFromAddr, passFromAddr, err := parseEndpointAddr(addr, forceHTTPS, opts.PathPrefix)
		if err != nil {
			return nil, err
		}
		if opts.Auth.Username == "" && userFromAddr != "" {
			opts.Auth.Username = userFromAddr
		}
		if opts.Auth.Password == "" && passFromAddr != "" {
			opts.Auth.Password = passFromAddr
		}
		if ep.scheme == "https" {
			anyHTTPS = true
		}
		endpoints = append(endpoints, ep)
	}
	primary := endpoints[0]

	database := strings.TrimSpace(opts.Database)
	if database == "" {
		database = DefaultDatabase
	}

	connectTimeout := opts.ConnectTimeout
	if connectTimeout == 0 {
		connectTimeout = DefaultConnectTimeout
	} else if connectTimeout < 0 {
		connectTimeout = 0
	}

	if opts.QueryTimeout < 0 {
		return nil, fmt.Errorf("%w: QueryTimeout must be >= 0", ErrInvalidConfig)
	}

	sessionTimeout := opts.SessionTimeout
	if sessionTimeout == 0 {
		sessionTimeout = DefaultSessionTimeout
	} else if sessionTimeout < time.Second {
		return nil, fmt.Errorf("%w: SessionTimeout must be >= 1s (got %v)", ErrInvalidConfig, sessionTimeout)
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

	if len(opts.Settings) > 0 {
		if _, err := mergeAndFormatSettings(opts.Settings, nil); err != nil {
			return nil, err
		}
	}

	var failoverCooldown time.Duration
	if len(endpoints) > 1 {
		if opts.FailoverCooldown == 0 {
			failoverCooldown = DefaultFailoverCooldown
		} else if opts.FailoverCooldown > 0 {
			failoverCooldown = opts.FailoverCooldown
		}
	} else if opts.FailoverCooldown > 0 {
		failoverCooldown = opts.FailoverCooldown
	}

	var tlsCfg *tls.Config
	if anyHTTPS && opts.HTTPClient == nil {
		var err error
		tlsCfg, err = buildTLSConfig(opts.TLS)
		if err != nil {
			return nil, err
		}
	}

	return &normalizedConfig{
		scheme:           primary.scheme,
		host:             primary.host,
		port:             primary.port,
		endpoints:        endpoints,
		database:         database,
		username:         opts.Auth.Username,
		password:         opts.Auth.Password,
		tlsConfig:        tlsCfg,
		connectTimeout:   connectTimeout,
		queryTimeout:     opts.QueryTimeout,
		sessionTimeout:   sessionTimeout,
		readOnly:         opts.ReadOnly,
		rawStrings:       opts.RawStrings,
		compression:      opts.Compression,
		failoverCooldown: failoverCooldown,
		settings:         cloneAnyMap(opts.Settings),
		pathPrefix:       primary.pathPrefix,
		clientName:       clientName,
		headers:          opts.Headers,
		maxIdleConns:     maxIdleConns,
		maxConnsPerHost:  opts.MaxConnsPerHost,
		idleConnTimeout:  idleConnTimeout,
		httpClient:       opts.HTTPClient,
	}, nil
}

func parseEndpointAddr(addr string, forceHTTPS bool, overridePathPrefix string) (endpointConfig, string, string, error) {
	scheme := "http"
	var host string
	var port int
	var pathPrefix string
	var user, pass string

	if strings.Contains(addr, "://") {
		u, err := url.Parse(addr)
		if err != nil {
			return endpointConfig{}, "", "", fmt.Errorf("%w: invalid Addr %q: %v", ErrInvalidConfig, addr, err)
		}
		switch strings.ToLower(u.Scheme) {
		case "http", "coordinatordb", "coordinatordb+http":
			scheme = "http"
		case "https", "coordinatordb+https":
			scheme = "https"
		default:
			return endpointConfig{}, "", "", fmt.Errorf("%w: unsupported Addr scheme %q", ErrInvalidConfig, u.Scheme)
		}
		host = u.Hostname()
		if p := u.Port(); p != "" {
			parsed, err := strconv.Atoi(p)
			if err != nil || parsed <= 0 || parsed > 65535 {
				return endpointConfig{}, "", "", fmt.Errorf("%w: invalid port %q", ErrInvalidConfig, p)
			}
			port = parsed
		}
		if u.User != nil {
			user = u.User.Username()
			if pw, ok := u.User.Password(); ok {
				pass = pw
			}
		}
		if u.Path != "" && u.Path != "/" {
			pathPrefix = u.Path
		}
	} else {
		h, p, err := splitHostPortDefault(addr)
		if err != nil {
			return endpointConfig{}, "", "", fmt.Errorf("%w: invalid Addr %q: %v", ErrInvalidConfig, addr, err)
		}
		host = h
		port = p
	}

	if forceHTTPS {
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
	if overridePathPrefix != "" {
		pathPrefix = overridePathPrefix
	}
	pathPrefix = normalizePathPrefix(pathPrefix)

	return endpointConfig{
		scheme:     scheme,
		host:       host,
		port:       port,
		pathPrefix: pathPrefix,
	}, user, pass, nil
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

	hasCertFile := opts.ClientCertFile != ""
	hasKeyFile := opts.ClientKeyFile != ""
	hasCertPEM := len(opts.ClientCertPEM) > 0
	hasKeyPEM := len(opts.ClientKeyPEM) > 0
	if hasCertFile != hasKeyFile {
		return nil, fmt.Errorf("%w: TLS ClientCertFile and ClientKeyFile must both be set", ErrInvalidConfig)
	}
	if hasCertPEM != hasKeyPEM {
		return nil, fmt.Errorf("%w: TLS ClientCertPEM and ClientKeyPEM must both be set", ErrInvalidConfig)
	}
	if hasCertFile {
		cert, err := tls.LoadX509KeyPair(opts.ClientCertFile, opts.ClientKeyFile)
		if err != nil {
			return nil, fmt.Errorf("%w: failed to load TLS client certificate/key: %v", ErrInvalidConfig, err)
		}
		cfg.Certificates = append(cfg.Certificates, cert)
	}
	if hasCertPEM {
		cert, err := tls.X509KeyPair(opts.ClientCertPEM, opts.ClientKeyPEM)
		if err != nil {
			return nil, fmt.Errorf("%w: failed to parse TLS ClientCertPEM/ClientKeyPEM: %v", ErrInvalidConfig, err)
		}
		cfg.Certificates = append(cfg.Certificates, cert)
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
//	coordinatordb://[user[:password]@]host1[:port1][,host2[:port2],...][/database][?key=value&...]
//	http://[user[:password]@]host[:port][/database][?key=value&...]
//	https://[user[:password]@]host[:port][/database][?key=value&...]
//
// Supported query parameters (matching spec/CLIENT_CONTRACT.md):
//   - user, username
//   - password
//   - database, db
//   - ssl, tls (true/false)
//   - ssl_ca, sslCa, tls_ca (path to PEM CA file)
//   - ssl_cert, sslCert, tls_cert (path to mTLS client cert PEM file)
//   - ssl_key, sslKey, tls_key (path to mTLS client private key PEM file)
//   - ssl_verify, sslVerify (true/false)
//   - connect_timeout, connectTimeout (Go duration like "5s" or milliseconds like "5000")
//   - query_timeout, queryTimeout, socket_timeout, socketTimeout (Go duration or milliseconds)
//   - session_timeout, sessionTimeout (Go duration like "60s" or positive integer seconds like "60")
//   - read_only, readOnly (true/false)
//   - compression (true/false; sends Accept-Encoding: gzip and decompresses gzip streams)
//   - failover_cooldown, failoverCooldown (Go duration or ms; 0 disables endpoint cooldown)
//   - path_prefix, pathPrefix
//   - client_name, clientName
func ParseDSN(dsn string) (*Options, error) {
	trimmed := strings.TrimSpace(dsn)
	if trimmed == "" {
		return nil, fmt.Errorf("%w: empty DSN", ErrInvalidConfig)
	}
	if !strings.Contains(trimmed, "://") {
		trimmed = "coordinatordb://" + trimmed
	}

	// Support multi-host cluster DSNs: scheme://[user:pass@]host1[:p1],host2[:p2][/db][?q]
	normalizedURL, extraHosts, err := extractMultiHostDSN(trimmed)
	if err != nil {
		return nil, err
	}

	u, err := url.Parse(normalizedURL)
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
		Protocol:       ProtocolHTTP,
		Database:       DefaultDatabase,
		SessionTimeout: DefaultSessionTimeout,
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
	var sslExplicit *bool

	q := u.Query()
	keys := make([]string, 0, len(q))
	for k := range q {
		keys = append(keys, k)
	}
	// Process aliases before canonical snake_case keys deterministically so
	// canonical parameters always win over aliases regardless of map order.
	sort.Slice(keys, func(i, j int) bool {
		ci := isCanonicalDSNKey(keys[i])
		cj := isCanonicalDSNKey(keys[j])
		if ci != cj {
			return !ci
		}
		return keys[i] < keys[j]
	})
	for _, rawKey := range keys {
		vals := q[rawKey]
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
			if useHTTPS && !b {
				return nil, fmt.Errorf("%w: conflicting HTTPS scheme with %s=false", ErrInvalidConfig, rawKey)
			}
			sslExplicit = &b
			tlsOpts.Enabled = b
			tlsTouched = tlsTouched || b
		case "sslca", "tls_ca", "ssl_ca":
			tlsOpts.CAFile = val
			if val != "" {
				tlsTouched = true
			}
		case "sslcert", "tls_cert", "ssl_cert":
			tlsOpts.ClientCertFile = val
			if val != "" {
				tlsTouched = true
			}
		case "sslkey", "tls_key", "ssl_key":
			tlsOpts.ClientKeyFile = val
			if val != "" {
				tlsTouched = true
			}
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
		case "sessiontimeout", "session_timeout":
			d, err := parseSessionTimeoutOption(rawKey, val)
			if err != nil {
				return nil, err
			}
			opts.SessionTimeout = d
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
		case "compression":
			b, err := parseBoolOption(rawKey, val)
			if err != nil {
				return nil, err
			}
			opts.Compression = b
		case "failovercooldown", "failover_cooldown":
			d, err := parseDurationOption(rawKey, val)
			if err != nil {
				return nil, err
			}
			if d == 0 {
				// Explicit 0 disables cooldown even in multi-endpoint mode.
				opts.FailoverCooldown = -1
			} else {
				opts.FailoverCooldown = d
			}
		default:
			return nil, fmt.Errorf("%w: unknown DSN parameter %q", ErrInvalidConfig, rawKey)
		}
	}

	if tlsOpts.CAFile != "" || tlsOpts.ClientCertFile != "" || tlsOpts.ClientKeyFile != "" {
		if sslExplicit != nil && !*sslExplicit {
			return nil, fmt.Errorf("%w: conflicting DSN options: ssl=false cannot be combined with ssl_ca/ssl_cert/ssl_key", ErrInvalidConfig)
		}
		tlsOpts.Enabled = true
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
	if len(extraHosts) > 0 {
		allAddrs := make([]string, 0, 1+len(extraHosts))
		allAddrs = append(allAddrs, opts.Addr)
		for _, rawHost := range extraHosts {
			h, p, err := splitHostPortDefault(rawHost)
			if err != nil || strings.TrimSpace(h) == "" {
				return nil, fmt.Errorf("%w: invalid cluster host %q", ErrInvalidConfig, rawHost)
			}
			if p == 0 {
				if tlsOpts.Enabled {
					p = DefaultHTTPSPort
				} else {
					p = DefaultHTTPPort
				}
			}
			allAddrs = append(allAddrs, fmt.Sprintf("%s://%s", addrScheme, net.JoinHostPort(h, strconv.Itoa(p))))
		}
		opts.Addrs = allAddrs
	}

	if _, err := opts.normalize(); err != nil {
		return nil, err
	}
	return opts, nil
}

// extractMultiHostDSN splits a comma-separated host list in the authority portion
// of a DSN (e.g. "coordinatordb://u:p@h1:24702,h2:24703/db?k=v") into a standard
// single-host URL for net/url.Parse plus the remaining host[:port] tokens.
func extractMultiHostDSN(raw string) (string, []string, error) {
	schemeSep := strings.Index(raw, "://")
	if schemeSep < 0 {
		return raw, nil, nil
	}
	authStart := schemeSep + 3
	authEnd := len(raw)
	for i := authStart; i < len(raw); i++ {
		if raw[i] == '/' || raw[i] == '?' || raw[i] == '#' {
			authEnd = i
			break
		}
	}
	authority := raw[authStart:authEnd]
	userPart := ""
	hostPart := authority
	if at := strings.LastIndexByte(authority, '@'); at >= 0 {
		userPart = authority[:at+1]
		hostPart = authority[at+1:]
	}
	if !strings.Contains(hostPart, ",") {
		return raw, nil, nil
	}
	hosts := splitHostList(hostPart)
	if len(hosts) < 2 {
		return raw, nil, nil
	}
	for _, h := range hosts {
		if strings.TrimSpace(h) == "" {
			return "", nil, fmt.Errorf("%w: empty host in multi-host DSN %q", ErrInvalidConfig, raw)
		}
	}
	singleURL := raw[:authStart] + userPart + hosts[0] + raw[authEnd:]
	return singleURL, hosts[1:], nil
}

func splitHostList(s string) []string {
	var out []string
	inBrackets := false
	start := 0
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '[':
			inBrackets = true
		case ']':
			inBrackets = false
		case ',':
			if !inBrackets {
				out = append(out, strings.TrimSpace(s[start:i]))
				start = i + 1
			}
		}
	}
	out = append(out, strings.TrimSpace(s[start:]))
	return out
}

func isCanonicalDSNKey(raw string) bool {
	switch strings.ToLower(raw) {
	case "user", "password", "database", "ssl", "ssl_ca", "ssl_cert", "ssl_key",
		"ssl_verify", "connect_timeout", "query_timeout", "session_timeout",
		"read_only", "path_prefix", "client_name", "compression", "failover_cooldown":
		return true
	default:
		return false
	}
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

func parseSessionTimeoutOption(key, val string) (time.Duration, error) {
	trimmed := strings.TrimSpace(val)
	if trimmed == "" {
		return DefaultSessionTimeout, nil
	}
	if sec, err := strconv.ParseInt(trimmed, 10, 64); err == nil {
		if sec <= 0 {
			return 0, fmt.Errorf("%w: %q must be > 0", ErrInvalidConfig, key)
		}
		return time.Duration(sec) * time.Second, nil
	}
	d, err := time.ParseDuration(trimmed)
	if err != nil || d < time.Second {
		return 0, fmt.Errorf("%w: invalid session timeout for %q: %q (must be >= 1s)", ErrInvalidConfig, key, val)
	}
	return d, nil
}

// Params is a map of named SQL bind parameters sent to CoordinatorDB as
// HTTP param_<name> query parameters (matching {name:Type}, :name, or @name).
type Params map[string]any

// RequestOption customizes a single [Executor.Query], [Executor.Exec], or
// [Executor.Export] call.
//
// Type "coordinatordb.With" in your editor to inspect all available options.
type RequestOption func(*requestConfig)

// QueryOption is an alias for [RequestOption].
type QueryOption = RequestOption

type requestConfig struct {
	database   string
	readOnly   *bool
	rawStrings *bool
	params     map[string]any
	settings   map[string]any
	headers    map[string]string
	queryID    string
	queryIDSet bool
	args       []any
	timeout    time.Duration
	format     Format
}

func applyRequestOptions(opts []RequestOption) requestConfig {
	var cfg requestConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return cfg
}

// WithDatabase overrides the target database for a single request.
func WithDatabase(database string) RequestOption {
	return func(c *requestConfig) {
		c.database = database
	}
}

// WithReadOnly executes the statement over HTTP GET so CoordinatorDB enforces
// read-only semantics (rejecting writes or DDL with [ErrCodeReadOnly]).
func WithReadOnly() RequestOption {
	return func(c *requestConfig) {
		v := true
		c.readOnly = &v
	}
}

// WithReadWrite explicitly sends the statement over HTTP POST, overriding
// [Options.ReadOnly] for a single request.
func WithReadWrite() RequestOption {
	return func(c *requestConfig) {
		v := false
		c.readOnly = &v
	}
}

// WithParam binds a single named SQL parameter (for {name:Type}, :name, or @name).
// Values are passed natively via CoordinatorDB's param_<name> HTTP parameter.
func WithParam(name string, value any) RequestOption {
	return func(c *requestConfig) {
		if c.params == nil {
			c.params = make(map[string]any, 4)
		}
		c.params[name] = value
	}
}

// WithParams binds multiple named SQL parameters from a [Params] map.
func WithParams(params Params) RequestOption {
	return func(c *requestConfig) {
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

// WithHeader adds an extra HTTP header to a single request (for example
// reverse-proxy auth headers or distributed tracing headers like traceparent).
func WithHeader(key, value string) RequestOption {
	return func(c *requestConfig) {
		if c.headers == nil {
			c.headers = make(map[string]string, 2)
		}
		c.headers[key] = value
	}
}

// WithHeaders adds multiple extra HTTP headers to a single request.
func WithHeaders(headers map[string]string) RequestOption {
	return func(c *requestConfig) {
		if len(headers) == 0 {
			return
		}
		if c.headers == nil {
			c.headers = make(map[string]string, len(headers))
		}
		for k, v := range headers {
			c.headers[k] = v
		}
	}
}

// WithArgs binds positional '?' placeholders safely as CoordinatorDB SQL
// literals via [FormatLiteral].
//
// For dynamic table/column identifiers, optional WHERE clauses, or IN (...)
// lists, use [SQL] / [SQLIdent] / [SQLListSlice] / [NewSQLBuilder].
func WithArgs(args ...any) RequestOption {
	return func(c *requestConfig) {
		c.args = append(c.args, args...)
	}
}

// WithTimeout sets a per-request execution timeout in addition to the caller's context.
func WithTimeout(d time.Duration) RequestOption {
	return func(c *requestConfig) {
		c.timeout = d
	}
}

// WithFormat overrides the CoordinatorDB output format for raw statements.
// Note: [Executor.Query] requires [FormatTSVWithNamesAndTypes]; use
// [Executor.Export] to stream other formats such as Parquet, Arrow, CSV,
// or JSON Lines.
func WithFormat(format Format) RequestOption {
	return func(c *requestConfig) {
		c.format = format
	}
}

// WithRawStrings decodes String and FixedString(N) columns as lossless []byte
// in dynamic value APIs for a single query (defaults to true when called
// without arguments). Pass false to override a [Client.WithRawStrings] scope.
func WithRawStrings(raw ...bool) RequestOption {
	v := true
	if len(raw) > 0 {
		v = raw[0]
	}
	return func(c *requestConfig) {
		val := v
		c.rawStrings = &val
	}
}

// WithSetting attaches a single per-query CoordinatorDB SETTING emitted as a
// URL query parameter (&<name>=<val>), overriding any client-scoped setting of
// the same name. Empty or reserved parameter names (query, database,
// session_id, session_timeout, session_check, session_close, param_*) are
// rejected with [ErrInvalidConfig].
func WithSetting(name string, value any) RequestOption {
	return func(c *requestConfig) {
		if c.settings == nil {
			c.settings = make(map[string]any, 2)
		}
		c.settings[name] = value
	}
}

// WithSettings merges multiple per-query CoordinatorDB SETTINGS emitted as URL
// query parameters (&<name>=<val>), overriding client-scoped settings.
func WithSettings(settings map[string]any) RequestOption {
	return func(c *requestConfig) {
		if len(settings) == 0 {
			return
		}
		if c.settings == nil {
			c.settings = make(map[string]any, len(settings))
		}
		for k, v := range settings {
			c.settings[k] = v
		}
	}
}

// WithQueryID sets the query correlation ID sent in the
// X-CoordinatorDB-Query-Id header for a single request (overriding any
// client-scoped [Client.WithQueryID]). Empty values or values containing CR,
// LF, or NUL bytes are rejected with [ErrInvalidConfig].
func WithQueryID(id string) RequestOption {
	return func(c *requestConfig) {
		c.queryID = id
		c.queryIDSet = true
	}
}

// InsertOption configures an [Executor.Insert] call.
type InsertOption func(*insertConfig)

type insertConfig struct {
	database   string
	format     Format
	columns    []string
	params     map[string]any
	settings   map[string]any
	headers    map[string]string
	queryID    string
	queryIDSet bool
	timeout    time.Duration
	batchSize  int
	readOnly   *bool
}

func applyInsertOptions(opts []InsertOption) insertConfig {
	var cfg insertConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return cfg
}

// WithInsertFormat selects the input [Format] for [Executor.Insert].
// Required when inserting raw formatted payloads (io.Reader, []byte, string);
// defaults to [FormatSQLValues] for row slices ([][]any, structs, maps).
func WithInsertFormat(format Format) InsertOption {
	return func(c *insertConfig) {
		c.format = format
	}
}

// WithInsertColumns specifies an explicit target column list for [Executor.Insert].
// Every column name is quoted safely via [QuoteIdentifier].
func WithInsertColumns(columns ...string) InsertOption {
	return func(c *insertConfig) {
		c.columns = append([]string(nil), columns...)
	}
}

// WithInsertDatabase overrides the target database for a single [Executor.Insert].
func WithInsertDatabase(database string) InsertOption {
	return func(c *insertConfig) {
		c.database = database
	}
}

// WithInsertTimeout sets a per-request timeout for [Executor.Insert].
func WithInsertTimeout(d time.Duration) InsertOption {
	return func(c *insertConfig) {
		c.timeout = d
	}
}

// WithInsertHeader adds an extra HTTP header to an [Executor.Insert] request.
func WithInsertHeader(key, value string) InsertOption {
	return func(c *insertConfig) {
		if c.headers == nil {
			c.headers = make(map[string]string, 2)
		}
		c.headers[key] = value
	}
}

// WithInsertHeaders adds multiple extra HTTP headers to an [Executor.Insert] request.
func WithInsertHeaders(headers map[string]string) InsertOption {
	return func(c *insertConfig) {
		if len(headers) == 0 {
			return
		}
		if c.headers == nil {
			c.headers = make(map[string]string, len(headers))
		}
		for k, v := range headers {
			c.headers[k] = v
		}
	}
}

// WithInsertParam binds a single named SQL parameter on an [Executor.Insert] request.
func WithInsertParam(name string, value any) InsertOption {
	return func(c *insertConfig) {
		if c.params == nil {
			c.params = make(map[string]any, 2)
		}
		c.params[name] = value
	}
}

// WithInsertParams binds multiple named SQL parameters on an [Executor.Insert] request.
func WithInsertParams(params Params) InsertOption {
	return func(c *insertConfig) {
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

// WithInsertBatchSize configures auto-flush batch chunking when inserting row slices.
func WithInsertBatchSize(rows int) InsertOption {
	return func(c *insertConfig) {
		c.batchSize = rows
	}
}

// WithInsertReadWrite overrides [Options.ReadOnly] for a single [Executor.Insert].
func WithInsertReadWrite() InsertOption {
	return func(c *insertConfig) {
		v := false
		c.readOnly = &v
	}
}

// WithInsertSetting attaches a single per-request CoordinatorDB SETTING on an
// [Executor.Insert] request (for example async_insert=true or
// wait_for_async_insert=true), overriding client-scoped settings.
func WithInsertSetting(name string, value any) InsertOption {
	return func(c *insertConfig) {
		if c.settings == nil {
			c.settings = make(map[string]any, 2)
		}
		c.settings[name] = value
	}
}

// WithInsertSettings merges multiple per-request CoordinatorDB SETTINGS on an
// [Executor.Insert] request, overriding client-scoped settings.
func WithInsertSettings(settings map[string]any) InsertOption {
	return func(c *insertConfig) {
		if len(settings) == 0 {
			return
		}
		if c.settings == nil {
			c.settings = make(map[string]any, len(settings))
		}
		for k, v := range settings {
			c.settings[k] = v
		}
	}
}

// WithInsertQueryID sets the X-CoordinatorDB-Query-Id correlation header on an
// [Executor.Insert] request.
func WithInsertQueryID(id string) InsertOption {
	return func(c *insertConfig) {
		c.queryID = id
		c.queryIDSet = true
	}
}

// BatchOption configures a streaming [Batch] created via [Executor.Batch].
type BatchOption func(*batchConfig)

type batchConfig struct {
	database   string
	columns    []string
	batchSize  int
	timeout    time.Duration
	format     Format
	settings   map[string]any
	headers    map[string]string
	queryID    string
	queryIDSet bool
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

// WithBatchColumns specifies target column names when opening a [Batch] with a
// table name target. Column names are safely quoted via [QuoteIdentifier].
func WithBatchColumns(columns ...string) BatchOption {
	return func(c *batchConfig) {
		c.columns = append([]string(nil), columns...)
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

// WithBatchHeader adds an extra HTTP header to batch INSERT requests.
func WithBatchHeader(key, value string) BatchOption {
	return func(c *batchConfig) {
		if c.headers == nil {
			c.headers = make(map[string]string, 2)
		}
		c.headers[key] = value
	}
}

// WithBatchHeaders adds multiple extra HTTP headers to batch INSERT requests.
func WithBatchHeaders(headers map[string]string) BatchOption {
	return func(c *batchConfig) {
		if len(headers) == 0 {
			return
		}
		if c.headers == nil {
			c.headers = make(map[string]string, len(headers))
		}
		for k, v := range headers {
			c.headers[k] = v
		}
	}
}

// WithBatchSetting attaches a single per-request CoordinatorDB SETTING on
// streaming [Batch] INSERT requests (for example async_insert=true or
// wait_for_async_insert=true), overriding client-scoped settings.
func WithBatchSetting(name string, value any) BatchOption {
	return func(c *batchConfig) {
		if c.settings == nil {
			c.settings = make(map[string]any, 2)
		}
		c.settings[name] = value
	}
}

// WithBatchSettings merges multiple per-request CoordinatorDB SETTINGS on
// streaming [Batch] INSERT requests, overriding client-scoped settings.
func WithBatchSettings(settings map[string]any) BatchOption {
	return func(c *batchConfig) {
		if len(settings) == 0 {
			return
		}
		if c.settings == nil {
			c.settings = make(map[string]any, len(settings))
		}
		for k, v := range settings {
			c.settings[k] = v
		}
	}
}

// WithBatchQueryID sets the X-CoordinatorDB-Query-Id correlation header on
// streaming [Batch] INSERT requests.
func WithBatchQueryID(id string) BatchOption {
	return func(c *batchConfig) {
		c.queryID = id
		c.queryIDSet = true
	}
}

func cloneAnyMap(m map[string]any) map[string]any {
	if len(m) == 0 {
		return nil
	}
	cp := make(map[string]any, len(m))
	for k, v := range m {
		cp[k] = v
	}
	return cp
}

func mergeAnyMap(base, override map[string]any) map[string]any {
	if len(base) == 0 && len(override) == 0 {
		return nil
	}
	out := make(map[string]any, len(base)+len(override))
	for k, v := range base {
		out[k] = v
	}
	for k, v := range override {
		out[k] = v
	}
	return out
}

func validateSettingName(name string) error {
	if name == "" || strings.TrimSpace(name) == "" {
		return fmt.Errorf("%w: setting name cannot be empty", ErrInvalidConfig)
	}
	if name != strings.TrimSpace(name) {
		return fmt.Errorf("%w: setting name %q cannot have leading or trailing whitespace", ErrInvalidConfig, name)
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		if c == '\r' || c == '\n' || c == 0 || c == ' ' || c == '\t' {
			return fmt.Errorf("%w: setting name %q contains invalid control or whitespace character", ErrInvalidConfig, name)
		}
	}
	lower := strings.ToLower(name)
	switch lower {
	case "query", "database", "session_id", "session_timeout", "session_check", "session_close":
		return fmt.Errorf("%w: setting name %q is a reserved CoordinatorDB HTTP query parameter", ErrInvalidConfig, name)
	}
	if strings.HasPrefix(lower, "param_") {
		return fmt.Errorf("%w: setting name %q cannot start with reserved prefix \"param_\"", ErrInvalidConfig, name)
	}
	return nil
}

func formatSettingValue(v any) (string, error) {
	if v == nil {
		return "", fmt.Errorf("%w: setting value cannot be nil", ErrInvalidConfig)
	}
	switch val := v.(type) {
	case bool:
		if val {
			return "1", nil
		}
		return "0", nil
	case string:
		return val, nil
	case int:
		return strconv.FormatInt(int64(val), 10), nil
	case int8:
		return strconv.FormatInt(int64(val), 10), nil
	case int16:
		return strconv.FormatInt(int64(val), 10), nil
	case int32:
		return strconv.FormatInt(int64(val), 10), nil
	case int64:
		return strconv.FormatInt(val, 10), nil
	case uint:
		return strconv.FormatUint(uint64(val), 10), nil
	case uint8:
		return strconv.FormatUint(uint64(val), 10), nil
	case uint16:
		return strconv.FormatUint(uint64(val), 10), nil
	case uint32:
		return strconv.FormatUint(uint64(val), 10), nil
	case uint64:
		return strconv.FormatUint(val, 10), nil
	case float32:
		f := float64(val)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return "", fmt.Errorf("%w: setting float value must be finite", ErrInvalidConfig)
		}
		return strconv.FormatFloat(f, 'f', -1, 32), nil
	case float64:
		if math.IsNaN(val) || math.IsInf(val, 0) {
			return "", fmt.Errorf("%w: setting float value must be finite", ErrInvalidConfig)
		}
		return strconv.FormatFloat(val, 'f', -1, 64), nil
	}

	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Bool:
		if rv.Bool() {
			return "1", nil
		}
		return "0", nil
	case reflect.String:
		return rv.String(), nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return strconv.FormatInt(rv.Int(), 10), nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return strconv.FormatUint(rv.Uint(), 10), nil
	case reflect.Float32:
		f := rv.Float()
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return "", fmt.Errorf("%w: setting float value must be finite", ErrInvalidConfig)
		}
		return strconv.FormatFloat(f, 'f', -1, 32), nil
	case reflect.Float64:
		f := rv.Float()
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return "", fmt.Errorf("%w: setting float value must be finite", ErrInvalidConfig)
		}
		return strconv.FormatFloat(f, 'f', -1, 64), nil
	}
	if s, ok := v.(fmt.Stringer); ok {
		return s.String(), nil
	}
	return "", fmt.Errorf("%w: unsupported setting value type %T", ErrInvalidConfig, v)
}

func mergeAndFormatSettings(base, override map[string]any) (map[string]string, error) {
	if len(base) == 0 && len(override) == 0 {
		return nil, nil
	}
	merged := mergeAnyMap(base, override)
	out := make(map[string]string, len(merged))
	for k, v := range merged {
		if err := validateSettingName(k); err != nil {
			return nil, err
		}
		formatted, err := formatSettingValue(v)
		if err != nil {
			return nil, fmt.Errorf("coordinatordb: setting %q: %w", k, err)
		}
		out[k] = formatted
	}
	return out, nil
}

func validateSettingsMap(settings map[string]string) error {
	for k := range settings {
		if err := validateSettingName(k); err != nil {
			return err
		}
	}
	return nil
}

func validateQueryID(id string) error {
	if strings.TrimSpace(id) == "" {
		return fmt.Errorf("%w: query ID cannot be empty", ErrInvalidConfig)
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		if c == '\r' || c == '\n' || c == 0 {
			return fmt.Errorf("%w: query ID cannot contain CR, LF, or NUL bytes", ErrInvalidConfig)
		}
	}
	return nil
}

func resolveRequestQueryID(baseSet bool, baseID string, reqSet bool, reqID string) (string, error) {
	if reqSet {
		if err := validateQueryID(reqID); err != nil {
			return "", err
		}
		return reqID, nil
	}
	if baseSet {
		if err := validateQueryID(baseID); err != nil {
			return "", err
		}
		return baseID, nil
	}
	return "", nil
}

// SessionOption configures a stateful server-side HTTP [Session] created via
// [Client.Session] or [Client.OpenSession].
type SessionOption func(*sessionConfig)

type sessionConfig struct {
	id       string
	database string
	timeout  time.Duration
	readOnly *bool
	headers  map[string]string
}

func applySessionOptions(opts []SessionOption) sessionConfig {
	var cfg sessionConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return cfg
}

// WithSessionID sets an explicit session_id (1–128 ASCII chars from [A-Za-z0-9._-]).
// When omitted, a cryptographically random UUIDv4 is generated automatically.
func WithSessionID(id string) SessionOption {
	return func(c *sessionConfig) {
		c.id = id
	}
}

// WithSessionDatabase sets the initial database for the session.
func WithSessionDatabase(database string) SessionOption {
	return func(c *sessionConfig) {
		c.database = database
	}
}

// WithSessionTimeout overrides the server-side idle timeout for this session.
func WithSessionTimeout(d time.Duration) SessionOption {
	return func(c *sessionConfig) {
		c.timeout = d
	}
}

// WithSessionReadOnly forces read-only execution for statements in this session.
func WithSessionReadOnly() SessionOption {
	return func(c *sessionConfig) {
		v := true
		c.readOnly = &v
	}
}

// WithSessionHeader adds an extra HTTP header to all requests in this session.
func WithSessionHeader(key, value string) SessionOption {
	return func(c *sessionConfig) {
		if c.headers == nil {
			c.headers = make(map[string]string, 2)
		}
		c.headers[key] = value
	}
}

// TxOption configures a transaction started via [Client.BeginTransaction],
// [Client.Transaction], [Session.BeginTransaction], or [Session.Transaction].
type TxOption func(*txConfig)

type txConfig struct {
	database            string
	readOnly            *bool
	isolation           string
	sessionTimeout      time.Duration
	timeout             time.Duration
	headers             map[string]string
	maxRetries          int
	retryInitialBackoff time.Duration
	retryMaxBackoff     time.Duration
}

func applyTxOptions(opts []TxOption) txConfig {
	var cfg txConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return cfg
}

// WithTxDatabase overrides the target database for a transaction.
func WithTxDatabase(database string) TxOption {
	return func(c *txConfig) {
		c.database = database
	}
}

// WithTxReadOnly starts a read-only MVCC transaction ("BEGIN READ ONLY").
func WithTxReadOnly() TxOption {
	return func(c *txConfig) {
		v := true
		c.readOnly = &v
	}
}

// WithTxReadWrite explicitly starts a read-write transaction ("BEGIN"),
// overriding [Options.ReadOnly].
func WithTxReadWrite() TxOption {
	return func(c *txConfig) {
		v := false
		c.readOnly = &v
	}
}

// WithTxIsolation requests an explicit transaction isolation level.
// CoordinatorDB implements MVCC Snapshot Isolation ("REPEATABLE READ",
// "SNAPSHOT", or "DEFAULT"); unsupported levels such as "SERIALIZABLE"
// return [ErrInvalidConfig] instead of silently downgrading.
func WithTxIsolation(level string) TxOption {
	return func(c *txConfig) {
		c.isolation = level
	}
}

// WithTxSessionTimeout overrides the server-side idle timeout for the
// transaction's HTTP session.
func WithTxSessionTimeout(d time.Duration) TxOption {
	return func(c *txConfig) {
		c.sessionTimeout = d
	}
}

// WithTxTimeout sets a default per-statement execution timeout within the transaction.
func WithTxTimeout(d time.Duration) TxOption {
	return func(c *txConfig) {
		c.timeout = d
	}
}

// WithTxHeader adds an extra HTTP header to all requests in the transaction.
func WithTxHeader(key, value string) TxOption {
	return func(c *txConfig) {
		if c.headers == nil {
			c.headers = make(map[string]string, 2)
		}
		c.headers[key] = value
	}
}

// WithTxRetries automatically retries the entire [Client.Transaction] or
// [Session.Transaction] callback from BEGIN when CoordinatorDB returns
// [ErrCodeTransactionConflict] (MVCC snapshot write conflict), using
// exponential backoff with full jitter.
//
// Callbacks passed to Transaction with retries enabled must be idempotent with
// respect to external side effects.
func WithTxRetries(maxRetries int) TxOption {
	return func(c *txConfig) {
		if maxRetries > 0 {
			c.maxRetries = maxRetries
		}
	}
}

// WithTxRetryBackoff customizes the exponential backoff delays used by
// [WithTxRetries]. Defaults to 50ms initial and 2s maximum.
func WithTxRetryBackoff(initial, max time.Duration) TxOption {
	return func(c *txConfig) {
		if initial > 0 {
			c.retryInitialBackoff = initial
		}
		if max > 0 {
			c.retryMaxBackoff = max
		}
	}
}
