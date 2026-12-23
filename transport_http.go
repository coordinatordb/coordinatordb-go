package coordinatordb

import (
	"compress/gzip"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	maxErrorBodyBytes   = 64 * 1024
	headerInTransaction = "X-CoordinatorDB-In-Transaction"
	headerQueryID       = "X-CoordinatorDB-Query-Id"
)

// NewHTTPTransport constructs the default CoordinatorDB HTTP/1.1 [Transport]
// from strongly-typed [*Options].
//
// External callers can wrap the returned [Transport] with OpenTelemetry tracing,
// metrics, logging, or retry middleware and pass it back via [Options.Transport]
// (or use [Options.WrapTransport] directly).
func NewHTTPTransport(opts *Options) (Transport, error) {
	if opts == nil {
		opts = &Options{}
	}
	cfg, err := opts.normalize()
	if err != nil {
		return nil, err
	}
	return newHTTPTransport(cfg), nil
}

type sessionCloseHeadersKey struct{}

func withSessionCloseHeaders(ctx context.Context, headers map[string]string) context.Context {
	return context.WithValue(ctx, sessionCloseHeadersKey{}, headers)
}

func sessionCloseHeadersFromContext(ctx context.Context) map[string]string {
	if ctx == nil {
		return nil
	}
	h, _ := ctx.Value(sessionCloseHeadersKey{}).(map[string]string)
	return h
}

type pingOverrides struct {
	timeout          time.Duration
	noDefaultTimeout bool
	headers          map[string]string
}

type pingOverridesKey struct{}

func withPingOverrides(ctx context.Context, ov pingOverrides) context.Context {
	return context.WithValue(ctx, pingOverridesKey{}, ov)
}

func pingOverridesFromContext(ctx context.Context) (pingOverrides, bool) {
	if ctx == nil {
		return pingOverrides{}, false
	}
	ov, ok := ctx.Value(pingOverridesKey{}).(pingOverrides)
	return ov, ok
}

type sessionPinEntry struct {
	idx       int
	expiresAt time.Time
}

type sessionPinStore struct {
	mu   sync.Mutex
	pins map[string]sessionPinEntry
}

func newSessionPinStore() *sessionPinStore {
	return &sessionPinStore{pins: make(map[string]sessionPinEntry)}
}

func (s *sessionPinStore) get(id string) (int, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.pins[id]
	if !ok {
		return 0, false
	}
	if time.Now().After(e.expiresAt) {
		delete(s.pins, id)
		return 0, false
	}
	return e.idx, true
}

func (s *sessionPinStore) set(id string, idx int, timeout time.Duration) {
	if timeout < DefaultSessionTimeout {
		timeout = DefaultSessionTimeout
	}
	ttl := timeout + 30*time.Second
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pins[id] = sessionPinEntry{idx: idx, expiresAt: time.Now().Add(ttl)}
	if len(s.pins) > 4096 {
		now := time.Now()
		for k, v := range s.pins {
			if now.After(v.expiresAt) {
				delete(s.pins, k)
			}
		}
	}
}

func (s *sessionPinStore) touch(id string, timeout time.Duration) {
	if timeout < DefaultSessionTimeout {
		timeout = DefaultSessionTimeout
	}
	ttl := timeout + 30*time.Second
	s.mu.Lock()
	defer s.mu.Unlock()
	if e, ok := s.pins[id]; ok {
		e.expiresAt = time.Now().Add(ttl)
		s.pins[id] = e
	}
}

func (s *sessionPinStore) delete(id string) (int, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.pins[id]
	delete(s.pins, id)
	return e.idx, ok
}

type endpointHealthState struct {
	unhealthyUntil      time.Time
	consecutiveFailures int
}

// endpointHealthTracker maintains per-endpoint cooldown circuit breaker state
// across multi-endpoint cluster requests.
type endpointHealthTracker struct {
	mu       sync.Mutex
	cooldown time.Duration
	states   []endpointHealthState
	nowFunc  func() time.Time
}

func newEndpointHealthTracker(n int, cooldown time.Duration) *endpointHealthTracker {
	return &endpointHealthTracker{
		cooldown: cooldown,
		states:   make([]endpointHealthState, n),
		nowFunc:  time.Now,
	}
}

func (h *endpointHealthTracker) now() time.Time {
	if h.nowFunc != nil {
		return h.nowFunc()
	}
	return time.Now()
}

func (h *endpointHealthTracker) recordSuccess(idx int) {
	if h == nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if idx < 0 || idx >= len(h.states) {
		return
	}
	h.states[idx].unhealthyUntil = time.Time{}
	h.states[idx].consecutiveFailures = 0
}

func (h *endpointHealthTracker) recordFailure(idx int, retryAfter time.Duration) {
	if h == nil || h.cooldown <= 0 {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if idx < 0 || idx >= len(h.states) {
		return
	}
	dur := h.cooldown
	if retryAfter > dur {
		dur = retryAfter
	}
	if dur <= 0 {
		return
	}
	now := h.now()
	h.states[idx].consecutiveFailures++
	until := now.Add(dur)
	if until.After(h.states[idx].unhealthyUntil) {
		h.states[idx].unhealthyUntil = until
	}
}

// candidates returns ordered endpoint indices starting from start.
// When cooldown is enabled and at least one endpoint is healthy, only healthy
// endpoints are returned (skipping cooled-down dead nodes). If ALL endpoints
// are in cooldown, all endpoints are returned ordered by soonest-expiring
// cooldown first (half-open probe fallback).
func (h *endpointHealthTracker) candidates(start int) []int {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()

	n := len(h.states)
	if n == 0 {
		return nil
	}
	if n == 1 {
		return []int{0}
	}
	if start < 0 {
		start = 0
	}
	start %= n

	if h.cooldown <= 0 {
		out := make([]int, n)
		for offset := 0; offset < n; offset++ {
			out[offset] = (start + offset) % n
		}
		return out
	}

	now := h.now()
	healthy := make([]int, 0, n)
	cooled := make([]int, 0, n)
	for offset := 0; offset < n; offset++ {
		idx := (start + offset) % n
		until := h.states[idx].unhealthyUntil
		if until.IsZero() || !now.Before(until) {
			healthy = append(healthy, idx)
		} else {
			cooled = append(cooled, idx)
		}
	}
	if len(healthy) > 0 {
		return healthy
	}

	// Half-open probe fallback: all endpoints are in cooldown; probe starting
	// from the endpoint whose cooldown expires soonest.
	sort.SliceStable(cooled, func(i, j int) bool {
		return h.states[cooled[i]].unhealthyUntil.Before(h.states[cooled[j]].unhealthyUntil)
	})
	return cooled
}

// httpTransport implements [Transport] over CoordinatorDB's HTTP/1.1 SQL API
// with multi-endpoint cluster failover, health-aware endpoint cooldown, and
// sticky stateful session pinning.
type httpTransport struct {
	cfg        *normalizedConfig
	endpoints  []endpointConfig
	activeIdx  atomic.Uint64
	health     *endpointHealthTracker
	sessionPin *sessionPinStore
	httpClient *http.Client
	ownedPool  *http.Transport
	authHeader string
}

func newHTTPTransport(cfg *normalizedConfig) *httpTransport {
	var client *http.Client
	var ownedPool *http.Transport

	if cfg.httpClient != nil {
		client = cfg.httpClient
	} else {
		dialer := &net.Dialer{
			Timeout:   cfg.connectTimeout,
			KeepAlive: 30 * time.Second,
		}
		ownedPool = &http.Transport{
			Proxy:                 http.ProxyFromEnvironment,
			DialContext:           dialer.DialContext,
			TLSClientConfig:       cfg.tlsConfig,
			MaxIdleConns:          cfg.maxIdleConns,
			MaxIdleConnsPerHost:   cfg.maxIdleConns,
			MaxConnsPerHost:       cfg.maxConnsPerHost,
			IdleConnTimeout:       cfg.idleConnTimeout,
			TLSHandshakeTimeout:   cfg.connectTimeout,
			ExpectContinueTimeout: 1 * time.Second,
			// Compression is opt-in via Options.Compression / Client.WithCompression
			// so Accept-Encoding: gzip is only sent when explicitly enabled and
			// decompressed in streaming fashion via compress/gzip.
			DisableCompression: true,
			// CoordinatorDB serves HTTP/1.1; disable implicit HTTP/2 attempts on HTTPS proxies
			// unless a custom HTTPClient is provided.
			ForceAttemptHTTP2: false,
		}
		client = &http.Client{
			Transport: ownedPool,
			// Never follow HTTP redirects automatically: avoids POST->GET conversion,
			// streaming body failures, and credential/query leakage.
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
	}

	var authHeader string
	if cfg.hasCredentials() {
		raw := cfg.username + ":" + cfg.password
		authHeader = "Basic " + base64.StdEncoding.EncodeToString([]byte(raw))
	}

	eps := cfg.endpoints
	if len(eps) == 0 {
		eps = []endpointConfig{{
			scheme:     cfg.scheme,
			host:       cfg.host,
			port:       cfg.port,
			pathPrefix: cfg.pathPrefix,
		}}
	}

	return &httpTransport{
		cfg:        cfg,
		endpoints:  eps,
		health:     newEndpointHealthTracker(len(eps), cfg.failoverCooldown),
		sessionPin: newSessionPinStore(),
		httpClient: client,
		ownedPool:  ownedPool,
		authHeader: authHeader,
	}
}

func (t *httpTransport) currentEndpointIndex() int {
	n := len(t.endpoints)
	if n <= 1 {
		return 0
	}
	return int(t.activeIdx.Load() % uint64(n))
}

func (t *httpTransport) Ping(ctx context.Context) (PingResult, error) {
	start := t.currentEndpointIndex()
	candidates := t.health.candidates(start)
	var lastErr error
	for i, idx := range candidates {
		res, err := t.pingEndpoint(ctx, t.endpoints[idx])
		if err == nil {
			t.health.recordSuccess(idx)
			if idx != start {
				t.activeIdx.Store(uint64(idx))
			}
			return res, nil
		}
		lastErr = err
		canFailover := shouldFailoverRead(ctx, err)
		if canFailover {
			ra, _ := extractErrorRetryAfter(err)
			t.health.recordFailure(idx, ra)
		}
		if i+1 >= len(candidates) || !canFailover {
			return PingResult{}, err
		}
	}
	return PingResult{}, lastErr
}

func (t *httpTransport) pingEndpoint(ctx context.Context, ep endpointConfig) (PingResult, error) {
	ov, hasOv := pingOverridesFromContext(ctx)
	timeout := t.cfg.queryTimeout
	if hasOv {
		if ov.timeout > 0 {
			timeout = ov.timeout
		} else if ov.noDefaultTimeout {
			timeout = 0
		}
	}
	if timeout == 0 {
		timeout = t.cfg.connectTimeout
	}
	ctx, cancel := t.withEffectiveTimeout(ctx, timeout, true)
	defer cancel()

	baseURL := ep.baseURL()
	endpoint := baseURL + "/ping"
	if t.cfg.hasCredentials() {
		endpoint = baseURL + "/"
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return PingResult{}, fmt.Errorf("coordinatordb: build ping request: %w", err)
	}
	t.applyHeaders(req, ov.headers)

	started := time.Now()
	resp, err := t.httpClient.Do(req)
	if err != nil {
		return PingResult{}, newConnectionError(baseURL, "ping", "ping "+baseURL, err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1024))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode != http.StatusOK {
		body, _ := readResponseBodyForError(resp)
		srvErr := ParseServerError(resp.StatusCode, string(body))
		if ra, ok := ParseRetryAfter(resp.Header.Get("Retry-After"), time.Now()); ok {
			setErrorRetryAfter(srvErr, ra)
		}
		return PingResult{}, srvErr
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if err != nil {
		return PingResult{}, newConnectionError(baseURL, "ping", "read ping response from "+baseURL, err)
	}
	latency := time.Since(started)
	msg := strings.TrimSpace(string(body))
	if msg == "" {
		msg = "Ok."
	}
	return PingResult{
		OK:       true,
		Message:  msg,
		Latency:  latency,
		Endpoint: baseURL,
	}, nil
}

func (t *httpTransport) Execute(ctx context.Context, req *ExecuteRequest) (*ExecuteResponse, error) {
	// Stateful sessions must stay pinned to the node that owns session_id.
	if req.Session != nil && req.Session.ID != "" {
		if pinned, ok := t.sessionPin.get(req.Session.ID); ok {
			resp, err := t.executeEndpoint(ctx, t.endpoints[pinned], req)
			if err == nil {
				t.health.recordSuccess(pinned)
				t.sessionPin.touch(req.Session.ID, req.Session.Timeout)
			} else {
				canFailover := shouldFailoverWrite(ctx, err)
				if req.ReadOnly {
					canFailover = shouldFailoverRead(ctx, err)
				}
				if canFailover {
					ra, _ := extractErrorRetryAfter(err)
					t.health.recordFailure(pinned, ra)
				}
			}
			return resp, err
		}
		start := t.currentEndpointIndex()
		candidates := t.health.candidates(start)
		var lastErr error
		for i, idx := range candidates {
			resp, err := t.executeEndpoint(ctx, t.endpoints[idx], req)
			if err == nil {
				t.health.recordSuccess(idx)
				t.sessionPin.set(req.Session.ID, idx, req.Session.Timeout)
				if idx != start {
					t.activeIdx.Store(uint64(idx))
				}
				return resp, nil
			}
			var cdbErr *ServerError
			if errors.As(err, &cdbErr) && cdbErr.InTransaction != nil {
				t.sessionPin.set(req.Session.ID, idx, req.Session.Timeout)
				return nil, err
			}
			lastErr = err
			canFailover := shouldFailoverWrite(ctx, err)
			if canFailover {
				ra, _ := extractErrorRetryAfter(err)
				t.health.recordFailure(idx, ra)
			}
			if req.Session.Check || i+1 >= len(candidates) || !canFailover {
				return nil, err
			}
		}
		return nil, lastErr
	}

	start := t.currentEndpointIndex()
	candidates := t.health.candidates(start)
	var lastErr error
	for i, idx := range candidates {
		resp, err := t.executeEndpoint(ctx, t.endpoints[idx], req)
		if err == nil {
			t.health.recordSuccess(idx)
			if idx != start {
				t.activeIdx.Store(uint64(idx))
			}
			return resp, nil
		}
		lastErr = err
		canFailover := shouldFailoverWrite(ctx, err)
		if req.ReadOnly {
			canFailover = shouldFailoverRead(ctx, err)
		}
		if canFailover {
			ra, _ := extractErrorRetryAfter(err)
			t.health.recordFailure(idx, ra)
		}
		if i+1 >= len(candidates) || !canFailover {
			return nil, err
		}
	}
	return nil, lastErr
}

func (t *httpTransport) executeEndpoint(ctx context.Context, ep endpointConfig, req *ExecuteRequest) (*ExecuteResponse, error) {
	if err := validateSettingsMap(req.Settings); err != nil {
		return nil, err
	}
	if req.QueryID != "" {
		if err := validateQueryID(req.QueryID); err != nil {
			return nil, err
		}
	}

	ctx, cancel := t.withEffectiveTimeout(ctx, req.Timeout, req.NoDefaultTimeout)
	baseURL := ep.baseURL()

	var httpReq *http.Request
	var err error
	if req.ReadOnly {
		endpoint := t.buildQueryURL(ep, req.Database, req.SQL, req.Params, req.Settings, req.Session)
		httpReq, err = http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	} else {
		endpoint := t.buildQueryURL(ep, req.Database, "", req.Params, req.Settings, req.Session)
		httpReq, err = http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(req.SQL))
		if err == nil {
			httpReq.Header.Set("Content-Type", "text/plain; charset=utf-8")
		}
	}
	if err != nil {
		cancel()
		return nil, fmt.Errorf("coordinatordb: build HTTP request: %w", err)
	}
	t.applyHeaders(httpReq, req.Headers)
	if req.QueryID != "" {
		httpReq.Header.Set(headerQueryID, req.QueryID)
	}
	if req.Compression && httpReq.Header.Get("Accept-Encoding") == "" {
		httpReq.Header.Set("Accept-Encoding", "gzip")
	}

	resp, err := t.httpClient.Do(httpReq)
	if err != nil {
		cancel()
		return nil, newConnectionError(baseURL, "execute", "execute HTTP request", err)
	}

	inTx := parseInTransactionHeader(resp.Header.Get(headerInTransaction))
	resolvedQueryID := resolveResponseQueryID(resp.Header.Get(headerQueryID), req.QueryID)

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := readResponseBodyForError(resp)
		_ = resp.Body.Close()
		cancel()
		srvErr := ParseServerError(resp.StatusCode, string(body))
		setErrorInTransaction(srvErr, inTx)
		setErrorQueryID(srvErr, resolvedQueryID)
		if ra, ok := ParseRetryAfter(resp.Header.Get("Retry-After"), time.Now()); ok {
			setErrorRetryAfter(srvErr, ra)
		}
		return nil, srvErr
	}

	var body io.ReadCloser = resp.Body
	if hasGzipContentEncoding(resp.Header.Get("Content-Encoding")) {
		body = &gzipBodyReadCloser{raw: resp.Body}
	}

	return &ExecuteResponse{
		Body:          &cancelOnCloseReadCloser{ReadCloser: body, cancel: cancel},
		ContentType:   resp.Header.Get("Content-Type"),
		StatusCode:    resp.StatusCode,
		Endpoint:      baseURL,
		InTransaction: inTx,
		QueryID:       resolvedQueryID,
	}, nil
}

func (t *httpTransport) Insert(ctx context.Context, req *InsertRequest) (*InsertResponse, error) {
	// Detect if Body can be replayed across failover attempts (io.ReadSeeker).
	seeker, canSeek := req.Body.(io.ReadSeeker)
	var startPos int64
	if canSeek {
		if pos, err := seeker.Seek(0, io.SeekCurrent); err == nil {
			startPos = pos
		} else {
			canSeek = false
		}
	}

	if req.Session != nil && req.Session.ID != "" {
		if pinned, ok := t.sessionPin.get(req.Session.ID); ok {
			resp, err := t.insertEndpoint(ctx, t.endpoints[pinned], req)
			if err == nil {
				t.health.recordSuccess(pinned)
				t.sessionPin.touch(req.Session.ID, req.Session.Timeout)
			} else if shouldFailoverWrite(ctx, err) {
				ra, _ := extractErrorRetryAfter(err)
				t.health.recordFailure(pinned, ra)
			}
			return resp, err
		}
		start := t.currentEndpointIndex()
		candidates := t.health.candidates(start)
		var lastErr error
		for i, idx := range candidates {
			if i > 0 && canSeek {
				if _, err := seeker.Seek(startPos, io.SeekStart); err != nil {
					return nil, lastErr
				}
			}
			resp, err := t.insertEndpoint(ctx, t.endpoints[idx], req)
			if err == nil {
				t.health.recordSuccess(idx)
				t.sessionPin.set(req.Session.ID, idx, req.Session.Timeout)
				if idx != start {
					t.activeIdx.Store(uint64(idx))
				}
				return resp, nil
			}
			var cdbErr *ServerError
			if errors.As(err, &cdbErr) && cdbErr.InTransaction != nil {
				t.sessionPin.set(req.Session.ID, idx, req.Session.Timeout)
				return nil, err
			}
			lastErr = err
			canFailover := shouldFailoverWrite(ctx, err)
			if canFailover {
				ra, _ := extractErrorRetryAfter(err)
				t.health.recordFailure(idx, ra)
			}
			if !canSeek || req.Session.Check || i+1 >= len(candidates) || !canFailover {
				return nil, err
			}
		}
		return nil, lastErr
	}

	start := t.currentEndpointIndex()
	candidates := t.health.candidates(start)
	var lastErr error
	for i, idx := range candidates {
		if i > 0 && canSeek {
			if _, err := seeker.Seek(startPos, io.SeekStart); err != nil {
				return nil, lastErr
			}
		}
		resp, err := t.insertEndpoint(ctx, t.endpoints[idx], req)
		if err == nil {
			t.health.recordSuccess(idx)
			if idx != start {
				t.activeIdx.Store(uint64(idx))
			}
			return resp, nil
		}
		lastErr = err
		canFailover := shouldFailoverWrite(ctx, err)
		if canFailover {
			ra, _ := extractErrorRetryAfter(err)
			t.health.recordFailure(idx, ra)
		}
		if !canSeek || i+1 >= len(candidates) || !canFailover {
			return nil, err
		}
	}
	return nil, lastErr
}

func (t *httpTransport) insertEndpoint(ctx context.Context, ep endpointConfig, req *InsertRequest) (*InsertResponse, error) {
	if err := validateSettingsMap(req.Settings); err != nil {
		return nil, err
	}
	if req.QueryID != "" {
		if err := validateQueryID(req.QueryID); err != nil {
			return nil, err
		}
	}

	ctx, cancel := t.withEffectiveTimeout(ctx, req.Timeout, req.NoDefaultTimeout)
	defer cancel()

	baseURL := ep.baseURL()
	endpoint := t.buildQueryURL(ep, req.Database, req.Query, req.Params, req.Settings, req.Session)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, req.Body)
	if err != nil {
		return nil, fmt.Errorf("coordinatordb: build INSERT HTTP request: %w", err)
	}
	t.applyHeaders(httpReq, req.Headers)
	if req.QueryID != "" {
		httpReq.Header.Set(headerQueryID, req.QueryID)
	}
	httpReq.Header.Set("Content-Type", "application/octet-stream")

	resp, err := t.httpClient.Do(httpReq)
	if err != nil {
		return nil, newConnectionError(baseURL, "insert", "execute INSERT HTTP request", err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxErrorBodyBytes))
		_ = resp.Body.Close()
	}()

	inTx := parseInTransactionHeader(resp.Header.Get(headerInTransaction))
	resolvedQueryID := resolveResponseQueryID(resp.Header.Get(headerQueryID), req.QueryID)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := readResponseBodyForError(resp)
		srvErr := ParseServerError(resp.StatusCode, string(body))
		setErrorInTransaction(srvErr, inTx)
		setErrorQueryID(srvErr, resolvedQueryID)
		if ra, ok := ParseRetryAfter(resp.Header.Get("Retry-After"), time.Now()); ok {
			setErrorRetryAfter(srvErr, ra)
		}
		return nil, srvErr
	}
	return &InsertResponse{
		StatusCode:    resp.StatusCode,
		Endpoint:      baseURL,
		InTransaction: inTx,
		QueryID:       resolvedQueryID,
	}, nil
}

func (t *httpTransport) CloseSession(ctx context.Context, sessionID string) error {
	if strings.TrimSpace(sessionID) == "" {
		return nil
	}
	idx := t.currentEndpointIndex()
	if pinned, ok := t.sessionPin.delete(sessionID); ok {
		idx = pinned
	}
	ep := t.endpoints[idx]
	baseURL := ep.baseURL()

	timeout := 5 * time.Second
	if t.cfg.connectTimeout > 0 && t.cfg.connectTimeout < timeout {
		timeout = t.cfg.connectTimeout
	}
	sessionHeaders := sessionCloseHeadersFromContext(ctx)
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	endpoint := baseURL + "/?session_id=" + url.QueryEscape(sessionID) + "&session_close=1"
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, nil)
	if err != nil {
		return fmt.Errorf("coordinatordb: build session close request: %w", err)
	}
	t.applyHeaders(httpReq, sessionHeaders)

	resp, err := t.httpClient.Do(httpReq)
	if err != nil {
		return newConnectionError(baseURL, "close_session", fmt.Sprintf("close session %q", sessionID), err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxErrorBodyBytes))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := readResponseBodyForError(resp)
		srvErr := ParseServerError(resp.StatusCode, string(body))
		if ra, ok := ParseRetryAfter(resp.Header.Get("Retry-After"), time.Now()); ok {
			setErrorRetryAfter(srvErr, ra)
		}
		return srvErr
	}
	return nil
}

func (t *httpTransport) Close() error {
	if t.ownedPool != nil {
		t.ownedPool.CloseIdleConnections()
	}
	return nil
}

func (t *httpTransport) applyHeaders(req *http.Request, extra map[string]string) {
	for k, v := range t.cfg.headers {
		req.Header.Set(k, v)
	}
	for k, v := range extra {
		req.Header.Set(k, v)
	}
	if req.Header.Get("User-Agent") == "" {
		req.Header.Set("User-Agent", t.cfg.clientName)
	}
	if t.authHeader != "" && req.Header.Get("Authorization") == "" {
		req.Header.Set("Authorization", t.authHeader)
	}
}

func (t *httpTransport) withEffectiveTimeout(ctx context.Context, override time.Duration, noDefault bool) (context.Context, context.CancelFunc) {
	timeout := override
	if timeout <= 0 && !noDefault {
		timeout = t.cfg.queryTimeout
	}
	if timeout <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, timeout)
}

func (t *httpTransport) buildQueryURL(ep endpointConfig, database, query string, params, settings map[string]string, session *SessionOptions) string {
	var sb strings.Builder
	sb.WriteString(ep.baseURL())
	sb.WriteByte('/')

	first := true
	appendKV := func(k, v string) {
		if first {
			sb.WriteByte('?')
			first = false
		} else {
			sb.WriteByte('&')
		}
		sb.WriteString(url.QueryEscape(k))
		sb.WriteByte('=')
		sb.WriteString(url.QueryEscape(v))
	}

	// On subsequent stateful session requests (session.Check == true), omit
	// database when empty so server-side USE <db> persists across statements.
	db := database
	if db == "" && (session == nil || !session.Check) {
		db = t.cfg.database
	}
	if db != "" {
		appendKV("database", db)
	}
	if session != nil && session.ID != "" {
		appendKV("session_id", session.ID)
		if session.Timeout > 0 {
			sec := int64(session.Timeout / time.Second)
			if sec < 1 {
				sec = 1
			}
			appendKV("session_timeout", strconv.FormatInt(sec, 10))
		}
		if session.Check {
			appendKV("session_check", "1")
		}
	}
	if query != "" {
		appendKV("query", query)
	}
	if len(params) > 0 {
		keys := make([]string, 0, len(params))
		for k := range params {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			appendKV("param_"+k, params[k])
		}
	}
	if len(settings) > 0 {
		keys := make([]string, 0, len(settings))
		for k := range settings {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			appendKV(k, settings[k])
		}
	}
	return sb.String()
}

func shouldFailoverRead(ctx context.Context, err error) bool {
	if err == nil || ctx.Err() != nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var cdbErr *ServerError
	if errors.As(err, &cdbErr) {
		switch cdbErr.Code {
		case ErrCodeNotMetastoreLeader,
			ErrCodeNoMetastoreQuorum,
			ErrCodeShardFailoverInProgress,
			ErrCodeTooManyConnections,
			ErrCodeTooManyQueries:
			return true
		}
		return cdbErr.HTTPStatus == http.StatusServiceUnavailable || cdbErr.HTTPStatus == http.StatusBadGateway
	}
	var connErr *ConnectionError
	if errors.As(err, &connErr) {
		return true
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr)
}

func shouldFailoverWrite(ctx context.Context, err error) bool {
	if err == nil || ctx.Err() != nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var cdbErr *ServerError
	if errors.As(err, &cdbErr) {
		switch cdbErr.Code {
		case ErrCodeNotMetastoreLeader,
			ErrCodeNoMetastoreQuorum,
			ErrCodeShardFailoverInProgress:
			return true
		}
		return false
	}
	// Only fail over writes when the TCP dial/DNS failed (request never reached the node).
	var connErr *ConnectionError
	if errors.As(err, &connErr) {
		return connErr.DialFailed
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) && opErr.Op == "dial" {
		return true
	}
	return false
}

func parseInTransactionHeader(val string) *bool {
	switch strings.ToLower(strings.TrimSpace(val)) {
	case "1", "true":
		v := true
		return &v
	case "0", "false":
		v := false
		return &v
	default:
		return nil
	}
}

func resolveResponseQueryID(headerVal, sentID string) string {
	if trimmed := strings.TrimSpace(headerVal); trimmed != "" {
		return trimmed
	}
	return sentID
}

func hasGzipContentEncoding(headerVal string) bool {
	if headerVal == "" {
		return false
	}
	for _, part := range strings.Split(headerVal, ",") {
		tok := strings.ToLower(strings.TrimSpace(part))
		if tok == "gzip" || tok == "x-gzip" {
			return true
		}
	}
	return false
}

func readResponseBodyForError(resp *http.Response) ([]byte, error) {
	if resp == nil || resp.Body == nil {
		return nil, nil
	}
	if hasGzipContentEncoding(resp.Header.Get("Content-Encoding")) {
		gr, err := gzip.NewReader(io.LimitReader(resp.Body, maxErrorBodyBytes))
		if err == nil {
			defer func() { _ = gr.Close() }()
			return io.ReadAll(io.LimitReader(gr, maxErrorBodyBytes))
		}
	}
	return io.ReadAll(io.LimitReader(resp.Body, maxErrorBodyBytes))
}

type gzipBodyReadCloser struct {
	raw    io.ReadCloser
	gr     *gzip.Reader
	closed bool
}

func (g *gzipBodyReadCloser) Read(p []byte) (int, error) {
	if g.closed {
		return 0, io.EOF
	}
	if g.gr == nil {
		gr, err := gzip.NewReader(g.raw)
		if err != nil {
			return 0, err
		}
		g.gr = gr
	}
	return g.gr.Read(p)
}

func (g *gzipBodyReadCloser) Close() error {
	if g.closed {
		return nil
	}
	g.closed = true
	var grErr error
	if g.gr != nil {
		grErr = g.gr.Close()
		g.gr = nil
	}
	rawErr := g.raw.Close()
	if grErr != nil {
		return grErr
	}
	return rawErr
}

type cancelOnCloseReadCloser struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (c *cancelOnCloseReadCloser) Close() error {
	err := c.ReadCloser.Close()
	if c.cancel != nil {
		c.cancel()
		c.cancel = nil
	}
	return err
}
