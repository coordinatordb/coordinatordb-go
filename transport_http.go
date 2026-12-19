package coordinatordb

import (
	"context"
	"encoding/base64"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"
)

const maxErrorBodyBytes = 64 * 1024

// httpTransport implements [Transport] over CoordinatorDB's HTTP/1.1 SQL API.
type httpTransport struct {
	cfg        *normalizedConfig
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
			// CoordinatorDB serves HTTP/1.1; disable implicit HTTP/2 attempts on HTTPS proxies
			// unless a custom HTTPClient is provided.
			ForceAttemptHTTP2: false,
		}
		client = &http.Client{
			Transport: ownedPool,
		}
	}

	var authHeader string
	if cfg.hasCredentials() {
		raw := cfg.username + ":" + cfg.password
		authHeader = "Basic " + base64.StdEncoding.EncodeToString([]byte(raw))
	}

	return &httpTransport{
		cfg:        cfg,
		httpClient: client,
		ownedPool:  ownedPool,
		authHeader: authHeader,
	}
}

func (t *httpTransport) Ping(ctx context.Context) error {
	ctx, cancel := t.withEffectiveTimeout(ctx, 0)
	defer cancel()

	endpoint := t.cfg.baseURL() + "/ping"
	if t.cfg.hasCredentials() {
		endpoint = t.cfg.baseURL() + "/"
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return fmt.Errorf("coordinatordb: build ping request: %w", err)
	}
	t.applyHeaders(req)

	resp, err := t.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("coordinatordb: ping %s: %w", t.cfg.baseURL(), err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1024))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBodyBytes))
		return parseServerError(resp.StatusCode, string(body))
	}
	return nil
}

func (t *httpTransport) Execute(ctx context.Context, req *ExecuteRequest) (*ExecuteResponse, error) {
	ctx, cancel := t.withEffectiveTimeout(ctx, req.Timeout)

	var httpReq *http.Request
	var err error
	if req.ReadOnly {
		endpoint := t.buildQueryURL(req.Database, req.SQL, req.Params)
		httpReq, err = http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	} else {
		endpoint := t.buildQueryURL(req.Database, "", req.Params)
		httpReq, err = http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(req.SQL))
		if err == nil {
			httpReq.Header.Set("Content-Type", "text/plain; charset=utf-8")
		}
	}
	if err != nil {
		cancel()
		return nil, fmt.Errorf("coordinatordb: build HTTP request: %w", err)
	}
	t.applyHeaders(httpReq)

	resp, err := t.httpClient.Do(httpReq)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("coordinatordb: execute HTTP request: %w", err)
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBodyBytes))
		_ = resp.Body.Close()
		cancel()
		return nil, parseServerError(resp.StatusCode, string(body))
	}

	return &ExecuteResponse{
		Body:        &cancelOnCloseReadCloser{ReadCloser: resp.Body, cancel: cancel},
		ContentType: resp.Header.Get("Content-Type"),
	}, nil
}

func (t *httpTransport) Insert(ctx context.Context, req *InsertRequest) error {
	ctx, cancel := t.withEffectiveTimeout(ctx, req.Timeout)
	defer cancel()

	endpoint := t.buildQueryURL(req.Database, req.Query, req.Params)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, req.Body)
	if err != nil {
		return fmt.Errorf("coordinatordb: build INSERT HTTP request: %w", err)
	}
	t.applyHeaders(httpReq)
	httpReq.Header.Set("Content-Type", "application/octet-stream")

	resp, err := t.httpClient.Do(httpReq)
	if err != nil {
		return fmt.Errorf("coordinatordb: execute INSERT HTTP request: %w", err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxErrorBodyBytes))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBodyBytes))
		return parseServerError(resp.StatusCode, string(body))
	}
	return nil
}

func (t *httpTransport) Close() error {
	if t.ownedPool != nil {
		t.ownedPool.CloseIdleConnections()
	}
	return nil
}

func (t *httpTransport) applyHeaders(req *http.Request) {
	req.Header.Set("User-Agent", t.cfg.clientName)
	if t.authHeader != "" {
		req.Header.Set("Authorization", t.authHeader)
	}
}

func (t *httpTransport) withEffectiveTimeout(ctx context.Context, override time.Duration) (context.Context, context.CancelFunc) {
	timeout := override
	if timeout <= 0 {
		timeout = t.cfg.queryTimeout
	}
	if timeout <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, timeout)
}

func (t *httpTransport) buildQueryURL(database, query string, params map[string]string) string {
	var sb strings.Builder
	sb.WriteString(t.cfg.baseURL())
	sb.WriteString("/?")

	first := true
	appendKV := func(k, v string) {
		if !first {
			sb.WriteByte('&')
		}
		first = false
		sb.WriteString(url.QueryEscape(k))
		sb.WriteByte('=')
		sb.WriteString(url.QueryEscape(v))
	}

	db := database
	if db == "" {
		db = t.cfg.database
	}
	if db != "" {
		appendKV("database", db)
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
	return sb.String()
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
