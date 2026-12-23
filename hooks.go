package coordinatordb

import (
	"context"
	"errors"
	"strings"
	"time"
)

// BeforeRequestEvent describes an outbound CoordinatorDB request immediately
// before dispatch. Sensitive headers such as Authorization and
// Proxy-Authorization are automatically redacted to "[REDACTED]".
type BeforeRequestEvent struct {
	// Method is the HTTP method ("GET" or "POST").
	Method string
	// Endpoint is the base URL of the target CoordinatorDB node.
	Endpoint string
	// Path is the HTTP request path (typically "/" or "/ping").
	Path string
	// Database is the target database name, if set.
	Database string
	// SQL is the prepared SQL statement or INSERT header being sent.
	SQL string
	// ReadOnly reports whether the request is dispatched in read-only mode.
	ReadOnly bool
	// SessionID is the stateful HTTP session_id, if this request belongs to a [Session] or [Tx].
	SessionID string
	// QueryID is the client-supplied X-CoordinatorDB-Query-Id correlation ID, if set.
	QueryID string
	// Headers contains a redacted copy of custom HTTP headers attached to the request.
	Headers map[string]string
}

// AfterResponseEvent describes a completed successful CoordinatorDB response.
type AfterResponseEvent struct {
	// Method is the HTTP method ("GET" or "POST").
	Method string
	// Endpoint is the base URL of the responding CoordinatorDB node.
	Endpoint string
	// Path is the HTTP request path.
	Path string
	// Database is the target database name, if set.
	Database string
	// SQL is the prepared SQL statement or INSERT header executed.
	SQL string
	// ReadOnly reports whether the request was dispatched in read-only mode.
	ReadOnly bool
	// SessionID is the stateful HTTP session_id, if applicable.
	SessionID string
	// QueryID is the resolved query correlation ID (preferring server-echoed header).
	QueryID string
	// HTTPStatus is the HTTP status code returned by the server.
	HTTPStatus int
	// Duration is the end-to-end elapsed time of the request.
	Duration time.Duration
	// InTransaction reports the server's X-CoordinatorDB-In-Transaction header on stateful sessions.
	InTransaction *bool
}

// ErrorEvent describes a failed CoordinatorDB request (transport or server error).
type ErrorEvent struct {
	// Method is the HTTP method ("GET" or "POST").
	Method string
	// Endpoint is the base URL of the CoordinatorDB node targeted when the error occurred.
	Endpoint string
	// Path is the HTTP request path.
	Path string
	// Database is the target database name, if set.
	Database string
	// SQL is the prepared SQL statement or INSERT header that failed.
	SQL string
	// ReadOnly reports whether the request was dispatched in read-only mode.
	ReadOnly bool
	// SessionID is the stateful HTTP session_id, if applicable.
	SessionID string
	// QueryID is the resolved query correlation ID, if set.
	QueryID string
	// HTTPStatus is the HTTP status code returned by the server (0 for transport errors).
	HTTPStatus int
	// Duration is the elapsed duration until the error occurred.
	Duration time.Duration
	// InTransaction reports the server's X-CoordinatorDB-In-Transaction header, if present.
	InTransaction *bool
	// Err is the returned error (typically a typed [*ServerError] wrapper or [*ConnectionError]).
	Err error
}

// Hooks registers lifecycle observability callbacks on a [*Client] via
// [Options.Hooks] or [Client.WithHook].
//
// Multiple hooks execute in registration order. Panics inside hook callbacks
// are recovered so observability code never disrupts connection cleanup,
// session closing, or transaction rollback.
//
// Example:
//
//	traced := cdb.WithHook(coordinatordb.Hooks{
//		OnBeforeRequest: func(ctx context.Context, ev coordinatordb.BeforeRequestEvent) {
//			log.Printf("-> %s %s qid=%s", ev.Method, ev.Endpoint, ev.QueryID)
//		},
//		OnAfterResponse: func(ctx context.Context, ev coordinatordb.AfterResponseEvent) {
//			log.Printf("<- %d (%v) qid=%s", ev.HTTPStatus, ev.Duration, ev.QueryID)
//		},
//		OnError: func(ctx context.Context, ev coordinatordb.ErrorEvent) {
//			log.Printf("!! %s error: %v", ev.Endpoint, ev.Err)
//		},
//	})
type Hooks struct {
	// OnBeforeRequest is invoked immediately before dispatching an outbound request.
	OnBeforeRequest func(ctx context.Context, event BeforeRequestEvent)
	// OnAfterResponse is invoked after receiving a successful response.
	OnAfterResponse func(ctx context.Context, event AfterResponseEvent)
	// OnError is invoked when a request fails with a transport or server error.
	OnError func(ctx context.Context, event ErrorEvent)
}

func (c *Client) invokeBeforeHooks(ctx context.Context, ev BeforeRequestEvent) {
	if c == nil || len(c.hooks) == 0 {
		return
	}
	ev.Headers = redactHeaders(ev.Headers)
	for _, h := range c.hooks {
		if h.OnBeforeRequest == nil {
			continue
		}
		func() {
			defer func() { _ = recover() }()
			h.OnBeforeRequest(ctx, ev)
		}()
	}
}

func (c *Client) invokeAfterHooks(ctx context.Context, ev AfterResponseEvent) {
	if c == nil || len(c.hooks) == 0 {
		return
	}
	for _, h := range c.hooks {
		if h.OnAfterResponse == nil {
			continue
		}
		func() {
			defer func() { _ = recover() }()
			h.OnAfterResponse(ctx, ev)
		}()
	}
}

func (c *Client) invokeErrorHooks(ctx context.Context, ev ErrorEvent) {
	if c == nil || len(c.hooks) == 0 {
		return
	}
	var srvErr *ServerError
	if errors.As(ev.Err, &srvErr) {
		if ev.HTTPStatus == 0 {
			ev.HTTPStatus = srvErr.HTTPStatus
		}
		if ev.InTransaction == nil {
			ev.InTransaction = srvErr.InTransaction
		}
		if srvErr.queryID != "" {
			ev.QueryID = srvErr.queryID
		}
	}
	if ev.Endpoint == "" {
		var connErr *ConnectionError
		if errors.As(ev.Err, &connErr) {
			ev.Endpoint = connErr.Endpoint
		}
	}
	for _, h := range c.hooks {
		if h.OnError == nil {
			continue
		}
		func() {
			defer func() { _ = recover() }()
			h.OnError(ctx, ev)
		}()
	}
}

func redactHeaders(headers map[string]string) map[string]string {
	if len(headers) == 0 {
		return nil
	}
	out := make(map[string]string, len(headers))
	for k, v := range headers {
		if strings.EqualFold(k, "Authorization") || strings.EqualFold(k, "Proxy-Authorization") {
			out[k] = "[REDACTED]"
		} else {
			out[k] = v
		}
	}
	return out
}
