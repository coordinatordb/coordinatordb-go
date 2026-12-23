package coordinatordb

import (
	"context"
	"errors"
	"strings"
	"time"
)

// BeforeRequestEvent describes an outbound CoordinatorDB request immediately
// before dispatch. Sensitive headers such as Authorization are redacted.
type BeforeRequestEvent struct {
	Method    string
	Endpoint  string
	Path      string
	Database  string
	SQL       string
	ReadOnly  bool
	SessionID string
	Headers   map[string]string
}

// AfterResponseEvent describes a completed successful CoordinatorDB response.
type AfterResponseEvent struct {
	Method        string
	Endpoint      string
	Path          string
	Database      string
	SQL           string
	ReadOnly      bool
	SessionID     string
	HTTPStatus    int
	Duration      time.Duration
	InTransaction *bool
}

// ErrorEvent describes a failed CoordinatorDB request (transport or server error).
type ErrorEvent struct {
	Method        string
	Endpoint      string
	Path          string
	Database      string
	SQL           string
	ReadOnly      bool
	SessionID     string
	HTTPStatus    int
	Duration      time.Duration
	InTransaction *bool
	Err           error
}

// Hooks registers lifecycle observability callbacks on a [*Client] via
// [Options.Hooks] or [Client.WithHook]. Multiple hooks execute in registration
// order and are isolated from connection cleanup, session closing, and rollback.
type Hooks struct {
	OnBeforeRequest func(ctx context.Context, event BeforeRequestEvent)
	OnAfterResponse func(ctx context.Context, event AfterResponseEvent)
	OnError         func(ctx context.Context, event ErrorEvent)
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
	if ev.HTTPStatus == 0 || ev.InTransaction == nil {
		var srvErr *ServerError
		if errors.As(ev.Err, &srvErr) {
			if ev.HTTPStatus == 0 {
				ev.HTTPStatus = srvErr.HTTPStatus
			}
			if ev.InTransaction == nil {
				ev.InTransaction = srvErr.InTransaction
			}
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
