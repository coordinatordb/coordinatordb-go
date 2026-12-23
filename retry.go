package coordinatordb

import (
	"context"
	"errors"
	"math/rand"
	"net"
	"time"
)

// RetryPolicy configures automatic retries with exponential backoff and full
// jitter for safe, idempotent CoordinatorDB operations (Ping and stateless
// ReadOnly GET queries).
//
// Mutating POST requests, streaming inserts, and stateful session requests are
// never retried automatically to preserve exactly-once and ACID semantics.
type RetryPolicy struct {
	// MaxRetries is the maximum number of retry attempts after the initial call.
	// Zero disables retries.
	MaxRetries int

	// InitialBackoff is the base delay before the first retry. Defaults to 100ms.
	InitialBackoff time.Duration

	// MaxBackoff caps the exponential backoff delay. Defaults to 5s.
	MaxBackoff time.Duration
}

// NewRetryTransport wraps inner with automatic retries according to policy.
func NewRetryTransport(inner Transport, policy RetryPolicy) Transport {
	if policy.MaxRetries <= 0 {
		return inner
	}
	if policy.InitialBackoff <= 0 {
		policy.InitialBackoff = 100 * time.Millisecond
	}
	if policy.MaxBackoff <= 0 {
		policy.MaxBackoff = 5 * time.Second
	}
	if policy.MaxBackoff < policy.InitialBackoff {
		policy.MaxBackoff = policy.InitialBackoff
	}
	return &retryTransport{
		inner:  inner,
		policy: policy,
	}
}

type retryTransport struct {
	inner  Transport
	policy RetryPolicy
}

func (r *retryTransport) Ping(ctx context.Context) (PingResult, error) {
	var res PingResult
	var err error
	for attempt := 0; attempt <= r.policy.MaxRetries; attempt++ {
		if attempt > 0 {
			if sleepErr := sleepBackoffForError(ctx, r.policy, attempt, err); sleepErr != nil {
				return PingResult{}, sleepErr
			}
		}
		res, err = r.inner.Ping(ctx)
		if err == nil {
			return res, nil
		}
		if !isRetryableTransportError(ctx, err) {
			return PingResult{}, err
		}
	}
	return PingResult{}, err
}

func (r *retryTransport) Execute(ctx context.Context, req *ExecuteRequest) (*ExecuteResponse, error) {
	// Only retry stateless ReadOnly GET queries (never mutating POST or stateful sessions).
	if !req.ReadOnly || req.Session != nil {
		return r.inner.Execute(ctx, req)
	}
	var resp *ExecuteResponse
	var err error
	for attempt := 0; attempt <= r.policy.MaxRetries; attempt++ {
		if attempt > 0 {
			if sleepErr := sleepBackoffForError(ctx, r.policy, attempt, err); sleepErr != nil {
				return nil, sleepErr
			}
		}
		resp, err = r.inner.Execute(ctx, req)
		if err == nil || !isRetryableTransportError(ctx, err) {
			return resp, err
		}
	}
	return nil, err
}

func (r *retryTransport) Insert(ctx context.Context, req *InsertRequest) (*InsertResponse, error) {
	// Streaming INSERT bodies cannot be safely rewound or retried automatically.
	return r.inner.Insert(ctx, req)
}

func (r *retryTransport) CloseSession(ctx context.Context, sessionID string) error {
	return r.inner.CloseSession(ctx, sessionID)
}

func (r *retryTransport) Close() error {
	return r.inner.Close()
}

func isRetryableTransportError(ctx context.Context, err error) bool {
	if err == nil || ctx.Err() != nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var cdbErr *ServerError
	if errors.As(err, &cdbErr) {
		return cdbErr.IsRetryable()
	}
	var connErr *ConnectionError
	if errors.As(err, &connErr) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	return false
}

func sleepBackoff(ctx context.Context, policy RetryPolicy, attempt int) error {
	return sleepBackoffForError(ctx, policy, attempt, nil)
}

func sleepBackoffForError(ctx context.Context, policy RetryPolicy, attempt int, lastErr error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}

	var delay time.Duration
	if retryAfter, ok := extractErrorRetryAfter(lastErr); ok {
		delay = retryAfter
		if policy.MaxBackoff > 0 && delay > policy.MaxBackoff {
			delay = policy.MaxBackoff
		}
	} else {
		delay = policy.InitialBackoff
		for i := 1; i < attempt && delay < policy.MaxBackoff; i++ {
			delay *= 2
			if delay > policy.MaxBackoff {
				delay = policy.MaxBackoff
				break
			}
		}
		// Apply full jitter in [delay/2, delay] to prevent thundering herds.
		half := delay / 2
		if half > 0 {
			delay = half + time.Duration(rand.Int63n(int64(half)+1))
		}
	}

	if delay <= 0 {
		return ctx.Err()
	}

	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
