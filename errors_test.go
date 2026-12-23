package coordinatordb

import (
	"context"
	"errors"
	"fmt"
	"net"
	"testing"
)

func TestParseServerError(t *testing.T) {
	raw := "CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: Unknown table users\n"
	parsed := ParseServerError(400, raw)

	var sqlErr *SQLError
	if !errors.As(parsed, &sqlErr) {
		t.Fatalf("expected *SQLError, got %T", parsed)
	}
	if sqlErr.Code != ErrCodeUnknownTable || sqlErr.Name != "UNKNOWN_TABLE" || sqlErr.Message != "Unknown table users" || sqlErr.HTTPStatus != 400 {
		t.Fatalf("unexpected SQLError fields: %+v", sqlErr.ServerError)
	}

	wrapped := fmt.Errorf("query failed: %w", parsed)
	if !errors.Is(wrapped, ErrCodeUnknownTable) {
		t.Fatalf("expected errors.Is(wrapped, ErrCodeUnknownTable) to be true")
	}
	if !IsErrorCode(wrapped, ErrCodeUnknownTable) {
		t.Fatalf("expected IsErrorCode to be true")
	}
	if IsErrorCode(wrapped, ErrCodeSyntaxError) {
		t.Fatalf("expected IsErrorCode(SyntaxError) to be false")
	}
	if !IsSQLError(wrapped) {
		t.Fatalf("expected IsSQLError(wrapped) to be true")
	}

	var cdbErr *Error
	if !errors.As(wrapped, &cdbErr) || !cdbErr.HasCode(ErrCodeUnknownTable) {
		t.Fatalf("expected errors.As to extract *Error")
	}
}

func TestTypedServerErrorHierarchy(t *testing.T) {
	cases := []struct {
		name        string
		status      int
		body        string
		wantSubtype ErrorSubtype
		wantCode    ErrorCode
		check       func(error) bool
	}{
		{
			name:        "auth_required",
			status:      401,
			body:        "CoordinatorDB::Exception [code=5007 name=AUTHENTICATION_REQUIRED]: login required",
			wantSubtype: ErrorSubtypeAuthentication,
			wantCode:    ErrCodeAuthenticationRequired,
			check: func(err error) bool {
				var e *AuthenticationError
				return errors.As(err, &e) && IsAuthenticationError(err)
			},
		},
		{
			name:        "permission_readonly",
			status:      403,
			body:        "CoordinatorDB::Exception [code=1017 name=READ_ONLY]: read only",
			wantSubtype: ErrorSubtypePermission,
			wantCode:    ErrCodeReadOnly,
			check: func(err error) bool {
				var e *PermissionError
				return errors.As(err, &e) && IsPermissionError(err)
			},
		},
		{
			name:        "tx_conflict",
			status:      409,
			body:        "CoordinatorDB::Exception [code=1110 name=TRANSACTION_CONFLICT]: conflict",
			wantSubtype: ErrorSubtypeTransactionConflict,
			wantCode:    ErrCodeTransactionConflict,
			check: func(err error) bool {
				var e *TransactionConflictError
				return errors.As(err, &e) && IsTransactionConflictError(err)
			},
		},
		{
			name:        "constraint_unique",
			status:      400,
			body:        "CoordinatorDB::Exception [code=4005 name=UNIQUE_VIOLATION]: dup key",
			wantSubtype: ErrorSubtypeConstraintViolation,
			wantCode:    ErrCodeUniqueViolation,
			check: func(err error) bool {
				var e *ConstraintViolationError
				return errors.As(err, &e) && IsConstraintViolationError(err)
			},
		},
		{
			name:        "rate_limit_too_many_parts",
			status:      400,
			body:        "CoordinatorDB::Exception [code=1091 name=TOO_MANY_PARTS]: too many parts",
			wantSubtype: ErrorSubtypeRateLimit,
			wantCode:    ErrCodeTooManyParts,
			check: func(err error) bool {
				var e *RateLimitError
				return errors.As(err, &e) && IsRateLimitError(err)
			},
		},
		{
			name:        "cluster_failover_leader",
			status:      400,
			body:        "CoordinatorDB::Exception [code=5010 name=NOT_METASTORE_LEADER]: not leader",
			wantSubtype: ErrorSubtypeClusterFailover,
			wantCode:    ErrCodeNotMetastoreLeader,
			check: func(err error) bool {
				var e *ClusterFailoverError
				return errors.As(err, &e) && IsClusterFailoverError(err)
			},
		},
		{
			name:        "sql_syntax",
			status:      400,
			body:        "CoordinatorDB::Exception [code=1001 name=SYNTAX_ERROR]: bad sql",
			wantSubtype: ErrorSubtypeSQL,
			wantCode:    ErrCodeSyntaxError,
			check: func(err error) bool {
				var e *SQLError
				return errors.As(err, &e) && IsSQLError(err)
			},
		},
		{
			name:        "coordinator_internal",
			status:      500,
			body:        "CoordinatorDB::Exception [code=5004 name=INTERNAL_ERROR]: boom",
			wantSubtype: ErrorSubtypeCoordinator,
			wantCode:    ErrCodeInternalError,
			check: func(err error) bool {
				_, ok := err.(*ServerError)
				return ok
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := ParseServerError(tc.status, tc.body)
			if !tc.check(err) {
				t.Fatalf("typed error assertion failed for %s: got %T", tc.name, err)
			}
			if got := ErrorSubtypeOf(err); got != tc.wantSubtype {
				t.Fatalf("ErrorSubtypeOf = %q, want %q", got, tc.wantSubtype)
			}
			if !errors.Is(err, tc.wantCode) {
				t.Fatalf("errors.Is(err, %d) = false, want true", tc.wantCode)
			}
			var base *Error
			if !errors.As(err, &base) || base.Code != tc.wantCode {
				t.Fatalf("errors.As(*Error) failed: base=%+v", base)
			}
		})
	}
}

func TestConnectionAndClientErrors(t *testing.T) {
	dialCause := &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
	connErr := newConnectionError("http://127.0.0.1:24702", "execute", "dial failed", dialCause)
	if !connErr.DialFailed || connErr.TimedOut {
		t.Fatalf("unexpected dial ConnectionError flags: %+v", connErr)
	}
	if !IsConnectionError(connErr) || ErrorSubtypeOf(connErr) != ErrorSubtypeConnection {
		t.Fatalf("expected ConnectionError subtype")
	}

	timeoutErr := newConnectionError("http://127.0.0.1:24702", "execute", "timed out", context.DeadlineExceeded)
	if !timeoutErr.TimedOut || timeoutErr.DialFailed {
		t.Fatalf("unexpected timeout ConnectionError flags: %+v", timeoutErr)
	}
	if !errors.Is(timeoutErr, context.DeadlineExceeded) {
		t.Fatalf("expected ConnectionError to unwrap to context.DeadlineExceeded")
	}

	for _, sentinel := range []error{ErrNoRows, ErrTooManyRows, ErrClosed, ErrInvalidConfig, ErrSessionBusy} {
		wrapped := fmt.Errorf("wrap: %w", sentinel)
		if !errors.Is(wrapped, sentinel) {
			t.Fatalf("expected errors.Is(wrapped, %v) to be true", sentinel)
		}
		if !IsClientError(wrapped) || ErrorSubtypeOf(wrapped) != ErrorSubtypeClient {
			t.Fatalf("expected ClientError subtype for %v", sentinel)
		}
	}
}

func TestErrorRetryable(t *testing.T) {
	retryable := []ErrorCode{
		ErrCodeTransactionConflict,
		ErrCodeTooManyParts,
		ErrCodeTooManyQueries,
		ErrCodeTimeoutExceeded,
		ErrCodeNoMetastoreQuorum,
	}
	for _, code := range retryable {
		e := &Error{Code: code}
		if !e.IsRetryable() {
			t.Fatalf("expected code %d to be retryable", code)
		}
	}
	if (&Error{Code: ErrCodeSyntaxError, HTTPStatus: 400}).IsRetryable() {
		t.Fatalf("expected syntax error not to be retryable")
	}
	if (&Error{Code: ErrCodeAsyncInsertQueueFull, HTTPStatus: 503}).IsRetryable() {
		t.Fatalf("expected ASYNC_INSERT_QUEUE_FULL not to be retryable")
	}
	if !(&Error{Code: 0, HTTPStatus: 503}).IsRetryable() {
		t.Fatalf("expected raw HTTP 503 without engine code to be retryable")
	}
}
