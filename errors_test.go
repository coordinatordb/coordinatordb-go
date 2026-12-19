package coordinatordb

import (
	"errors"
	"fmt"
	"testing"
)

func TestParseServerError(t *testing.T) {
	raw := "CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: Unknown table users\n"
	err := parseServerError(400, raw)

	if err.Code != ErrCodeUnknownTable {
		t.Fatalf("expected code %d, got %d", ErrCodeUnknownTable, err.Code)
	}
	if err.Name != "UNKNOWN_TABLE" {
		t.Fatalf("expected name UNKNOWN_TABLE, got %q", err.Name)
	}
	if err.Message != "Unknown table users" {
		t.Fatalf("unexpected message: %q", err.Message)
	}
	if err.HTTPStatus != 400 {
		t.Fatalf("unexpected HTTPStatus: %d", err.HTTPStatus)
	}

	wrapped := fmt.Errorf("query failed: %w", err)
	if !errors.Is(wrapped, ErrCodeUnknownTable) {
		t.Fatalf("expected errors.Is(wrapped, ErrCodeUnknownTable) to be true")
	}
	if !IsErrorCode(wrapped, ErrCodeUnknownTable) {
		t.Fatalf("expected IsErrorCode to be true")
	}
	if IsErrorCode(wrapped, ErrCodeSyntaxError) {
		t.Fatalf("expected IsErrorCode(SyntaxError) to be false")
	}

	var cdbErr *Error
	if !errors.As(wrapped, &cdbErr) || !cdbErr.HasCode(ErrCodeUnknownTable) {
		t.Fatalf("expected errors.As to extract *Error")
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
}
