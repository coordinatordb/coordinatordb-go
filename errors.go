package coordinatordb

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// ErrorSubtype classifies every CoordinatorDB error deterministically into a
// high-level subtype matching spec/CLIENT_CONTRACT.md Section 9.5 and
// spec/conformance.json::error_subtypes.
type ErrorSubtype string

const (
	ErrorSubtypeAuthentication      ErrorSubtype = "authentication"
	ErrorSubtypePermission          ErrorSubtype = "permission"
	ErrorSubtypeTransactionConflict ErrorSubtype = "transaction_conflict"
	ErrorSubtypeConstraintViolation ErrorSubtype = "constraint_violation"
	ErrorSubtypeRateLimit           ErrorSubtype = "rate_limit"
	ErrorSubtypeClusterFailover     ErrorSubtype = "cluster_failover"
	ErrorSubtypeSQL                 ErrorSubtype = "sql"
	ErrorSubtypeCoordinator         ErrorSubtype = "coordinator"
	ErrorSubtypeConnection          ErrorSubtype = "connection"
	ErrorSubtypeClient              ErrorSubtype = "client"
)

// ClientError represents a client-side lifecycle, configuration, or cursor
// contract error (such as NO_ROWS, TOO_MANY_ROWS, CLOSED, INVALID_CONFIG, or
// SESSION_BUSY).
type ClientError struct {
	// Code is a stable machine-readable client error identifier.
	Code string

	// Message describes the client-side failure.
	Message string

	// Cause holds the underlying error, if any.
	Cause error
}

// Error implements the error interface.
func (e *ClientError) Error() string {
	if e == nil {
		return "<nil>"
	}
	if e.Cause != nil {
		return fmt.Sprintf("coordinatordb: %s: %v", e.Message, e.Cause)
	}
	return "coordinatordb: " + e.Message
}

// Unwrap returns the underlying cause, if any.
func (e *ClientError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// Subtype returns [ErrorSubtypeClient].
func (e *ClientError) Subtype() ErrorSubtype {
	return ErrorSubtypeClient
}

// Is implements [errors.Is] matching against another [*ClientError] with the
// same non-empty Code.
func (e *ClientError) Is(target error) bool {
	if e == nil || target == nil {
		return false
	}
	if other, ok := target.(*ClientError); ok {
		return e == other || (e.Code != "" && e.Code == other.Code)
	}
	return false
}

// Sentinel errors returned by the client and query helpers.
var (
	// ErrNoRows is returned by [One], [Scalar], [QueryResult.OneMap], and
	// [QueryResult.Scalar] when a query produces zero rows.
	ErrNoRows error = &ClientError{Code: "NO_ROWS", Message: "no rows in result set"}

	// ErrTooManyRows is returned by [One], [Scalar], [QueryResult.OneMap], and
	// [QueryResult.Scalar] when a query produces more than one row and
	// single-row strictness is expected.
	ErrTooManyRows error = &ClientError{Code: "TOO_MANY_ROWS", Message: "query returned more than one row"}

	// ErrClosed is returned when an operation is attempted on a closed [Client],
	// [QueryResult], [ExportResult], [Rows], [Batch], [Session], or [Tx].
	ErrClosed error = &ClientError{Code: "CLOSED", Message: "resource is closed"}

	// ErrInvalidConfig is returned when [Options], a DSN string, or an API
	// argument is malformed or unsupported.
	ErrInvalidConfig error = &ClientError{Code: "INVALID_CONFIG", Message: "invalid configuration"}

	// ErrSessionBusy is returned when a statement is issued on a stateful
	// [*Session] or [*Tx] while an earlier streaming [*QueryResult] or
	// [*ExportResult] on the same session has not been closed yet.
	ErrSessionBusy error = &ClientError{Code: "SESSION_BUSY", Message: "session has an open streaming query; close QueryResult before executing another statement"}
)

// ConnectionError represents a transport, DNS, TCP/TLS dial, socket timeout,
// or mid-stream I/O error communicating with CoordinatorDB.
type ConnectionError struct {
	// Endpoint is the CoordinatorDB base URL targeted when the failure occurred.
	Endpoint string

	// Op describes the failing operation (e.g. "ping", "execute", "insert", "close_session").
	Op string

	// Message describes the transport failure.
	Message string

	// DialFailed is true when TCP dialing or DNS resolution failed before any
	// request bytes were sent to the server (safe to fail over writes).
	DialFailed bool

	// TimedOut is true when the failure was caused by a timeout or deadline.
	TimedOut bool

	// Cause is the underlying transport or I/O error.
	Cause error
}

// Error implements the error interface.
func (e *ConnectionError) Error() string {
	if e == nil {
		return "<nil>"
	}
	if e.Message != "" && e.Cause != nil {
		return fmt.Sprintf("coordinatordb: %s: %v", e.Message, e.Cause)
	}
	if e.Message != "" {
		return "coordinatordb: " + e.Message
	}
	if e.Cause != nil {
		return "coordinatordb: connection error: " + e.Cause.Error()
	}
	return "coordinatordb: connection error"
}

// Unwrap returns the underlying transport or I/O error.
func (e *ConnectionError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// Subtype returns [ErrorSubtypeConnection].
func (e *ConnectionError) Subtype() ErrorSubtype {
	return ErrorSubtypeConnection
}

func newConnectionError(endpoint, op, msg string, cause error) *ConnectionError {
	dialFailed := false
	var opErr *net.OpError
	if errors.As(cause, &opErr) && opErr.Op == "dial" {
		dialFailed = true
	}
	var dnsErr *net.DNSError
	if errors.As(cause, &dnsErr) {
		dialFailed = true
	}

	timedOut := errors.Is(cause, context.DeadlineExceeded)
	if !timedOut {
		var netErr net.Error
		if errors.As(cause, &netErr) && netErr.Timeout() {
			timedOut = true
		}
	}

	return &ConnectionError{
		Endpoint:   endpoint,
		Op:         op,
		Message:    msg,
		DialFailed: dialFailed,
		TimedOut:   timedOut,
		Cause:      cause,
	}
}

// ErrorCode is a stable numeric CoordinatorDB engine error code as documented
// at https://coordinatordb.com/docs/operations/error-codes.
//
// The thousands digit identifies the error category:
//   - 1000–1999: SQL errors
//   - 2000–2999: Format and storage corruption errors
//   - 3000–3999: I/O and object storage errors
//   - 4000–4999: Constraint violations
//   - 5000–5999: Server, protocol, authentication, and Raft consensus errors
//   - 6000–6999: Resource limit, timeout, and cancellation errors
type ErrorCode int

// Complete registry of all 147 stable CoordinatorDB engine error codes.
const (
	// SQL Errors (1000–1999)
	ErrCodeSQLError                       ErrorCode = 1000
	ErrCodeSyntaxError                    ErrorCode = 1001
	ErrCodeUnknownTable                   ErrorCode = 1002
	ErrCodeUnknownColumn                  ErrorCode = 1003
	ErrCodeUnknownDatabase                ErrorCode = 1004
	ErrCodeUnknownIndex                   ErrorCode = 1005
	ErrCodeUnknownView                    ErrorCode = 1006
	ErrCodeUnknownFunction                ErrorCode = 1008
	ErrCodeObjectAlreadyExists            ErrorCode = 1010
	ErrCodeAmbiguousColumn                ErrorCode = 1011
	ErrCodeInvalidArgument                ErrorCode = 1012
	ErrCodeUnsupportedFeature             ErrorCode = 1013
	ErrCodeInvalidTransactionState        ErrorCode = 1014
	ErrCodeReadOnly                       ErrorCode = 1017
	ErrCodeTypeMismatch                   ErrorCode = 1018
	ErrCodeStringTooLong                  ErrorCode = 1021
	ErrCodeIncorrectData                  ErrorCode = 1025
	ErrCodeIncompleteInput                ErrorCode = 1026
	ErrCodeColumnCountMismatch            ErrorCode = 1027
	ErrCodeWrongArgumentCount             ErrorCode = 1028
	ErrCodeFunctionMisuse                 ErrorCode = 1029
	ErrCodeUnknownWindow                  ErrorCode = 1030
	ErrCodeCircularReference              ErrorCode = 1031
	ErrCodeSQLLimitExceeded               ErrorCode = 1032
	ErrCodeInvalidDefinition              ErrorCode = 1033
	ErrCodeDependentObjectsExist          ErrorCode = 1035
	ErrCodeDuplicateColumn                ErrorCode = 1036
	ErrCodeUnknownType                    ErrorCode = 1037
	ErrCodeInvalidTypeDefinition          ErrorCode = 1038
	ErrCodeDataTypeCannotBeUsedInTables   ErrorCode = 1039
	ErrCodeIllegalTypeOfArgument          ErrorCode = 1040
	ErrCodeNoCommonType                   ErrorCode = 1041
	ErrCodeCannotConvertType              ErrorCode = 1042
	ErrCodeCannotParseText                ErrorCode = 1043
	ErrCodeUnknownElementOfEnum           ErrorCode = 1044
	ErrCodeDecimalOverflow                ErrorCode = 1045
	ErrCodeTooLargeStringSize             ErrorCode = 1046
	ErrCodeIllegalDivision                ErrorCode = 1047
	ErrCodeUnknownTimezone                ErrorCode = 1048
	ErrCodeSizesOfArraysDontMatch         ErrorCode = 1049
	ErrCodeSuspiciousTypeForLowCard       ErrorCode = 1050
	ErrCodeIncorrectResultOfScalarSubq    ErrorCode = 1051
	ErrCodeCannotParseNumber              ErrorCode = 1052
	ErrCodeCannotParseBool                ErrorCode = 1053
	ErrCodeCannotParseDate                ErrorCode = 1054
	ErrCodeCannotParseDateTime            ErrorCode = 1055
	ErrCodeCannotParseUUID                ErrorCode = 1056
	ErrCodeCannotParseIPv4                ErrorCode = 1057
	ErrCodeCannotParseIPv6                ErrorCode = 1058
	ErrCodeCannotReadArrayFromText        ErrorCode = 1059
	ErrCodeCannotReadMapFromText          ErrorCode = 1060
	ErrCodeCannotParseInputAssertFailed   ErrorCode = 1061
	ErrCodeCannotParseQuotedString        ErrorCode = 1062
	ErrCodeUnexpectedDataAfterParsedValue ErrorCode = 1063
	ErrCodeArgumentOutOfBound             ErrorCode = 1064
	ErrCodeAttemptToReadAfterEOF          ErrorCode = 1065
	ErrCodeUnsupportedCollationLocale     ErrorCode = 1066
	ErrCodeBadCollation                   ErrorCode = 1067
	ErrCodeExpectedAllOrDistinct          ErrorCode = 1068
	ErrCodeTooDeepRecursion               ErrorCode = 1069
	ErrCodeInvalidLimitExpression         ErrorCode = 1070
	ErrCodeUnknownStorage                 ErrorCode = 1071
	ErrCodeUnknownIndexType               ErrorCode = 1072
	ErrCodeUnknownSetting                 ErrorCode = 1073
	ErrCodeInvalidSettingValue            ErrorCode = 1074
	ErrCodeInvalidEngineArguments         ErrorCode = 1075
	ErrCodeTextIndexNotSupported          ErrorCode = 1078
	ErrCodeUpdateDeleteNotSupported       ErrorCode = 1079
	ErrCodeSortingKeyNotSupported         ErrorCode = 1085
	ErrCodeColumnTypeNotSupported         ErrorCode = 1086
	ErrCodeSortingKeyNotStoredColumn      ErrorCode = 1088
	ErrCodeDuplicateSortingKeyColumn      ErrorCode = 1089
	ErrCodePrimaryKeyNotPrefixOfSortKey   ErrorCode = 1090
	ErrCodeTooManyParts                   ErrorCode = 1091
	ErrCodeAlterSettingsNotSupported      ErrorCode = 1092
	ErrCodeReadOnlySetting                ErrorCode = 1093
	ErrCodeSettingConstraintViolation     ErrorCode = 1094
	ErrCodeMergesStopped                  ErrorCode = 1095
	ErrCodeAlterOfColumnIsForbidden       ErrorCode = 1096
	ErrCodeCannotUpdateColumn             ErrorCode = 1097
	ErrCodeUnfinished                     ErrorCode = 1098
	ErrCodeMultipleAssignmentsToColumn    ErrorCode = 1099
	ErrCodeNotFoundColumnInBlock          ErrorCode = 1100
	ErrCodeNotAnAggregate                 ErrorCode = 1101
	ErrCodeFunctionThrowIfNonZero         ErrorCode = 1102
	ErrCodeTooLargeArraySize              ErrorCode = 1103
	ErrCodeCannotExtractTableStructure    ErrorCode = 1104
	ErrCodeClusterDoesntExist             ErrorCode = 1105
	ErrCodeAccessDenied                   ErrorCode = 1106
	ErrCodeUnknownDictionary              ErrorCode = 1107
	ErrCodeConcurrentDDL                  ErrorCode = 1108
	ErrCodeUnknownProjection              ErrorCode = 1109
	ErrCodeTransactionConflict            ErrorCode = 1110
	ErrCodeUnknownSavepoint               ErrorCode = 1111
	ErrCodeUnknownQueryParameter          ErrorCode = 1112
	ErrCodeInvalidParameterCount          ErrorCode = 1113
	ErrCodePreparedStatementAlreadyExists ErrorCode = 1114
	ErrCodeUnknownPreparedStatement       ErrorCode = 1115
	ErrCodeGeneratedAlwaysColumn          ErrorCode = 1116
	ErrCodeSequenceExhausted              ErrorCode = 1117
	ErrCodeTooManyGroupingSets            ErrorCode = 1118
	ErrCodeConflictTargetRequired         ErrorCode = 1119
	ErrCodeMaterializedViewCycle          ErrorCode = 1120
	ErrCodeTriggerRecursionLimit          ErrorCode = 1121
	ErrCodeProcedureRecursionLimit        ErrorCode = 1122
	ErrCodeProcedureException             ErrorCode = 1123
	ErrCodeNoDataFound                    ErrorCode = 1124
	ErrCodeTooManyRows                    ErrorCode = 1125
	ErrCodeTooManyPartitions              ErrorCode = 1126
	ErrCodePartitioningNotSupported       ErrorCode = 1127
	ErrCodeUnknownPartition               ErrorCode = 1128
	ErrCodeUnknownNode                    ErrorCode = 1129
	ErrCodeNodeAlreadyExists              ErrorCode = 1130

	// Format & Storage Corruption Errors (2000–2999)
	ErrCodeFormatError            ErrorCode = 2000
	ErrCodeChecksumDoesntMatch    ErrorCode = 2001
	ErrCodeCannotDecompress       ErrorCode = 2002
	ErrCodeTooManyUnexpectedParts ErrorCode = 2003

	// I/O Errors (3000–3999)
	ErrCodeIOError                  ErrorCode = 3000
	ErrCodeDatabaseInUse            ErrorCode = 3002
	ErrCodeObjectStorageError       ErrorCode = 3003
	ErrCodeObjectStorageReadOnly    ErrorCode = 3004
	ErrCodeUnknownStorageConnection ErrorCode = 3005

	// Constraint Violations (4000–4999)
	ErrCodeConstraintViolation ErrorCode = 4000
	ErrCodeCheckViolation      ErrorCode = 4004
	ErrCodeUniqueViolation     ErrorCode = 4005
	ErrCodeForeignKeyViolation ErrorCode = 4006

	// Server, Protocol, Auth & Consensus Errors (5000–5999)
	ErrCodeUnknownError            ErrorCode = 5000
	ErrCodeProtocolError           ErrorCode = 5001
	ErrCodeConfigurationError      ErrorCode = 5002
	ErrCodeResponseTooLarge        ErrorCode = 5003
	ErrCodeInternalError           ErrorCode = 5004
	ErrCodeRequestTooLarge         ErrorCode = 5006
	ErrCodeAuthenticationRequired  ErrorCode = 5007
	ErrCodeAuthenticationFailed    ErrorCode = 5008
	ErrCodeNoMetastoreQuorum       ErrorCode = 5009
	ErrCodeNotMetastoreLeader      ErrorCode = 5010
	ErrCodeShardFailoverInProgress ErrorCode = 5011
	ErrCodeDistributedTxOutcomeUnk ErrorCode = 5012

	// Resource Limit Errors (6000–6999)
	ErrCodeQueryMemoryLimitExceeded  ErrorCode = 6001
	ErrCodeServerMemoryLimitExceeded ErrorCode = 6002
	ErrCodeTooManyQueries            ErrorCode = 6003
	ErrCodeTooManyConnections        ErrorCode = 6004
	ErrCodeTimeoutExceeded           ErrorCode = 6005
	ErrCodeTooManyRetriesFetchParts  ErrorCode = 6006
	ErrCodeQueryWasCancelled         ErrorCode = 6007
	ErrCodeAsyncInsertQueueFull      ErrorCode = 6008
	ErrCodeAsyncInsertTimeout        ErrorCode = 6009
)

// ServerError represents a structured error returned by a CoordinatorDB server.
//
// Typed server error wrappers ([AuthenticationError], [PermissionError],
// [TransactionConflictError], [ConstraintViolationError], [RateLimitError],
// [ClusterFailoverError], and [SQLError]) embed and unwrap to [*ServerError]
// (aliased as [*Error]), so both typed [errors.As] checks and [errors.Is]
// checks against [ErrorCode] constants work seamlessly:
//
//	var rlErr *coordinatordb.RateLimitError
//	if errors.As(err, &rlErr) {
//		// handle rate limit / backpressure
//	}
//	if errors.Is(err, coordinatordb.ErrCodeTooManyParts) {
//		// match specific engine error code
//	}
type ServerError struct {
	// Code is the stable CoordinatorDB numeric error code (0 if not parsed).
	Code ErrorCode

	// Name is the symbolic uppercase CoordinatorDB error name (e.g. "UNKNOWN_TABLE").
	Name string

	// Message is the human-readable error message from the server.
	Message string

	// Raw is the full unparsed server response body.
	Raw string

	// HTTPStatus is the HTTP response status code (0 for non-HTTP transports).
	HTTPStatus int

	// InTransaction reports the server's X-CoordinatorDB-In-Transaction header
	// value on stateful HTTP session responses (nil for stateless requests).
	InTransaction *bool

	// RetryAfter is the server-advised retry delay parsed from the HTTP
	// Retry-After response header (supporting both delta-seconds and RFC 9110
	// HTTP-date formats). Zero when absent or when the server advised immediate retry.
	RetryAfter time.Duration

	retryAfterSet bool
	queryID       string
}

// Error is an alias for [ServerError]. Both [*Error] and [*ServerError] refer
// to the same underlying type and can be used interchangeably with [errors.As].
type Error = ServerError

// AuthenticationError is returned for authentication failures
// ([ErrCodeAuthenticationRequired] 5007, [ErrCodeAuthenticationFailed] 5008, or HTTP 401).
type AuthenticationError struct{ *ServerError }

// Unwrap returns the underlying [*ServerError] (aka [*Error]).
func (e *AuthenticationError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.ServerError
}

// PermissionError is returned for authorization and read-only violations
// ([ErrCodeReadOnly] 1017, [ErrCodeAccessDenied] 1106, or HTTP 403).
type PermissionError struct{ *ServerError }

// Unwrap returns the underlying [*ServerError] (aka [*Error]).
func (e *PermissionError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.ServerError
}

// TransactionConflictError is returned for MVCC snapshot write conflicts
// ([ErrCodeTransactionConflict] 1110 or HTTP 409). Retry the entire transaction
// from BEGIN (or configure [WithTxRetries]).
type TransactionConflictError struct{ *ServerError }

// Unwrap returns the underlying [*ServerError] (aka [*Error]).
func (e *TransactionConflictError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.ServerError
}

// ConstraintViolationError is returned for integrity constraint violations
// (codes 4000–4999, including UNIQUE, CHECK, and FOREIGN KEY violations).
type ConstraintViolationError struct{ *ServerError }

// Unwrap returns the underlying [*ServerError] (aka [*Error]).
func (e *ConstraintViolationError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.ServerError
}

// RateLimitError is returned for backpressure, resource limits, and timeouts
// ([ErrCodeTooManyParts] 1091, codes 6000–6999, or HTTP 503/504).
//
// Inspect [ServerError.RetryAfter] (parsed via [ParseRetryAfter]) to honor
// server-advised backoff delays:
//
//	var rlErr *coordinatordb.RateLimitError
//	if errors.As(err, &rlErr) && rlErr.RetryAfter > 0 {
//		// wait rlErr.RetryAfter before retrying
//	}
type RateLimitError struct{ *ServerError }

// Unwrap returns the underlying [*ServerError] (aka [*Error]).
func (e *RateLimitError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.ServerError
}

// ClusterFailoverError is returned during metastore elections or shard failover
// ([ErrCodeNoMetastoreQuorum] 5009, [ErrCodeNotMetastoreLeader] 5010,
// [ErrCodeShardFailoverInProgress] 5011).
type ClusterFailoverError struct{ *ServerError }

// Unwrap returns the underlying [*ServerError] (aka [*Error]).
func (e *ClusterFailoverError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.ServerError
}

// SQLError is returned for SQL syntax, schema, type, or execution errors
// (remaining codes in 1000–1999).
type SQLError struct{ *ServerError }

// Unwrap returns the underlying [*ServerError] (aka [*Error]).
func (e *SQLError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.ServerError
}

// ErrorCategory identifies the broad class of a CoordinatorDB [ErrorCode]
// based on its thousands digit (matching database/crates/coordinator-types/src/error_code.rs).
type ErrorCategory string

const (
	ErrorCategoryUnknown       ErrorCategory = "unknown"
	ErrorCategorySQL           ErrorCategory = "sql"
	ErrorCategoryFormat        ErrorCategory = "format"
	ErrorCategoryIO            ErrorCategory = "io"
	ErrorCategoryConstraint    ErrorCategory = "constraint"
	ErrorCategoryServer        ErrorCategory = "server"
	ErrorCategoryResourceLimit ErrorCategory = "resource_limit"
)

// Category returns the [ErrorCategory] for this [ErrorCode].
func (c ErrorCode) Category() ErrorCategory {
	switch int(c) / 1000 {
	case 1:
		return ErrorCategorySQL
	case 2:
		return ErrorCategoryFormat
	case 3:
		return ErrorCategoryIO
	case 4:
		return ErrorCategoryConstraint
	case 5:
		return ErrorCategoryServer
	case 6:
		return ErrorCategoryResourceLimit
	default:
		return ErrorCategoryUnknown
	}
}

// Name returns the symbolic uppercase CoordinatorDB error name (e.g. "UNKNOWN_TABLE"),
// or "" if the code is not in the known registry.
func (c ErrorCode) Name() string {
	return errorCodeNames[c]
}

// Error implements the error interface.
func (e *ServerError) Error() string {
	if e == nil {
		return "<nil>"
	}
	if e.Code != 0 && e.Name != "" {
		return fmt.Sprintf("coordinatordb: [%d %s] %s", e.Code, e.Name, e.Message)
	}
	if e.HTTPStatus != 0 {
		if e.Message != "" {
			return fmt.Sprintf("coordinatordb: HTTP %d: %s", e.HTTPStatus, e.Message)
		}
		return fmt.Sprintf("coordinatordb: HTTP %d", e.HTTPStatus)
	}
	if e.Message != "" {
		return "coordinatordb: " + e.Message
	}
	return "coordinatordb: unknown error"
}

// Subtype classifies this server error into its canonical [ErrorSubtype] using
// the strict precedence rules in spec/CLIENT_CONTRACT.md Section 9.5.
func (e *ServerError) Subtype() ErrorSubtype {
	if e == nil {
		return ErrorSubtypeCoordinator
	}
	return ClassifyErrorSubtype(e.Code, e.HTTPStatus)
}

// ClassifyErrorSubtype deterministically classifies a CoordinatorDB server error
// code and HTTP status code into an [ErrorSubtype] according to Section 9.5.
func ClassifyErrorSubtype(code ErrorCode, httpStatus int) ErrorSubtype {
	// 1. authentication
	if code == ErrCodeAuthenticationRequired || code == ErrCodeAuthenticationFailed || httpStatus == 401 {
		return ErrorSubtypeAuthentication
	}
	// 2. permission
	if code == ErrCodeReadOnly || code == ErrCodeAccessDenied || httpStatus == 403 {
		return ErrorSubtypePermission
	}
	// 3. transaction_conflict
	if code == ErrCodeTransactionConflict || httpStatus == 409 {
		return ErrorSubtypeTransactionConflict
	}
	// 4. constraint_violation
	if code >= 4000 && code <= 4999 {
		return ErrorSubtypeConstraintViolation
	}
	// 5. rate_limit
	if code == ErrCodeTooManyParts || (code >= 6000 && code <= 6999) || httpStatus == 503 || httpStatus == 504 {
		return ErrorSubtypeRateLimit
	}
	// 6. cluster_failover
	if code == ErrCodeNoMetastoreQuorum || code == ErrCodeNotMetastoreLeader || code == ErrCodeShardFailoverInProgress {
		return ErrorSubtypeClusterFailover
	}
	// 7. sql
	if code >= 1000 && code <= 1999 {
		return ErrorSubtypeSQL
	}
	// 8. coordinator (default server error)
	return ErrorSubtypeCoordinator
}

// Error implements the error interface so [ErrorCode] constants can be matched
// directly with [errors.Is]:
//
//	if errors.Is(err, coordinatordb.ErrCodeUnknownTable) { ... }
func (c ErrorCode) Error() string {
	if name := c.Name(); name != "" {
		return fmt.Sprintf("coordinatordb: [%d %s]", int(c), name)
	}
	return fmt.Sprintf("coordinatordb: error code %d", int(c))
}

// Is implements [errors.Is] matching against an [ErrorCode] or another
// [*ServerError] with the same non-zero code.
func (e *ServerError) Is(target error) bool {
	if e == nil || target == nil {
		return false
	}
	if code, ok := target.(ErrorCode); ok {
		return e.Code == code
	}
	if other, ok := target.(*ServerError); ok {
		return e.Code != 0 && e.Code == other.Code
	}
	return false
}

// HasCode reports whether this error has the given [ErrorCode].
func (e *ServerError) HasCode(code ErrorCode) bool {
	return e != nil && e.Code == code
}

// IsRetryable reports whether the error is transient and typically safe to retry
// (for example, MVCC transaction conflicts, rate limits, leader elections, or timeouts).
func (e *ServerError) IsRetryable() bool {
	if e == nil {
		return false
	}
	if e.Code != 0 {
		switch e.Code {
		case ErrCodeTransactionConflict,
			ErrCodeConcurrentDDL,
			ErrCodeTooManyParts,
			ErrCodeTooManyQueries,
			ErrCodeTooManyConnections,
			ErrCodeTimeoutExceeded,
			ErrCodeNoMetastoreQuorum,
			ErrCodeNotMetastoreLeader,
			ErrCodeShardFailoverInProgress:
			return true
		default:
			return false
		}
	}
	return e.HTTPStatus == 503 || e.HTTPStatus == 504 || e.HTTPStatus == 409
}

// IsErrorCode reports whether err (or any error in its chain) is a CoordinatorDB
// [*ServerError] with the given [ErrorCode].
func IsErrorCode(err error, code ErrorCode) bool {
	var cdbErr *ServerError
	return errors.As(err, &cdbErr) && cdbErr.Code == code
}

// ErrorSubtypeOf returns the canonical [ErrorSubtype] for err, or "" if err is nil.
func ErrorSubtypeOf(err error) ErrorSubtype {
	if err == nil {
		return ""
	}
	var srvErr *ServerError
	if errors.As(err, &srvErr) {
		return srvErr.Subtype()
	}
	var connErr *ConnectionError
	if errors.As(err, &connErr) {
		return ErrorSubtypeConnection
	}
	var cliErr *ClientError
	if errors.As(err, &cliErr) {
		return ErrorSubtypeClient
	}
	return ErrorSubtypeCoordinator
}

// IsAuthenticationError reports whether err is an [*AuthenticationError].
func IsAuthenticationError(err error) bool {
	var target *AuthenticationError
	return errors.As(err, &target)
}

// IsPermissionError reports whether err is a [*PermissionError].
func IsPermissionError(err error) bool {
	var target *PermissionError
	return errors.As(err, &target)
}

// IsTransactionConflictError reports whether err is a [*TransactionConflictError].
func IsTransactionConflictError(err error) bool {
	var target *TransactionConflictError
	return errors.As(err, &target)
}

// IsConstraintViolationError reports whether err is a [*ConstraintViolationError].
func IsConstraintViolationError(err error) bool {
	var target *ConstraintViolationError
	return errors.As(err, &target)
}

// IsRateLimitError reports whether err is a [*RateLimitError].
func IsRateLimitError(err error) bool {
	var target *RateLimitError
	return errors.As(err, &target)
}

// IsClusterFailoverError reports whether err is a [*ClusterFailoverError].
func IsClusterFailoverError(err error) bool {
	var target *ClusterFailoverError
	return errors.As(err, &target)
}

// IsSQLError reports whether err is a [*SQLError].
func IsSQLError(err error) bool {
	var target *SQLError
	return errors.As(err, &target)
}

// IsConnectionError reports whether err is a [*ConnectionError].
func IsConnectionError(err error) bool {
	var target *ConnectionError
	return errors.As(err, &target)
}

// IsClientError reports whether err is a [*ClientError].
func IsClientError(err error) bool {
	var target *ClientError
	return errors.As(err, &target)
}

var engineErrorPattern = regexp.MustCompile(`(?s)CoordinatorDB::Exception\s+\[code=(\d+)\s+name=([A-Z0-9_]+)\]:\s*(.*)`)

// ParseServerError parses a CoordinatorDB HTTP error response into the exact
// typed server error matching spec/CLIENT_CONTRACT.md Section 9.5 and
// spec/conformance.json::error_subtypes.
//
// The returned error always supports [errors.As] into both its specific subtype
// (e.g. [*AuthenticationError], [*PermissionError], [*TransactionConflictError],
// [*ConstraintViolationError], [*RateLimitError], [*ClusterFailoverError],
// [*SQLError]) and the base [*Error] / [*ServerError], as well as [errors.Is]
// matching against [ErrorCode] constants.
func ParseServerError(statusCode int, body string) error {
	base := parseBaseServerError(statusCode, body)
	return wrapTypedServerError(base)
}

func parseBaseServerError(statusCode int, body string) *ServerError {
	trimmed := strings.TrimSpace(body)
	err := &ServerError{
		HTTPStatus: statusCode,
		Raw:        trimmed,
		Message:    trimmed,
	}
	if matches := engineErrorPattern.FindStringSubmatch(trimmed); len(matches) == 4 {
		if code, convErr := strconv.Atoi(matches[1]); convErr == nil {
			err.Code = ErrorCode(code)
		}
		err.Name = matches[2]
		err.Message = strings.TrimSpace(matches[3])
	}
	if err.Message == "" {
		err.Message = fmt.Sprintf("HTTP status %d", statusCode)
	}
	return err
}

func wrapTypedServerError(base *ServerError) error {
	if base == nil {
		return nil
	}
	switch base.Subtype() {
	case ErrorSubtypeAuthentication:
		return &AuthenticationError{ServerError: base}
	case ErrorSubtypePermission:
		return &PermissionError{ServerError: base}
	case ErrorSubtypeTransactionConflict:
		return &TransactionConflictError{ServerError: base}
	case ErrorSubtypeConstraintViolation:
		return &ConstraintViolationError{ServerError: base}
	case ErrorSubtypeRateLimit:
		return &RateLimitError{ServerError: base}
	case ErrorSubtypeClusterFailover:
		return &ClusterFailoverError{ServerError: base}
	case ErrorSubtypeSQL:
		return &SQLError{ServerError: base}
	default:
		return base
	}
}

func newReadOnlyError(msg string) error {
	return wrapTypedServerError(&ServerError{
		Code:       ErrCodeReadOnly,
		Name:       "READ_ONLY",
		Message:    msg,
		HTTPStatus: 403,
	})
}

func setErrorInTransaction(err error, inTx *bool) {
	if err == nil || inTx == nil {
		return
	}
	var srvErr *ServerError
	if errors.As(err, &srvErr) {
		srvErr.InTransaction = inTx
	}
}

func setErrorQueryID(err error, qid string) {
	if err == nil || qid == "" {
		return
	}
	var srvErr *ServerError
	if errors.As(err, &srvErr) {
		srvErr.queryID = qid
	}
}

func setErrorRetryAfter(err error, d time.Duration) {
	if err == nil {
		return
	}
	var srvErr *ServerError
	if errors.As(err, &srvErr) {
		if d < 0 {
			d = 0
		}
		srvErr.RetryAfter = d
		srvErr.retryAfterSet = true
	}
}

func extractErrorRetryAfter(err error) (time.Duration, bool) {
	var srvErr *ServerError
	if errors.As(err, &srvErr) {
		if srvErr.retryAfterSet {
			return srvErr.RetryAfter, true
		}
		if srvErr.RetryAfter > 0 {
			return srvErr.RetryAfter, true
		}
	}
	return 0, false
}

// ParseRetryAfter parses an HTTP Retry-After header value per RFC 9110 Section
// 10.2.3, supporting both non-negative integer delta-seconds (e.g. "5" -> 5s,
// "0" -> 0s) and HTTP-date timestamps via [http.ParseTime] (e.g. IMF-fixdate
// "Wed, 21 Oct 2026 07:28:00 GMT" -> max(0, target - now)).
//
// Returns (0, false) for empty, negative, or unparseable header values.
func ParseRetryAfter(header string, now time.Time) (time.Duration, bool) {
	trimmed := strings.TrimSpace(header)
	if trimmed == "" {
		return 0, false
	}
	allDigits := true
	for i := 0; i < len(trimmed); i++ {
		if trimmed[i] < '0' || trimmed[i] > '9' {
			allDigits = false
			break
		}
	}
	if allDigits {
		secs, err := strconv.ParseInt(trimmed, 10, 64)
		if err != nil {
			if errors.Is(err, strconv.ErrRange) {
				return time.Duration(math.MaxInt64), true
			}
			return 0, false
		}
		const maxSecs = math.MaxInt64 / int64(time.Second)
		if secs >= maxSecs {
			return time.Duration(math.MaxInt64), true
		}
		return time.Duration(secs) * time.Second, true
	}

	target, err := http.ParseTime(trimmed)
	if err != nil {
		return 0, false
	}
	if now.IsZero() {
		now = time.Now()
	}
	delta := target.Sub(now)
	if delta < 0 {
		delta = 0
	}
	return delta, true
}

var errorCodeNames = map[ErrorCode]string{
	1000: "SQL_ERROR",
	1001: "SYNTAX_ERROR",
	1002: "UNKNOWN_TABLE",
	1003: "UNKNOWN_COLUMN",
	1004: "UNKNOWN_DATABASE",
	1005: "UNKNOWN_INDEX",
	1006: "UNKNOWN_VIEW",
	1008: "UNKNOWN_FUNCTION",
	1010: "OBJECT_ALREADY_EXISTS",
	1011: "AMBIGUOUS_COLUMN",
	1012: "INVALID_ARGUMENT",
	1013: "UNSUPPORTED_FEATURE",
	1014: "INVALID_TRANSACTION_STATE",
	1017: "READ_ONLY",
	1018: "TYPE_MISMATCH",
	1021: "STRING_TOO_LONG",
	1025: "INCORRECT_DATA",
	1026: "INCOMPLETE_INPUT",
	1027: "COLUMN_COUNT_MISMATCH",
	1028: "WRONG_ARGUMENT_COUNT",
	1029: "FUNCTION_MISUSE",
	1030: "UNKNOWN_WINDOW",
	1031: "CIRCULAR_REFERENCE",
	1032: "SQL_LIMIT_EXCEEDED",
	1033: "INVALID_DEFINITION",
	1035: "DEPENDENT_OBJECTS_EXIST",
	1036: "DUPLICATE_COLUMN",
	1037: "UNKNOWN_TYPE",
	1038: "INVALID_TYPE_DEFINITION",
	1039: "DATA_TYPE_CANNOT_BE_USED_IN_TABLES",
	1040: "ILLEGAL_TYPE_OF_ARGUMENT",
	1041: "NO_COMMON_TYPE",
	1042: "CANNOT_CONVERT_TYPE",
	1043: "CANNOT_PARSE_TEXT",
	1044: "UNKNOWN_ELEMENT_OF_ENUM",
	1045: "DECIMAL_OVERFLOW",
	1046: "TOO_LARGE_STRING_SIZE",
	1047: "ILLEGAL_DIVISION",
	1048: "UNKNOWN_TIMEZONE",
	1049: "SIZES_OF_ARRAYS_DONT_MATCH",
	1050: "SUSPICIOUS_TYPE_FOR_LOW_CARDINALITY",
	1051: "INCORRECT_RESULT_OF_SCALAR_SUBQUERY",
	1052: "CANNOT_PARSE_NUMBER",
	1053: "CANNOT_PARSE_BOOL",
	1054: "CANNOT_PARSE_DATE",
	1055: "CANNOT_PARSE_DATETIME",
	1056: "CANNOT_PARSE_UUID",
	1057: "CANNOT_PARSE_IPV4",
	1058: "CANNOT_PARSE_IPV6",
	1059: "CANNOT_READ_ARRAY_FROM_TEXT",
	1060: "CANNOT_READ_MAP_FROM_TEXT",
	1061: "CANNOT_PARSE_INPUT_ASSERTION_FAILED",
	1062: "CANNOT_PARSE_QUOTED_STRING",
	1063: "UNEXPECTED_DATA_AFTER_PARSED_VALUE",
	1064: "ARGUMENT_OUT_OF_BOUND",
	1065: "ATTEMPT_TO_READ_AFTER_EOF",
	1066: "UNSUPPORTED_COLLATION_LOCALE",
	1067: "BAD_COLLATION",
	1068: "EXPECTED_ALL_OR_DISTINCT",
	1069: "TOO_DEEP_RECURSION",
	1070: "INVALID_LIMIT_EXPRESSION",
	1071: "UNKNOWN_STORAGE",
	1072: "UNKNOWN_INDEX_TYPE",
	1073: "UNKNOWN_SETTING",
	1074: "INVALID_SETTING_VALUE",
	1075: "INVALID_ENGINE_ARGUMENTS",
	1078: "TEXT_INDEX_NOT_SUPPORTED_BY_ENGINE",
	1079: "UPDATE_DELETE_NOT_SUPPORTED_BY_ENGINE",
	1085: "SORTING_KEY_NOT_SUPPORTED_BY_ENGINE",
	1086: "COLUMN_TYPE_NOT_SUPPORTED_BY_ENGINE",
	1088: "SORTING_KEY_ELEMENT_NOT_A_STORED_COLUMN",
	1089: "DUPLICATE_SORTING_KEY_COLUMN",
	1090: "PRIMARY_KEY_NOT_PREFIX_OF_SORTING_KEY",
	1091: "TOO_MANY_PARTS",
	1092: "ALTER_SETTINGS_NOT_SUPPORTED_BY_ENGINE",
	1093: "READONLY_SETTING",
	1094: "SETTING_CONSTRAINT_VIOLATION",
	1095: "MERGES_STOPPED",
	1096: "ALTER_OF_COLUMN_IS_FORBIDDEN",
	1097: "CANNOT_UPDATE_COLUMN",
	1098: "UNFINISHED",
	1099: "MULTIPLE_ASSIGNMENTS_TO_COLUMN",
	1100: "NOT_FOUND_COLUMN_IN_BLOCK",
	1101: "NOT_AN_AGGREGATE",
	1102: "FUNCTION_THROW_IF_VALUE_IS_NON_ZERO",
	1103: "TOO_LARGE_ARRAY_SIZE",
	1104: "CANNOT_EXTRACT_TABLE_STRUCTURE",
	1105: "CLUSTER_DOESNT_EXIST",
	1106: "ACCESS_DENIED",
	1107: "UNKNOWN_DICTIONARY",
	1108: "CONCURRENT_DDL",
	1109: "UNKNOWN_PROJECTION",
	1110: "TRANSACTION_CONFLICT",
	1111: "UNKNOWN_SAVEPOINT",
	1112: "UNKNOWN_QUERY_PARAMETER",
	1113: "INVALID_PARAMETER_COUNT",
	1114: "PREPARED_STATEMENT_ALREADY_EXISTS",
	1115: "UNKNOWN_PREPARED_STATEMENT",
	1116: "GENERATED_ALWAYS_COLUMN",
	1117: "SEQUENCE_EXHAUSTED",
	1118: "TOO_MANY_GROUPING_SETS",
	1119: "CONFLICT_TARGET_REQUIRED",
	1120: "MATERIALIZED_VIEW_CYCLE",
	1121: "TRIGGER_RECURSION_LIMIT",
	1122: "PROCEDURE_RECURSION_LIMIT",
	1123: "PROCEDURE_EXCEPTION",
	1124: "NO_DATA_FOUND",
	1125: "TOO_MANY_ROWS",
	1126: "TOO_MANY_PARTITIONS",
	1127: "PARTITIONING_NOT_SUPPORTED_BY_ENGINE",
	1128: "UNKNOWN_PARTITION",
	1129: "UNKNOWN_NODE",
	1130: "NODE_ALREADY_EXISTS",
	2000: "FORMAT_ERROR",
	2001: "CHECKSUM_DOESNT_MATCH",
	2002: "CANNOT_DECOMPRESS",
	2003: "TOO_MANY_UNEXPECTED_DATA_PARTS",
	3000: "IO_ERROR",
	3002: "DATABASE_IN_USE",
	3003: "OBJECT_STORAGE_ERROR",
	3004: "OBJECT_STORAGE_READ_ONLY",
	3005: "UNKNOWN_STORAGE_CONNECTION",
	4000: "CONSTRAINT_VIOLATION",
	4004: "CHECK_VIOLATION",
	4005: "UNIQUE_VIOLATION",
	4006: "FOREIGN_KEY_VIOLATION",
	5000: "UNKNOWN_ERROR",
	5001: "PROTOCOL_ERROR",
	5002: "CONFIGURATION_ERROR",
	5003: "RESPONSE_TOO_LARGE",
	5004: "INTERNAL_ERROR",
	5006: "REQUEST_TOO_LARGE",
	5007: "AUTHENTICATION_REQUIRED",
	5008: "AUTHENTICATION_FAILED",
	5009: "NO_METASTORE_QUORUM",
	5010: "NOT_METASTORE_LEADER",
	5011: "SHARD_FAILOVER_IN_PROGRESS",
	5012: "DISTRIBUTED_TX_OUTCOME_UNKNOWN",
	6001: "QUERY_MEMORY_LIMIT_EXCEEDED",
	6002: "SERVER_MEMORY_LIMIT_EXCEEDED",
	6003: "TOO_MANY_QUERIES",
	6004: "TOO_MANY_CONNECTIONS",
	6005: "TIMEOUT_EXCEEDED",
	6006: "TOO_MANY_RETRIES_TO_FETCH_PARTS",
	6007: "QUERY_WAS_CANCELLED",
	6008: "ASYNC_INSERT_QUEUE_FULL",
	6009: "ASYNC_INSERT_TIMEOUT",
}
