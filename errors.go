package coordinatordb

import (
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

// Sentinel errors returned by the client and query helpers.
var (
	// ErrNoRows is returned by [QueryOne] and [CollectOneRow] when a query
	// produces zero rows.
	ErrNoRows = errors.New("coordinatordb: no rows in result set")

	// ErrTooManyRows is returned by [QueryOne] and [CollectOneRow] when a query
	// produces more than one row and single-row strictness is expected.
	ErrTooManyRows = errors.New("coordinatordb: query returned more than one row")

	// ErrClosed is returned when an operation is attempted on a closed [Client],
	// [Rows], [Batch], or [Tx].
	ErrClosed = errors.New("coordinatordb: resource is closed")

	// ErrInvalidConfig is returned when [Options] or a DSN string is malformed.
	ErrInvalidConfig = errors.New("coordinatordb: invalid configuration")
)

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

// Complete registry of stable CoordinatorDB engine error codes.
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
)

// Error represents a structured error returned by a CoordinatorDB server.
//
// Use [errors.As] or [IsErrorCode] to inspect engine error codes reliably:
//
//	var cdbErr *coordinatordb.Error
//	if errors.As(err, &cdbErr) && cdbErr.Is(coordinatordb.ErrCodeTooManyParts) {
//		// back off and batch larger writes
//	}
type Error struct {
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
}

// Error implements the error interface.
func (e *Error) Error() string {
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

// Error implements the error interface so [ErrorCode] constants can be matched
// directly with [errors.Is]:
//
//	if errors.Is(err, coordinatordb.ErrCodeUnknownTable) { ... }
func (c ErrorCode) Error() string {
	return fmt.Sprintf("coordinatordb: error code %d", int(c))
}

// Is implements [errors.Is] matching against an [ErrorCode] or another [*Error]
// with the same non-zero code.
func (e *Error) Is(target error) bool {
	if e == nil || target == nil {
		return false
	}
	if code, ok := target.(ErrorCode); ok {
		return e.Code == code
	}
	if other, ok := target.(*Error); ok {
		return e.Code != 0 && e.Code == other.Code
	}
	return false
}

// HasCode reports whether this error has the given [ErrorCode].
func (e *Error) HasCode(code ErrorCode) bool {
	return e != nil && e.Code == code
}

// IsRetryable reports whether the error is transient and typically safe to retry
// (for example, MVCC transaction conflicts, rate limits, leader elections, or timeouts).
func (e *Error) IsRetryable() bool {
	if e == nil {
		return false
	}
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
	}
	return e.HTTPStatus == 503 || e.HTTPStatus == 504 || e.HTTPStatus == 409
}

// IsErrorCode reports whether err (or any error in its chain) is a CoordinatorDB
// [*Error] with the given [ErrorCode].
func IsErrorCode(err error, code ErrorCode) bool {
	var cdbErr *Error
	return errors.As(err, &cdbErr) && cdbErr.Code == code
}

var engineErrorPattern = regexp.MustCompile(`(?s)CoordinatorDB::Exception\s+\[code=(\d+)\s+name=([A-Z0-9_]+)\]:\s*(.*)`)

// parseServerError parses a CoordinatorDB HTTP error response into a structured *Error.
func parseServerError(statusCode int, body string) *Error {
	trimmed := strings.TrimSpace(body)
	err := &Error{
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
