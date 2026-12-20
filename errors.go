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

	// ErrSessionBusy is returned when a statement is issued on a stateful
	// [*Session] or [*Tx] while an earlier streaming [*Rows] cursor on the same
	// session has not been closed yet.
	ErrSessionBusy = errors.New("coordinatordb: session has an open streaming query; close Rows before executing another statement")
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

	// InTransaction reports the server's X-CoordinatorDB-In-Transaction header
	// value on stateful HTTP session responses (nil for stateless requests).
	InTransaction *bool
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
	if name := c.Name(); name != "" {
		return fmt.Sprintf("coordinatordb: [%d %s]", int(c), name)
	}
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
}
