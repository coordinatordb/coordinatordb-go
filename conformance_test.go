package coordinatordb

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

func TestContractSpec_ErrorCodes(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("spec", "error_codes.json"))
	if err != nil {
		t.Fatalf("read spec/error_codes.json: %v", err)
	}
	var spec struct {
		Codes []struct {
			Code       int    `json:"code"`
			Name       string `json:"name"`
			Category   string `json:"category"`
			HTTPStatus int    `json:"http_status"`
			Retryable  bool   `json:"retryable"`
		} `json:"codes"`
	}
	if err := json.Unmarshal(data, &spec); err != nil {
		t.Fatalf("unmarshal spec/error_codes.json: %v", err)
	}
	if len(spec.Codes) != len(errorCodeNames) {
		t.Fatalf("error code count mismatch: spec=%d go=%d", len(spec.Codes), len(errorCodeNames))
	}
	expectedHTTPStatus := map[int]int{
		1017: 403, // READ_ONLY
		1106: 403, // ACCESS_DENIED
		1110: 409, // TRANSACTION_CONFLICT
		3000: 500, // IO_ERROR
		5004: 500, // INTERNAL_ERROR
		5007: 401, // AUTHENTICATION_REQUIRED
		5008: 401, // AUTHENTICATION_FAILED
		6003: 503, // TOO_MANY_QUERIES
		6004: 503, // TOO_MANY_CONNECTIONS
		6005: 504, // TIMEOUT_EXCEEDED
		6008: 503, // ASYNC_INSERT_QUEUE_FULL
		6009: 504, // ASYNC_INSERT_TIMEOUT
	}
	for _, entry := range spec.Codes {
		code := ErrorCode(entry.Code)
		if got := code.Name(); got != entry.Name {
			t.Fatalf("code %d Name()=%q, want %q", entry.Code, got, entry.Name)
		}
		if got := string(code.Category()); got != entry.Category {
			t.Fatalf("code %d Category()=%q, want %q", entry.Code, got, entry.Category)
		}
		wantStatus := 400
		if s, ok := expectedHTTPStatus[entry.Code]; ok {
			wantStatus = s
		}
		if entry.HTTPStatus != wantStatus {
			t.Fatalf("code %d (%s) http_status=%d, want %d", entry.Code, entry.Name, entry.HTTPStatus, wantStatus)
		}
		errObj := &ServerError{Code: code, Name: entry.Name, HTTPStatus: entry.HTTPStatus}
		if got := errObj.IsRetryable(); got != entry.Retryable {
			t.Fatalf("code %d (%s) IsRetryable()=%v, want %v", entry.Code, entry.Name, got, entry.Retryable)
		}
	}
}

func TestContractSpec_Formats(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("spec", "formats.json"))
	if err != nil {
		t.Fatalf("read spec/formats.json: %v", err)
	}
	var spec struct {
		Formats []struct {
			Name     string `json:"name"`
			IsInput  bool   `json:"is_input"`
			IsOutput bool   `json:"is_output"`
		} `json:"formats"`
	}
	if err := json.Unmarshal(data, &spec); err != nil {
		t.Fatalf("unmarshal spec/formats.json: %v", err)
	}

	all := AllFormats()
	if len(all) != len(spec.Formats) {
		t.Fatalf("format count mismatch: spec=%d go=%d", len(spec.Formats), len(all))
	}
	for i, entry := range spec.Formats {
		if string(all[i]) != entry.Name {
			t.Fatalf("format[%d]=%q, want %q", i, all[i], entry.Name)
		}
		if all[i].IsInput() != entry.IsInput {
			t.Fatalf("format %q IsInput()=%v, want %v", entry.Name, all[i].IsInput(), entry.IsInput)
		}
		if all[i].IsOutput() != entry.IsOutput {
			t.Fatalf("format %q IsOutput()=%v, want %v", entry.Name, all[i].IsOutput(), entry.IsOutput)
		}
	}
}

func TestContractSpec_ConformanceVectors(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("spec", "conformance.json"))
	if err != nil {
		t.Fatalf("read spec/conformance.json: %v", err)
	}
	var spec struct {
		DSNValid []struct {
			Name     string `json:"name"`
			DSN      string `json:"dsn"`
			Expected struct {
				Scheme            string   `json:"scheme"`
				Host              string   `json:"host"`
				Port              int      `json:"port"`
				Endpoints         []string `json:"endpoints"`
				Database          string   `json:"database"`
				User              string   `json:"user"`
				Password          string   `json:"password"`
				SSL               bool     `json:"ssl"`
				SSLVerify         bool     `json:"ssl_verify"`
				ConnectTimeoutMS  int      `json:"connect_timeout_ms"`
				QueryTimeoutMS    int      `json:"query_timeout_ms"`
				SessionTimeoutSec int      `json:"session_timeout_sec"`
				ReadOnly          bool     `json:"read_only"`
				PathPrefix        string   `json:"path_prefix"`
				ClientName        string   `json:"client_name"`
			} `json:"expected"`
		} `json:"dsn_valid"`
		DSNInvalid   []string `json:"dsn_invalid"`
		ServerErrors []struct {
			HTTPStatus        int    `json:"http_status"`
			Body              string `json:"body"`
			ExpectedCode      int    `json:"expected_code"`
			ExpectedName      string `json:"expected_name"`
			ExpectedMessage   string `json:"expected_message"`
			ExpectedRetryable bool   `json:"expected_retryable"`
		} `json:"server_errors"`
		ErrorSubtypes []struct {
			HTTPStatus      int    `json:"http_status"`
			Body            string `json:"body"`
			ExpectedCode    int    `json:"expected_code"`
			ExpectedName    string `json:"expected_name"`
			ExpectedSubtype string `json:"expected_subtype"`
		} `json:"error_subtypes"`
		ColumnTypes []struct {
			Raw       string `json:"raw"`
			BaseType  string `json:"base_type"`
			Nullable  bool   `json:"nullable"`
			Precision int    `json:"precision"`
			Scale     int    `json:"scale"`
			Timezone  string `json:"timezone"`
			StringTSV bool   `json:"string_tsv"`
		} `json:"column_types"`
		TSVUnescape []struct {
			Raw                 string `json:"raw"`
			UnescapeSingleQuote bool   `json:"unescape_single_quote"`
			Expected            string `json:"expected"`
		} `json:"tsv_unescape"`
		SQLResultQueries []struct {
			SQL        string `json:"sql"`
			IsResult   bool   `json:"is_result"`
			IsReadOnly bool   `json:"is_read_only"`
		} `json:"sql_result_queries"`
		SQLPlaceholders []struct {
			SQL           string `json:"sql"`
			ExpectedCount int    `json:"expected_count"`
		} `json:"sql_placeholders"`
		SQLUseDatabase []struct {
			SQL      string `json:"sql"`
			Expected string `json:"expected"`
		} `json:"sql_use_database"`
		SQLPrepareFormat []struct {
			SQL      string `json:"sql"`
			Format   string `json:"format"`
			Expected string `json:"expected"`
		} `json:"sql_prepare_format"`
		QuoteIdentifier []struct {
			Raw      string `json:"raw"`
			Expected string `json:"expected"`
		} `json:"quote_identifier"`
		SQLLiteralEncoding []struct {
			Kind     string          `json:"kind"`
			Value    json.RawMessage `json:"value"`
			Expected string          `json:"expected"`
		} `json:"sql_literal_encoding"`
		HTTPParamEncoding []struct {
			Kind     string          `json:"kind"`
			Value    json.RawMessage `json:"value"`
			Expected string          `json:"expected"`
		} `json:"http_param_encoding"`
		RetryAfter []struct {
			Header     string `json:"header"`
			ExpectedMS *int64 `json:"expected_ms"`
		} `json:"retry_after"`
	}
	if err := json.Unmarshal(data, &spec); err != nil {
		t.Fatalf("unmarshal spec/conformance.json: %v", err)
	}

	for _, tc := range spec.DSNValid {
		t.Run("dsn_valid/"+tc.Name, func(t *testing.T) {
			opts, err := ParseDSN(tc.DSN)
			if err != nil {
				t.Fatalf("ParseDSN(%q) failed: %v", tc.DSN, err)
			}
			cfg, err := opts.normalize()
			if err != nil {
				t.Fatalf("normalize(%q) failed: %v", tc.DSN, err)
			}
			exp := tc.Expected
			if cfg.scheme != exp.Scheme || cfg.host != exp.Host || cfg.port != exp.Port {
				t.Fatalf("endpoint mismatch: got %s://%s:%d, want %s://%s:%d", cfg.scheme, cfg.host, cfg.port, exp.Scheme, exp.Host, exp.Port)
			}
			if len(exp.Endpoints) > 0 {
				if len(cfg.endpoints) != len(exp.Endpoints) {
					t.Fatalf("endpoints count=%d, want %d (%v)", len(cfg.endpoints), len(exp.Endpoints), exp.Endpoints)
				}
				for i, wantHP := range exp.Endpoints {
					gotHP := net.JoinHostPort(cfg.endpoints[i].host, strconv.Itoa(cfg.endpoints[i].port))
					if gotHP != wantHP {
						t.Fatalf("endpoint[%d]=%q, want %q", i, gotHP, wantHP)
					}
				}
			}
			if cfg.database != exp.Database || cfg.username != exp.User || cfg.password != exp.Password {
				t.Fatalf("db/auth mismatch: got db=%q user=%q pass=%q", cfg.database, cfg.username, cfg.password)
			}
			if (cfg.scheme == "https") != exp.SSL {
				t.Fatalf("ssl mismatch: got %v, want %v", cfg.scheme == "https", exp.SSL)
			}
			if opts.TLS != nil && opts.TLS.InsecureSkipVerify == exp.SSLVerify {
				t.Fatalf("ssl_verify mismatch: InsecureSkipVerify=%v want ssl_verify=%v", opts.TLS.InsecureSkipVerify, exp.SSLVerify)
			}
			if cfg.connectTimeout != time.Duration(exp.ConnectTimeoutMS)*time.Millisecond {
				t.Fatalf("connectTimeout=%v, want %dms", cfg.connectTimeout, exp.ConnectTimeoutMS)
			}
			if cfg.queryTimeout != time.Duration(exp.QueryTimeoutMS)*time.Millisecond {
				t.Fatalf("queryTimeout=%v, want %dms", cfg.queryTimeout, exp.QueryTimeoutMS)
			}
			if cfg.sessionTimeout != time.Duration(exp.SessionTimeoutSec)*time.Second {
				t.Fatalf("sessionTimeout=%v, want %ds", cfg.sessionTimeout, exp.SessionTimeoutSec)
			}
			if cfg.readOnly != exp.ReadOnly || cfg.pathPrefix != exp.PathPrefix {
				t.Fatalf("readOnly/pathPrefix mismatch: ro=%v prefix=%q", cfg.readOnly, cfg.pathPrefix)
			}
			if exp.ClientName != "" && cfg.clientName != exp.ClientName {
				t.Fatalf("clientName=%q, want %q", cfg.clientName, exp.ClientName)
			}
		})
	}

	for _, raw := range spec.DSNInvalid {
		if _, err := ParseDSN(raw); err == nil {
			t.Fatalf("expected ParseDSN(%q) to fail", raw)
		}
	}

	for _, tc := range spec.ServerErrors {
		errObj := ParseServerError(tc.HTTPStatus, tc.Body)
		var e *Error
		if !errors.As(errObj, &e) {
			t.Fatalf("ParseServerError(%d, %q) did not unwrap to *Error: %T", tc.HTTPStatus, tc.Body, errObj)
		}
		if int(e.Code) != tc.ExpectedCode || e.Name != tc.ExpectedName || e.Message != tc.ExpectedMessage || e.IsRetryable() != tc.ExpectedRetryable {
			t.Fatalf("ParseServerError(%d, %q) = %+v (retryable=%v), want code=%d name=%q msg=%q retryable=%v",
				tc.HTTPStatus, tc.Body, e, e.IsRetryable(), tc.ExpectedCode, tc.ExpectedName, tc.ExpectedMessage, tc.ExpectedRetryable)
		}
	}

	if len(spec.ErrorSubtypes) == 0 {
		t.Fatal("expected non-empty error_subtypes in spec/conformance.json")
	}
	for _, tc := range spec.ErrorSubtypes {
		errObj := ParseServerError(tc.HTTPStatus, tc.Body)
		var base *Error
		if !errors.As(errObj, &base) {
			t.Fatalf("error_subtypes: ParseServerError(%d, %q) failed errors.As(*Error)", tc.HTTPStatus, tc.Body)
		}
		if int(base.Code) != tc.ExpectedCode || base.Name != tc.ExpectedName {
			t.Fatalf("error_subtypes: code=%d name=%q, want code=%d name=%q", base.Code, base.Name, tc.ExpectedCode, tc.ExpectedName)
		}
		if tc.ExpectedCode != 0 && !errors.Is(errObj, ErrorCode(tc.ExpectedCode)) {
			t.Fatalf("error_subtypes: expected errors.Is(err, %d) to be true", tc.ExpectedCode)
		}
		if got := string(base.Subtype()); got != tc.ExpectedSubtype {
			t.Fatalf("error_subtypes: Subtype()=%q, want %q (status=%d code=%d)", got, tc.ExpectedSubtype, tc.HTTPStatus, tc.ExpectedCode)
		}
		if got := string(ErrorSubtypeOf(errObj)); got != tc.ExpectedSubtype {
			t.Fatalf("error_subtypes: ErrorSubtypeOf()=%q, want %q", got, tc.ExpectedSubtype)
		}
		switch ErrorSubtype(tc.ExpectedSubtype) {
		case ErrorSubtypeAuthentication:
			var typed *AuthenticationError
			if !errors.As(errObj, &typed) || !IsAuthenticationError(errObj) {
				t.Fatalf("expected *AuthenticationError for %d/%d, got %T", tc.HTTPStatus, tc.ExpectedCode, errObj)
			}
		case ErrorSubtypePermission:
			var typed *PermissionError
			if !errors.As(errObj, &typed) || !IsPermissionError(errObj) {
				t.Fatalf("expected *PermissionError for %d/%d, got %T", tc.HTTPStatus, tc.ExpectedCode, errObj)
			}
		case ErrorSubtypeTransactionConflict:
			var typed *TransactionConflictError
			if !errors.As(errObj, &typed) || !IsTransactionConflictError(errObj) {
				t.Fatalf("expected *TransactionConflictError for %d/%d, got %T", tc.HTTPStatus, tc.ExpectedCode, errObj)
			}
		case ErrorSubtypeConstraintViolation:
			var typed *ConstraintViolationError
			if !errors.As(errObj, &typed) || !IsConstraintViolationError(errObj) {
				t.Fatalf("expected *ConstraintViolationError for %d/%d, got %T", tc.HTTPStatus, tc.ExpectedCode, errObj)
			}
		case ErrorSubtypeRateLimit:
			var typed *RateLimitError
			if !errors.As(errObj, &typed) || !IsRateLimitError(errObj) {
				t.Fatalf("expected *RateLimitError for %d/%d, got %T", tc.HTTPStatus, tc.ExpectedCode, errObj)
			}
		case ErrorSubtypeClusterFailover:
			var typed *ClusterFailoverError
			if !errors.As(errObj, &typed) || !IsClusterFailoverError(errObj) {
				t.Fatalf("expected *ClusterFailoverError for %d/%d, got %T", tc.HTTPStatus, tc.ExpectedCode, errObj)
			}
		case ErrorSubtypeSQL:
			var typed *SQLError
			if !errors.As(errObj, &typed) || !IsSQLError(errObj) {
				t.Fatalf("expected *SQLError for %d/%d, got %T", tc.HTTPStatus, tc.ExpectedCode, errObj)
			}
		case ErrorSubtypeCoordinator:
			if _, ok := errObj.(*ServerError); !ok {
				t.Fatalf("expected base *ServerError for coordinator subtype %d/%d, got %T", tc.HTTPStatus, tc.ExpectedCode, errObj)
			}
		default:
			t.Fatalf("unknown expected_subtype %q", tc.ExpectedSubtype)
		}
	}

	for _, tc := range spec.ColumnTypes {
		ct := ParseColumnType("col", tc.Raw)
		if ct.BaseType != tc.BaseType || ct.Nullable != tc.Nullable || ct.Precision != tc.Precision || ct.Scale != tc.Scale || ct.stringTSVValue != tc.StringTSV {
			t.Fatalf("ParseColumnType(%q) = %+v, want %+v", tc.Raw, ct, tc)
		}
		if tc.Timezone != "" && (ct.Timezone == nil || ct.Timezone.String() != tc.Timezone) {
			t.Fatalf("ParseColumnType(%q) timezone=%v, want %q", tc.Raw, ct.Timezone, tc.Timezone)
		}
	}

	for _, tc := range spec.TSVUnescape {
		got := string(unescapeTSVBytes([]byte(tc.Raw), tc.UnescapeSingleQuote))
		if got != tc.Expected {
			t.Fatalf("unescapeTSVBytes(%q, %v) = %q, want %q", tc.Raw, tc.UnescapeSingleQuote, got, tc.Expected)
		}
	}

	for _, tc := range spec.SQLResultQueries {
		if got := isResultQuery(tc.SQL); got != tc.IsResult {
			t.Fatalf("isResultQuery(%q) = %v, want %v", tc.SQL, got, tc.IsResult)
		}
		if got := isReadOnlyQuery(tc.SQL); got != tc.IsReadOnly {
			t.Fatalf("isReadOnlyQuery(%q) = %v, want %v", tc.SQL, got, tc.IsReadOnly)
		}
	}

	for _, tc := range spec.SQLPlaceholders {
		got := len(splitPlaceholders(tc.SQL)) - 1
		if got != tc.ExpectedCount {
			t.Fatalf("placeholder count for %q = %d, want %d", tc.SQL, got, tc.ExpectedCount)
		}
	}

	for _, tc := range spec.SQLUseDatabase {
		got, ok := parseUseDatabase(tc.SQL)
		if tc.Expected == "" {
			if ok {
				t.Fatalf("parseUseDatabase(%q) = (%q, true), want false", tc.SQL, got)
			}
		} else if !ok || got != tc.Expected {
			t.Fatalf("parseUseDatabase(%q) = (%q, %v), want (%q, true)", tc.SQL, got, ok, tc.Expected)
		}
	}

	for _, tc := range spec.SQLPrepareFormat {
		if got := prepareForFormat(tc.SQL, Format(tc.Format)); got != tc.Expected {
			t.Fatalf("prepareForFormat(%q, %q) = %q, want %q", tc.SQL, tc.Format, got, tc.Expected)
		}
	}

	for _, tc := range spec.QuoteIdentifier {
		if got := QuoteIdentifier(tc.Raw); got != tc.Expected {
			t.Fatalf("QuoteIdentifier(%q) = %q, want %q", tc.Raw, got, tc.Expected)
		}
	}

	for _, tc := range spec.SQLLiteralEncoding {
		val := decodeConformanceValue(t, tc.Kind, tc.Value)
		got, err := formatSQLLiteral(val)
		if err != nil {
			t.Fatalf("formatSQLLiteral(%s) error: %v", tc.Kind, err)
		}
		if got != tc.Expected {
			t.Fatalf("formatSQLLiteral(%s) = %q, want %q", tc.Kind, got, tc.Expected)
		}
	}

	for _, tc := range spec.HTTPParamEncoding {
		val := decodeConformanceValue(t, tc.Kind, tc.Value)
		got, err := formatHTTPParam(val)
		if err != nil {
			t.Fatalf("formatHTTPParam(%s) error: %v", tc.Kind, err)
		}
		if got != tc.Expected {
			t.Fatalf("formatHTTPParam(%s) = %q, want %q", tc.Kind, got, tc.Expected)
		}
	}

	if len(spec.RetryAfter) == 0 {
		t.Fatal("expected non-empty retry_after in spec/conformance.json")
	}
	now := time.Date(2026, time.October, 21, 7, 27, 0, 0, time.UTC)
	for _, tc := range spec.RetryAfter {
		got, ok := ParseRetryAfter(tc.Header, now)
		if tc.ExpectedMS == nil {
			if ok {
				t.Fatalf("ParseRetryAfter(%q) = (%v, true), want (_, false)", tc.Header, got)
			}
			continue
		}
		want := time.Duration(*tc.ExpectedMS) * time.Millisecond
		if !ok || got != want {
			t.Fatalf("ParseRetryAfter(%q) = (%v, %v), want (%v, true)", tc.Header, got, ok, want)
		}
	}

	// Verify Decimal rejects fractions and scientific notation, and Exec propagates mid-stream read errors.
	if _, err := ParseDecimal("1/3"); err == nil {
		t.Fatal("expected ParseDecimal(\"1/3\") to fail")
	}
	if _, err := ParseDecimal("1e-20"); err == nil {
		t.Fatal("expected ParseDecimal(\"1e-20\") to fail")
	}
	if err := validateTxIsolation("SERIALIZABLE"); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for SERIALIZABLE, got %v", err)
	}
	if err := validateTxIsolation("REPEATABLE READ"); err != nil {
		t.Fatalf("expected REPEATABLE READ to be accepted, got %v", err)
	}
}

type failingReadCloser struct{ err error }

func (f failingReadCloser) Read([]byte) (int, error) { return 0, f.err }
func (f failingReadCloser) Close() error             { return nil }

type mockExecTransport struct{ err error }

func (m mockExecTransport) Ping(context.Context) (PingResult, error) {
	return PingResult{OK: true, Message: "Ok."}, nil
}
func (m mockExecTransport) Execute(context.Context, *ExecuteRequest) (*ExecuteResponse, error) {
	return &ExecuteResponse{Body: failingReadCloser{err: m.err}, StatusCode: 200}, nil
}
func (m mockExecTransport) Insert(context.Context, *InsertRequest) (*InsertResponse, error) {
	return &InsertResponse{StatusCode: 200}, nil
}
func (m mockExecTransport) CloseSession(context.Context, string) error { return nil }
func (m mockExecTransport) Close() error                               { return nil }

func TestClientExec_PropagatesMidStreamError(t *testing.T) {
	wantErr := io.ErrUnexpectedEOF
	c, err := NewClient(&Options{Transport: mockExecTransport{err: wantErr}})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer func() { _ = c.Close() }()
	if _, err := c.Exec(context.Background(), "SELECT 1"); !errors.Is(err, wantErr) {
		t.Fatalf("Exec mid-stream error = %v, want %v", err, wantErr)
	}
}

func decodeConformanceValue(t *testing.T, kind string, raw json.RawMessage) any {
	t.Helper()
	switch kind {
	case "null":
		return nil
	case "bool":
		var b bool
		if err := json.Unmarshal(raw, &b); err != nil {
			t.Fatalf("unmarshal bool: %v", err)
		}
		return b
	case "int64":
		var s string
		_ = json.Unmarshal(raw, &s)
		v, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			t.Fatalf("parse int64 %q: %v", s, err)
		}
		return v
	case "uint64":
		var s string
		_ = json.Unmarshal(raw, &s)
		v, err := strconv.ParseUint(s, 10, 64)
		if err != nil {
			t.Fatalf("parse uint64 %q: %v", s, err)
		}
		return v
	case "int128", "uint128", "uint256":
		var s string
		_ = json.Unmarshal(raw, &s)
		v, err := ParseBigInt(s)
		if err != nil {
			t.Fatalf("parse bigint %q: %v", s, err)
		}
		return v
	case "float64_nan":
		return math.NaN()
	case "float64_pos_inf":
		return math.Inf(1)
	case "float64_neg_inf":
		return math.Inf(-1)
	case "decimal":
		var s string
		_ = json.Unmarshal(raw, &s)
		return MustDecimal(s)
	case "string":
		var s string
		_ = json.Unmarshal(raw, &s)
		return s
	case "bytes_hex":
		var s string
		_ = json.Unmarshal(raw, &s)
		b, err := hex.DecodeString(s)
		if err != nil {
			t.Fatalf("decode hex %q: %v", s, err)
		}
		return b
	case "date":
		var s string
		_ = json.Unmarshal(raw, &s)
		d, err := ParseDate(s)
		if err != nil {
			t.Fatalf("parse date %q: %v", s, err)
		}
		return d
	case "datetime_utc":
		var s string
		_ = json.Unmarshal(raw, &s)
		tm, err := time.Parse(time.RFC3339, s)
		if err != nil {
			t.Fatalf("parse datetime %q: %v", s, err)
		}
		return tm
	case "uuid":
		var s string
		_ = json.Unmarshal(raw, &s)
		u, err := ParseUUID(s)
		if err != nil {
			t.Fatalf("parse uuid %q: %v", s, err)
		}
		return u
	case "array_int64":
		var arr []int64
		_ = json.Unmarshal(raw, &arr)
		return arr
	case "array_string":
		var arr []string
		_ = json.Unmarshal(raw, &arr)
		return arr
	case "map_string_int64":
		var mp map[string]int64
		_ = json.Unmarshal(raw, &mp)
		return mp
	default:
		t.Fatalf("unknown conformance value kind %q", kind)
		return nil
	}
}
