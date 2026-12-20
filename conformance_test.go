package coordinatordb

import (
	"encoding/json"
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
			Code      int    `json:"code"`
			Name      string `json:"name"`
			Category  string `json:"category"`
			Retryable bool   `json:"retryable"`
		} `json:"codes"`
	}
	if err := json.Unmarshal(data, &spec); err != nil {
		t.Fatalf("unmarshal spec/error_codes.json: %v", err)
	}
	if len(spec.Codes) != len(errorCodeNames) {
		t.Fatalf("error code count mismatch: spec=%d go=%d", len(spec.Codes), len(errorCodeNames))
	}
	for _, entry := range spec.Codes {
		code := ErrorCode(entry.Code)
		if got := code.Name(); got != entry.Name {
			t.Fatalf("code %d Name()=%q, want %q", entry.Code, got, entry.Name)
		}
		if got := string(code.Category()); got != entry.Category {
			t.Fatalf("code %d Category()=%q, want %q", entry.Code, got, entry.Category)
		}
		errObj := &Error{Code: code, Name: entry.Name}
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
		e := parseServerError(tc.HTTPStatus, tc.Body)
		if int(e.Code) != tc.ExpectedCode || e.Name != tc.ExpectedName || e.Message != tc.ExpectedMessage || e.IsRetryable() != tc.ExpectedRetryable {
			t.Fatalf("parseServerError(%d, %q) = %+v (retryable=%v), want code=%d name=%q msg=%q retryable=%v",
				tc.HTTPStatus, tc.Body, e, e.IsRetryable(), tc.ExpectedCode, tc.ExpectedName, tc.ExpectedMessage, tc.ExpectedRetryable)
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
}
