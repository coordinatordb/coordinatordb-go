package coordinatordb

import (
	"errors"
	"testing"
	"time"
)

func TestParseDSN(t *testing.T) {
	t.Run("full coordinatordb DSN", func(t *testing.T) {
		opts, err := ParseDSN("coordinatordb://analyst:s%40cret@db.example.com:24702/analytics?read_only=true&connect_timeout=5s&query_timeout=30000&path_prefix=/cdb&client_name=orders-svc")
		if err != nil {
			t.Fatalf("ParseDSN failed: %v", err)
		}
		if opts.Addr != "http://db.example.com:24702" {
			t.Fatalf("unexpected Addr: %q", opts.Addr)
		}
		if opts.Database != "analytics" {
			t.Fatalf("unexpected Database: %q", opts.Database)
		}
		if opts.Auth.Username != "analyst" || opts.Auth.Password != "s@cret" {
			t.Fatalf("unexpected Auth: %+v", opts.Auth)
		}
		if !opts.ReadOnly {
			t.Fatalf("expected ReadOnly=true")
		}
		if opts.ConnectTimeout != 5*time.Second {
			t.Fatalf("unexpected ConnectTimeout: %v", opts.ConnectTimeout)
		}
		if opts.QueryTimeout != 30*time.Second {
			t.Fatalf("unexpected QueryTimeout: %v", opts.QueryTimeout)
		}
		if opts.PathPrefix != "/cdb" {
			t.Fatalf("unexpected PathPrefix: %q", opts.PathPrefix)
		}
		if opts.ClientName != "orders-svc" {
			t.Fatalf("unexpected ClientName: %q", opts.ClientName)
		}
	})

	t.Run("https defaults to port 443 and enables TLS", func(t *testing.T) {
		opts, err := ParseDSN("https://db.example.com/prod?ssl_verify=false")
		if err != nil {
			t.Fatalf("ParseDSN failed: %v", err)
		}
		if opts.Addr != "https://db.example.com:443" {
			t.Fatalf("unexpected Addr: %q", opts.Addr)
		}
		if opts.TLS == nil || !opts.TLS.Enabled || !opts.TLS.InsecureSkipVerify {
			t.Fatalf("unexpected TLS options: %+v", opts.TLS)
		}
	})

	t.Run("ipv6 host", func(t *testing.T) {
		opts, err := ParseDSN("http://[::1]:24702/default")
		if err != nil {
			t.Fatalf("ParseDSN failed: %v", err)
		}
		if opts.Addr != "http://[::1]:24702" {
			t.Fatalf("unexpected Addr: %q", opts.Addr)
		}
	})

	t.Run("rejects unknown param", func(t *testing.T) {
		_, err := ParseDSN("coordinatordb://127.0.0.1:24702/default?bogus=1")
		if !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig, got %v", err)
		}
	})

	t.Run("rejects multi-segment path", func(t *testing.T) {
		_, err := ParseDSN("coordinatordb://127.0.0.1:24702/a/b")
		if !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig, got %v", err)
		}
	})

	t.Run("rejects invalid scheme", func(t *testing.T) {
		_, err := ParseDSN("postgres://127.0.0.1:5432/db")
		if !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig, got %v", err)
		}
	})
}

func TestOptionsNormalizeDefaults(t *testing.T) {
	cfg, err := (&Options{}).normalize()
	if err != nil {
		t.Fatalf("normalize failed: %v", err)
	}
	if cfg.baseURL() != "http://127.0.0.1:24702" {
		t.Fatalf("unexpected baseURL: %q", cfg.baseURL())
	}
	if cfg.database != DefaultDatabase {
		t.Fatalf("unexpected database: %q", cfg.database)
	}
	if cfg.clientName != defaultClientName() {
		t.Fatalf("unexpected clientName: %q", cfg.clientName)
	}
}
