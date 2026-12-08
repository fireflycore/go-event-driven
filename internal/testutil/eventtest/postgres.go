//go:build integration

package eventtest

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

// PostgresConfig contains only explicitly supplied remote connection settings.
type PostgresConfig struct {
	Host       string
	Port       uint16
	Database   string
	User       string
	Password   string
	CACert     string
	ClientCert string
	ClientKey  string
}

func LoadPostgres(t *testing.T) PostgresConfig {
	t.Helper()
	return loadPostgres(t, "FIREFLY_IT_PG_DSN", "FIREFLY_IT_PG_DB")
}

func LoadPostgresPair(t *testing.T) (PostgresConfig, PostgresConfig) {
	t.Helper()
	if os.Getenv("FIREFLY_IT_PG_DSN") != "" || os.Getenv("FIREFLY_IT_PG_SECONDARY_DSN") != "" {
		_ = required(t, "FIREFLY_IT_PG_DSN")
		_ = required(t, "FIREFLY_IT_PG_SECONDARY_DSN")
	}
	primary := LoadPostgres(t)
	secondary := loadPostgres(t, "FIREFLY_IT_PG_SECONDARY_DSN", "FIREFLY_IT_PG_SECONDARY_DB")
	if primary.Host == secondary.Host && primary.Port == secondary.Port && primary.Database == secondary.Database {
		t.Fatal("primary and secondary databases must be distinct")
	}
	return primary, secondary
}

func loadPostgres(t *testing.T, dsnKey, databaseKey string) PostgresConfig {
	t.Helper()
	var cfg PostgresConfig
	if raw := strings.TrimSpace(os.Getenv(dsnKey)); raw != "" {
		parsed, err := pgx.ParseConfig(raw)
		if err != nil {
			t.Fatalf("%s is invalid", dsnKey)
		}
		cfg.Host = parsed.Host
		cfg.Port = parsed.Port
		cfg.Database = parsed.Database
		cfg.User = parsed.User
		cfg.Password = parsed.Password
	} else {
		host := strings.TrimSpace(os.Getenv("FIREFLY_IT_PG_HOST"))
		port := strings.TrimSpace(os.Getenv("FIREFLY_IT_PG_PORT"))
		if address := strings.TrimSpace(os.Getenv("FIREFLY_IT_PG_ADDR")); address != "" {
			parsedHost, parsedPort, err := splitAddress(address)
			if err != nil {
				t.Fatal("FIREFLY_IT_PG_ADDR is invalid")
			}
			if host == "" {
				host = parsedHost
			}
			if port == "" {
				port = parsedPort
			}
		}
		if host == "" {
			t.Fatal("FIREFLY_IT_PG_ADDR or FIREFLY_IT_PG_HOST is required")
		}
		if port == "" {
			port = "5432"
		}
		parsedPort, err := strconv.ParseUint(port, 10, 16)
		if err != nil || parsedPort == 0 {
			t.Fatal("FIREFLY_IT_PG_PORT is invalid")
		}
		cfg.Host = host
		cfg.Port = uint16(parsedPort)
		cfg.Database = required(t, databaseKey)
		cfg.User = required(t, "FIREFLY_IT_PG_USER")
		cfg.Password = os.Getenv("FIREFLY_IT_PG_PASSWORD")
	}
	if cfg.Host == "" || cfg.Database == "" || cfg.User == "" || cfg.Password == "" {
		t.Fatal("remote PostgreSQL host, database, user and password are required")
	}
	requireRemote(t, cfg.Host)
	directory := strings.TrimSpace(os.Getenv("FIREFLY_IT_PG_CERT_DIR"))
	cfg.CACert = certFile(t, "FIREFLY_IT_PG_CA_CERT", directory, "ca.pem")
	cfg.ClientCert = certFile(t, "FIREFLY_IT_PG_CLIENT_CERT", directory, "client.pem")
	cfg.ClientKey = certFile(t, "FIREFLY_IT_PG_CLIENT_KEY", directory, "client-key.pem")
	return cfg
}

func splitAddress(address string) (string, string, error) {
	host, port, err := net.SplitHostPort(address)
	if err == nil {
		return host, port, nil
	}
	if !strings.Contains(address, ":") || net.ParseIP(address) != nil {
		return address, "5432", nil
	}
	return "", "", err
}

// connectionConfig uses URL encoding so credentials never become DSN syntax.
func (c PostgresConfig) connectionConfig(searchPath string) (*pgx.ConnConfig, error) {
	target := &url.URL{
		Scheme: "postgres",
		Host:   net.JoinHostPort(c.Host, strconv.Itoa(int(c.Port))),
		Path:   c.Database,
		User:   url.UserPassword(c.User, c.Password),
	}
	values := target.Query()
	values.Set("sslmode", "verify-full")
	values.Set("sslrootcert", c.CACert)
	values.Set("sslcert", c.ClientCert)
	values.Set("sslkey", c.ClientKey)
	values.Set("connect_timeout", "10")
	values.Set("TimeZone", "UTC")
	target.RawQuery = values.Encode()
	cfg, err := pgx.ParseConfig(target.String())
	if err != nil {
		return nil, fmt.Errorf("invalid PostgreSQL integration connection configuration")
	}
	// The supplied target and TLS files are authoritative; no environment-derived fallback.
	cfg.Fallbacks = nil
	if searchPath != "" {
		cfg.RuntimeParams["search_path"] = searchPath
	}
	return cfg, nil
}

func OpenPostgres(t *testing.T, config PostgresConfig, searchPath string) *sql.DB {
	t.Helper()
	cfg, err := config.connectionConfig(searchPath)
	if err != nil {
		t.Fatal(err)
	}
	db := stdlib.OpenDB(*cfg)
	db.SetMaxOpenConns(8)
	db.SetMaxIdleConns(4)
	t.Cleanup(func() { _ = db.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err = db.PingContext(ctx); err != nil {
		t.Fatalf("connect remote PostgreSQL: %v", err)
	}
	return db
}
