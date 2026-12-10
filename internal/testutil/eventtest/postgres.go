//go:build integration

package eventtest

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/fireflycore/go-event-driven/internal/testutil/testconfig"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

// PostgresConfig contains only explicitly supplied connection settings.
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

type postgresSettings struct {
	Address           string `json:"address"`
	Database          string `json:"database"`
	SecondaryDatabase string `json:"secondary_database"`
	Username          string `json:"username"`
	Password          string `json:"password"`
	TLS               *struct {
		CACert        string `json:"ca_cert"`
		ClientCert    string `json:"client_cert"`
		ClientCertKey string `json:"client_cert_key"`
	} `json:"tls"`
}

func LoadPostgres(t *testing.T) PostgresConfig {
	t.Helper()
	return loadPostgres(t, false)
}

func LoadPostgresPair(t *testing.T) (PostgresConfig, PostgresConfig) {
	t.Helper()
	primary, secondary := loadPostgres(t, false), loadPostgres(t, true)
	if primary.Database == secondary.Database {
		t.Fatal("PostgreSQL test databases must be distinct")
	}
	return primary, secondary
}

func loadPostgres(t *testing.T, secondary bool) PostgresConfig {
	t.Helper()
	settings, directory := loadSettings(t)
	cfg := settings.Postgres
	if cfg == nil {
		t.Skip("PostgreSQL test requires postgres settings; see test.md")
	}
	address := required(t, "postgres.address", cfg.Address)
	host, port, err := splitAddress(address)
	if err != nil {
		t.Fatal("invalid postgres.address")
	}
	parsedPort, err := strconv.ParseUint(port, 10, 16)
	if err != nil || parsedPort == 0 {
		t.Fatal("invalid PostgreSQL port")
	}
	database := required(t, "postgres.database", cfg.Database)
	if secondary {
		database = required(t, "postgres.secondary_database", cfg.SecondaryDatabase)
	}
	result := PostgresConfig{
		Host:     host,
		Port:     uint16(parsedPort),
		Database: database,
		User:     required(t, "postgres.username", cfg.Username),
		Password: required(t, "postgres.password", cfg.Password),
	}
	if cfg.TLS != nil {
		result.CACert = testconfig.File(t, directory, "postgres.tls.ca_cert", cfg.TLS.CACert)
		result.ClientCert = testconfig.File(t, directory, "postgres.tls.client_cert", cfg.TLS.ClientCert)
		result.ClientKey = testconfig.File(t, directory, "postgres.tls.client_cert_key", cfg.TLS.ClientCertKey)
	}
	return result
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
	values.Set("sslmode", "disable")
	if c.CACert != "" {
		values.Set("sslmode", "verify-full")
		values.Set("sslrootcert", c.CACert)
		values.Set("sslcert", c.ClientCert)
		values.Set("sslkey", c.ClientKey)
	}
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
		t.Fatalf("connect test PostgreSQL: %v", err)
	}
	return db
}
