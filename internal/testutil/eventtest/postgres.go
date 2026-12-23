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

// PostgresConfig 保存解析后的单库连接参数。
type PostgresConfig struct {
	// Host 是解析后的主机名或 IP，不含端口。
	Host string
	// Port 是数据库监听端口，未指定时使用 5432。
	Port uint16
	// Database 是本次连接的目标测试库。
	Database string
	// User 是打开测试连接的数据库用户。
	User string
	// Password 是连接目标测试库使用的口令。
	Password string
	// CACert 是校验服务端证书的 CA 文件路径，留空时不启用 TLS。
	CACert string
	// ClientCert 是双向 TLS 使用的客户端证书路径。
	ClientCert string
	// ClientKey 是客户端证书对应的私钥路径。
	ClientKey string
}

// postgresSettings 对应测试配置文件中的 postgres 对象。
type postgresSettings struct {
	// Address 是主、次测试库共用的主机地址，可包含端口。
	Address string `json:"address"`
	// Database 指定主测试库。
	Database string `json:"database"`
	// SecondaryDatabase 供跨库测试模拟另一服务，必须与主库不同。
	SecondaryDatabase string `json:"secondary_database"`
	// Username 是测试库的登录用户名。
	Username string `json:"username"`
	// Password 是主、次测试库共用的登录口令。
	Password string `json:"password"`
	// TLS 可选，提供时校验服务端身份并加载客户端证书。
	TLS *struct {
		// CACert 指定校验服务端证书的 CA 文件。
		CACert string `json:"ca_cert"`
		// ClientCert 指定测试客户端证书文件。
		ClientCert string `json:"client_cert"`
		// ClientCertKey 是客户端证书对应的私钥文件。
		ClientCertKey string `json:"client_cert_key"`
	} `json:"tls"`
}

// LoadPostgres 加载主测试库的连接参数。
func LoadPostgres(t *testing.T) PostgresConfig {
	t.Helper()
	return loadPostgres(t, false)
}

// LoadPostgresPair 加载两个不同的数据库，供跨库事务边界和回执测试使用。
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

// OpenPostgres 验证测试连接，按需指定独立 schema，测试结束时关闭连接池。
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
