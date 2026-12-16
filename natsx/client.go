package natsx

import (
	"crypto/tls"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// Clients 按角色保存已建立的 JetStream 客户端。通过 clients[role].Conn() 复用底层 NATS 连接。
// 服务负责创建和关闭，注入其他组件后只读共享。
type Clients map[string]jetstream.JetStream

// New 按需建立角色连接。同一角色只建连一次，任一角色失败时释放本次已打开的连接。
func New(cfg *Config, roles ...string) (Clients, error) {
	if cfg == nil {
		return nil, fmt.Errorf("%w: missing NATS configuration", ErrInvalidConfig)
	}
	u, err := url.Parse(cfg.URL)
	if err != nil || u.Scheme != "tls" || u.Hostname() == "" {
		return nil, fmt.Errorf("%w: expected a tls:// NATS address", ErrInvalidConfig)
	}
	if strings.TrimSpace(cfg.CertDir) == "" {
		return nil, fmt.Errorf("%w: cert_dir is required", ErrInvalidConfig)
	}
	if len(roles) == 0 {
		return nil, fmt.Errorf("%w: at least one role is required", ErrInvalidConfig)
	}
	clients := make(Clients, len(roles))
	for _, role := range roles {
		if _, exists := clients[role]; exists {
			continue
		}
		js, err := cfg.connect(role)
		if err != nil {
			clients.Close()
			return nil, fmt.Errorf("natsx: connect role %q: %w", role, err)
		}
		clients[role] = js
	}
	return clients, nil
}

func (c *Config) connect(role string) (jetstream.JetStream, error) {
	if role == "" || role == "." || role == ".." || strings.ContainsAny(role, "/\\ \t\r\n") {
		return nil, fmt.Errorf("%w: invalid credential role", ErrInvalidConfig)
	}
	creds, err := LoadCredentialsFile(filepath.Join(c.CertDir, role+".json"))
	if err != nil {
		return nil, err
	}
	timeout := c.ConnectTimeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	opts := []nats.Option{
		nats.Secure(&tls.Config{ServerName: c.ServerName, MinVersion: tls.VersionTLS12}),
		nats.RootCAs(filepath.Join(c.CertDir, "ca.pem")),
		nats.ClientCert(filepath.Join(c.CertDir, role+".pem"), filepath.Join(c.CertDir, role+"-key.pem")),
		nats.UserInfo(creds.User, creds.Password),
		nats.CustomInboxPrefix(creds.InboxPrefix),
		nats.Timeout(timeout),
		nats.RetryOnFailedConnect(false),
	}
	if c.Name != "" {
		opts = append(opts, nats.Name(c.Name))
	}
	if c.AsyncErrHook != nil {
		opts = append(opts, nats.ErrorHandler(c.AsyncErrHook))
	}
	nc, err := nats.Connect(c.URL, opts...)
	if err != nil {
		if errors.Is(err, nats.ErrAuthorization) {
			return nil, fmt.Errorf("%w: %w", ErrPermissionDenied, err)
		}
		return nil, err
	}
	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		return nil, fmt.Errorf("init JetStream: %w", err)
	}
	return js, nil
}

// Close 由连接所有者在全部使用方退出后调用。
func (clients Clients) Close() {
	for _, js := range clients {
		js.Conn().Close()
	}
}
