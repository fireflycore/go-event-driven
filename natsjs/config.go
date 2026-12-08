package natsjs

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

const defaultConnectTimeout = 10 * time.Second

// TLSConfig 描述 NATS 双向 TLS 所需证书文件与可选服务端校验名称。
// 三项证书路径必须齐全，禁止静默降级为明文或关闭证书校验。
type TLSConfig struct {
	CACertPath     string
	ClientCertPath string
	ClientKeyPath  string
	ServerName     string
}

// Credentials 描述部署脚本生成的角色运行凭证（非 NKey .creds 文件）。
// InboxPrefix 必须显式配置为该角色获准的独立前缀（例如 _INBOX.firefly_it_publisher）。
type Credentials struct {
	User        string `json:"user"`
	Password    string `json:"password"`
	InboxPrefix string `json:"inbox_prefix"`
}

// ClientConfig 描述受控连接公用 NATS JetStream 所需的全部参数。
type ClientConfig struct {
	URL            string
	Credentials    Credentials
	TLS            TLSConfig
	ConnectTimeout time.Duration
	Name           string
	AsyncErrHook   func(*nats.Conn, *nats.Subscription, error)
}

// LoadCredentialsFile 读取并校验角色 JSON 凭证文件（user / password / inbox_prefix）。
func LoadCredentialsFile(path string) (Credentials, error) {
	if strings.TrimSpace(path) == "" {
		return Credentials{}, fmt.Errorf("%w: empty credentials file path", ErrInvalidConfig)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return Credentials{}, fmt.Errorf("%w: read credentials file: %v", ErrInvalidConfig, err)
	}
	var creds Credentials
	if err := json.Unmarshal(raw, &creds); err != nil {
		return Credentials{}, fmt.Errorf("%w: parse credentials json: %v", ErrInvalidConfig, err)
	}
	if err := creds.Validate(); err != nil {
		return Credentials{}, err
	}
	return creds, nil
}

// Validate 校验角色凭证完整性。
func (c Credentials) Validate() error {
	if strings.TrimSpace(c.User) == "" {
		return fmt.Errorf("%w: credentials user is required", ErrInvalidConfig)
	}
	if c.Password == "" {
		return fmt.Errorf("%w: credentials password is required", ErrInvalidConfig)
	}
	if strings.TrimSpace(c.InboxPrefix) == "" || strings.ContainsAny(c.InboxPrefix, " \t\r\n*>") {
		return fmt.Errorf("%w: credentials inbox_prefix must be explicit and valid", ErrInvalidConfig)
	}
	if c.InboxPrefix == "_INBOX" {
		return fmt.Errorf("%w: inbox_prefix must be role-scoped, not generic _INBOX", ErrInvalidConfig)
	}
	return nil
}

// Validate 校验 NATS 客户端连接配置，强制要求 tls://、完整双向 TLS 证书与最小角色凭证。
func (c ClientConfig) Validate() error {
	rawURL := strings.TrimSpace(c.URL)
	if rawURL == "" {
		return fmt.Errorf("%w: nats url is required", ErrInvalidConfig)
	}
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return fmt.Errorf("%w: invalid nats url: %v", ErrInvalidConfig, err)
	}
	if !strings.EqualFold(parsed.Scheme, "tls") {
		return fmt.Errorf("%w: nats url must use tls:// scheme, got %q", ErrInvalidConfig, parsed.Scheme)
	}
	if parsed.Hostname() == "" {
		return fmt.Errorf("%w: nats url missing host", ErrInvalidConfig)
	}
	if err := c.Credentials.Validate(); err != nil {
		return err
	}
	if strings.TrimSpace(c.TLS.CACertPath) == "" ||
		strings.TrimSpace(c.TLS.ClientCertPath) == "" ||
		strings.TrimSpace(c.TLS.ClientKeyPath) == "" {
		return fmt.Errorf("%w: CA, client cert, and client key are all required for mTLS", ErrInvalidConfig)
	}
	return nil
}

// BuildTLSConfig 从配置加载双向 TLS *tls.Config。
func (c ClientConfig) BuildTLSConfig() (*tls.Config, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	parsed, err := url.Parse(strings.TrimSpace(c.URL))
	if err != nil {
		return nil, fmt.Errorf("%w: parse nats url: %v", ErrInvalidConfig, err)
	}

	caPEM, err := os.ReadFile(c.TLS.CACertPath)
	if err != nil {
		return nil, fmt.Errorf("%w: read ca cert: %v", ErrInvalidConfig, err)
	}
	caPool := x509.NewCertPool()
	if !caPool.AppendCertsFromPEM(caPEM) {
		return nil, fmt.Errorf("%w: append ca cert failed", ErrInvalidConfig)
	}
	clientCert, err := tls.LoadX509KeyPair(c.TLS.ClientCertPath, c.TLS.ClientKeyPath)
	if err != nil {
		return nil, fmt.Errorf("%w: load client cert/key: %v", ErrInvalidConfig, err)
	}

	serverName := strings.TrimSpace(c.TLS.ServerName)
	if serverName == "" {
		serverName = parsed.Hostname()
	}
	return &tls.Config{
		RootCAs:      caPool,
		Certificates: []tls.Certificate{clientCert},
		ServerName:   serverName,
		MinVersion:   tls.VersionTLS12,
	}, nil
}

// Connect 使用强制 mTLS、角色用户名/密码与 CustomInboxPrefix 连接 NATS JetStream。
func Connect(cfg ClientConfig) (*nats.Conn, jetstream.JetStream, error) {
	tlsCfg, err := cfg.BuildTLSConfig()
	if err != nil {
		return nil, nil, err
	}

	timeout := cfg.ConnectTimeout
	if timeout <= 0 {
		timeout = defaultConnectTimeout
	}

	opts := []nats.Option{
		nats.Secure(tlsCfg),
		nats.UserInfo(cfg.Credentials.User, cfg.Credentials.Password),
		nats.CustomInboxPrefix(cfg.Credentials.InboxPrefix),
		nats.Timeout(timeout),
		nats.RetryOnFailedConnect(false),
	}
	if cfg.Name != "" {
		opts = append(opts, nats.Name(cfg.Name))
	}
	if cfg.AsyncErrHook != nil {
		opts = append(opts, nats.ErrorHandler(cfg.AsyncErrHook))
	}

	nc, err := nats.Connect(strings.TrimSpace(cfg.URL), opts...)
	if err != nil {
		return nil, nil, classifyNATSError(err)
	}

	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		return nil, nil, fmt.Errorf("natsjs: init jetstream client: %w", err)
	}
	return nc, js, nil
}

func classifyNATSError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, nats.ErrAuthorization) {
		return fmt.Errorf("%w: %v", ErrPermissionDenied, err)
	}
	lower := strings.ToLower(err.Error())
	if strings.Contains(lower, "authorization violation") || strings.Contains(lower, "permissions violation") {
		return fmt.Errorf("%w: %v", ErrPermissionDenied, err)
	}
	return err
}
