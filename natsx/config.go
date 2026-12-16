// Package natsx 为应用创建可共享的 NATS 连接，不依赖事件发布、消费或事务组件。
package natsx

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
)

var (
	// ErrInvalidConfig 表示地址、角色凭证或双向 TLS 配置不完整。
	ErrInvalidConfig = errors.New("natsx: invalid configuration")
	// ErrPermissionDenied 表示服务端拒绝了连接身份。
	ErrPermissionDenied = errors.New("natsx: authorization denied")
)

// Config 是同一服务各角色共用的连接配置。
type Config struct {
	// URL 为使用双向 TLS 的 NATS 服务地址。
	URL string `json:"url"`
	// CertDir 包含 ca.pem 及各角色的 JSON 凭证、证书和私钥。
	CertDir string `json:"cert_dir"`
	// ServerName 指定服务端证书名称，留空时使用 URL 中的主机名。
	ServerName string `json:"server_name,omitempty"`
	// Name 为监控中显示的连接名。
	Name string `json:"name,omitempty"`
	// ConnectTimeout 为初次连接超时，默认 10 秒。
	ConnectTimeout time.Duration `json:"-"`
	// AsyncErrHook 接收异步错误，由服务决定日志和告警方式。
	AsyncErrHook nats.ErrHandler `json:"-"`
}

// Credentials 描述部署脚本生成的角色运行凭证（非 NKey .creds 文件）。
// InboxPrefix 必须显式配置为该角色获准的独立前缀（例如 _INBOX.firefly_it_publisher）。
type Credentials struct {
	// User 是部署时为当前角色分配的用户名。
	User string `json:"user"`
	// Password 是对应的认证密码，禁止写入日志。
	Password string `json:"password"`
	// InboxPrefix 是当前角色接收请求响应的专用主题前缀。
	InboxPrefix string `json:"inbox_prefix"`
}

// LoadCredentialsFile 读取并校验角色 JSON 凭证文件（user / password / inbox_prefix）。
func LoadCredentialsFile(path string) (Credentials, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return Credentials{}, fmt.Errorf("%w: read credentials file: %w", ErrInvalidConfig, err)
	}
	var creds Credentials
	if err := json.Unmarshal(raw, &creds); err != nil {
		return Credentials{}, fmt.Errorf("%w: parse credentials json: %w", ErrInvalidConfig, err)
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
