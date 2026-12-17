package natsx

import (
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/fireflycore/go-utils/tlsx"
	"github.com/nats-io/nats.go"
)

// New 建立一条可供 Core NATS 和 JetStream 并发使用的连接。
// 调用方在所有消息使用方退出后负责关闭连接。
func New(cfg *Config) (*nats.Conn, error) {
	if cfg == nil {
		return nil, fmt.Errorf("%w: missing NATS configuration", ErrInvalidConfig)
	}
	if cfg.Username == "" || strings.ContainsAny(cfg.Username, ".*> \t\n\r") || cfg.Password == "" {
		return nil, fmt.Errorf("%w: expected service username and password", ErrInvalidConfig)
	}
	// 账号单独下发，禁止 URL 中的凭证覆盖服务身份。
	for address := range strings.SplitSeq(cfg.Address, ",") {
		u, err := url.Parse(strings.TrimSpace(address))
		if err != nil || u.Scheme != "tls" || u.Hostname() == "" || u.User != nil {
			return nil, fmt.Errorf("%w: expected tls:// NATS address without credentials", ErrInvalidConfig)
		}
	}
	tlsConfig, enabled, err := tlsx.NewTLSConfig(cfg.Tls)
	if err != nil {
		return nil, fmt.Errorf("%w: load client TLS: %w", ErrInvalidConfig, err)
	}
	if !enabled {
		return nil, fmt.Errorf("%w: mutual TLS requires ca_cert, client_cert and client_cert_key", ErrInvalidConfig)
	}
	nc, err := nats.Connect(cfg.Address,
		nats.Name(cfg.Username),
		nats.UserInfo(cfg.Username, cfg.Password),
		nats.Secure(tlsConfig),
		nats.CustomInboxPrefix("_INBOX."+cfg.Username),
		nats.Timeout(10*time.Second),
	)
	if errors.Is(err, nats.ErrAuthorization) {
		return nil, fmt.Errorf("%w: %w", ErrPermissionDenied, err)
	}
	return nc, err
}
