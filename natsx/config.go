// Package natsx 创建服务共享的 NATS 连接，可独立于事件运行时使用。
package natsx

import (
	"errors"

	"github.com/fireflycore/go-utils/tlsx"
)

var (
	// ErrInvalidConfig 表示连接地址、服务账号或双向 TLS 配置无效。
	ErrInvalidConfig = errors.New("natsx: invalid configuration")
	// ErrPermissionDenied 表示 NATS 服务端拒绝连接身份。
	ErrPermissionDenied = errors.New("natsx: authorization denied")
)

// Config 对应配置中心 messaging/nats，供同一服务的所有消息使用方共享。
type Config struct {
	// Address 为一个或多个用逗号分隔的 tls:// 地址。
	Address string `json:"address"`
	// Username 为服务账号，也是临时响应主题的隔离标识。
	Username string `json:"username"`
	// Password 为服务账号密码。
	Password string `json:"password"`
	// Tls 指定服务端 CA、客户端证书和私钥文件。
	Tls *tlsx.TLS `json:"tls"`
}
