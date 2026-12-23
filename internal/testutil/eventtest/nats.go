//go:build integration

package eventtest

import (
	"testing"

	"github.com/fireflycore/go-event-driven/internal/testutil/testconfig"
	"github.com/fireflycore/go-event-driven/natsx"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// NATSConfig 在服务连接参数之外指定集成测试使用的预建资源。
type NATSConfig struct {
	// Config 包含服务账号、连接地址与双向 TLS 凭据路径。
	natsx.Config
	// Stream 是集成测试使用的事件流名称。
	Stream string `json:"stream"`
	// Consumer 是预建的事件拉取消费者名称。
	Consumer string `json:"consumer"`
	// ReceiptStream 是收发业务回执的独立流名称。
	ReceiptStream string `json:"receipt_stream"`
	// ReceiptConsumer 是归集回执的持久消费者名称。
	ReceiptConsumer string `json:"receipt_consumer"`
	// Env 指定测试事件及回执主题的环境段，默认 test。
	Env string `json:"env"`
	// ServiceAppId 写入测试事件的来源身份，并决定回执接收地址。
	ServiceAppId string `json:"service_app_id"`
}

// LoadNATS 读取连接及测试资源配置，证书路径相对于测试配置目录解析。
func LoadNATS(t *testing.T) NATSConfig {
	t.Helper()
	settings, directory := loadSettings(t)
	cfg := settings.NATS
	if cfg == nil {
		t.Skip("NATS test requires nats settings; see test.md")
	}
	required(t, "nats.address", cfg.Address)
	required(t, "nats.stream", cfg.Stream)
	required(t, "nats.username", cfg.Username)
	required(t, "nats.password", cfg.Password)
	cfg.Env = optional(cfg.Env, "test")
	cfg.ServiceAppId = optional(cfg.ServiceAppId, "test_app")
	if tls := cfg.Tls; tls != nil {
		tls.CaCert = testconfig.File(t, directory, "nats.tls.ca_cert", tls.CaCert)
		tls.ClientCert = testconfig.File(t, directory, "nats.tls.client_cert", tls.ClientCert)
		tls.ClientCertKey = testconfig.File(t, directory, "nats.tls.client_cert_key", tls.ClientCertKey)
	}
	return *cfg
}

// Connect 模拟服务在所有借用方退出后关闭唯一的连接。
func (cfg NATSConfig) Connect(t *testing.T) *nats.Conn {
	t.Helper()
	nc, err := natsx.New(&cfg.Config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	return nc
}

// JetStream 用测试连接创建客户端，在测试结束时释放底层连接。
func (cfg NATSConfig) JetStream(t *testing.T) jetstream.JetStream {
	t.Helper()
	js, err := jetstream.New(cfg.Connect(t))
	if err != nil {
		t.Fatal(err)
	}
	return js
}
