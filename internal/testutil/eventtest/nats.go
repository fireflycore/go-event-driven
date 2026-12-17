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
	natsx.Config
	Stream          string `json:"stream"`
	Consumer        string `json:"consumer"`
	ReceiptStream   string `json:"receipt_stream"`
	ReceiptConsumer string `json:"receipt_consumer"`
	Env             string `json:"env"`
	ProviderAppId   string `json:"provider_app_id"`
}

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
	cfg.ProviderAppId = optional(cfg.ProviderAppId, "test_app")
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

func (cfg NATSConfig) JetStream(t *testing.T) jetstream.JetStream {
	t.Helper()
	js, err := jetstream.New(cfg.Connect(t))
	if err != nil {
		t.Fatal(err)
	}
	return js
}
