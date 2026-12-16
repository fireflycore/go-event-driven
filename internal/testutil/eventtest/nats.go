//go:build integration

package eventtest

import (
	"slices"
	"strings"
	"testing"

	"github.com/fireflycore/go-event-driven/internal/testutil/testconfig"
	"github.com/fireflycore/go-event-driven/natsx"
)

type NATSConfig struct {
	natsx.Config
	ReceiptStream      string
	ReceiptConsumer    string
	ReceiptPublishRole string
	ReceiptReceiveRole string
	Stream             string
	Consumer           string
	Env                string
	ProviderAppId      string
}

type natsSettings struct {
	URL                string `json:"url"`
	Stream             string `json:"stream"`
	Consumer           string `json:"consumer"`
	Env                string `json:"env"`
	ProviderAppId      string `json:"provider_app_id"`
	CertDir            string `json:"cert_dir"`
	ServerName         string `json:"server_name"`
	ReceiptStream      string `json:"receipt_stream"`
	ReceiptConsumer    string `json:"receipt_consumer"`
	ReceiptPublishRole string `json:"receipt_publish_role"`
	ReceiptReceiveRole string `json:"receipt_receive_role"`
}

func LoadNATS(t *testing.T) NATSConfig {
	t.Helper()
	settings, directory := loadSettings(t)
	input := settings.NATS
	if input == nil {
		t.Skip("NATS test requires nats settings; see test.md")
	}
	address := required(t, "nats.url", input.URL)
	return NATSConfig{
		Config: natsx.Config{
			URL:        address,
			CertDir:    testconfig.Path(directory, required(t, "nats.cert_dir", input.CertDir)),
			ServerName: input.ServerName,
			Name:       "go-event-driven-test",
		},
		Stream:             required(t, "nats.stream", input.Stream),
		Consumer:           input.Consumer,
		Env:                optional(input.Env, "test"),
		ProviderAppId:      optional(input.ProviderAppId, "test_app"),
		ReceiptStream:      strings.TrimSpace(input.ReceiptStream),
		ReceiptConsumer:    strings.TrimSpace(input.ReceiptConsumer),
		ReceiptPublishRole: input.ReceiptPublishRole,
		ReceiptReceiveRole: input.ReceiptReceiveRole,
	}
}

// Clients 模拟服务在装配前建连，在所有借用方停止后释放连接。
func (cfg NATSConfig) Clients(t *testing.T, roles ...string) natsx.Clients {
	t.Helper()
	if slices.Contains(roles, "consumer") {
		required(t, "nats.consumer", cfg.Consumer)
	}
	clients, err := natsx.New(&cfg.Config, roles...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(clients.Close)
	return clients
}
