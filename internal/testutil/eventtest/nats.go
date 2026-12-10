//go:build integration

package eventtest

import (
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/fireflycore/go-event-driven/internal/testutil/testconfig"
	"github.com/fireflycore/go-event-driven/natsjs"
)

type NATSConfig struct {
	URL                string
	CertDir            string
	ReceiptStream      string
	ReceiptConsumer    string
	ReceiptPublishRole string
	ReceiptReceiveRole string
	Stream             string
	Consumer           string
	Env                string
	ProviderAppID      string
	Publisher          natsjs.ClientConfig
	Subscriber         natsjs.ClientConfig
}

type natsSettings struct {
	URL                string `json:"url"`
	Stream             string `json:"stream"`
	Consumer           string `json:"consumer"`
	Env                string `json:"env"`
	ProviderAppID      string `json:"provider_app_id"`
	CertDir            string `json:"cert_dir"`
	ServerName         string `json:"server_name"`
	ReceiptStream      string `json:"receipt_stream"`
	ReceiptConsumer    string `json:"receipt_consumer"`
	ReceiptPublishRole string `json:"receipt_publish_role"`
	ReceiptReceiveRole string `json:"receipt_receive_role"`
}

func LoadNATS(t *testing.T, roles ...string) NATSConfig {
	t.Helper()
	settings, directory := loadSettings(t)
	input := settings.NATS
	if input == nil {
		t.Skip("NATS test requires nats settings; see test.md")
	}
	address := required(t, "nats.url", input.URL)
	parsed, err := url.Parse(address)
	if err != nil || parsed.Hostname() == "" {
		t.Fatal("invalid nats.url")
	}
	cfg := NATSConfig{
		URL:                address,
		Stream:             required(t, "nats.stream", input.Stream),
		Env:                optional(input.Env, "test"),
		ProviderAppID:      optional(input.ProviderAppID, "test_app"),
		CertDir:            testconfig.Path(directory, required(t, "nats.cert_dir", input.CertDir)),
		ReceiptStream:      strings.TrimSpace(input.ReceiptStream),
		ReceiptConsumer:    strings.TrimSpace(input.ReceiptConsumer),
		ReceiptPublishRole: input.ReceiptPublishRole, ReceiptReceiveRole: input.ReceiptReceiveRole,
	}
	for _, role := range roles {
		switch role {
		case "publisher":
			cfg.Publisher = loadNATSClient(t, address, cfg.CertDir, input.ServerName, role)
		case "consumer":
			cfg.Consumer = required(t, "nats.consumer", input.Consumer)
			cfg.Subscriber = loadNATSClient(t, address, cfg.CertDir, input.ServerName, role)
		default:
			t.Fatalf("unknown integration NATS role %q", role)
		}
	}
	return cfg
}

func loadNATSClient(t *testing.T, address, directory, serverName, role string) natsjs.ClientConfig {
	t.Helper()
	file := func(name string) string { return testconfig.File(t, directory, "nats "+role+" "+name, name) }
	creds, err := natsjs.LoadCredentialsFile(file(role + ".json"))
	if err != nil {
		t.Fatalf("invalid NATS %s credentials: %v", role, err)
	}
	cfg := natsjs.ClientConfig{
		URL:            address,
		Credentials:    creds,
		ConnectTimeout: 10 * time.Second,
		Name:           "go-event-driven-test-" + role,
		TLS: natsjs.TLSConfig{
			CACertPath:     file("ca.pem"),
			ClientCertPath: file(role + ".pem"),
			ClientKeyPath:  file(role + "-key.pem"),
			ServerName:     serverName,
		},
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("invalid NATS %s configuration: %v", role, err)
	}
	return cfg
}
