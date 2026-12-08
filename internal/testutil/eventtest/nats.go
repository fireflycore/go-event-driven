//go:build integration

package eventtest

import (
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/fireflycore/go-event-driven/natsjs"
)

type NATSConfig struct {
	Stream        string
	Consumer      string
	Env           string
	ProviderAppID string
	Publisher     natsjs.ClientConfig
	Subscriber    natsjs.ClientConfig
}

func LoadNATS(t *testing.T, roles ...string) NATSConfig {
	t.Helper()
	address := required(t, "FIREFLY_IT_NATS_URL")
	parsed, err := url.Parse(address)
	if err != nil || parsed.Hostname() == "" {
		t.Fatal("FIREFLY_IT_NATS_URL is invalid")
	}
	requireRemote(t, parsed.Hostname())
	cfg := NATSConfig{
		Stream:        required(t, "FIREFLY_IT_NATS_STREAM"),
		Env:           optional("FIREFLY_IT_NATS_ENV", "it_m1"),
		ProviderAppID: optional("FIREFLY_IT_NATS_PROVIDER_APP_ID", "firefly_it"),
	}
	for _, role := range roles {
		switch role {
		case "publisher":
			cfg.Publisher = loadNATSClient(t, address, role)
		case "consumer":
			cfg.Consumer = required(t, "FIREFLY_IT_NATS_CONSUMER")
			cfg.Subscriber = loadNATSClient(t, address, role)
		default:
			t.Fatalf("unknown integration NATS role %q", role)
		}
	}
	return cfg
}

func loadNATSClient(t *testing.T, address, role string) natsjs.ClientConfig {
	t.Helper()
	directory := strings.TrimSpace(os.Getenv("FIREFLY_IT_NATS_CERT_DIR"))
	prefix := "FIREFLY_IT_NATS_" + strings.ToUpper(role)
	ca := certFile(t, "FIREFLY_IT_NATS_CA_CERT", directory, "ca.pem")
	cert := certFile(t, prefix+"_CERT", directory, role+".pem")
	key := certFile(t, prefix+"_KEY", directory, role+"-key.pem")
	credsPath := strings.TrimSpace(os.Getenv(prefix + "_CREDS"))
	var creds natsjs.Credentials
	// Preserve explicit environment credentials when no role file was configured.
	if credsPath != "" || directory != "" {
		credsPath = certFile(t, prefix+"_CREDS", directory, role+".json")
		loaded, err := natsjs.LoadCredentialsFile(credsPath)
		if err != nil {
			t.Fatalf("load NATS %s credentials: %v", role, err)
		}
		creds = loaded
	}
	if value := strings.TrimSpace(os.Getenv(prefix + "_USER")); value != "" {
		creds.User = value
	}
	if value := os.Getenv(prefix + "_PASSWORD"); value != "" {
		creds.Password = value
	}
	if value := strings.TrimSpace(os.Getenv(prefix + "_INBOX_PREFIX")); value != "" {
		creds.InboxPrefix = value
	}
	cfg := natsjs.ClientConfig{
		URL:            address,
		Credentials:    creds,
		ConnectTimeout: 10 * time.Second,
		Name:           "go-event-driven-it-" + role,
		TLS: natsjs.TLSConfig{
			CACertPath:     ca,
			ClientCertPath: cert,
			ClientKeyPath:  key,
			ServerName:     strings.TrimSpace(os.Getenv("FIREFLY_IT_NATS_SERVER_NAME")),
		},
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("invalid NATS %s configuration: %v", role, err)
	}
	return cfg
}
