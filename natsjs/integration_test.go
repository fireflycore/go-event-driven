//go:build integration

package natsjs_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/natsjs"
	"github.com/fireflycore/go-event-driven/relay"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

type remoteNATSConfig struct {
	client     natsjs.ClientConfig
	streamName string
	envSlot    string
	providerID string
}

func loadRemoteNATSConfig(t *testing.T) remoteNATSConfig {
	t.Helper()
	var missing []string

	natsURL := strings.TrimSpace(os.Getenv("FIREFLY_IT_NATS_URL"))
	if natsURL == "" {
		missing = append(missing, "FIREFLY_IT_NATS_URL")
	}
	streamName := strings.TrimSpace(os.Getenv("FIREFLY_IT_NATS_STREAM"))
	if streamName == "" {
		missing = append(missing, "FIREFLY_IT_NATS_STREAM")
	}
	envSlot := strings.TrimSpace(os.Getenv("FIREFLY_IT_NATS_ENV"))
	if envSlot == "" {
		envSlot = "it_m1"
	}
	providerID := strings.TrimSpace(os.Getenv("FIREFLY_IT_NATS_PROVIDER_APP_ID"))
	if providerID == "" {
		providerID = "firefly_it"
	}

	certDir := strings.TrimSpace(os.Getenv("FIREFLY_IT_NATS_CERT_DIR"))
	caCert := strings.TrimSpace(os.Getenv("FIREFLY_IT_NATS_CA_CERT"))
	clientCert := strings.TrimSpace(os.Getenv("FIREFLY_IT_NATS_PUBLISHER_CERT"))
	clientKey := strings.TrimSpace(os.Getenv("FIREFLY_IT_NATS_PUBLISHER_KEY"))
	credsPath := strings.TrimSpace(os.Getenv("FIREFLY_IT_NATS_PUBLISHER_CREDS"))
	if certDir != "" {
		if caCert == "" {
			caCert = filepath.Join(certDir, "ca.pem")
		}
		if clientCert == "" {
			clientCert = filepath.Join(certDir, "publisher.pem")
		}
		if clientKey == "" {
			clientKey = filepath.Join(certDir, "publisher-key.pem")
		}
		if credsPath == "" {
			credsPath = filepath.Join(certDir, "publisher.json")
		}
	}

	checkFile := func(name, path string) {
		if path == "" {
			missing = append(missing, name+" (or FIREFLY_IT_NATS_CERT_DIR)")
			return
		}
		info, err := os.Stat(path)
		if err != nil || info.IsDir() {
			missing = append(missing, fmt.Sprintf("%s=%q not readable file", name, path))
		}
	}
	checkFile("FIREFLY_IT_NATS_CA_CERT", caCert)
	checkFile("FIREFLY_IT_NATS_PUBLISHER_CERT", clientCert)
	checkFile("FIREFLY_IT_NATS_PUBLISHER_KEY", clientKey)
	checkFile("FIREFLY_IT_NATS_PUBLISHER_CREDS", credsPath)

	if len(missing) > 0 {
		t.Fatalf("missing remote NATS JetStream integration test configuration (refusing to fallback or skip): %s", strings.Join(missing, "; "))
	}

	creds, err := natsjs.LoadCredentialsFile(credsPath)
	if err != nil {
		t.Fatalf("load publisher credentials %q: %v", credsPath, err)
	}

	return remoteNATSConfig{
		client: natsjs.ClientConfig{
			URL:            natsURL,
			Credentials:    creds,
			ConnectTimeout: 10 * time.Second,
			Name:           "go-event-driven-it-publisher",
			TLS: natsjs.TLSConfig{
				CACertPath:     caCert,
				ClientCertPath: clientCert,
				ClientKeyPath:  clientKey,
				ServerName:     strings.TrimSpace(os.Getenv("FIREFLY_IT_NATS_SERVER_NAME")),
			},
		},
		streamName: streamName,
		envSlot:    envSlot,
		providerID: providerID,
	}
}

func TestRemoteNATSJetStreamPublisherBindingAndACL(t *testing.T) {
	cfg := loadRemoteNATSConfig(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	asyncErrs := make(chan error, 8)
	cfg.client.AsyncErrHook = func(_ *nats.Conn, _ *nats.Subscription, err error) {
		select {
		case asyncErrs <- err:
		default:
		}
	}

	nc, js, err := natsjs.Connect(cfg.client)
	if err != nil {
		t.Fatalf("connect remote NATS failed: %v", err)
	}
	t.Cleanup(func() {
		nc.Close()
	})

	prefix := fmt.Sprintf("evt.%s.%s.", cfg.envSlot, cfg.providerID)
	pub, err := natsjs.NewPublisher(js, natsjs.DefaultPublisherConfig(cfg.streamName, prefix))
	if err != nil {
		t.Fatalf("NewPublisher failed: %v", err)
	}

	// 1. 仅凭最小凭证通过 $JS.API.STREAM.INFO.<stream> 完成绑定校验。
	info, err := pub.VerifyBinding(ctx)
	if err != nil {
		t.Fatalf("VerifyBinding failed: %v", err)
	}
	t.Logf("verified stream=%s retention=%s discard=%s msgs=%d",
		info.Config.Name, info.Config.Retention, info.Config.Discard, info.State.Msgs)

	// 2. 构建合法事件并发布，获得真实 PubAck；重复用同一 EventID 发布幂等去重成功。
	reg := event.NewRegistry()
	if err := reg.Register(event.EventDescriptor{
		EventType:    "it.relay.pinged.v1",
		MajorVersion: 1,
		Domain:       "relay",
		EventName:    "pinged",
		Semantics:    event.SemanticsSnapshot,
		ScopePolicy:  event.ScopePolicyTenantOnly,
	}); err != nil {
		t.Fatalf("register descriptor: %v", err)
	}
	builder, err := event.NewBuilder(event.ProducerIdentity{
		Env:          cfg.envSlot,
		ServiceAppID: cfg.providerID,
	}, reg)
	if err != nil {
		t.Fatalf("NewBuilder: %v", err)
	}
	prepared, err := builder.Build("it.relay.pinged.v1", []byte(`{"ping":true}`), event.BuildInput{
		Scope: event.TenantScope("it_tenant"),
		Aggregate: event.AggregateRef{
			Type:    "relay_probe",
			ID:      "probe-1",
			Version: 1,
		},
	})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}

	msg := relay.Message{
		EventID:       prepared.EventID,
		Subject:       prepared.Subject,
		EventType:     prepared.EventType,
		EnvelopeBytes: prepared.EnvelopeBytes,
	}
	if err := pub.Publish(ctx, msg); err != nil {
		t.Fatalf("first Publish failed: %v", err)
	}
	if err := pub.Publish(ctx, msg); err != nil {
		t.Fatalf("duplicate Publish with same Nats-Msg-Id failed: %v", err)
	}

	// 3. 验证最小运行凭证越权创建 Stream 时，服务端明确返回 Permissions Violation（非单纯超时）。
	deniedCtx, deniedCancel := context.WithTimeout(ctx, 2*time.Second)
	defer deniedCancel()
	_, createErr := js.CreateStream(deniedCtx, jetstream.StreamConfig{
		Name:     "FF_IT_UNAUTHORIZED_PROBE",
		Subjects: []string{"evt.unauthorized.>"},
	})
	if createErr == nil {
		t.Fatal("publisher runtime credential must not be allowed to create streams")
	}
	select {
	case permErr := <-asyncErrs:
		if !strings.Contains(strings.ToLower(permErr.Error()), "permissions violation") {
			t.Fatalf("expected explicit permissions violation from server, got %v", permErr)
		}
		t.Logf("confirmed server ACL rejection: %v", permErr)
	case <-time.After(2 * time.Second):
		t.Fatalf("expected explicit permissions violation error on connection, only saw %v", createErr)
	}
}
