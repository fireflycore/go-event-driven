package natsx

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestConfigAndCredentialsValidation(t *testing.T) {
	dir := t.TempDir()
	credsPath := filepath.Join(dir, "publisher.json")
	if err := os.WriteFile(credsPath, []byte(`{"user":"firefly_it_publisher","password":"secret","inbox_prefix":"_INBOX.firefly_it_publisher"}`), 0o600); err != nil {
		t.Fatalf("write creds: %v", err)
	}
	creds, err := LoadCredentialsFile(credsPath)
	if err != nil {
		t.Fatalf("LoadCredentialsFile failed: %v", err)
	}
	if creds.User != "firefly_it_publisher" || creds.InboxPrefix != "_INBOX.firefly_it_publisher" {
		t.Fatalf("unexpected creds: %+v", creds)
	}

	// 拒绝通用 _INBOX 与明文 nats:// 协议。
	badInbox := Credentials{
		User:        "u",
		Password:    "p",
		InboxPrefix: "_INBOX",
	}
	if err := badInbox.Validate(); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for generic _INBOX, got %v", err)
	}

	for _, cfg := range []*Config{
		nil,
		{URL: "nats://localhost:4222", CertDir: dir},
		{URL: "tls://localhost:4222"},
	} {
		if _, err := New(cfg, "publisher"); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("invalid connection config: %v", err)
		}
	}
	cfg := &Config{URL: "tls://localhost:4222", CertDir: dir}
	for _, roles := range [][]string{nil, {""}, {"../../secret"}, {"missing"}} {
		if _, err := New(cfg, roles...); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("roles %q: %v", roles, err)
		}
	}
	if _, err := New(cfg, "publisher"); err == nil {
		t.Fatal("accepted missing client certificate and CA")
	}
}
