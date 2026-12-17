package natsx

import (
	"errors"
	"strings"
	"testing"

	"github.com/fireflycore/go-utils/tlsx"
)

func TestNewRejectsInvalidConfig(t *testing.T) {
	if _, err := New(nil); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("nil config: %v", err)
	}
	for _, tc := range []struct {
		name string
		cfg  Config
		want string
	}{
		{"empty account", Config{Address: "tls://local:4222"}, "username"},
		{"unsafe inbox", Config{Username: "app.*", Password: "p"}, "username"},
		{"plaintext", Config{Address: "nats://local:4222", Username: "app", Password: "p"}, "tls://"},
		{"embedded credentials", Config{Address: "tls://other:p@local:4222", Username: "app", Password: "p"}, "tls://"},
		{"mixed cluster", Config{Address: "tls://one:4222,nats://two:4222", Username: "app", Password: "p"}, "tls://"},
		{"missing TLS", Config{Address: "tls://local:4222", Username: "app", Password: "p"}, "mutual TLS"},
		{"partial TLS", Config{Address: "tls://local:4222", Username: "app", Password: "p", Tls: &tlsx.TLS{CaCert: "ca.pem"}}, "mutual TLS"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := New(&tc.cfg); !errors.Is(err, ErrInvalidConfig) || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}
