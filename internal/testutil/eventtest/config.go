//go:build integration

package eventtest

import (
	"github.com/fireflycore/go-event-driven/internal/testutil/testconfig"
	"strings"
	"testing"
)

type settings struct {
	Postgres *postgresSettings `json:"postgres"`
	NATS     *natsSettings     `json:"nats"`
}

func loadSettings(t *testing.T) (settings, string) {
	t.Helper()
	var cfg settings
	directory := testconfig.Load(t, &cfg)
	return cfg, directory
}

func required(t *testing.T, field, value string) string {
	t.Helper()
	if strings.TrimSpace(value) == "" {
		t.Skipf("integration test requires %s in test configuration; see test.md", field)
	}
	return value
}

func optional(value, fallback string) string {
	if value = strings.TrimSpace(value); value != "" {
		return value
	}
	return fallback
}
