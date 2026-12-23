//go:build integration

package eventtest

import (
	"strings"
	"testing"

	"github.com/fireflycore/go-event-driven/internal/testutil/testconfig"
)

// settings 按集成测试使用的基础设施划分连接配置。
type settings struct {
	// Postgres 供事务、回执归集及隔离恢复测试使用。
	Postgres *postgresSettings `json:"postgres"`
	// NATS 供事件和回执的发布、订阅及迁移测试使用。
	NATS *NATSConfig `json:"nats"`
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
