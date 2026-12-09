package adapter

import (
	"testing"

	"github.com/fireflycore/go-event-driven/natsjs"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// SetNATSConnectForTest 仅供测试替换 NATS 连接函数，用于验证纯 RPC 模式绝不触发 NATS 连接。
func SetNATSConnectForTest(t *testing.T, fn func(natsjs.ClientConfig) (*nats.Conn, jetstream.JetStream, error)) {
	t.Helper()
	prev := natsConnectFn
	natsConnectFn = fn
	t.Cleanup(func() {
		natsConnectFn = prev
	})
}
