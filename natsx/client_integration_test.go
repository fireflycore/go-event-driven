//go:build integration

package natsx_test

import (
	"strings"
	"testing"
	"time"

	"github.com/fireflycore/go-event-driven/internal/testutil/eventtest"
	"github.com/nats-io/nats.go"
)

// 同一个服务连接既能绑定 JetStream，也能收发普通请求及临时应答。
func TestSharedConnection(t *testing.T) {
	cfg := eventtest.LoadNATS(t)
	js := cfg.JetStream(t)
	nc := js.Conn()
	subject := "core." + cfg.Env + ".ping." + cfg.Username
	sub, err := nc.Subscribe(subject, func(m *nats.Msg) {
		if err := m.Respond([]byte(m.Reply)); err != nil {
			t.Error(err)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Unsubscribe()
	if _, err := js.Stream(t.Context(), cfg.Stream); err != nil {
		t.Fatal(err)
	}
	var previous string
	for range 2 {
		msg, err := nc.Request(subject, nil, 2*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		reply := string(msg.Data)
		if !strings.HasPrefix(reply, "_INBOX."+cfg.Username+".") || reply == previous {
			t.Fatalf("unexpected reply subject %q", reply)
		}
		previous = reply
	}
}
