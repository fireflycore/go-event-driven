//go:build integration

package adapter

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/internal/testutil/eventtest"
	"github.com/fireflycore/go-event-driven/natsjs"
	"github.com/fireflycore/go-micro/app"
	"github.com/nats-io/nats.go/jetstream"
	"gorm.io/driver/postgres"
)

// 两个独立进度分别订阅 A 和 A/C。重复测试沿用进度，避免删除或重建测试对象。
func TestMigrateIndependentSubscriptions(t *testing.T) {
	cfg := eventtest.LoadNATS(t)
	js := cfg.JetStream(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	id := &app.Config{Id: cfg.ServiceAppId, Env: cfg.Env}
	catalog := func(names ...string) *Catalog {
		t.Helper()
		var declarations []Declaration
		for _, name := range names {
			declarations = append(declarations, Subscribe("migration."+name, applicationTestDescriptor(name), func(context.Context, *event.Envelope) error { panic("migration invoked a handler") }))
		}
		c, err := RegisterEvents(declarations...)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	// 在最后一项预检终止启动，保留消息给下面的独立拉取断言。整个过程无需访问数据库。
	manager := offlineManager(t, postgres.Open("host=localhost dbname=offline"))
	verified := errors.New("stop after binding verification")
	start := func(service string, catalog *Catalog, autoMigrate bool) error {
		t.Helper()
		bindings, err := catalog.Bindings(cfg.Env, BindingOptions{Product: "ff", Service: service})
		if err != nil {
			t.Fatal(err)
		}
		bindings.WithAutoMigrate(autoMigrate)
		application, err := NewApplication(bindings, id, manager, js.Conn(), catalog, nil,
			WithPrecheck("stop_before_fetch", func(context.Context) error { return verified }))
		if err != nil {
			t.Fatal(err)
		}
		err = application.Run(ctx)
		if errors.Is(err, verified) {
			return nil
		}
		if !errors.Is(err, ErrPrecheckFailed) {
			t.Fatalf("expected startup to stop before fetching messages: %v", err)
		}
		return err
	}
	first, second := catalog("a"), catalog("a", "c")
	if _, err := js.Consumer(ctx, cfg.Stream, "BILLING"); errors.Is(err, jetstream.ErrConsumerNotFound) {
		if err := start("billing", first, false); !errors.Is(err, natsjs.ErrConsumerNotFound) {
			t.Fatalf("read-only startup with missing consumer: %v", err)
		}
	}
	if err := start("billing", first, true); err != nil {
		t.Fatal(err)
	}
	if err := start("billing", second, false); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("read-only startup with expanded filters: %v", err)
	}
	if err := start("billing", first, false); err != nil {
		t.Fatal(err)
	}
	publish := func(name string) {
		t.Helper()
		subject := "evt." + cfg.Env + ".example.user.v1." + name + ".tenant"
		if _, err := js.Publish(ctx, subject, []byte(name), jetstream.WithExpectStream(cfg.Stream)); err != nil {
			t.Fatal(err)
		}
	}
	consume := func(name, want string) *jetstream.ConsumerInfo {
		t.Helper()
		co, err := js.Consumer(ctx, cfg.Stream, name)
		if err != nil {
			t.Fatal(err)
		}
		for _, key := range want {
			msg, err := co.Next(jetstream.FetchMaxWait(2 * time.Second))
			if err != nil {
				t.Fatal(err)
			}
			if string(msg.Data()) != string(key) {
				t.Fatalf("%s got %q, want %c", name, msg.Data(), key)
			}
			if err := msg.DoubleAck(ctx); err != nil {
				t.Fatal(err)
			}
		}
		info, err := co.Info(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if info.NumPending != 0 || info.NumAckPending != 0 {
			t.Fatalf("%s unexpected pending messages: %+v", name, info)
		}
		return info
	}
	// BILLING 已确认 A 之后，AUDIT 仍可独立接收同一条 A。
	publish("a")
	consume("BILLING", "a")
	// 首次只订阅 A，随后原地扩展。重复运行沿用上次的 A/C，不能缩小过滤范围。
	initial := second
	if _, err := js.Consumer(ctx, cfg.Stream, "AUDIT"); errors.Is(err, jetstream.ErrConsumerNotFound) {
		initial = first
	} else if err != nil {
		t.Fatal(err)
	}
	if err := start("audit", initial, true); err != nil {
		t.Fatal(err)
	}
	before := consume("AUDIT", "a")
	if err := start("audit", second, true); err != nil {
		t.Fatal(err)
	}
	if err := start("audit", catalog("c", "a"), true); err != nil {
		t.Fatal(err)
	}
	if err := start("audit", first, true); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("shrink: %v", err)
	}
	if err := start("audit", first, false); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("old startup: %v", err)
	}
	if err := start("audit", second, false); err != nil {
		t.Fatal(err)
	}
	after := consume(before.Name, "")
	if !before.Created.Equal(after.Created) || before.AckFloor.Consumer != after.AckFloor.Consumer || before.AckFloor.Stream != after.AckFloor.Stream {
		t.Fatal("migration reset progress")
	}
	publish("b")
	publish("c")
	consume("AUDIT", "c")
	consume("BILLING", "")
}
