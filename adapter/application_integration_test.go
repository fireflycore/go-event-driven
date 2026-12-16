//go:build integration

package adapter_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fireflycore/go-event-driven/adapter"
	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/inbox"
	"github.com/fireflycore/go-event-driven/internal/testutil/eventtest"
	"github.com/fireflycore/go-event-driven/natsx"
	"github.com/fireflycore/go-event-driven/outbox"
	"github.com/fireflycore/go-micro/app"
	"github.com/fireflycore/gormx/tx"
	"github.com/google/uuid"
)

// 同一个应用、同一个预建 Consumer 接收两种事件，分别调用对应方法。
func TestApplicationMultipleEventHandlersPostgresAndNATS(t *testing.T) {
	dbConfig := eventtest.LoadPostgres(t)
	nats := eventtest.LoadNATS(t)
	db, sqlDB, _ := openBridgeTestSchema(t, dbConfig)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE application_projection (
		id text PRIMARY KEY,
		event_type text NOT NULL,
		version bigint NOT NULL
	)`); err != nil {
		t.Fatal(err)
	}
	manager, err := tx.NewManager(db)
	if err != nil {
		t.Fatal(err)
	}
	updated := event.EventDescriptor{
		EventType:     "example.user.updated.v1",
		MajorVersion:  1,
		Domain:        "user",
		EventName:     "updated",
		Semantics:     event.SemanticsSnapshot,
		ScopePolicy:   event.ScopePolicyTenantOnly,
		AggregateType: "user",
	}
	disabled := updated
	disabled.EventType = "example.user.disabled.v1"
	disabled.EventName = "disabled"
	var updatedCalls atomic.Int32
	var disabledCalls atomic.Int32
	handler := func(expected string, calls *atomic.Int32) inbox.TransactionalHandler {
		return func(txCtx context.Context, envelope *event.Envelope) error {
			if envelope.EventType != expected {
				return errors.New("event was dispatched to the wrong method")
			}
			transaction, err := manager.TxDB(txCtx)
			if err != nil {
				return err
			}
			if err := transaction.Exec("INSERT INTO application_projection(id,event_type,version) VALUES(?,?,?)", envelope.AggregateId, envelope.EventType, envelope.AggregateVersion).Error; err != nil {
				return err
			}
			calls.Add(1)
			return nil
		}
	}
	catalog, err := adapter.RegisterEvents(
		adapter.DeclarePublish(updated),
		adapter.DeclarePublish(disabled),
		adapter.Subscribe("projections", "application.user_projection", updated, handler(updated.EventType, &updatedCalls)),
		adapter.Subscribe("projections", "application.user_projection", disabled, handler(disabled.EventType, &disabledCalls)),
	)
	if err != nil {
		t.Fatal(err)
	}
	cfg := adapter.ApplicationConfig{
		Publisher: &adapter.PublishConfig{
			Stream: nats.Stream,
		},
		Subscriptions: map[string]adapter.SubscriptionConfig{
			"projections": {
				Stream:   nats.Stream,
				Consumer: nats.Consumer,
			},
		},
	}
	identity := &app.Config{Id: nats.ProviderAppId, Env: nats.Env}
	clients := nats.Clients(t, cfg.NATSRoles()...)
	application, err := adapter.NewApplication(cfg, identity, manager, clients, catalog, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := application.Stop(context.Background()); err != nil {
			t.Error(err)
		}
	})
	rollback := errors.New("rollback application transaction")
	if err := manager.InTx(ctx, func(txCtx context.Context) error {
		if err := application.Append(txCtx, updated.EventType, []byte(`{}`), outbox.WithTenant("tenant"), outbox.WithAggregate("user", uuid.NewString(), 1)); err != nil {
			return err
		}
		return rollback
	}); !errors.Is(err, rollback) {
		t.Fatal("rollback boundary changed", err)
	}
	var pending int64
	if err := db.Table("sys_outbox").Count(&pending).Error; err != nil || pending != 0 {
		t.Fatal("rolled back event escaped its transaction", err)
	}
	if err := manager.InTx(ctx, func(txCtx context.Context) error {
		for _, eventType := range []string{updated.EventType, disabled.EventType} {
			if err := application.Append(txCtx, eventType, []byte(`{}`), outbox.WithTenant("tenant"), outbox.WithAggregate("user", uuid.NewString(), 1)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- application.Run(ctx) }()
	for {
		var rows int64
		if err := db.Table("application_projection").Count(&rows).Error; err != nil {
			t.Fatal(err)
		}
		if rows == 2 {
			break
		}
		select {
		case err := <-done:
			t.Fatal("application stopped before both handlers committed", err)
		case <-ctx.Done():
			t.Fatal("application multi-event dispatch timed out", ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
	if updatedCalls.Load() != 1 || disabledCalls.Load() != 1 {
		t.Fatalf("wrong dispatch counts: updated=%d disabled=%d", updatedCalls.Load(), disabledCalls.Load())
	}
	var committed int64
	if err := db.Table("sys_inbox").Where("consumer_scope=? AND status=?", "application.user_projection", inbox.StatusSucceeded).Count(&committed).Error; err != nil || committed != 2 {
		t.Fatal("projection and inbox did not commit together", err)
	}
	if !application.Ready() || len(application.Status().Metrics.Consumers) != 1 {
		// 指标首次采样可能尚未完成；唯一消费 Worker 是稳定的配置验证依据。
		workers := 0
		for _, worker := range application.Status().Runtime.Workers {
			if worker.Name == "consumer.projections" {
				workers++
			}
		}
		if !application.Ready() || workers != 1 {
			t.Fatal("multiple events did not share one application consumer")
		}
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("application did not stop cleanly")
	}
	for role, client := range clients {
		if err := client.Conn().FlushTimeout(time.Second); err != nil {
			t.Fatalf("shared client %s unavailable after stop: %v", role, err)
		}
	}
}

// 运行时只借用客户端，构造或启动失败都应允许服务继续使用同一连接。
func TestApplicationBorrowsNATSOnFailure(t *testing.T) {
	cfg := eventtest.LoadNATS(t)
	db, _, _ := openBridgeTestSchema(t, eventtest.LoadPostgres(t))
	manager, err := tx.NewManager(db)
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := adapter.RegisterEvents(adapter.DeclarePublish(event.EventDescriptor{
		EventType: "example.user.updated.v1", MajorVersion: 1, Domain: "user", EventName: "updated",
		Semantics: event.SemanticsSnapshot, ScopePolicy: event.ScopePolicyTenantOnly,
	}))
	if err != nil {
		t.Fatal(err)
	}
	identity := &app.Config{Id: cfg.ProviderAppId, Env: cfg.Env}
	bindings := adapter.ApplicationConfig{Publisher: &adapter.PublishConfig{Stream: cfg.Stream, Role: "shared"}}
	owner := cfg.Clients(t, "publisher", "publisher")
	if len(owner) != 1 {
		t.Fatalf("unexpected connection count: %d", len(owner))
	}
	if _, err := adapter.NewApplication(bindings, identity, manager, owner, catalog, nil); !errors.Is(err, adapter.ErrInvalidConfig) {
		t.Fatalf("missing injected role: %v", err)
	}
	// 服务已有的客户端可以直接以业务角色名注入，无需对应角色的证书文件。
	js := owner["publisher"]
	clients := natsx.Clients{"shared": js}
	if _, err := adapter.NewApplication(bindings, identity, manager, clients, catalog, nil,
		adapter.WithPrecheck("publisher", func(context.Context) error { return nil })); !errors.Is(err, adapter.ErrDuplicateName) {
		t.Fatalf("assembly: %v", err)
	}
	failed := errors.New("business table unavailable")
	application, err := adapter.NewApplication(bindings, identity, manager, clients, catalog, nil,
		adapter.WithPrecheck("tables", func(context.Context) error { return failed }))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if err := application.Run(ctx); !errors.Is(err, failed) {
		t.Fatalf("precheck: %v", err)
	}
	if _, err := js.Stream(ctx, cfg.Stream); err != nil {
		t.Fatalf("injected client unavailable after precheck failure: %v", err)
	}
	if err := js.Conn().FlushTimeout(time.Second); err != nil {
		t.Fatalf("shared core NATS connection unavailable: %v", err)
	}
	owner.Close()
	if !js.Conn().IsClosed() {
		t.Fatal("connection owner failed to close NATS")
	}
}
