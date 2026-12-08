//go:build integration

package adapter_test

import (
	"context"
	"errors"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fireflycore/go-event-driven/adapter"
	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/inbox"
	"github.com/fireflycore/go-event-driven/internal/testutil/eventtest"
	"github.com/fireflycore/go-event-driven/migrations"
	"github.com/fireflycore/go-event-driven/outbox"
	"github.com/fireflycore/go-micro/app"
	"github.com/fireflycore/gormx/tx"
	"github.com/google/uuid"
)

// 同一个应用、同一个预建 Consumer 接收两种事件，分别调用对应方法。
func TestApplicationMultipleEventHandlersPostgresAndNATS(t *testing.T) {
	pg := eventtest.LoadPostgres(t)
	nats := eventtest.LoadNATS(t, "publisher", "consumer")
	directory := os.Getenv("FIREFLY_IT_NATS_CERT_DIR")
	if directory == "" {
		t.Fatal("FIREFLY_IT_NATS_CERT_DIR is required for application configuration")
	}
	db, sqlDB, _ := openBridgeTestSchema(t, pg)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := migrations.Apply(ctx, sqlDB); err != nil {
		t.Fatal(err)
	}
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
			if err := transaction.Exec("INSERT INTO application_projection(id,event_type,version) VALUES(?,?,?)", envelope.AggregateID, envelope.EventType, envelope.AggregateVersion).Error; err != nil {
				return err
			}
			calls.Add(1)
			return nil
		}
	}
	catalog, err := adapter.NewCatalog(
		adapter.Publish(updated),
		adapter.Publish(disabled),
		adapter.Subscribe("projections", "application.user_projection", updated, handler(updated.EventType, &updatedCalls)),
		adapter.Subscribe("projections", "application.user_projection", disabled, handler(disabled.EventType, &disabledCalls)),
	)
	if err != nil {
		t.Fatal(err)
	}
	application, err := adapter.NewApplication(adapter.ApplicationConfig{
		Enabled: true,
		URL:     nats.Publisher.URL,
		CertDir: directory,
		Publisher: &adapter.PublishConfig{
			Stream: nats.Stream,
		},
		Subscriptions: map[string]adapter.SubscriptionConfig{
			"projections": {
				Stream:   nats.Stream,
				Consumer: nats.Consumer,
				Sources: map[string][]string{
					updated.EventType:  {nats.ProviderAppID},
					disabled.EventType: {nats.ProviderAppID},
				},
			},
		},
	}, &app.Config{
		Id:  nats.ProviderAppID,
		Env: nats.Env,
	}, manager, catalog, nil)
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
	if err := db.Table("sys_inbox").Where("consumer_scope=? AND status=?", "application.user_projection", "DONE").Count(&committed).Error; err != nil || committed != 2 {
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
}
