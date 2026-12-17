package adapter

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/outbox"
	"github.com/fireflycore/go-event-driven/quarantine"
	"github.com/fireflycore/go-event-driven/receipt"
	"github.com/fireflycore/go-micro/app"
	"github.com/fireflycore/gormx/tx"
	"github.com/nats-io/nats.go"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

// 仅覆盖 GORM 方言名，测试不连接数据库或消息服务。
type unsupportedDialector struct{ gorm.Dialector }

func (unsupportedDialector) Name() string { return "mysql" }

func TestApplicationRejectsUnsupportedStorage(t *testing.T) {
	db, err := gorm.Open(unsupportedDialector{postgres.Open("host=localhost dbname=offline")}, &gorm.Config{
		DisableAutomaticPing: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pool.Close() })
	manager, err := tx.NewManager(db)
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := RegisterEvents(DeclarePublish(applicationTestDescriptor("updated")))
	if err != nil {
		t.Fatal(err)
	}
	cfg := ApplicationConfig{
		Publisher: &PublishConfig{Stream: "EVENTS"},
	}
	identity := &app.Config{
		Id:  "publisher",
		Env: "test",
	}
	if _, err := NewApplication(cfg, identity, nil, nil, catalog, nil); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("missing transaction manager: %v", err)
	}
	if _, err := NewApplication(cfg, identity, manager, nil, catalog, nil); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("missing NATS connection: %v", err)
	}
	application, err := NewApplication(cfg, identity, manager, &nats.Conn{}, catalog, nil)
	if application != nil || !errors.Is(err, ErrInvalidConfig) || !strings.Contains(err.Error(), "PostgreSQL") || !strings.Contains(err.Error(), "mysql") {
		t.Fatalf("expected a storage configuration error at construction, got %v", err)
	}
}

func applicationTestDescriptor(name string) event.EventDescriptor {
	return event.EventDescriptor{
		EventType:     "example.user." + name + ".v1",
		MajorVersion:  1,
		Domain:        "user",
		EventName:     name,
		Semantics:     event.SemanticsSnapshot,
		ScopePolicy:   event.ScopePolicyTenantOnly,
		AggregateType: "user",
	}
}

func TestRegisterEventsMultipleHandlersAndReceipts(t *testing.T) {
	updated := applicationTestDescriptor("updated")
	disabled := applicationTestDescriptor("disabled")
	auditFact := event.EventDescriptor{
		EventType:     "example.user.audit_logged.v1",
		MajorVersion:  1,
		Domain:        "user",
		EventName:     "audit_logged",
		Semantics:     event.SemanticsAppendFact,
		ScopePolicy:   event.ScopePolicyAny,
		AggregateType: "user",
	}

	var calls []string
	handler := func(_ context.Context, envelope *event.Envelope) error {
		calls = append(calls, envelope.EventType)
		return nil
	}
	resultHandler := func(_ context.Context, envelope *event.Envelope) (event.HandlerResult, error) {
		calls = append(calls, "result:"+envelope.EventType)
		return event.TaskAcceptedResult("audit task accepted", "job:1"), nil
	}
	observedReceipts := 0

	catalog, err := RegisterEvents(
		DeclarePublish(updated),
		DeclarePublish(auditFact),
		Subscribe("projections", "projection.users", updated, handler),
		Subscribe("projections", "projection.users", disabled, handler),
		SubscribeResult("audit", "audit.logger", auditFact, resultHandler),
		ObserveResults(func(context.Context, *receipt.Envelope) { observedReceipts++ }),
	)
	if err != nil {
		t.Fatal(err)
	}
	// 构造后冻结，禁止后续修改。
	if err := DeclarePublish(disabled)(catalog); err == nil {
		t.Fatal("catalog could be modified after construction")
	}

	bindings := catalog.bindings("projections", "test")
	if len(bindings) != 2 {
		t.Fatalf("bindings=%v", bindings)
	}
	other := catalog.bindings("projections", "other")
	for i := range bindings {
		if bindings[i].AllowedEnv != "test" || other[i].AllowedEnv != "other" || catalog.groups["projections"].routes[i].AllowedEnv != "" {
			t.Fatal("instances changed a shared subscription binding")
		}
	}
	for _, binding := range bindings {
		if binding.Handler != nil || binding.ResultHandler == nil {
			t.Fatal("ordinary subscription must be normalized at registration")
		}
		if _, err := binding.ResultHandler(context.Background(), &event.Envelope{
			EventType: binding.Subscription.EventType,
		}); err != nil {
			t.Fatal(err)
		}
	}
	auditBindings := catalog.bindings("audit", "test")
	if len(auditBindings) != 1 {
		t.Fatalf("auditBindings=%v", auditBindings)
	}
	res, err := auditBindings[0].ResultHandler(context.Background(), &event.Envelope{EventType: auditFact.EventType})
	if err != nil || res.ResultCode != "TASK_ACCEPTED" {
		t.Fatalf("unexpected result handler output: res=%+v err=%v", res, err)
	}
	if len(calls) != 3 {
		t.Fatalf("handlers did not receive all registered events: %v", calls)
	}

	identity := event.ProducerIdentity{
		Env:          "test",
		ServiceAppId: "application",
		InstanceId:   "app-1",
		HomeRegion:   "cn-east-1",
	}
	valid := ApplicationConfig{
		HomeRegion: "cn-east-1",
		Publisher:  &PublishConfig{Stream: "EVENTS"},
		Subscriptions: map[string]SubscriptionConfig{
			"projections": {
				Stream:   "EVENTS",
				Consumer: "USERS",
			},
			"audit": {
				Stream:   "EVENTS",
				Consumer: "AUDIT",
			},
		},
		Receipt: &ReceiptConfig{
			PublishStream:   "RECEIPTS",
			ReceiveStream:   "RECEIPTS",
			ReceiveConsumer: "APP_RECEIPTS",
		},
	}
	if err := valid.validate(catalog, identity); err != nil {
		t.Fatal(err)
	}
	if observedReceipts != 0 {
		t.Fatal("registration invoked the receipt observer")
	}
}

func TestCatalogBindings(t *testing.T) {
	// 一个进程发布两类事件，消费两个提供方的三类事件，两个方向均有回执。
	handle := func(context.Context, *event.Envelope) error { return nil }
	sync := SubscriptionGroup{Name: "sync", Provider: "identity", FetchBatch: 1}
	audit := SubscriptionGroup{Name: "audit", Provider: "billing"}
	catalog, err := RegisterEvents(
		DeclarePublish(applicationTestDescriptor("created")),
		DeclarePublish(applicationTestDescriptor("deleted")),
		sync.Subscribe("sync.user", applicationTestDescriptor("updated"), handle),
		sync.Subscribe("sync.user", applicationTestDescriptor("disabled"), handle),
		audit.Subscribe("audit.user", applicationTestDescriptor("charged"), handle),
	)
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := catalog.Bindings("prod", "account", ReceiptOptions{Publish: true, Receive: true, FetchBatch: 8})
	if err != nil {
		t.Fatal(err)
	}
	if err := cfg.validate(catalog, event.ProducerIdentity{ServiceAppId: "account-id", Env: "prod"}); err != nil {
		t.Fatal(err)
	}
	if cfg.Publisher.Stream != "FF_PROD_ACCOUNT_EVENTS" || len(cfg.Subscriptions) != 2 ||
		cfg.Subscriptions["sync"] != (SubscriptionConfig{Stream: "FF_PROD_IDENTITY_EVENTS", Consumer: "ACCOUNT_SYNC", FetchBatch: 1}) ||
		cfg.Subscriptions["audit"] != (SubscriptionConfig{Stream: "FF_PROD_BILLING_EVENTS", Consumer: "ACCOUNT_AUDIT"}) {
		t.Fatalf("unexpected bindings: %+v", cfg)
	}
	if *cfg.Receipt != (ReceiptConfig{PublishStream: "FF_PROD_RECEIPTS", ReceiveStream: "FF_PROD_RECEIPTS", ReceiveConsumer: "ACCOUNT_RECEIPTS", FetchBatch: 8}) {
		t.Fatalf("unexpected receipts: %+v", cfg.Receipt)
	}
	// 同一注册表可用于不同环境，实例变化不影响 durable。
	other, err := catalog.Bindings("test", "account", ReceiptOptions{})
	if err != nil || other.Receipt != nil || other.Publisher.Stream != "FF_TEST_ACCOUNT_EVENTS" ||
		other.Subscriptions["sync"].Stream != "FF_TEST_IDENTITY_EVENTS" || other.Subscriptions["sync"].Consumer != "ACCOUNT_SYNC" ||
		cfg.Subscriptions["sync"].Stream != "FF_PROD_IDENTITY_EVENTS" {
		t.Fatalf("independent bindings: %+v, %v", other, err)
	}
}

func TestCatalogBindingsRequireOneProviderPerGroup(t *testing.T) {
	handle := func(context.Context, *event.Envelope) error { return nil }
	updated, disabled := applicationTestDescriptor("updated"), applicationTestDescriptor("disabled")
	first := SubscriptionGroup{Name: "sync", Provider: "user"}
	for _, other := range []SubscriptionGroup{
		{Name: "sync", Provider: "identity"},
		{Name: "sync", Provider: "user", FetchBatch: 1},
	} {
		_, err := RegisterEvents(first.Subscribe("sync.user", updated, handle), other.Subscribe("sync.user", disabled, handle))
		if !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("conflicting group %+v: %v", other, err)
		}
	}
	// 显式绑定仍支持旧的注册方式，自动命名则必须知道真实提供方。
	catalog, err := RegisterEvents(Subscribe("sync", "sync.user", updated, handle))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := catalog.Bindings("prod", "account", ReceiptOptions{}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("missing provider: %v", err)
	}
}

func TestApplicationRejectsAmbiguousRegistrationsAndBindings(t *testing.T) {
	descriptor := applicationTestDescriptor("updated")
	handler := func(context.Context, *event.Envelope) error { return nil }
	conflicting := descriptor
	conflicting.AggregateType = "other"
	for _, declarations := range [][]Declaration{
		{DeclarePublish(descriptor), DeclarePublish(descriptor)},
		{DeclarePublish(descriptor), Subscribe("projection", "projection.user", conflicting, handler)},
		{Subscribe("projection", "projection.user", descriptor, nil)},
		{Subscribe("projection", "projection.user", descriptor, handler), Subscribe("projection", "another.user", descriptor, handler)},
		{Subscribe("first", "projection.user", descriptor, handler), Subscribe("second", "projection.user", descriptor, handler)},
	} {
		if _, err := RegisterEvents(declarations...); err == nil {
			t.Fatal("ambiguous or invalid event declaration was accepted")
		}
	}
	catalog, err := RegisterEvents(
		Subscribe("first", "first.user", descriptor, handler),
		Subscribe("second", "second.user", descriptor, handler),
	)
	if err != nil {
		t.Fatal(err)
	}
	config := ApplicationConfig{
		Subscriptions: map[string]SubscriptionConfig{
			"first": {
				Stream:   "EVENTS",
				Consumer: "SHARED",
			},
			"second": {
				Stream:   "EVENTS",
				Consumer: "SHARED",
			},
		},
	}
	if err := config.validate(catalog, event.ProducerIdentity{
		Env:          "test",
		ServiceAppId: "application",
	}); err == nil {
		t.Fatal("independent groups were allowed to compete for the same durable")
	}
	second := config.Subscriptions["second"]
	second.Consumer = "INDEPENDENT"
	second.IntakeScope = "shared.intake"
	config.Subscriptions["second"] = second
	first := config.Subscriptions["first"]
	first.IntakeScope = "shared.intake"
	config.Subscriptions["first"] = first
	if err := config.validate(catalog, event.ProducerIdentity{
		Env:          "test",
		ServiceAppId: "application",
	}); err == nil {
		t.Fatal("independent groups were allowed to share a quarantine intake scope")
	}
}

func TestApplicationFetchBatch(t *testing.T) {
	catalog, err := RegisterEvents(Subscribe("orders", "orders.sync", applicationTestDescriptor("updated"),
		func(context.Context, *event.Envelope) error { return nil }))
	if err != nil {
		t.Fatal(err)
	}
	identity := event.ProducerIdentity{Env: "test", ServiceAppId: "application"}
	for _, tc := range []struct {
		events, receipts int
		wantErr          error
	}{
		{0, 0, nil},
		{1, 1, nil},
		{16, 1, nil},
		{-1, 1, ErrInvalidConfig},
		{1, -1, ErrInvalidConfig},
	} {
		config := ApplicationConfig{
			Subscriptions: map[string]SubscriptionConfig{
				"orders": {Stream: "EVENTS", Consumer: "ORDERS", FetchBatch: tc.events},
			},
			Receipt: &ReceiptConfig{ReceiveStream: "RECEIPTS", ReceiveConsumer: "APP", FetchBatch: tc.receipts},
		}
		err := config.validate(catalog, identity)
		if !errors.Is(err, tc.wantErr) {
			t.Fatalf("fetch batches %+v: %v", tc, err)
		}
	}
}

func TestApplicationBrokerSubjectsCoverAllRegisteredEvents(t *testing.T) {
	descriptor := applicationTestDescriptor("updated")
	for _, pattern := range []string{
		"evt.test.*.user.*.v1.*",
		"evt.test.>",
		">",
	} {
		if err := requireSubjectCoverage([]string{pattern}, "test", "*", descriptor); err != nil {
			t.Fatal("valid multi-event filter was rejected", err)
		}
	}
	for _, pattern := range []string{
		"evt.test.source.user.disabled.v1.*",
		"evt.prod.source.user.updated.v1.*",
		"evt.test.source.user.updated.v1.one_tenant",
		"evt.test.source.user.updated.v1",
	} {
		if err := requireSubjectCoverage([]string{pattern}, "test", "source", descriptor); err == nil {
			t.Fatalf("incomplete broker event coverage was accepted: %s", pattern)
		}
	}
	descriptor.ScopePolicy = event.ScopePolicyGlobalOnly
	if err := requireSubjectCoverage([]string{"evt.test.source.user.updated.v1._global"}, "test", "source", descriptor); err != nil {
		t.Fatal("explicit global event binding was rejected", err)
	}
}

func TestApplicationSubscriptionAcceptsDeploymentBoundSources(t *testing.T) {
	descriptor := applicationTestDescriptor("updated")
	for _, pattern := range []string{
		"evt.test.source.user.updated.v1.*",
		"evt.test.other_source.*.*.*.*",
		"evt.test.*.user.updated.v1.*",
		"evt.test.>",
	} {
		if err := requireSubscriptionCoverage([]string{pattern}, "test", descriptor); err != nil {
			t.Fatalf("deployment source filter rejected: %s: %v", pattern, err)
		}
	}
	for _, pattern := range []string{
		"evt.prod.source.user.updated.v1.*",
		"evt.test.source.user.disabled.v1.*",
		"evt.test.source.user.updated.v1.one_tenant",
	} {
		if err := requireSubscriptionCoverage([]string{pattern}, "test", descriptor); err == nil {
			t.Fatalf("incomplete event coverage accepted: %s", pattern)
		}
	}
}

func TestApplicationReplayUsesOriginalOrApprovedScope(t *testing.T) {
	var calls []string
	replay := replayByScope(map[string]quarantine.Replayer{
		"first": func(context.Context, quarantine.Record) error {
			calls = append(calls, "first")
			return nil
		},
		"second": func(context.Context, quarantine.Record) error {
			calls = append(calls, "second")
			return nil
		},
	})
	for _, record := range []quarantine.Record{
		{ConsumerScope: "first"},
		{
			ConsumerScope:       "intake",
			TargetConsumerScope: "second",
		},
	} {
		if err := replay(context.Background(), record); err != nil {
			t.Fatal(err)
		}
	}
	if len(calls) != 2 || calls[0] != "first" || calls[1] != "second" {
		t.Fatalf("recovery routed to the wrong subscription group: %v", calls)
	}
	if err := replay(context.Background(), quarantine.Record{ConsumerScope: "unknown"}); err == nil {
		t.Fatal("unknown recovery target was accepted")
	}
}

type applicationOutboxProbe struct {
	calls int
}

func (p *applicationOutboxProbe) Append(context.Context, string, []byte, ...outbox.AppendOption) error {
	p.calls++
	return nil
}

func TestApplicationPublisherCannotPublishSubscribedOnlyEvent(t *testing.T) {
	probe := &applicationOutboxProbe{}
	outboxAdapter, err := NewOutboxAdapter(probe)
	if err != nil {
		t.Fatal(err)
	}
	descriptor := applicationTestDescriptor("updated")
	a := &Application{
		outbox: outboxAdapter,
		publications: map[string]event.EventDescriptor{
			descriptor.EventType: descriptor,
		},
	}
	if err := a.Append(context.Background(), descriptor.EventType, nil); err != nil {
		t.Fatal(err)
	}
	if err := a.Append(context.Background(), applicationTestDescriptor("disabled").EventType, nil); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("undeclared publication accepted: %v", err)
	}
	if probe.calls != 1 {
		t.Fatalf("undeclared event reached persistent outbox: calls=%d", probe.calls)
	}
}
