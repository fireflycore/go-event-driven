package adapter

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/outbox"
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

func offlineManager(t *testing.T, dialect gorm.Dialector) *tx.Manager {
	t.Helper()
	db, err := gorm.Open(dialect, &gorm.Config{DisableAutomaticPing: true})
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
	return manager
}

func TestApplicationRejectsUnsupportedStorage(t *testing.T) {
	manager := offlineManager(t, unsupportedDialector{postgres.Open("host=localhost dbname=offline")})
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
		EventType:     "example.user.v1." + name,
		Semantics:     event.SemanticsSnapshot,
		ScopePolicy:   event.ScopePolicyTenantOnly,
		AggregateType: "user",
	}
}

func TestRegisterEventsMultipleHandlersAndReceipts(t *testing.T) {
	updated := applicationTestDescriptor("updated")
	disabled := applicationTestDescriptor("disabled")
	auditFact := event.EventDescriptor{
		EventType:     "example.user.v1.audit_logged",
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
		Subscribe("projection.users", updated, handler),
		Subscribe("projection.users", disabled, handler),
		SubscribeResult("audit.logger", auditFact, resultHandler),
		ObserveResults(func(context.Context, *receipt.Envelope) { observedReceipts++ }),
	)
	if err != nil {
		t.Fatal(err)
	}
	// 构造后冻结，禁止后续修改。
	if err := DeclarePublish(disabled)(catalog); err == nil {
		t.Fatal("catalog could be modified after construction")
	}

	bindings := catalog.bindings("test")
	if len(bindings) != 3 {
		t.Fatalf("bindings=%v", bindings)
	}
	other := catalog.bindings("other")
	for i := range bindings {
		if bindings[i].AllowedEnv != "test" || other[i].AllowedEnv != "other" || catalog.routes[i].AllowedEnv != "" {
			t.Fatal("instances changed a shared subscription binding")
		}
	}
	for _, binding := range bindings[:2] {
		if binding.Handler != nil || binding.ResultHandler == nil {
			t.Fatal("ordinary subscription must be normalized at registration")
		}
		if _, err := binding.ResultHandler(context.Background(), &event.Envelope{
			EventType: binding.Subscription.EventType,
		}); err != nil {
			t.Fatal(err)
		}
	}
	res, err := bindings[2].ResultHandler(context.Background(), &event.Envelope{EventType: auditFact.EventType})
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
		HomeRegion:   "cn-east-1",
		Publisher:    &PublishConfig{Stream: "EVENTS"},
		Subscription: &SubscriptionConfig{Stream: "EVENTS", Consumer: "USERS"},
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
	charged := applicationTestDescriptor("charged")
	charged.EventType = "example.billing.v1.charged"
	catalog, err := RegisterEvents(
		DeclarePublish(applicationTestDescriptor("created")),
		DeclarePublish(applicationTestDescriptor("deleted")),
		Subscribe("sync.user", applicationTestDescriptor("updated"), handle),
		Subscribe("sync.user", applicationTestDescriptor("disabled"), handle),
		Subscribe("audit.user", charged, handle),
	)
	if err != nil {
		t.Fatal(err)
	}
	opts := BindingOptions{Product: "example", Service: "account", FetchBatch: 1, Receipts: ReceiptOptions{Publish: true, Receive: true, FetchBatch: 8}}
	cfg, err := catalog.Bindings("prod", opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := cfg.validate(catalog, event.ProducerIdentity{ServiceAppId: "account-id", Env: "prod"}); err != nil {
		t.Fatal(err)
	}
	if cfg.Publisher.Stream != "EXAMPLE_PROD_EVENTS" || *cfg.Subscription != (SubscriptionConfig{Stream: "EXAMPLE_PROD_EVENTS", Consumer: "ACCOUNT", FetchBatch: 1}) {
		t.Fatalf("unexpected bindings: %+v", cfg)
	}
	if *cfg.Receipt != (ReceiptConfig{PublishStream: "EXAMPLE_PROD_RECEIPTS", ReceiveStream: "EXAMPLE_PROD_RECEIPTS", ReceiveConsumer: "ACCOUNT_RECEIPTS", FetchBatch: 8}) {
		t.Fatalf("unexpected receipts: %+v", cfg.Receipt)
	}
	filters, err := catalog.filters("prod")
	if err != nil || !slices.Equal(filters, []string{"evt.prod.example.billing.v1.charged.*", "evt.prod.example.user.v1.disabled.*", "evt.prod.example.user.v1.updated.*"}) {
		t.Fatalf("unexpected multi-service filters %v: %v", filters, err)
	}
	opts.Receipts = ReceiptOptions{}
	other, err := catalog.Bindings("test", opts)
	if err != nil || other.Receipt != nil || other.Publisher.Stream != "EXAMPLE_TEST_EVENTS" || other.Subscription.Stream != "EXAMPLE_TEST_EVENTS" || other.Subscription.Consumer != "ACCOUNT" || cfg.Subscription.Stream != "EXAMPLE_PROD_EVENTS" {
		t.Fatalf("independent bindings: %+v, %v", other, err)
	}
}

func TestBindingsRequireExplicitProductAndService(t *testing.T) {
	catalog, err := RegisterEvents(DeclarePublish(applicationTestDescriptor("created")))
	if err != nil {
		t.Fatal(err)
	}
	for _, opts := range []BindingOptions{
		{Service: "app"}, {Product: "lhdht"}, {Product: "lhdht.app.v1", Service: "app"}, {Product: "lhdht", Service: "permission.*"},
	} {
		if _, err := catalog.Bindings("prod", opts); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("invalid product or service accepted: %+v", opts)
		}
	}
}

func TestApplicationRejectsAmbiguousRegistrationsAndBindings(t *testing.T) {
	descriptor := applicationTestDescriptor("updated")
	handler := func(context.Context, *event.Envelope) error { return nil }
	conflicting := descriptor
	conflicting.AggregateType = "other"
	for _, declarations := range [][]Declaration{
		{DeclarePublish(descriptor), DeclarePublish(descriptor)},
		{DeclarePublish(descriptor), Subscribe("projection.user", conflicting, handler)},
		{Subscribe("projection.user", descriptor, nil)},
		{Subscribe("projection.user", descriptor, handler), Subscribe("another.user", descriptor, handler)},
		{Subscribe("projection.user", descriptor, handler), Subscribe("projection.user", descriptor, handler)},
	} {
		if _, err := RegisterEvents(declarations...); err == nil {
			t.Fatal("ambiguous or invalid event declaration was accepted")
		}
	}
	catalog, err := RegisterEvents(Subscribe("first.user", descriptor, handler))
	if err != nil {
		t.Fatal(err)
	}
	for _, cfg := range []ApplicationConfig{
		{}, {Subscription: &SubscriptionConfig{Stream: "EVENTS", Consumer: "USERS", IntakeScope: "first.user"}},
	} {
		if err := cfg.validate(catalog, event.ProducerIdentity{Env: "test", ServiceAppId: "application"}); !errors.Is(err, ErrInvalidConfig) {
			t.Fatal("missing consumer or conflicting intake accepted", err)
		}
	}
}

func TestApplicationFetchBatch(t *testing.T) {
	catalog, err := RegisterEvents(Subscribe("orders.sync", applicationTestDescriptor("updated"),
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
			Subscription: &SubscriptionConfig{Stream: "EVENTS", Consumer: "ORDERS", FetchBatch: tc.events},
			Receipt:      &ReceiptConfig{ReceiveStream: "RECEIPTS", ReceiveConsumer: "APP", FetchBatch: tc.receipts},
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
		"evt.test.*.user.v1.*.*",
		"evt.test.>",
		">",
	} {
		if err := requireSubjectCoverage([]string{pattern}, "test", descriptor); err != nil {
			t.Fatal("valid multi-event filter was rejected", err)
		}
	}
	for _, pattern := range []string{
		"evt.test.example.user.v1.disabled.*",
		"evt.prod.example.user.v1.updated.*",
		"evt.test.example.user.v1.updated.one_tenant",
		"evt.test.example.user.v1.updated",
	} {
		if err := requireSubjectCoverage([]string{pattern}, "test", descriptor); err == nil {
			t.Fatalf("incomplete broker event coverage was accepted: %s", pattern)
		}
	}
	descriptor.ScopePolicy = event.ScopePolicyGlobalOnly
	if err := requireSubjectCoverage([]string{"evt.test.example.user.v1.updated._global"}, "test", descriptor); err != nil {
		t.Fatal("explicit global event binding was rejected", err)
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

func TestContractScopeFilters(t *testing.T) {
	handler := func(context.Context, *event.Envelope) error { return nil }
	global := applicationTestDescriptor("updated")
	global.ScopePolicy = event.ScopePolicyGlobalOnly
	catalog, err := RegisterEvents(Subscribe("sync.one", global, handler), Subscribe("sync.two", applicationTestDescriptor("created"), handler))
	if err != nil {
		t.Fatal(err)
	}
	filters, err := catalog.filters("prod")
	if err != nil || !slices.Equal(filters, []string{"evt.prod.example.user.v1.created.*", "evt.prod.example.user.v1.updated._global"}) {
		t.Fatalf("filters: %v, %v", filters, err)
	}
}
