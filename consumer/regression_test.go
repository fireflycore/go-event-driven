package consumer_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fireflycore/go-event-driven/consumer"
	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/inbox"
	"github.com/fireflycore/go-event-driven/quarantine"
	"github.com/fireflycore/gormx/tx"
)

func regressionFixture(t *testing.T) (*event.Registry, *event.PreparedEvent) {
	t.Helper()
	reg := event.NewRegistry()
	if err := reg.Register(event.EventDescriptor{
		EventType:   "lhdht.user.v1.disabled",
		Semantics:   event.SemanticsSnapshot,
		ScopePolicy: event.ScopePolicyTenantOnly,
	}); err != nil {
		t.Fatal(err)
	}
	builder, err := event.NewBuilder(event.ProducerIdentity{
		Env:          "it_m1",
		ServiceAppId: "firefly_it",
	}, reg)
	if err != nil {
		t.Fatal(err)
	}
	prepared, err := builder.Build("lhdht.user.v1.disabled", []byte("{}"), event.BuildInput{
		Scope: event.TenantScope("t1"),
		Aggregate: event.AggregateRef{
			Type:    "user",
			Id:      "u1",
			Version: 1,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return reg, prepared
}

func regressionBinding(handler inbox.TransactionalHandler) []consumer.RouteBinding {
	return []consumer.RouteBinding{
		{
			Subscription: event.SubscriptionDescriptor{
				ConsumerScope: "authz.user_projection",
				EventType:     "lhdht.user.v1.disabled",
				HandlerMode:   event.HandlerModeTransactional,
			},
			AllowedEnv: "it_m1",
			Handler:    handler,
		},
	}
}

func TestConsumerRejectsOuterTransactionBeforeAnyTransportAction(t *testing.T) {
	reg, prepared := regressionFixture(t)
	mgr := newStubTxManager(t)
	handled := 0
	runner, err := consumer.NewRunner(&stubSource{}, reg, mgr, consumer.DefaultConfig(), regressionBinding(func(context.Context, *event.Envelope) error {
		handled++
		return nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	d := &stubDelivery{
		subject:   prepared.Subject,
		data:      prepared.EnvelopeBytes,
		originRef: "it_m1:FF_IT_M1_EVENTS:1:1",
	}
	rollbackErr := errors.New("rollback outer")
	err = mgr.InTx(context.Background(), func(txCtx context.Context) error {
		if err := runner.ProcessDelivery(txCtx, d); !errors.Is(err, inbox.ErrActiveTransaction) {
			t.Fatalf("expected active transaction rejection, got %v", err)
		}
		if _, err := runner.ProcessOnce(txCtx); !errors.Is(err, inbox.ErrActiveTransaction) {
			t.Fatalf("fetch entry accepted outer transaction: %v", err)
		}
		processor, err := inbox.NewTransactionalProcessor(mgr, "direct")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := processor.Process(txCtx, prepared.Envelope, func(context.Context, *event.Envelope) error { return nil }); !errors.Is(err, inbox.ErrActiveTransaction) {
			t.Fatalf("direct inbox accepted outer transaction: %v", err)
		}
		return rollbackErr
	})
	if !errors.Is(err, rollbackErr) || d.acked || d.termed || d.naked || handled != 0 {
		t.Fatalf("outer rollback changed transport or business: err=%v delivery=%+v handled=%d", err, d, handled)
	}
	var expired context.Context
	if err := mgr.InTx(context.Background(), func(ctx context.Context) error {
		expired = ctx
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := runner.ProcessDelivery(expired, d); !errors.Is(err, tx.ErrTxExpired) {
		t.Fatalf("expired transaction must remain rejected: %v", err)
	}
}

type heartbeatTestDelivery struct {
	stubDelivery
	progressed chan struct{}
	once       sync.Once
	count      atomic.Int32
}

func (d *heartbeatTestDelivery) InProgress(context.Context) error {
	d.count.Add(1)
	d.once.Do(func() { close(d.progressed) })
	return nil
}

type policyTestSource struct {
	stubSource
	maxWait time.Duration
}

func (s *policyTestSource) DeliveryPolicy(context.Context) (consumer.DeliveryPolicy, error) {
	return consumer.DeliveryPolicy{
		AckWait:       90 * time.Millisecond,
		MaxAckPending: 16,
	}, nil
}

func (s *policyTestSource) Fetch(ctx context.Context, batch int, wait time.Duration) ([]consumer.Delivery, error) {
	s.maxWait = wait
	return s.stubSource.Fetch(ctx, batch, wait)
}

func TestHeartbeatCoversBothProcessingAndPrefetchedMessages(t *testing.T) {
	reg, prepared := regressionFixture(t)
	first := &heartbeatTestDelivery{
		stubDelivery: stubDelivery{
			subject: prepared.Subject,
			data:    prepared.EnvelopeBytes,
		},
		progressed: make(chan struct{}),
	}
	second := &heartbeatTestDelivery{
		stubDelivery: stubDelivery{
			subject: prepared.Subject,
			data:    prepared.EnvelopeBytes,
		},
		progressed: make(chan struct{}),
	}
	source := &policyTestSource{
		stubSource: stubSource{
			batches: [][]consumer.Delivery{{first, second}},
		},
	}
	calls := 0
	runner, err := consumer.NewRunner(source, reg, newStubTxManager(t), consumer.DefaultConfig(), regressionBinding(func(ctx context.Context, _ *event.Envelope) error {
		calls++
		if calls == 1 {
			for _, progressed := range []chan struct{}{first.progressed, second.progressed} {
				select {
				case <-progressed:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
		}
		return nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := runner.ProcessOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if !first.acked || !second.acked || first.count.Load() == 0 || second.count.Load() == 0 {
		t.Fatalf("active and queued deliveries must both renew and finish: first=%+v second=%+v", first.stubDelivery, second.stubDelivery)
	}
	if source.maxWait > 30*time.Millisecond {
		t.Fatalf("fetch wait does not respect actual AckWait: %s", source.maxWait)
	}
}

func TestReplayRequiresExplicitAuditedTargetForIntakeScope(t *testing.T) {
	reg, prepared := regressionFixture(t)
	handled := 0
	runner, err := consumer.NewRunner(&stubSource{}, reg, newStubTxManager(t), consumer.DefaultConfig(), regressionBinding(func(context.Context, *event.Envelope) error {
		handled++
		return nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	rec := quarantine.Record{
		ConsumerScope: "authz.intake",
		Subject:       prepared.Subject,
		RawPayload:    prepared.EnvelopeBytes,
		ReasonCode:    "DECODE_ERROR",
	}
	if err := runner.ReplayQuarantined(context.Background(), rec); !errors.Is(err, consumer.ErrInvalidBinding) {
		t.Fatalf("implicit remapping must fail: %v", err)
	}
	rec.TargetConsumerScope = "authz.user_projection"
	if err := runner.ReplayQuarantined(context.Background(), rec); !errors.Is(err, consumer.ErrInvalidBinding) {
		t.Fatalf("unaudited remapping must fail: %v", err)
	}
	commandId := "approved-command"
	rec.LastCommandId = &commandId
	if err := runner.ReplayQuarantined(context.Background(), rec); err != nil || handled != 1 {
		t.Fatalf("approved intake replay must execute target handler: err=%v handled=%d", err, handled)
	}
	rec.ReasonCode = "BUSINESS_FAILURE"
	if err := runner.ReplayQuarantined(context.Background(), rec); !errors.Is(err, consumer.ErrInvalidBinding) {
		t.Fatalf("business failures cannot change established responsibility: %v", err)
	}
}

func TestOnlyValidNewRoutesWaitForUpgradedConsumer(t *testing.T) {
	reg, prepared := regressionFixture(t)
	bindings := regressionBinding(func(context.Context, *event.Envelope) error { t.Fatal("unexpected dispatch"); return nil })

	intake := &stubQuarantineIntake{}
	runner, err := consumer.NewRunner(&stubSource{}, reg, newStubTxManager(t), consumer.DefaultConfig(), bindings,
		consumer.WithQuarantine(intake, consumer.DefaultQuarantineConfig("intake")))
	if err != nil {
		t.Fatal(err)
	}
	env, err := event.UnmarshalEnvelope(prepared.EnvelopeBytes)
	if err != nil {
		t.Fatal(err)
	}
	env.EventType = "lhdht.user.v1.created"
	raw, err := event.MarshalEnvelope(env)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		subject string
		want    error
	}{
		{"evt.it_m1.lhdht.user.v1.created.t1", consumer.ErrUnboundEvent},
		{"evt.it_m1.foreign.user.v1.created.t1", event.ErrEnvelopeMismatch},
		{"evt.other.lhdht.user.v1.created.t1", consumer.ErrUntrustedOrigin},
		{prepared.Subject, event.ErrEnvelopeMismatch},
		{"evt.it_m1.lhdht.user.v1.created.t2", event.ErrEnvelopeMismatch},
	} {
		d := &stubDelivery{subject: tc.subject, data: raw}
		if err := runner.ProcessDelivery(t.Context(), d); !errors.Is(err, tc.want) {
			t.Fatalf("%s: %v", tc.subject, err)
		}
		retry := tc.want == consumer.ErrUnboundEvent
		if d.acked || d.termed == retry || d.naked != retry || (retry && d.nakDelay <= 0) {
			t.Fatalf("wrong disposition: %+v", d)
		}
	}
	if intake.quarantineCalls != 4 || intake.recordCalls != 0 {
		t.Fatalf("unexpected intake: %+v", intake)
	}
}
