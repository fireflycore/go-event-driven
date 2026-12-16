package consumer_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/fireflycore/go-event-driven/consumer"
	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/quarantine"
	"gorm.io/gorm"
)

type stubQuarantineIntake struct {
	checkResult      quarantine.TakeoverCheck
	checkErr         error
	recordDecision   quarantine.FailureDecision
	recordErr        error
	quarantineResult quarantine.FailureDecision
	quarantineErr    error

	recordCalls     int
	quarantineCalls int
	resolveCalls    int
	lastInput       quarantine.FailureInput
}

func (s *stubQuarantineIntake) CheckTakeover(context.Context, string, string, string) (quarantine.TakeoverCheck, error) {
	return s.checkResult, s.checkErr
}

func (s *stubQuarantineIntake) RecordBusinessFailure(
	_ context.Context,
	in quarantine.FailureInput,
	maxFailures int32,
	_ time.Time,
) (quarantine.FailureDecision, error) {
	s.recordCalls++
	s.lastInput = in
	if s.recordErr != nil {
		return quarantine.FailureDecision{}, s.recordErr
	}
	if s.recordDecision.Status != "" {
		return s.recordDecision, nil
	}
	status := quarantine.StatusRetryPending
	shouldTerm := false
	if int32(s.recordCalls) >= maxFailures {
		status = quarantine.StatusQuarantined
		shouldTerm = true
	}
	return quarantine.FailureDecision{
		RecordId:      "q-rec",
		Status:        status,
		FailureCount:  int32(s.recordCalls),
		ShouldTermAck: shouldTerm,
	}, nil
}

func (s *stubQuarantineIntake) QuarantineImmediately(_ context.Context, in quarantine.FailureInput) (quarantine.FailureDecision, error) {
	s.quarantineCalls++
	s.lastInput = in
	if s.quarantineErr != nil {
		return quarantine.FailureDecision{}, s.quarantineErr
	}
	if s.quarantineResult.Status != "" {
		return s.quarantineResult, nil
	}
	return quarantine.FailureDecision{
		RecordId:      "q-poison",
		Status:        quarantine.StatusQuarantined,
		FailureCount:  1,
		ShouldTermAck: true,
	}, nil
}

func (s *stubQuarantineIntake) ResolveRetryPendingInTx(context.Context, *gorm.DB, string, string, time.Time) (bool, error) {
	s.resolveCalls++
	return true, nil
}

func TestRunnerResolvesOnlyPendingRetriesOnRejection(t *testing.T) {
	for _, pending := range []bool{false, true} {
		reg, prepared := regressionFixture(t)
		intake := &stubQuarantineIntake{}
		want := 0
		if pending {
			intake.checkResult = quarantine.TakeoverCheck{Found: true, Status: quarantine.StatusRetryPending}
			want = 1
		}
		bindings := regressionBinding(func(context.Context, *event.Envelope) error {
			return event.NewRejection("VERSION_CONFLICT", "conflict", "")
		})
		runner, err := consumer.NewRunner(&stubSource{}, reg, newStubTxManager(t), consumer.DefaultConfig(), bindings,
			consumer.WithQuarantine(intake, consumer.DefaultQuarantineConfig("intake")))
		if err != nil {
			t.Fatal(err)
		}
		d := &stubDelivery{subject: prepared.Subject, data: prepared.EnvelopeBytes}
		if err := runner.ProcessDelivery(t.Context(), d); err != nil || !d.acked || intake.resolveCalls != want {
			t.Fatalf("pending=%t err=%v acked=%v resolved=%d", pending, err, d.acked, intake.resolveCalls)
		}
	}
}

func TestRunnerQuarantineFailureBudgetAndSafetyInvariants(t *testing.T) {
	reg := event.NewRegistry()
	if err := reg.Register(event.EventDescriptor{
		EventType:    "lhdht.user.disabled.v1",
		MajorVersion: 1,
		Domain:       "user",
		EventName:    "disabled",
		Semantics:    event.SemanticsSnapshot,
		ScopePolicy:  event.ScopePolicyTenantOnly,
	}); err != nil {
		t.Fatalf("register: %v", err)
	}
	builder, err := event.NewBuilder(event.ProducerIdentity{
		Env:          "it_m1",
		ServiceAppId: "firefly_it",
	}, reg)
	if err != nil {
		t.Fatalf("new builder: %v", err)
	}
	prepared, err := builder.Build("lhdht.user.disabled.v1", []byte(`{"u":"1"}`), event.BuildInput{
		Scope: event.TenantScope("t1"),
		Aggregate: event.AggregateRef{
			Type:    "user",
			Id:      "u1",
			Version: 1,
		},
	})
	if err != nil {
		t.Fatalf("build: %v", err)
	}

	var handlerErr error
	handlerCalls := 0
	intake := &stubQuarantineIntake{}

	runner, err := consumer.NewRunner(
		&stubSource{},
		reg,
		newStubTxManager(t),
		consumer.Config{
			BatchSize:      4,
			FetchMaxWait:   time.Second,
			RetryDelay:     100 * time.Millisecond,
			ProcessTimeout: 5 * time.Second,
			GracePeriod:    2 * time.Second,
		},
		[]consumer.RouteBinding{
			{
				Subscription: event.SubscriptionDescriptor{
					ConsumerScope: "authz.user_projection",
					EventType:     "lhdht.user.disabled.v1",
					HandlerMode:   event.HandlerModeTransactional,
					Capabilities: event.SubscriptionCapabilities{
						MaxDeliver: -1,
					},
				},
				AllowedEnv: "it_m1",
				Handler: func(context.Context, *event.Envelope) error {
					handlerCalls++
					return handlerErr
				},
			},
		},
		consumer.WithQuarantine(intake, consumer.QuarantineConfig{
			DefaultScope:        "authz.consumer",
			MaxBusinessFailures: 2,
			BaseRetryDelay:      100 * time.Millisecond,
			MaxRetryDelay:       time.Second,
			JitterFraction:      0,
		}),
	)
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}

	// 1. 隔离写入失败（数据库不可用）时绝不得 Term/ACK 毒消息！
	intake.quarantineErr = errors.New("db unavailable")
	poisonFailWrite := &stubDelivery{
		subject:   prepared.Subject,
		data:      []byte("{broken-json"),
		originRef: "it_m1:FF_IT_M1_EVENTS:1:10",
	}
	_ = runner.ProcessDelivery(context.Background(), poisonFailWrite)
	if poisonFailWrite.termed || poisonFailWrite.acked || !poisonFailWrite.naked {
		t.Fatalf("must NOT Term/ACK when quarantine write fails: ack=%v term=%v nak=%v",
			poisonFailWrite.acked, poisonFailWrite.termed, poisonFailWrite.naked)
	}
	intake.quarantineErr = nil

	// 2. 毒消息持久化成功提交后才 Term，且按 origin:<origin_ref> 登记。
	poisonOK := &stubDelivery{
		subject:   prepared.Subject,
		data:      []byte("{broken-json"),
		originRef: "it_m1:FF_IT_M1_EVENTS:1:11",
	}
	_ = runner.ProcessDelivery(context.Background(), poisonOK)
	if !poisonOK.termed || poisonOK.acked || poisonOK.naked {
		t.Fatalf("poison message must Term after QUARANTINED commits: ack=%v term=%v nak=%v",
			poisonOK.acked, poisonOK.termed, poisonOK.naked)
	}
	if intake.lastInput.ReasonCode != "DECODE_ERROR" || intake.lastInput.EventId != "" {
		t.Fatalf("unexpected poison quarantine input: %+v", intake.lastInput)
	}

	// 3. 暂态错误（如 DeadlineExceeded）不消耗业务失败预算，直接 NAK。
	handlerErr = context.DeadlineExceeded
	transientDel := &stubDelivery{
		subject:    prepared.Subject,
		data:       prepared.EnvelopeBytes,
		originRef:  "it_m1:FF_IT_M1_EVENTS:1:12",
		deliveries: 1,
	}
	_ = runner.ProcessDelivery(context.Background(), transientDel)
	if intake.recordCalls != 0 || transientDel.termed || transientDel.acked || !transientDel.naked {
		t.Fatalf("transient error must not consume failure budget: recordCalls=%d nak=%v term=%v",
			intake.recordCalls, transientDel.naked, transientDel.termed)
	}

	// 4. 业务失败第 1 次 -> RETRY_PENDING + NAK；第 2 次达到预算 -> QUARANTINED + Term。
	handlerErr = errors.New("business rule violation")
	bizFail1 := &stubDelivery{
		subject:    prepared.Subject,
		data:       prepared.EnvelopeBytes,
		originRef:  "it_m1:FF_IT_M1_EVENTS:1:13",
		deliveries: 1,
	}
	_ = runner.ProcessDelivery(context.Background(), bizFail1)
	if bizFail1.termed || bizFail1.acked || !bizFail1.naked || intake.recordCalls != 1 {
		t.Fatalf("1st business failure must NAK with RETRY_PENDING: term=%v nak=%v calls=%d",
			bizFail1.termed, bizFail1.naked, intake.recordCalls)
	}

	bizFail2 := &stubDelivery{
		subject:    prepared.Subject,
		data:       prepared.EnvelopeBytes,
		originRef:  "it_m1:FF_IT_M1_EVENTS:1:13",
		deliveries: 2,
	}
	_ = runner.ProcessDelivery(context.Background(), bizFail2)
	if !bizFail2.termed || bizFail2.acked || bizFail2.naked || intake.recordCalls != 2 {
		t.Fatalf("2nd business failure must quarantine and Term: term=%v nak=%v calls=%d",
			bizFail2.termed, bizFail2.naked, intake.recordCalls)
	}
	handlerErr = nil

	// 5. Term/ACK 丢失导致重投：CheckTakeover 返回已接管 -> 跳过业务 Handler，直接 Term。
	callsBeforeTakeover := handlerCalls
	intake.checkResult = quarantine.TakeoverCheck{
		Found:        true,
		RecordId:     "q-rec",
		Status:       quarantine.StatusQuarantined,
		AlreadyTaken: true,
	}
	redelivered := &stubDelivery{
		subject:    prepared.Subject,
		data:       prepared.EnvelopeBytes,
		originRef:  "it_m1:FF_IT_M1_EVENTS:1:13",
		deliveries: 3,
	}
	if err := runner.ProcessDelivery(context.Background(), redelivered); err != nil {
		t.Fatalf("already-taken redelivery failed: %v", err)
	}
	if !redelivered.termed || handlerCalls != callsBeforeTakeover {
		t.Fatalf("already-taken message must skip handler and Term: term=%v handlerCalls=%d->%d",
			redelivered.termed, callsBeforeTakeover, handlerCalls)
	}

	// 6. 相同恢复键携带不同载荷摘要 -> 绝不 Term/ACK，报错并 NAK。
	intake.checkResult = quarantine.TakeoverCheck{}
	intake.checkErr = quarantine.ErrPayloadDigestMismatch
	tamperedRedelivery := &stubDelivery{
		subject:    prepared.Subject,
		data:       prepared.EnvelopeBytes,
		originRef:  "it_m1:FF_IT_M1_EVENTS:1:13",
		deliveries: 4,
	}
	if err := runner.ProcessDelivery(context.Background(), tamperedRedelivery); !errors.Is(err, quarantine.ErrPayloadDigestMismatch) {
		t.Fatalf("expected ErrPayloadDigestMismatch, got %v", err)
	}
	if tamperedRedelivery.termed || tamperedRedelivery.acked || !tamperedRedelivery.naked {
		t.Fatalf("digest mismatch must NOT Term/ACK: ack=%v term=%v nak=%v",
			tamperedRedelivery.acked, tamperedRedelivery.termed, tamperedRedelivery.naked)
	}
}
