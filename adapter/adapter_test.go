package adapter

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/inbox"
	"github.com/fireflycore/go-event-driven/natsjs"
	"github.com/fireflycore/go-event-driven/outbox"
	"github.com/fireflycore/go-event-driven/quarantine"
	"github.com/fireflycore/go-event-driven/receipt"
	"github.com/fireflycore/go-micro/app"
	"github.com/fireflycore/go-micro/logger"
	"github.com/fireflycore/go-micro/service"
	"go.opentelemetry.io/otel/codes"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

func TestProducerIdentityFromAppConfig(t *testing.T) {
	if _, err := ProducerIdentityFromAppConfig(nil); !errors.Is(err, ErrNilAppConfig) {
		t.Fatalf("expected ErrNilAppConfig, got %v", err)
	}

	id, err := ProducerIdentityFromAppConfig(&app.Config{
		Id:  "lhdht_user",
		Env: "prod",
	})
	if err != nil {
		t.Fatalf("ProducerIdentityFromAppConfig failed: %v", err)
	}
	if id.Env != "prod" || id.ServiceAppId != "lhdht_user" {
		t.Fatalf("unexpected identity: %+v", id)
	}

	if _, err := ProducerIdentityFromAppConfig(&app.Config{
		Id:  "bad.app",
		Env: "prod",
	}); !errors.Is(err, event.ErrInvalidProducerIdentity) {
		t.Fatalf("expected ErrInvalidProducerIdentity, got %v", err)
	}
}

func TestAttributionFromContextAndServiceAppMatch(t *testing.T) {
	// 1. 无 service.Context 且无 span：安全返回空归因，不 panic。
	emptyAttr := AttributionFromContext(context.Background())
	if emptyAttr != (event.Attribution{}) {
		t.Fatalf("expected zero attribution, got %+v", emptyAttr)
	}

	// 2. 有已验签 service.Context 但 InvokeAppId 为空时，严禁回退使用 UserContext.AppId 或泄露 Session。
	scNoInvoke := &service.Context{
		ServiceAppId: "lhdht_user",
		UserContext: &service.UserContext{
			Session:  "secret-session-value",
			UserId:   "user-101",
			AppId:    "web_console_app",
			TenantId: "tenant-1",
		},
		TraceContext: &service.TraceContext{
			TraceId: "0123456789abcdef0123456789abcdef",
			SpanId:  "0123456789abcdef",
		},
	}
	ctx := service.WithContext(context.Background(), scNoInvoke)
	attr := AttributionFromContext(ctx)
	if attr.InvokeAppId != "" {
		t.Fatalf("InvokeAppId must NOT fall back to UserContext.AppId, got %q", attr.InvokeAppId)
	}
	if attr.ActorUserId != "user-101" {
		t.Fatalf("expected ActorUserId=user-101, got %q", attr.ActorUserId)
	}
	if attr.TraceId != "0123456789abcdef0123456789abcdef" || attr.SpanId != "0123456789abcdef" {
		t.Fatalf("expected fallback TraceContext snapshot, got trace=%q span=%q", attr.TraceId, attr.SpanId)
	}

	// 3. 活动 OTel Span 优先级高于 service.Context.TraceContext 入口快照。
	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
	defer func() { _ = tp.Shutdown(context.Background()) }()

	scWithInvoke := &service.Context{
		ServiceAppId: "lhdht_user",
		InvokeAppId:  "lhdht_gateway",
		UserContext: &service.UserContext{
			Session: "secret-session-2",
			UserId:  "user-202",
			AppId:   "web_console",
		},
		TraceContext: &service.TraceContext{
			TraceId: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
			SpanId:  "bbbbbbbbbbbbbbbb",
		},
	}
	rpcCtx := service.WithContext(context.Background(), scWithInvoke)
	spanCtx, span := tp.Tracer("test").Start(rpcCtx, "rpc.op")
	activeSC := span.SpanContext()
	attr = AttributionFromContext(spanCtx)
	span.End()

	if attr.InvokeAppId != "lhdht_gateway" || attr.ActorUserId != "user-202" {
		t.Fatalf("unexpected attribution: %+v", attr)
	}
	if attr.TraceId != activeSC.TraceID().String() || attr.SpanId != activeSC.SpanID().String() {
		t.Fatalf("expected active span trace/span (%s/%s), got (%s/%s)",
			activeSC.TraceID(), activeSC.SpanID(), attr.TraceId, attr.SpanId)
	}

	// 4. VerifyServiceAppMatch 校验部署身份一致与不一致拒绝。
	if err := VerifyServiceAppMatch(rpcCtx, "lhdht_user"); err != nil {
		t.Fatalf("expected match, got %v", err)
	}
	if err := VerifyServiceAppMatch(rpcCtx, "other_service"); !errors.Is(err, ErrServiceAppMismatch) {
		t.Fatalf("expected ErrServiceAppMismatch, got %v", err)
	}
	if err := VerifyServiceAppMatch(context.Background(), "other_service"); err != nil {
		t.Fatalf("background ctx without service.Context should pass, got %v", err)
	}
}

type fakeOutbox struct {
	mu           sync.Mutex
	lastCtx      context.Context
	lastType     string
	lastPayload  []byte
	lastPrepared *event.PreparedEvent
	builder      *event.Builder
	err          error
}

func (f *fakeOutbox) Append(txCtx context.Context, eventType string, payload []byte, opts ...outbox.AppendOption) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastCtx = txCtx
	f.lastType = eventType
	f.lastPayload = append([]byte(nil), payload...)
	if f.err != nil {
		return f.err
	}
	// 通过真实 outbox.Store 选项解析验证最终构建出的 Envelope 字段。
	input := event.BuildInput{
		Scope: event.TenantScope("t1"),
		Aggregate: event.AggregateRef{
			Type:    "user",
			Id:      "app1:u1",
			Version: 1,
		},
	}
	// 使用 Builder 验证 AttributionFromContext 注入。
	input.Attribution = AttributionFromContext(txCtx)
	prepared, err := f.builder.Build(eventType, payload, input)
	if err != nil {
		return err
	}
	f.lastPrepared = prepared
	return nil
}

func TestOutboxAdapterAndConsumerSpanLink(t *testing.T) {
	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
	defer func() { _ = tp.Shutdown(context.Background()) }()

	reg := event.NewRegistry()
	if err := reg.Register(event.EventDescriptor{
		EventType:    "lhdht.user.disabled.v1",
		Domain:       "user",
		EventName:    "disabled",
		MajorVersion: 1,
		Semantics:    event.SemanticsSnapshot,
		ScopePolicy:  event.ScopePolicyTenantOnly,
	}); err != nil {
		t.Fatalf("register descriptor: %v", err)
	}
	builder, err := event.NewBuilder(
		event.ProducerIdentity{
			Env:          "it_m1",
			ServiceAppId: "lhdht_user",
		},
		reg,
	)
	if err != nil {
		t.Fatalf("new builder: %v", err)
	}

	base := &fakeOutbox{
		builder: builder,
	}
	adapter, err := NewOutboxAdapter(
		base,
		WithExpectedServiceAppId("lhdht_user"),
		WithOutboxTracer(tp.Tracer(TracerName)),
	)
	if err != nil {
		t.Fatalf("NewOutboxAdapter: %v", err)
	}

	// 模拟保留在 txCtx 中的本地事务上下文值，验证经过 Producer/Consumer Span 包装后不会丢失。
	type txKey struct{}
	baseCtx := context.WithValue(context.Background(), txKey{}, "tx-handle-1")
	baseCtx = service.WithContext(baseCtx, &service.Context{
		ServiceAppId: "lhdht_user",
		InvokeAppId:  "lhdht_gateway",
		UserContext: &service.UserContext{
			Session: "do-not-leak-session",
			UserId:  "actor-7",
			AppId:   "console",
		},
	})

	// 1. 身份不匹配时拒绝写入。
	mismatchCtx := service.WithContext(context.Background(), &service.Context{
		ServiceAppId: "wrong_service",
	})
	if err := adapter.Append(mismatchCtx, "lhdht.user.disabled.v1", []byte(`{"id":"u1"}`)); !errors.Is(err, ErrServiceAppMismatch) {
		t.Fatalf("expected ErrServiceAppMismatch, got %v", err)
	}

	// 2. 正常调用 OutboxAdapter.Append 生成 Producer Span 并写入归因与 TraceId/SpanId。
	if err := adapter.Append(baseCtx, "lhdht.user.disabled.v1", []byte(`{"secret":"payload-must-not-be-in-span"}`)); err != nil {
		t.Fatalf("adapter.Append failed: %v", err)
	}
	if base.lastCtx.Value(txKey{}) != "tx-handle-1" {
		t.Fatalf("expected txCtx value preserved through OutboxAdapter")
	}
	env := base.lastPrepared.Envelope
	if env.InvokeAppId != "lhdht_gateway" || env.ActorUserId != "actor-7" {
		t.Fatalf("unexpected envelope attribution: %+v", env)
	}
	if env.TraceId == "" || env.SpanId == "" {
		t.Fatalf("expected non-empty TraceId/SpanId in envelope, got %+v", env)
	}
	if strings.Contains(string(base.lastPrepared.EnvelopeBytes), "do-not-leak-session") {
		t.Fatalf("envelope must never contain UserContext.Session")
	}

	// 3. 消费端经 WrapTransactionalHandler 创建新 Root Consumer Span，并通过 Span Link 关联生产者 Span。
	var seenTxVal any
	var consumerTraceId trace.TraceID
	wrapped, err := WrapTransactionalHandler(
		"user.projection.sync",
		func(txCtx context.Context, got *event.Envelope) error {
			seenTxVal = txCtx.Value(txKey{})
			consumerTraceId = trace.SpanContextFromContext(txCtx).TraceID()
			return nil
		},
		WithConsumerTracer(tp.Tracer(TracerName)),
	)
	if err != nil {
		t.Fatalf("WrapTransactionalHandler failed: %v", err)
	}

	consumeTxCtx := context.WithValue(context.Background(), txKey{}, "consumer-tx-9")
	if err := wrapped(consumeTxCtx, env); err != nil {
		t.Fatalf("wrapped handler failed: %v", err)
	}
	if seenTxVal != "consumer-tx-9" {
		t.Fatalf("expected consumer txCtx value preserved, got %v", seenTxVal)
	}

	spans := exp.GetSpans()
	if len(spans) != 2 {
		t.Fatalf("expected 2 recorded spans (producer + consumer), got %d", len(spans))
	}
	prodSpan := spans[0]
	consSpan := spans[1]
	if prodSpan.SpanKind != trace.SpanKindProducer {
		t.Fatalf("expected producer span kind, got %v", prodSpan.SpanKind)
	}
	if consSpan.SpanKind != trace.SpanKindConsumer {
		t.Fatalf("expected consumer span kind, got %v", consSpan.SpanKind)
	}
	if consSpan.Parent.IsValid() {
		t.Fatalf("consumer span must be a new root (WithNewRoot), got parent %+v", consSpan.Parent)
	}
	if consSpan.SpanContext.TraceID() == prodSpan.SpanContext.TraceID() {
		t.Fatalf("consumer span must start a new trace root rather than sharing producer trace directly")
	}
	if consumerTraceId != consSpan.SpanContext.TraceID() {
		t.Fatalf("handler ctx trace_id mismatch")
	}
	if len(consSpan.Links) != 1 {
		t.Fatalf("expected 1 producer Span Link on consumer span, got %d", len(consSpan.Links))
	}
	linkSC := consSpan.Links[0].SpanContext
	if linkSC.TraceID() != prodSpan.SpanContext.TraceID() || linkSC.SpanID() != prodSpan.SpanContext.SpanID() {
		t.Fatalf("span link mismatch: got %s/%s want %s/%s",
			linkSC.TraceID(), linkSC.SpanID(), prodSpan.SpanContext.TraceID(), prodSpan.SpanContext.SpanID())
	}
	for _, attr := range consSpan.Attributes {
		if strings.Contains(attr.Value.Emit(), "payload-must-not-be-in-span") {
			t.Fatalf("span attribute leaked raw payload: %v", attr)
		}
	}
}

func TestReceiptErrorsUseServiceLogger(t *testing.T) {
	core, logs := observer.New(zap.InfoLevel)
	log := logger.NewServerLogger(zap.New(logger.NewContextOmittingCore(core)).With(zap.String("service", "app")))
	sc := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}})
	ctx := trace.ContextWithSpanContext(t.Context(), sc)
	for _, tc := range []struct {
		worker, stage string
		level         zapcore.Level
	}{
		{"receipt_relay", "retry_scheduled", zap.WarnLevel},
		{"receipt_receiver", "save", zap.ErrorLevel},
	} {
		report := receiptErrorHandler(log, tc.worker)
		report(ctx, receipt.Failure{Stage: tc.stage, EventId: "event-1", ReceiptId: "receipt-1", Err: errors.New("offline")})
		entries := logs.TakeAll()
		if len(entries) != 1 || entries[0].Level != tc.level {
			t.Fatalf("unexpected %s logs: %+v", tc.worker, entries)
		}
		fields := entries[0].ContextMap()
		if fields["service"] != "app" || fields["log_type"] != "server" ||
			fields["trace_id"] != sc.TraceID().String() || fields["span_id"] != sc.SpanID().String() ||
			fields["worker"] != tc.worker || fields["stage"] != tc.stage || fields["error"] != "offline" ||
			fields["event_id"] != "event-1" || fields["receipt_id"] != "receipt-1" {
			t.Fatalf("unexpected fields: %v", fields)
		}
	}
}

type fakeOutboxCounter struct {
	counts map[outbox.Status]int64
}

func (f fakeOutboxCounter) CountByStatus(context.Context, ...outbox.Status) (map[outbox.Status]int64, error) {
	return f.counts, nil
}

type fakeInboxCounter struct {
	counts map[inbox.Status]int64
}

func (f fakeInboxCounter) CountByStatus(context.Context, ...inbox.Status) (map[inbox.Status]int64, error) {
	return f.counts, nil
}

type fakeQuarantineCounter struct {
	open int64
}

func (f fakeQuarantineCounter) CountOpen(context.Context) (int64, error) {
	return f.open, nil
}

type fakeConsumerInspector struct {
	stats natsjs.ConsumerStats
}

func (f fakeConsumerInspector) InspectStats(context.Context) (natsjs.ConsumerStats, error) {
	return f.stats, nil
}

func TestMetricsAndHooks(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	defer func() { _ = mp.Shutdown(context.Background()) }()

	srvLog := logger.NewServerLogger(zap.NewNop())

	m, err := NewMetrics(MetricsConfig{
		Meter:           mp.Meter(TracerName),
		CollectInterval: 50 * time.Millisecond,
		CollectTimeout:  2 * time.Second,
		Logger:          srvLog,
		OutboxCounter: fakeOutboxCounter{
			counts: map[outbox.Status]int64{
				outbox.StatusPending: 5,
				outbox.StatusSending: 2,
				outbox.StatusDead:    1,
			},
		},
		InboxCounter: fakeInboxCounter{
			counts: map[inbox.Status]int64{
				inbox.StatusUnknown:   3,
				inbox.StatusUncertain: 2,
				inbox.StatusSucceeded: 100,
			},
		},
		Quarantine: fakeQuarantineCounter{
			open: 4,
		},
		Consumers: map[string]ConsumerStatsInspector{
			"snapshot": fakeConsumerInspector{
				stats: natsjs.ConsumerStats{
					StreamName:        "FF_IT_M1_EVENTS",
					ConsumerName:      "FF_IT_M1_SNAPSHOT",
					NumPending:        10,
					NumAckPending:     2,
					Lag:               12,
					OldestUnackedAge:  15 * time.Second,
					StreamMaxAge:      24 * time.Hour,
					RetentionHeadroom: 24*time.Hour - 15*time.Second,
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("NewMetrics failed: %v", err)
	}
	defer func() { _ = m.Close() }()

	snap, err := m.CollectOnce(context.Background())
	if err != nil {
		t.Fatalf("CollectOnce failed: %v", err)
	}
	if snap.OutboxPending != 5 || snap.OutboxSending != 2 || snap.OutboxDead != 1 || snap.InboxUnknown != 5 || snap.Quarantine != 4 {
		t.Fatalf("unexpected snapshot: %+v", snap)
	}

	// 触发三类 Hooks 计数器与日志桥接。
	rh := m.RelayHooks()
	rh.OnPublished(context.Background(), outbox.ClaimedRecord{
		Id:        "evt-1",
		EventType: "lhdht.user.disabled.v1",
	})
	rh.OnDead(context.Background(), outbox.ClaimedRecord{
		Id:        "evt-2",
		EventType: "lhdht.user.disabled.v1",
	}, errors.New("discard_new"))

	ch := m.ConsumerHooks()
	ch.OnProcessed(context.Background(), &event.Envelope{
		EventType:   "lhdht.user.disabled.v1",
		SourceAppId: "lhdht_user",
	}, nil)
	ch.OnQuarantined(context.Background(), nil, quarantine.FailureDecision{
		RecordId: "q-1",
		Status:   quarantine.StatusQuarantined,
	}, errors.New("poison"))

	qh := m.QuarantineWorkerHooks()
	qh.OnResolved(context.Background(), quarantine.Record{
		Id:            "q-1",
		ConsumerScope: "user.sync",
	})

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("reader.Collect failed: %v", err)
	}

	intGauges := map[string]int64{}
	floatGauges := map[string]float64{}
	intSums := map[string]int64{}
	for _, sm := range rm.ScopeMetrics {
		for _, met := range sm.Metrics {
			switch data := met.Data.(type) {
			case metricdata.Gauge[int64]:
				if len(data.DataPoints) > 0 {
					intGauges[met.Name] = data.DataPoints[0].Value
				}
			case metricdata.Gauge[float64]:
				if len(data.DataPoints) > 0 {
					floatGauges[met.Name] = data.DataPoints[0].Value
				}
			case metricdata.Sum[int64]:
				var total int64
				for _, dp := range data.DataPoints {
					total += dp.Value
				}
				intSums[met.Name] = total
			}
		}
	}

	if intGauges["outbox_pending_count"] != 7 {
		t.Fatalf("expected outbox_pending_count=7, got %d", intGauges["outbox_pending_count"])
	}
	if intGauges["outbox_dead_count"] != 1 {
		t.Fatalf("expected outbox_dead_count=1, got %d", intGauges["outbox_dead_count"])
	}
	if intGauges["consumer_lag"] != 12 {
		t.Fatalf("expected consumer_lag=12, got %d", intGauges["consumer_lag"])
	}
	if floatGauges["consumer_oldest_unacked_age"] != 15 {
		t.Fatalf("expected consumer_oldest_unacked_age=15, got %v", floatGauges["consumer_oldest_unacked_age"])
	}
	if intGauges["inbox_unknown_count"] != 5 {
		t.Fatalf("expected inbox_unknown_count=5, got %d", intGauges["inbox_unknown_count"])
	}
	if intGauges["quarantine_open_count"] != 4 {
		t.Fatalf("expected quarantine_open_count=4, got %d", intGauges["quarantine_open_count"])
	}
	if _, exists := intGauges["saga_manual_required_count"]; exists {
		t.Fatal("saga_manual_required_count metric must be removed from pure event bus")
	}
	if intSums["event_relay_published_total"] != 1 || intSums["event_consumer_processed_total"] != 1 || intSums["event_quarantine_resolved_total"] != 1 {
		t.Fatalf("unexpected counter sums: %+v", intSums)
	}
}

func TestStructuredHandlerTracingMatchesExecutionOutcome(t *testing.T) {
	for _, outcome := range []event.ExecutionOutcome{
		event.OutcomeSucceeded,
		event.OutcomeRejected,
		event.OutcomeRetryableError,
		event.OutcomeUncertain,
	} {
		t.Run(string(outcome), func(t *testing.T) {
			exporter := tracetest.NewInMemoryExporter()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
			defer func() { _ = provider.Shutdown(context.Background()) }()
			handler, err := WrapResultHandler("billing.charge", func(context.Context, *event.Envelope) (event.HandlerResult, error) {
				return event.HandlerResult{
					Outcome:    outcome,
					ResultCode: "BUSINESS_RESULT",
					Summary:    "business result",
				}, nil
			}, WithConsumerTracer(provider.Tracer(TracerName)))
			if err != nil {
				t.Fatal(err)
			}
			result, handlerErr := handler(context.Background(), nil)
			failed := outcome != event.OutcomeSucceeded
			if (handlerErr != nil) != failed || result.Outcome != outcome || result.ResultCode != "BUSINESS_RESULT" {
				t.Fatalf("handler result changed: %+v %v", result, handlerErr)
			}
			spans := exporter.GetSpans()
			if len(spans) != 1 || (spans[0].Status.Code == codes.Error) != failed {
				t.Fatalf("trace contradicts execution outcome: %+v", spans)
			}
		})
	}
}

type funcWorker struct {
	fn func(ctx context.Context) error
}

func (f funcWorker) Run(ctx context.Context) error {
	return f.fn(ctx)
}

func TestRuntimeLifecyclePrecheckOrderAndTimeout(t *testing.T) {
	// 1. Precheck 失败时绝不拉起任何 Worker。
	var workerStarted atomic.Int32
	rtFail, err := NewRuntime(
		RuntimeConfig{
			GracePeriod:     2 * time.Second,
			PrecheckTimeout: 1 * time.Second,
		},
		WithPrecheck("dependency", func(context.Context) error {
			return errors.New("dependency unavailable")
		}),
		WithWorker("relay", funcWorker{
			fn: func(ctx context.Context) error {
				workerStarted.Add(1)
				<-ctx.Done()
				return nil
			},
		}),
	)
	if err != nil {
		t.Fatalf("NewRuntime failed: %v", err)
	}
	if err := rtFail.Start(context.Background()); !errors.Is(err, ErrPrecheckFailed) {
		t.Fatalf("expected ErrPrecheckFailed, got %v", err)
	}
	if workerStarted.Load() != 0 {
		t.Fatalf("expected 0 workers started on precheck failure, got %d", workerStarted.Load())
	}
	if rtFail.Status().State != StateFailed {
		t.Fatalf("expected StateFailed, got %s", rtFail.Status().State)
	}

	// 2. 正常启停：Worker 先完成在途收尾退出，随后 Cleanup 严格按 LIFO 逆序执行，Stop 幂等。
	var events []string
	var eventsMu sync.Mutex
	record := func(step string) {
		eventsMu.Lock()
		events = append(events, step)
		eventsMu.Unlock()
	}

	startedCh := make(chan struct{})
	rt, err := NewRuntime(
		RuntimeConfig{
			GracePeriod:     2 * time.Second,
			PrecheckTimeout: 1 * time.Second,
		},
		WithPrecheck("binding", func(context.Context) error {
			record("precheck")
			return nil
		}),
		WithWorker("consumer", funcWorker{
			fn: func(ctx context.Context) error {
				close(startedCh)
				<-ctx.Done()
				time.Sleep(30 * time.Millisecond)
				record("worker_exited")
				return nil
			},
		}),
		WithCleanup("nats_conn", func(context.Context) error {
			record("cleanup_first_registered")
			return nil
		}),
		WithCleanup("metrics_reg", func(context.Context) error {
			record("cleanup_second_registered")
			return nil
		}),
	)
	if err != nil {
		t.Fatalf("NewRuntime failed: %v", err)
	}
	if err := rt.Start(context.Background()); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	<-startedCh
	if rt.Status().State != StateRunning {
		t.Fatalf("expected StateRunning, got %s", rt.Status().State)
	}
	if err := rt.Start(context.Background()); !errors.Is(err, ErrAlreadyStarted) {
		t.Fatalf("expected ErrAlreadyStarted on second Start, got %v", err)
	}
	if err := rt.Stop(context.Background()); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}
	// 第二次 Stop 幂等。
	if err := rt.Stop(context.Background()); err != nil {
		t.Fatalf("second Stop failed: %v", err)
	}
	if rt.Status().State != StateStopped {
		t.Fatalf("expected StateStopped, got %s", rt.Status().State)
	}

	wantOrder := []string{
		"precheck",
		"worker_exited",
		"cleanup_second_registered",
		"cleanup_first_registered",
	}
	if strings.Join(events, ",") != strings.Join(wantOrder, ",") {
		t.Fatalf("unexpected lifecycle order: got %v want %v", events, wantOrder)
	}

	// 3. 超出 GracePeriod 未退出的 Worker 返回 ErrShutdownTimeout。
	releaseCh := make(chan struct{})
	defer close(releaseCh)
	rtTimeout, err := NewRuntime(
		RuntimeConfig{
			GracePeriod:     60 * time.Millisecond,
			PrecheckTimeout: 1 * time.Second,
		},
		WithWorker("stuck", funcWorker{
			fn: func(context.Context) error {
				<-releaseCh
				return nil
			},
		}),
	)
	if err != nil {
		t.Fatalf("NewRuntime timeout case failed: %v", err)
	}
	if err := rtTimeout.Start(context.Background()); err != nil {
		t.Fatalf("Start timeout case failed: %v", err)
	}
	if err := rtTimeout.Stop(context.Background()); !errors.Is(err, ErrShutdownTimeout) {
		t.Fatalf("expected ErrShutdownTimeout, got %v", err)
	}

	// 4. Run 捕获 Worker panic 不崩进程，并触发清理。
	var panicCleaned atomic.Bool
	rtPanic, err := NewRuntime(
		RuntimeConfig{
			GracePeriod:     1 * time.Second,
			PrecheckTimeout: 1 * time.Second,
		},
		WithWorker("panicker", funcWorker{
			fn: func(context.Context) error {
				panic("boom")
			},
		}),
		WithCleanup("after_panic", func(context.Context) error {
			panicCleaned.Store(true)
			return nil
		}),
	)
	if err != nil {
		t.Fatalf("NewRuntime panic case failed: %v", err)
	}
	if err := rtPanic.Run(context.Background()); err == nil || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("expected panic error returned from Run, got %v", err)
	}
	if !panicCleaned.Load() {
		t.Fatalf("expected cleanup to run after worker panic")
	}
}
