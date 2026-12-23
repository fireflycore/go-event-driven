package adapter

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/inbox"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// TracerName 为 go-event-driven/adapter 的标准 OTel Instrumentation Scope 名称。
const TracerName = "github.com/fireflycore/go-event-driven/adapter"

// SpanContextFromEnvelope 将 Envelope 中持久化的 W3C TraceId 与 SpanId 解析为远端 SpanContext。
// 缺失或非法十六进制值返回 (zero, false)，不会报错中断事件消费。
func SpanContextFromEnvelope(env *event.Envelope) (trace.SpanContext, bool) {
	if env == nil {
		return trace.SpanContext{}, false
	}
	tid, err := trace.TraceIDFromHex(strings.TrimSpace(env.TraceId))
	if err != nil || !tid.IsValid() {
		return trace.SpanContext{}, false
	}
	sid, err := trace.SpanIDFromHex(strings.TrimSpace(env.SpanId))
	if err != nil || !sid.IsValid() {
		return trace.SpanContext{}, false
	}
	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    tid,
		SpanID:     sid,
		TraceFlags: trace.FlagsSampled,
		Remote:     true,
	})
	return sc, sc.IsValid()
}

// SpanLinkFromEnvelope 构造指向生产者 Span 的异步 Span Link，用于消费端建立非父子解耦关联。
func SpanLinkFromEnvelope(env *event.Envelope) (trace.Link, bool) {
	sc, ok := SpanContextFromEnvelope(env)
	if !ok {
		return trace.Link{}, false
	}
	return trace.Link{
		SpanContext: sc,
		Attributes: []attribute.KeyValue{
			attribute.String("messaging.link.type", "producer_event"),
			attribute.String("messaging.message.id", env.EventId),
		},
	}, true
}

// traceConfig 保存消费链路使用的追踪器。
type traceConfig struct {
	// tracer 用于创建独立的消费跨度，未指定时使用全局追踪器。
	tracer trace.Tracer
}

// TraceOption 配置消费端异步 Trace Link 包装器的可选参数。
type TraceOption func(*traceConfig)

// WithConsumerTracer 注入自定义 OTel Tracer；未设置时使用全局 TracerProvider。
func WithConsumerTracer(tracer trace.Tracer) TraceOption {
	return func(c *traceConfig) {
		c.tracer = tracer
	}
}

// WrapTransactionalHandler 为事务型消费处理器包装异步 Consumer Span 与生产者 Span Link。
// 包装器通过 trace.WithNewRoot() 开启独立消费根 Span 并经 Link 关联原 TraceId/SpanId，
// 同时完整透传 txCtx 中的 gormx/tx 活跃事务句柄；绝不向 Span 写入业务载荷或敏感凭证。
func WrapTransactionalHandler(
	consumerScope string,
	handler inbox.TransactionalHandler,
	opts ...TraceOption,
) (inbox.TransactionalHandler, error) {
	wrapped, err := WrapResultHandler(consumerScope, handler.WithResult(), opts...)
	if err != nil {
		return nil, err
	}
	return func(txCtx context.Context, env *event.Envelope) error {
		_, err := wrapped(txCtx, env)
		return err
	}, nil
}

func validateConsumerScope(scope string) error {
	if strings.TrimSpace(scope) == "" || strings.ContainsAny(scope, " \t\r\n") {
		return fmt.Errorf("%w: %q", ErrInvalidConsumerScope, scope)
	}
	return nil
}

// WrapResultHandler 为单独使用的结构化结果处理器装配异步 Trace Link。
// 结果分类与事务执行器一致，返回非成功 Outcome 时也记录错误 Span。
func WrapResultHandler(
	consumerScope string,
	handler inbox.ResultHandler,
	opts ...TraceOption,
) (inbox.ResultHandler, error) {
	consumerScope = strings.TrimSpace(consumerScope)
	if err := validateConsumerScope(consumerScope); err != nil {
		return nil, err
	}
	if handler == nil {
		return nil, ErrNilHandler
	}
	cfg := traceConfig{}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	return func(txCtx context.Context, env *event.Envelope) (event.HandlerResult, error) {
		spanCtx, span := startConsumerSpan(txCtx, consumerScope, env, cfg.tracer)
		defer span.End()
		result, err := handler(spanCtx, env)
		if err == nil {
			err = event.HandlerResultError(result)
		}
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		}
		return result, err
	}, nil
}

// 从领取到确认共用同一个消费 Span，事务回滚后仍能关联失败日志。
func startConsumerTrace(ctx context.Context, scope string, env *event.Envelope) (context.Context, func(inbox.ProcessResult, error)) {
	ctx, span := startConsumerSpan(ctx, scope, env, nil)
	ctx = context.WithValue(ctx, consumerLogKey{}, consumerLogFields{
		eventId: env.EventId, eventType: env.EventType, scope: scope,
	})
	return ctx, func(result inbox.ProcessResult, err error) {
		defer span.End()
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		} else if result.Outcome == event.OutcomeRejected || result.Outcome == event.OutcomeQuarantined {
			span.SetStatus(codes.Error, string(result.Outcome))
		}
	}
}

func startConsumerSpan(ctx context.Context, scope string, env *event.Envelope, tracer trace.Tracer) (context.Context, trace.Span) {
	if tracer == nil {
		tracer = otel.Tracer(TracerName)
	}
	attrs := []attribute.KeyValue{
		attribute.String("messaging.system", "nats_jetstream"),
		attribute.String("messaging.operation.name", "process"),
		attribute.String("event.consumer_scope", scope),
	}
	spanName := "event.consume"
	startOpts := []trace.SpanStartOption{trace.WithSpanKind(trace.SpanKindConsumer), trace.WithNewRoot()}

	if env != nil {
		spanName = "event.consume " + env.EventType
		attrs = append(
			attrs,
			attribute.String("messaging.message.id", env.EventId),
			attribute.String("event.type", env.EventType),
			attribute.String("event.source_app_id", env.SourceAppId),
			attribute.String("event.aggregate_type", env.AggregateType),
			attribute.String("event.aggregate_version", strconv.FormatUint(env.AggregateVersion, 10)),
		)
		if env.TenantId != "" {
			attrs = append(attrs, attribute.String("event.tenant_id", env.TenantId))
		}
		if env.InvokeAppId != "" {
			attrs = append(attrs, attribute.String("event.invoke_app_id", env.InvokeAppId))
		}
		if link, ok := SpanLinkFromEnvelope(env); ok {
			startOpts = append(startOpts, trace.WithLinks(link))
		}
	}

	startOpts = append(startOpts, trace.WithAttributes(attrs...))
	return tracer.Start(ctx, spanName, startOpts...)
}
