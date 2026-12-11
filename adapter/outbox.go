package adapter

import (
	"context"
	"strings"

	"github.com/fireflycore/go-event-driven/outbox"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// OutboxAdapterOption 配置 OutboxAdapter 的可选参数。
type OutboxAdapterOption func(*OutboxAdapter)

// WithExpectedServiceAppId 启用发布前 service.Context.ServiceAppId 与部署身份一致性校验。
func WithExpectedServiceAppId(serviceAppId string) OutboxAdapterOption {
	return func(a *OutboxAdapter) {
		a.expectedServiceAppId = strings.TrimSpace(serviceAppId)
	}
}

// WithOutboxTracer 注入自定义 OTel Tracer；未设置时使用全局 TracerProvider。
func WithOutboxTracer(tracer trace.Tracer) OutboxAdapterOption {
	return func(a *OutboxAdapter) {
		a.tracer = tracer
	}
}

// OutboxAdapter 是面向业务 UseCase 的透明 outbox.Outbox 桥接适配器：
// 在不向业务层泄漏 go-micro 与 OTel 细节的前提下，自动完成可信归因提取、部署身份核对与 Producer Span 记录。
type OutboxAdapter struct {
	// base 为底层基于 gormx/tx 的事务 Outbox 存储端口。
	base outbox.Outbox
	// expectedServiceAppId 为启用服务身份核对时的期望部署服务名。
	expectedServiceAppId string
	// tracer 为记录事件发布 Span 的 OTel Tracer。
	tracer trace.Tracer
}

var _ outbox.Outbox = (*OutboxAdapter)(nil)

// NewOutboxAdapter 创建桥接 go-micro 上下文与 OTel 的 OutboxAdapter。
func NewOutboxAdapter(base outbox.Outbox, opts ...OutboxAdapterOption) (*OutboxAdapter, error) {
	if base == nil {
		return nil, ErrNilOutbox
	}
	a := &OutboxAdapter{
		base: base,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(a)
		}
	}
	return a, nil
}

// Append 在保留 gormx/tx 活跃事务上下文的同时，开启 Producer Span 并注入来自 service.Context 的默认可信归因。
// 调用方显式传入的 AppendOption（如 WithCorrelationId、WithCausationId 等）位于默认归因之后，可精准补充或覆盖。
func (a *OutboxAdapter) Append(txCtx context.Context, eventType string, payload []byte, opts ...outbox.AppendOption) error {
	_, err := a.AppendWithId(txCtx, eventType, payload, opts...)
	return err
}

// AppendWithId 在活跃本地事务内写入 Outbox 并返回稳定 event_id。
func (a *OutboxAdapter) AppendWithId(txCtx context.Context, eventType string, payload []byte, opts ...outbox.AppendOption) (string, error) {
	if a == nil || a.base == nil {
		return "", ErrNilOutbox
	}
	if txCtx == nil {
		txCtx = context.Background()
	}
	if err := VerifyServiceAppMatch(txCtx, a.expectedServiceAppId); err != nil {
		return "", err
	}

	tracer := a.tracer
	if tracer == nil {
		tracer = otel.Tracer(TracerName)
	}

	spanCtx, span := tracer.Start(
		txCtx,
		"event.outbox.append "+eventType,
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(
			attribute.String("messaging.system", "nats_jetstream"),
			attribute.String("messaging.operation.name", "append_outbox"),
			attribute.String("event.type", eventType),
		),
	)
	defer span.End()

	combined := make([]outbox.AppendOption, 0, len(opts)+1)
	combined = append(combined, AppendOptionFromContext(spanCtx))
	combined = append(combined, opts...)

	if idAppender, ok := a.base.(interface {
		AppendWithId(context.Context, string, []byte, ...outbox.AppendOption) (string, error)
	}); ok {
		id, err := idAppender.AppendWithId(spanCtx, eventType, payload, combined...)
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
			return "", err
		}
		return id, nil
	}
	if err := a.base.Append(spanCtx, eventType, payload, combined...); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return "", err
	}
	return "", nil
}
