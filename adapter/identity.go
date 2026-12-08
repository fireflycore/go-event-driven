package adapter

import (
	"context"
	"fmt"
	"strings"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/outbox"
	"github.com/fireflycore/go-micro/app"
	"github.com/fireflycore/go-micro/service"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// ProducerIdentityFromAppConfig 从 go-micro/app.Config 提取部署绑定的生产者身份（Env 与 ServiceAppID）。
// source_app_id 严格来自本服务部署绑定配置，绝不从入站请求上下文或调用方头推导。
func ProducerIdentityFromAppConfig(cfg *app.Config) (event.ProducerIdentity, error) {
	if cfg == nil {
		return event.ProducerIdentity{}, ErrNilAppConfig
	}
	id := event.ProducerIdentity{
		Env:          strings.TrimSpace(cfg.Env),
		ServiceAppID: strings.TrimSpace(cfg.Id),
	}
	if err := id.Validate(); err != nil {
		return event.ProducerIdentity{}, err
	}
	return id, nil
}

// VerifyServiceAppMatch 校验当前请求上下文中已装配的 service.Context.ServiceAppId 与部署绑定身份一致。
// 后台任务或非 RPC 上下文无 service.Context 时视为通过；若存在且不匹配则显式拒绝。
func VerifyServiceAppMatch(ctx context.Context, expectedServiceAppID string) error {
	expected := strings.TrimSpace(expectedServiceAppID)
	if expected == "" {
		return nil
	}
	sc, ok := service.FromContext(ctx)
	if !ok || sc == nil || strings.TrimSpace(sc.ServiceAppId) == "" {
		return nil
	}
	if sc.ServiceAppId != expected {
		return fmt.Errorf("%w: got %q, expected %q", ErrServiceAppMismatch, sc.ServiceAppId, expected)
	}
	return nil
}

// AttributionFromContext 从已验签的 go-micro/service.Context 与当前活动 OTel Span 提取可信归因。
// 仅提取 InvokeAppId、UserContext.UserId 与 W3C TraceID/SpanID；
// 绝不读取原始入站 metadata，绝不复制 UserContext.Session、短期 Token 或 AuthzSign 签名串，
// 也绝不把 UserContext.AppId 当成 InvokeAppId。
func AttributionFromContext(ctx context.Context) event.Attribution {
	var attr event.Attribution
	if ctx == nil {
		return attr
	}

	sc, hasServiceCtx := service.FromContext(ctx)
	if hasServiceCtx && sc != nil {
		attr.InvokeAppID = strings.TrimSpace(sc.InvokeAppId)
		if sc.UserContext != nil {
			attr.ActorUserID = strings.TrimSpace(sc.UserContext.UserId)
		}
	}

	// 优先使用当前活动 OTel Span（与 go-micro/service 规范一致），无活动 Span 时再回退入口快照。
	spanCtx := trace.SpanContextFromContext(ctx)
	if spanCtx.IsValid() {
		attr.TraceID = spanCtx.TraceID().String()
		attr.SpanID = spanCtx.SpanID().String()
		return attr
	}

	if hasServiceCtx && sc != nil && sc.TraceContext != nil {
		tid, tidErr := trace.TraceIDFromHex(strings.TrimSpace(sc.TraceContext.TraceId))
		sid, sidErr := trace.SpanIDFromHex(strings.TrimSpace(sc.TraceContext.SpanId))
		if tidErr == nil && tid.IsValid() {
			attr.TraceID = tid.String()
		}
		if sidErr == nil && sid.IsValid() {
			attr.SpanID = sid.String()
		}
	}

	return attr
}

// AppendOptionFromContext 将当前上下文中的可信归因与 W3C Trace 封装为 outbox.AppendOption。
func AppendOptionFromContext(ctx context.Context) outbox.AppendOption {
	return outbox.WithAttribution(AttributionFromContext(ctx))
}

// OutboxAdapterOption 配置 OutboxAdapter 的可选参数。
type OutboxAdapterOption func(*OutboxAdapter)

// WithExpectedServiceAppID 启用发布前 service.Context.ServiceAppId 与部署身份一致性校验。
func WithExpectedServiceAppID(serviceAppID string) OutboxAdapterOption {
	return func(a *OutboxAdapter) {
		a.expectedServiceAppID = strings.TrimSpace(serviceAppID)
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
	base                 outbox.Outbox
	expectedServiceAppID string
	tracer               trace.Tracer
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
// 调用方显式传入的 AppendOption（如 WithCorrelationID、WithCausationID 等）位于默认归因之后，可精准补充或覆盖。
func (a *OutboxAdapter) Append(txCtx context.Context, eventType string, payload []byte, opts ...outbox.AppendOption) error {
	if a == nil || a.base == nil {
		return ErrNilOutbox
	}
	if txCtx == nil {
		txCtx = context.Background()
	}
	if err := VerifyServiceAppMatch(txCtx, a.expectedServiceAppID); err != nil {
		return err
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

	if err := a.base.Append(spanCtx, eventType, payload, combined...); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return err
	}
	return nil
}
