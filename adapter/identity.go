package adapter

import (
	"context"
	"fmt"
	"strings"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/outbox"
	"github.com/fireflycore/go-micro/app"
	"github.com/fireflycore/go-micro/service"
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
		InstanceID:   strings.TrimSpace(cfg.InstanceId),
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
