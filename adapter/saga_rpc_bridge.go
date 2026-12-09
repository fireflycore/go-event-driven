package adapter

import (
	"context"
	"fmt"
	"strings"

	"github.com/fireflycore/go-event-driven/saga"
	"github.com/fireflycore/go-micro/service"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// RPCInvokerOption 配置 WrapRPCInvoker 的可选参数。
type RPCInvokerOption func(*tracedRPCInvoker)

// WithRPCInvokerTracer 注入自定义 OTel Tracer；未设置时使用全局 TracerProvider。
func WithRPCInvokerTracer(tracer trace.Tracer) RPCInvokerOption {
	return func(w *tracedRPCInvoker) {
		w.tracer = tracer
	}
}

type tracedRPCInvoker struct {
	base   saga.RPCInvoker
	tracer trace.Tracer
}

// WrapRPCInvoker 为业务 RPC 客户端绑定增加 OTel Client Span 与可信归因透传（不复制 Token 或签名）。
func WrapRPCInvoker(base saga.RPCInvoker, opts ...RPCInvokerOption) (saga.RPCInvoker, error) {
	if base == nil {
		return nil, fmt.Errorf("%w: nil saga rpc invoker", ErrInvalidConfig)
	}
	w := &tracedRPCInvoker{base: base}
	for _, opt := range opts {
		if opt != nil {
			opt(w)
		}
	}
	return w, nil
}

func (w *tracedRPCInvoker) Invoke(ctx context.Context, req saga.Invocation) (saga.InvocationResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	tracer := w.tracer
	if tracer == nil {
		tracer = otel.Tracer(TracerName)
	}
	spanCtx, span := tracer.Start(
		ctx,
		"saga.rpc.invoke "+req.Command.StepName,
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(
			attribute.String("saga.workflow", req.Command.WorkflowName),
			attribute.Int("saga.workflow_version", req.Command.WorkflowVersion),
			attribute.String("saga.step", req.Command.StepName),
			attribute.String("saga.phase", string(req.Command.Phase)),
			attribute.String("saga.rpc_binding", req.RPCBinding),
		),
	)
	defer span.End()

	if req.Attribution == (AttributionFromContext(nil)) {
		req.Attribution = AttributionFromContext(spanCtx)
	} else if req.Attribution.TraceID == "" {
		attr := AttributionFromContext(spanCtx)
		req.Attribution.TraceID = attr.TraceID
		req.Attribution.SpanID = attr.SpanID
	}

	res, err := w.base.Invoke(spanCtx, req)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return saga.InvocationResult{}, err
	}
	return res, nil
}

// HandleRPCParticipantFromServiceContext 是面向既有 go-micro RPC 服务 handler 的薄桥接：
// 严格从已验签 service.Context 提取调用方身份（InvokeAppId）及可选租户（UserContext.TenantId），
// 校验本服务 ServiceAppId 一致后调用参与方 HandleRPC，在本地物理事务提交成功后返回持久化结果。
func HandleRPCParticipantFromServiceContext(
	ctx context.Context,
	participant *saga.Participant,
	expectedServiceAppID string,
	cmd saga.CommandMessage,
) (saga.ReplyMessage, error) {
	if participant == nil {
		return saga.ReplyMessage{}, fmt.Errorf("%w: nil saga participant", ErrInvalidConfig)
	}
	if err := VerifyServiceAppMatch(ctx, expectedServiceAppID); err != nil {
		return saga.ReplyMessage{}, err
	}
	sc, ok := service.FromContext(ctx)
	if !ok || sc == nil || strings.TrimSpace(sc.InvokeAppId) == "" {
		return saga.ReplyMessage{}, fmt.Errorf("%w: verified service.Context with invoke_app_id is required", saga.ErrUntrustedCaller)
	}
	var authTenant string
	if sc.UserContext != nil {
		authTenant = strings.TrimSpace(sc.UserContext.TenantId)
	}
	return participant.HandleRPC(ctx, saga.RPCRequest{
		AuthenticatedCallerAppID: strings.TrimSpace(sc.InvokeAppId),
		AuthenticatedTenantID:    authTenant,
		Command:                  cmd,
	})
}
