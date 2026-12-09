package saga

import (
	"context"
	"fmt"
	"strings"

	"github.com/fireflycore/go-event-driven/event"
)

// StepTransport 声明远端 Saga 步骤使用的跨进程传输方式。
// 历史缺省空值在规范化与恢复时按兼容规则解释为 TransportMessage。
type StepTransport string

const (
	// TransportMessage 通过 Outbox + 可靠事件消息（COMMAND / REPLY）推进远端步骤。
	TransportMessage StepTransport = "MESSAGE"
	// TransportRPC 通过注入的 RPCInvoker 在编排器数据库事务外直接调用参与方。
	TransportRPC StepTransport = "RPC"
)

// Validate 校验远端步骤传输类型取值。
func (t StepTransport) Validate() error {
	switch t {
	case TransportMessage, TransportRPC:
		return nil
	default:
		return fmt.Errorf("%w: unsupported step transport %q", ErrInvalidStep, t)
	}
}

// Invocation 是编排器经 RPC 传输向远端参与方发起的事务步骤调用请求。
// 复用 CommandMessage 的步骤标识、阶段（FORWARD / PROBE / COMPENSATE）、输入与摘要语义，
// 不要求 EventID、Subject、订阅组或 ReplyEventType。
type Invocation struct {
	RPCBinding  string            `json:"rpc_binding"`
	Command     CommandMessage    `json:"command"`
	Attribution event.Attribution `json:"attribution,omitempty"`
}

// InvocationResult 是 RPC 客户端绑定返回给编排器的调用结果。
// VerifiedPeerAppID 标记为 json:"-"，必须由客户端绑定从已验证的传输/服务认证信息（如 mTLS 证书）填充，
// 严禁直接从不可信响应体自报字段解码。
type InvocationResult struct {
	VerifiedPeerAppID string       `json:"-"`
	Reply             ReplyMessage `json:"reply"`
}

// RPCInvoker 抽象远端 RPC 参与方调用端口。
// 客户端绑定在应用组合根实现网络传输、超时透传与对端身份认证，不包含业务重试或 Saga 状态机。
type RPCInvoker interface {
	Invoke(ctx context.Context, req Invocation) (InvocationResult, error)
}

// RPCInvokerFunc 允许普通函数直接实现 RPCInvoker。
type RPCInvokerFunc func(ctx context.Context, req Invocation) (InvocationResult, error)

// Invoke 实现 RPCInvoker。
func (f RPCInvokerFunc) Invoke(ctx context.Context, req Invocation) (InvocationResult, error) {
	return f(ctx, req)
}

// RPCRequest 是参与方 RPC 服务入口交由库仲裁执行的请求。
// AuthenticatedCallerAppID（及可选 AuthenticatedTenantID）必须由服务端从已验签的传输/服务认证上下文提取，
// 禁止信任请求体自报身份。
type RPCRequest struct {
	AuthenticatedCallerAppID string
	AuthenticatedTenantID    string
	Command                  CommandMessage
}

func validateRPCBindingName(binding string) error {
	if strings.TrimSpace(binding) == "" || strings.ContainsAny(binding, " \t\r\n") {
		return fmt.Errorf("%w: rpc_binding must be non-empty without whitespace", ErrInvalidStep)
	}
	return nil
}
