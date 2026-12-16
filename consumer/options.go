package consumer

import (
	"context"
	"time"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/inbox"
	"github.com/fireflycore/go-event-driven/quarantine"
)

// Hooks 提供消费运行器的观测回调，不绑定特定日志/指标后端。
type Hooks struct {
	// StartProcessing 在路由校验通过后为本次消费或重驱建立上下文，结束时接收实际事务结果和错误。
	StartProcessing func(ctx context.Context, scope string, env *event.Envelope) (context.Context, func(inbox.ProcessResult, error))
	// OnProcessed 在事件业务处理与本地事务提交成功后触发。
	OnProcessed func(ctx context.Context, env *event.Envelope, delivery Delivery)
	// OnDuplicate 在命中同订阅已提交终态并复用结果时触发。
	OnDuplicate func(ctx context.Context, env *event.Envelope, delivery Delivery)
	// OnQuarantined 在消息因解析错误、永久失败或重试预算耗尽落入隔离表时触发。
	OnQuarantined func(ctx context.Context, delivery Delivery, decision quarantine.FailureDecision, err error)
	// OnFailure 在消费管线任一阶段发生可重试或未预期失败时触发。
	OnFailure func(ctx context.Context, delivery Delivery, stage string, err error)
	// OnPanic 在业务处理器发生 panic 被安全捕获时触发。
	OnPanic func(ctx context.Context, delivery Delivery, recovered any, stack []byte)
}

// RunnerOption 配置 Runner 的可选参数。
type RunnerOption func(*Runner)

// WithHooks 注入观测与指标回调。
func WithHooks(hooks Hooks) RunnerOption {
	return func(r *Runner) {
		r.hooks = hooks
	}
}

// WithClock 注入自定义时钟，传递给事务型 Inbox 处理器。
func WithClock(now func() time.Time) RunnerOption {
	return func(r *Runner) {
		if now != nil {
			r.now = now
		}
	}
}

// WithReceiptOptions 启用与业务同事务落盘的可靠回执能力。
func WithReceiptOptions(opts inbox.ReceiptOptions) RunnerOption {
	return func(r *Runner) {
		r.receiptOpts = opts
	}
}
