package consumer

import (
	"context"
	"time"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/quarantine"
)

// Hooks 提供消费运行器的观测回调，不绑定特定日志/指标后端。
type Hooks struct {
	OnProcessed   func(ctx context.Context, env *event.Envelope, delivery Delivery)
	OnDuplicate   func(ctx context.Context, env *event.Envelope, delivery Delivery)
	OnQuarantined func(ctx context.Context, delivery Delivery, decision quarantine.FailureDecision, err error)
	OnFailure     func(ctx context.Context, delivery Delivery, stage string, err error)
	OnPanic       func(ctx context.Context, delivery Delivery, recovered any, stack []byte)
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
