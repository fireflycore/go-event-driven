package consumer

import (
	"context"
	"fmt"
	"time"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/inbox"
	"github.com/fireflycore/go-event-driven/quarantine"
)

// Runner 根据事件契约路由事务型消费回调，并管理处理、确认与隔离边界。
// 仅在业务变更、执行结果和待发回执同事务提交成功后才发送传输 ACK；
// 启用 quarantine 后，毒消息或超出业务失败预算时先在独立短事务提交 QUARANTINED，再执行 Term/ACK。
type Runner struct {
	// env 用于在分发前核验投递环境。
	env string
	// source 为拉取消息的 JetStream PullConsumer 抽象源。
	source Source
	// tx 为独占根事务边界的 gormx 本地事务执行器。
	tx inbox.TxExecutor
	// cfg 为拉取批次、超时与重试退避配置。
	cfg Config
	// routes 按事件类型映射已编译的逻辑订阅路由。
	routes map[string]*compiledRoute
	// hooks 为消费管线各阶段的可观测回调集合。
	hooks Hooks
	// now 为消费尝试与失败退避提供同一时钟。
	now func() time.Time
	// quarantineStore 为坏消息与重试耗尽消息的持久化隔离存储。
	quarantineStore quarantine.IntakeStore
	// quarantineCfg 为隔离策略与重试预算配置。
	quarantineCfg QuarantineConfig
	// intake 处理尚未匹配到业务订阅的隔离结果，使用服务的默认隔离作用域。
	intake *inbox.TransactionalProcessor
	// receiptOpts 为同事务写入业务回执的运行身份配置。
	receiptOpts inbox.ReceiptOptions
}

// NewRunner 装配并校验订阅能力、事件语义、环境与路由绑定。
// 构造不自动迁移数据库，也不自动创建 Broker Consumer。
func NewRunner(
	source Source,
	registry *event.Registry,
	tx inbox.TxExecutor,
	cfg Config,
	bindings []RouteBinding,
	opts ...RunnerOption,
) (*Runner, error) {
	if source == nil {
		return nil, ErrNilSource
	}
	if registry == nil {
		return nil, ErrNilRegistry
	}
	if tx == nil {
		return nil, ErrNilTxExecutor
	}
	cfg = cfg.withDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if len(bindings) == 0 {
		return nil, fmt.Errorf("%w: at least one route binding is required", ErrInvalidBinding)
	}

	r := &Runner{
		source: source,
		env:    bindings[0].AllowedEnv,
		tx:     tx,
		cfg:    cfg,
		routes: make(map[string]*compiledRoute, len(bindings)),
		now:    time.Now,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(r)
		}
	}
	processorOpts := []inbox.ProcessorOption{
		inbox.WithProcessorClock(r.now),
		inbox.WithReceiptOptions(r.receiptOpts),
	}
	if r.quarantineStore != nil {
		if err := r.quarantineCfg.Validate(); err != nil {
			return nil, err
		}
		var err error
		r.intake, err = inbox.NewTransactionalProcessor(tx, r.quarantineCfg.DefaultScope, processorOpts...)
		if err != nil {
			return nil, err
		}
	}

	for _, b := range bindings {
		if b.AllowedEnv != r.env {
			return nil, fmt.Errorf("%w: one consumer requires a common environment", ErrInvalidBinding)
		}
		desc, err := registry.ValidateSubscription(b.Subscription)
		if err != nil {
			return nil, err
		}
		if b.Subscription.HandlerMode != event.HandlerModeTransactional {
			return nil, fmt.Errorf("%w: runner only supports TRANSACTIONAL, got %q",
				ErrHandlerModeNotEnabled, b.Subscription.HandlerMode)
		}
		if err := event.ValidateRouteSlot("allowed_env", b.AllowedEnv); err != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalidBinding, err)
		}
		resolvedHandler := b.resolveResultHandler()
		if resolvedHandler == nil {
			return nil, fmt.Errorf("%w: handler is required for %q", ErrInvalidBinding, b.Subscription.EventType)
		}
		if _, dup := r.routes[desc.EventType]; dup {
			return nil, fmt.Errorf("%w: %q", ErrDuplicateBinding, desc.EventType)
		}

		proc, err := inbox.NewTransactionalProcessor(tx, b.Subscription.ConsumerScope, processorOpts...)
		if err != nil {
			return nil, err
		}
		r.routes[desc.EventType] = &compiledRoute{
			desc:      desc,
			handler:   resolvedHandler,
			processor: proc,
		}
	}

	return r, nil
}

// Run 持续拉取并处理消息直到 ctx 取消。
// 取消后不再拉取新批次，已进入处理的单条消息在 GracePeriod 内完成事务与 ACK。
func (r *Runner) Run(ctx context.Context) error {
	if err := inbox.RequireNoTransaction(ctx, r.tx); err != nil {
		return err
	}
	if _, _, err := r.deliveryTiming(ctx); err != nil {
		return err
	}
	for ctx.Err() == nil {
		if _, err := r.ProcessOnce(ctx); err != nil && ctx.Err() == nil {
			r.reportFailure(ctx, nil, "fetch", err)
			timer := time.NewTimer(r.cfg.RetryDelay)
			select {
			case <-ctx.Done():
				timer.Stop()
			case <-timer.C:
			}
		}
	}
	return nil
}

// ProcessOnce 拉取一批消息并逐条处理，返回拉取到的消息数量。
func (r *Runner) ProcessOnce(ctx context.Context) (int, error) {
	if ctx.Err() != nil {
		return 0, ctx.Err()
	}
	if err := inbox.RequireNoTransaction(ctx, r.tx); err != nil {
		return 0, err
	}
	interval, maxWait, err := r.deliveryTiming(ctx)
	if err != nil {
		return 0, err
	}
	deliveries, err := r.source.Fetch(ctx, r.cfg.BatchSize, maxWait)
	if err != nil {
		return 0, err
	}
	// 预取队列里的消息同样已经进入 AckWait，必须从拉取完成起续期。
	tracked := make([]*heartbeatDelivery, 0, len(deliveries))
	for _, d := range deliveries {
		if d != nil {
			tracked = append(tracked, r.trackDelivery(ctx, d, interval))
		}
	}
	defer func() {
		for _, d := range tracked {
			d.stop()
		}
	}()
	for _, d := range tracked {
		if ctx.Err() != nil {
			break
		}
		_ = r.processDelivery(d.ctx, d)
	}
	return len(deliveries), nil
}
