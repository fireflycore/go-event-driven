package consumer

import (
	"context"
	"fmt"
	"time"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/inbox"
	"github.com/fireflycore/go-event-driven/quarantine"
)

// Runner 实现 M1 首批受控 SNAPSHOT 事务型消费运行器。
// 仅在业务投影变更与 sys_inbox DONE 同事务提交成功后才发送传输 ACK；
// 启用 quarantine 后，毒消息或超出业务失败预算时先在独立短事务提交 QUARANTINED，再执行 Term/ACK。
type Runner struct {
	source          Source
	txMgr           inbox.TxExecutor
	cfg             Config
	routes          map[string]*compiledRoute
	hooks           Hooks
	now             func() time.Time
	quarantineStore quarantine.IntakeStore
	quarantineCfg   QuarantineConfig
	quarantineSet   bool
}

// NewRunner 装配并校验全部订阅能力门控与来源白名单。
// 构造不自动迁移数据库，也不自动创建 Broker Consumer。
func NewRunner(
	source Source,
	registry *event.Registry,
	txMgr inbox.TxExecutor,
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
	if txMgr == nil {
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
		txMgr:  txMgr,
		cfg:    cfg,
		routes: make(map[string]*compiledRoute, len(bindings)),
		now: func() time.Time {
			return time.Now().UTC()
		},
	}
	for _, opt := range opts {
		if opt != nil {
			opt(r)
		}
	}
	if r.quarantineSet {
		if err := r.quarantineCfg.Validate(); err != nil {
			return nil, err
		}
	}

	for _, b := range bindings {
		desc, err := registry.ValidateSubscription(b.Subscription)
		if err != nil {
			return nil, err
		}
		// 严格区分能力声明与实际装配的执行器：当前 Runner 支持 SNAPSHOT、COMMAND（带 Saga 仲裁）与 REPLY（带 Saga 编排器）+ TRANSACTIONAL。
		switch desc.Semantics {
		case event.SemanticsSnapshot, event.SemanticsCommand, event.SemanticsReply:
		default:
			return nil, fmt.Errorf("%w: semantics %q is not yet wired with a recovery executor in this runner",
				ErrHandlerModeNotEnabled, desc.Semantics)
		}
		if b.Subscription.HandlerMode != event.HandlerModeTransactional {
			return nil, fmt.Errorf("%w: handler_mode %q is not yet wired with EffectRecoveryWorker in this runner",
				ErrHandlerModeNotEnabled, b.Subscription.HandlerMode)
		}
		if err := event.ValidateRouteSlot("allowed_env", b.AllowedEnv); err != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalidBinding, err)
		}
		if len(b.AllowedSourceAppIDs) == 0 {
			return nil, fmt.Errorf("%w: allowed_source_app_ids is required for %q", ErrInvalidBinding, b.Subscription.EventType)
		}
		allowed := make(map[string]struct{}, len(b.AllowedSourceAppIDs))
		for _, src := range b.AllowedSourceAppIDs {
			if err := event.ValidateRouteSlot("allowed_source_app_id", src); err != nil {
				return nil, fmt.Errorf("%w: %v", ErrInvalidBinding, err)
			}
			allowed[src] = struct{}{}
		}
		if b.Handler == nil {
			return nil, fmt.Errorf("%w: handler is required for %q", ErrInvalidBinding, b.Subscription.EventType)
		}
		if _, dup := r.routes[desc.EventType]; dup {
			return nil, fmt.Errorf("%w: %q", ErrDuplicateBinding, desc.EventType)
		}

		proc, err := inbox.NewTransactionalProcessor(
			txMgr,
			b.Subscription.ConsumerScope,
			inbox.WithProcessorClock(r.now),
		)
		if err != nil {
			return nil, err
		}
		r.routes[desc.EventType] = &compiledRoute{
			desc:           desc,
			binding:        b,
			allowedSources: allowed,
			processor:      proc,
		}
	}

	return r, nil
}

// Run 持续拉取并处理消息直到 ctx 取消。
// 取消后不再拉取新批次，已进入处理的单条消息在 GracePeriod 内完成事务与 ACK。
func (r *Runner) Run(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := inbox.RequireNoTransaction(ctx, r.txMgr); err != nil {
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
	if ctx == nil {
		ctx = context.Background()
	}
	if ctx.Err() != nil {
		return 0, ctx.Err()
	}
	if err := inbox.RequireNoTransaction(ctx, r.txMgr); err != nil {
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
