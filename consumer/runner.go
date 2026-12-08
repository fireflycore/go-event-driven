package consumer

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"time"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/inbox"
	"github.com/fireflycore/go-event-driven/quarantine"
)

const (
	defaultBatchSize         = 16
	defaultFetchMaxWait      = 2 * time.Second
	defaultRetryDelay        = 1 * time.Second
	defaultProcessTimeout    = 25 * time.Second
	defaultGracePeriod       = 10 * time.Second
	defaultHeartbeatInterval = 5 * time.Second
)

// Config 配置消费运行器的拉取批次、等待超时、失败延迟重投及优雅退出时限。
type Config struct {
	BatchSize         int
	FetchMaxWait      time.Duration
	RetryDelay        time.Duration
	ProcessTimeout    time.Duration
	GracePeriod       time.Duration
	HeartbeatInterval time.Duration
}

// DefaultConfig 返回 M1 默认消费运行器配置。
func DefaultConfig() Config {
	return Config{
		BatchSize:         defaultBatchSize,
		FetchMaxWait:      defaultFetchMaxWait,
		RetryDelay:        defaultRetryDelay,
		ProcessTimeout:    defaultProcessTimeout,
		GracePeriod:       defaultGracePeriod,
		HeartbeatInterval: defaultHeartbeatInterval,
	}
}

func (c Config) withDefaults() Config {
	if c.BatchSize == 0 {
		c.BatchSize = defaultBatchSize
	}
	if c.FetchMaxWait == 0 {
		c.FetchMaxWait = defaultFetchMaxWait
	}
	if c.RetryDelay == 0 {
		c.RetryDelay = defaultRetryDelay
	}
	if c.ProcessTimeout == 0 {
		c.ProcessTimeout = defaultProcessTimeout
	}
	if c.GracePeriod == 0 {
		c.GracePeriod = defaultGracePeriod
	}
	if c.HeartbeatInterval == 0 {
		c.HeartbeatInterval = defaultHeartbeatInterval
	}
	return c
}

// Validate 校验消费运行器配置。
func (c Config) Validate() error {
	if c.BatchSize <= 0 {
		return fmt.Errorf("%w: batch_size must be > 0", ErrInvalidConfig)
	}
	if c.FetchMaxWait <= 0 {
		return fmt.Errorf("%w: fetch_max_wait must be > 0", ErrInvalidConfig)
	}
	if c.RetryDelay <= 0 {
		return fmt.Errorf("%w: retry_delay must be > 0", ErrInvalidConfig)
	}
	if c.ProcessTimeout <= 0 {
		return fmt.Errorf("%w: process_timeout must be > 0", ErrInvalidConfig)
	}
	if c.GracePeriod <= 0 {
		return fmt.Errorf("%w: grace_period must be > 0", ErrInvalidConfig)
	}
	if c.HeartbeatInterval <= 0 {
		return fmt.Errorf("%w: heartbeat_interval must be > 0", ErrInvalidConfig)
	}
	return nil
}

// RouteBinding 将一条逻辑订阅、允许的来源绑定与事务型业务 Handler 显式装配到 Runner。
type RouteBinding struct {
	Subscription        event.SubscriptionDescriptor
	AllowedEnv          string
	AllowedSourceAppIDs []string
	Handler             inbox.TransactionalHandler
}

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

type compiledRoute struct {
	desc           event.EventDescriptor
	binding        RouteBinding
	allowedSources map[string]struct{}
	processor      *inbox.TransactionalProcessor
}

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
		// 严格区分能力声明与实际装配的执行器：当前 Runner 仅启用 SNAPSHOT + TRANSACTIONAL。
		if desc.Semantics != event.SemanticsSnapshot {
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

// ProcessDelivery 处理单条消息并执行显式 ACK / NakWithDelay / 持久化隔离后 Term，包含 panic 隔离保护。
func (r *Runner) ProcessDelivery(ctx context.Context, d Delivery) (retErr error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if d == nil {
		return nil
	}
	if err := inbox.RequireNoTransaction(ctx, r.txMgr); err != nil {
		return err
	}
	interval, _, err := r.deliveryTiming(ctx)
	if err != nil {
		return err
	}
	tracked := r.trackDelivery(ctx, d, interval)
	defer tracked.stop()
	return r.processDelivery(tracked.ctx, tracked)
}

func (r *Runner) processDelivery(ctx context.Context, d Delivery) (retErr error) {
	if ctx.Err() != nil {
		return ctx.Err()
	}

	var activeScope string
	var activeEventID string
	var activeHeaders map[string]string

	defer func() {
		if recovered := recover(); recovered != nil {
			if r.hooks.OnPanic != nil {
				r.hooks.OnPanic(ctx, d, recovered, debug.Stack())
			}
			retErr = fmt.Errorf("consumer: handler panicked: %v", recovered)
			scope := activeScope
			if scope == "" && r.quarantineSet {
				scope = r.quarantineCfg.DefaultScope
			}
			r.handleBusinessFailure(ctx, d, scope, activeEventID, activeHeaders, "HANDLER_PANIC", retErr)
		}
	}()

	parts, err := event.ParseSubject(d.Subject())
	if err != nil {
		r.reportFailure(ctx, d, "parse_subject", err)
		r.handlePoisonMessage(ctx, d, r.defaultQuarantineScope(), "", nil, "INVALID_SUBJECT", err)
		return err
	}

	env, err := event.UnmarshalEnvelope(d.Data())
	if err != nil {
		r.reportFailure(ctx, d, "unmarshal_envelope", err)
		r.handlePoisonMessage(ctx, d, r.defaultQuarantineScope(), "", nil, "DECODE_ERROR", err)
		return err
	}
	activeEventID = env.EventID
	activeHeaders = env.Extensions

	route, ok := r.routes[env.EventType]
	if !ok {
		err = fmt.Errorf("%w: %q", ErrUnboundEvent, env.EventType)
		r.reportFailure(ctx, d, "lookup_route", err)
		r.handlePoisonMessage(ctx, d, r.defaultQuarantineScope(), env.EventID, env.Extensions, "UNBOUND_EVENT", err)
		return err
	}
	activeScope = route.binding.Subscription.ConsumerScope

	if err := event.ValidateEnvelopeBinding(env, route.desc, d.Subject()); err != nil {
		r.reportFailure(ctx, d, "validate_binding", err)
		r.handlePoisonMessage(ctx, d, activeScope, env.EventID, env.Extensions, "BINDING_MISMATCH", err)
		return err
	}

	// 核验受控路由上的部署环境与提供方身份白名单，不单靠 Envelope 自报字段。
	if parts.Env != route.binding.AllowedEnv {
		err = fmt.Errorf("%w: subject env %q != allowed %q", ErrUntrustedOrigin, parts.Env, route.binding.AllowedEnv)
		r.reportFailure(ctx, d, "verify_origin", err)
		r.handlePoisonMessage(ctx, d, activeScope, env.EventID, env.Extensions, "UNTRUSTED_ORIGIN", err)
		return err
	}
	if _, trusted := route.allowedSources[parts.ProviderAppID]; !trusted {
		err = fmt.Errorf("%w: provider_app_id %q not in allowed list", ErrUntrustedOrigin, parts.ProviderAppID)
		r.reportFailure(ctx, d, "verify_origin", err)
		r.handlePoisonMessage(ctx, d, activeScope, env.EventID, env.Extensions, "UNTRUSTED_ORIGIN", err)
		return err
	}

	var recoveryKey string
	if r.quarantineSet {
		var keyErr error
		recoveryKey, _, keyErr = quarantine.ResolveRecoveryKey(env.EventID, d.OriginRef())
		if keyErr != nil {
			r.reportFailure(ctx, d, "resolve_recovery_key", keyErr)
			r.nakWithDelay(ctx, d, r.cfg.RetryDelay)
			return keyErr
		}
		scopes := []string{activeScope}
		if r.quarantineCfg.DefaultScope != activeScope {
			// 新 Handler 上线后，仍尊重旧接收职责下尚未获准重放的隔离记录。
			scopes = append(scopes, r.quarantineCfg.DefaultScope)
		}
		for _, scope := range scopes {
			check, checkErr := r.quarantineStore.CheckTakeover(ctx, scope, recoveryKey, quarantine.PayloadDigest(d.Data()))
			if checkErr != nil {
				r.reportFailure(ctx, d, "check_takeover", checkErr)
				r.nakWithDelay(ctx, d, r.cfg.RetryDelay)
				return checkErr
			}
			if check.AlreadyTaken {
				r.termWithGrace(ctx, d)
				return nil
			}
		}
	}

	handler := route.binding.Handler
	if r.quarantineSet {
		baseHandler := handler
		scopeCopy := activeScope
		keyCopy := recoveryKey
		handler = func(txCtx context.Context, e *event.Envelope) error {
			if err := baseHandler(txCtx, e); err != nil {
				return err
			}
			// 业务正常重试成功时，在同事务中将 RETRY_PENDING 失败预算记录 CAS 置 RESOLVED。
			txDB, err := r.txMgr.TxDB(txCtx)
			if err != nil {
				return err
			}
			_, err = r.quarantineStore.ResolveRetryPendingInTx(txCtx, txDB, scopeCopy, keyCopy, r.now().UTC())
			return err
		}
	}

	procCtx, procCancel := context.WithTimeout(ctx, r.cfg.ProcessTimeout)
	res, err := route.processor.Process(procCtx, env, handler)
	procCancel()
	if err != nil {
		r.reportFailure(ctx, d, "process_tx", err)
		if errors.Is(err, inbox.ErrHandlerModeMismatch) {
			r.handlePoisonMessage(ctx, d, activeScope, env.EventID, env.Extensions, "HANDLER_MODE_MISMATCH", err)
			return err
		}
		r.handleBusinessFailure(ctx, d, activeScope, env.EventID, env.Extensions, "BUSINESS_FAILURE", err)
		return err
	}

	// 仅在业务变更与 Inbox DONE 同事务提交成功（或已确认 DONE 幂等去重）后发送传输 ACK。
	ackCtx, ackCancel := context.WithTimeout(context.WithoutCancel(ctx), r.cfg.GracePeriod)
	ackErr := d.Ack(ackCtx)
	ackCancel()
	if ackErr != nil {
		r.reportFailure(ctx, d, "ack", ackErr)
		return ackErr
	}

	if res.Duplicate {
		if r.hooks.OnDuplicate != nil {
			r.hooks.OnDuplicate(ctx, env, d)
		}
		return nil
	}
	if r.hooks.OnProcessed != nil {
		r.hooks.OnProcessed(ctx, env, d)
	}
	return nil
}

// ReplayQuarantined 作为 quarantine.Worker 的重驱执行器：
// 严格沿用原 consumer_scope、原 event_id 与同一校验/事务 Inbox 处理管线，绝不更换 event_id 绕过去重。
func (r *Runner) ReplayQuarantined(ctx context.Context, rec quarantine.Record) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := inbox.RequireNoTransaction(ctx, r.txMgr); err != nil {
		return err
	}
	parts, err := event.ParseSubject(rec.Subject)
	if err != nil {
		return err
	}
	env, err := event.UnmarshalEnvelope(rec.RawPayload)
	if err != nil {
		return err
	}
	if rec.EventID != nil && *rec.EventID != "" && env.EventID != *rec.EventID {
		return fmt.Errorf("%w: replay envelope event_id %q != quarantine event_id %q",
			event.ErrEnvelopeMismatch, env.EventID, *rec.EventID)
	}
	route, ok := r.routes[env.EventType]
	if !ok {
		return fmt.Errorf("%w: %q", ErrUnboundEvent, env.EventType)
	}
	targetScope := rec.TargetConsumerScope
	if targetScope == "" {
		targetScope = rec.ConsumerScope
	}
	if targetScope != rec.ConsumerScope {
		if rec.LastCommandID == nil || *rec.LastCommandID == "" ||
			(rec.ReasonCode != "UNBOUND_EVENT" && rec.ReasonCode != "DECODE_ERROR") {
			return fmt.Errorf("%w: scope mapping requires an audited intake redrive", ErrInvalidBinding)
		}
	}
	if route.binding.Subscription.ConsumerScope != targetScope {
		return fmt.Errorf("%w: replay consumer_scope %q != route scope %q",
			ErrInvalidBinding, targetScope, route.binding.Subscription.ConsumerScope)
	}
	if err := event.ValidateEnvelopeBinding(env, route.desc, rec.Subject); err != nil {
		return err
	}
	if parts.Env != route.binding.AllowedEnv {
		return fmt.Errorf("%w: subject env %q != allowed %q", ErrUntrustedOrigin, parts.Env, route.binding.AllowedEnv)
	}
	if _, trusted := route.allowedSources[parts.ProviderAppID]; !trusted {
		return fmt.Errorf("%w: provider_app_id %q not in allowed list", ErrUntrustedOrigin, parts.ProviderAppID)
	}

	procCtx, procCancel := context.WithTimeout(ctx, r.cfg.ProcessTimeout)
	defer procCancel()
	_, err = route.processor.Process(procCtx, env, route.binding.Handler)
	return err
}

func (r *Runner) defaultQuarantineScope() string {
	if r.quarantineSet {
		return r.quarantineCfg.DefaultScope
	}
	return ""
}

func (r *Runner) handlePoisonMessage(
	ctx context.Context,
	d Delivery,
	scope string,
	eventID string,
	headers map[string]string,
	reasonCode string,
	cause error,
) {
	if !r.quarantineSet {
		r.nakWithDelay(ctx, d, r.cfg.RetryDelay)
		return
	}
	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.cfg.GracePeriod)
	decision, err := r.quarantineStore.QuarantineImmediately(writeCtx, quarantine.FailureInput{
		ConsumerScope: scope,
		EventID:       eventID,
		OriginRef:     d.OriginRef(),
		Subject:       d.Subject(),
		RawPayload:    d.Data(),
		SafeHeaders:   headers,
		ReasonCode:    reasonCode,
		LastError:     cause.Error(),
	})
	cancel()
	if err != nil {
		// 铁律：隔离持久化失败绝不 Term/ACK！
		r.reportFailure(ctx, d, "quarantine_write", err)
		r.nakWithDelay(ctx, d, r.cfg.RetryDelay)
		return
	}
	if r.hooks.OnQuarantined != nil {
		r.hooks.OnQuarantined(ctx, d, decision, cause)
	}
	if decision.ShouldTermAck {
		r.termWithGrace(ctx, d)
		return
	}
	r.nakWithDelay(ctx, d, r.cfg.RetryDelay)
}

func (r *Runner) handleBusinessFailure(
	ctx context.Context,
	d Delivery,
	scope string,
	eventID string,
	headers map[string]string,
	reasonCode string,
	cause error,
) {
	if !r.quarantineSet || r.quarantineCfg.isTransient(cause) {
		// 暂态依赖/忙锁故障不扣业务失败预算，仅退避重投。
		r.nakWithDelay(ctx, d, r.cfg.RetryDelay)
		return
	}
	now := r.now().UTC()
	nextDelay := r.quarantineCfg.nextRetryDelay(int32(d.DeliveryCount()))
	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.cfg.GracePeriod)
	decision, err := r.quarantineStore.RecordBusinessFailure(
		writeCtx,
		quarantine.FailureInput{
			ConsumerScope: scope,
			EventID:       eventID,
			OriginRef:     d.OriginRef(),
			Subject:       d.Subject(),
			RawPayload:    d.Data(),
			SafeHeaders:   headers,
			ReasonCode:    reasonCode,
			LastError:     cause.Error(),
		},
		r.quarantineCfg.MaxBusinessFailures,
		now.Add(nextDelay),
	)
	cancel()
	if err != nil {
		// 数据库不可用或摘要冲突：严禁 Term/ACK，退避重投。
		r.reportFailure(ctx, d, "quarantine_budget", err)
		r.nakWithDelay(ctx, d, r.cfg.RetryDelay)
		return
	}
	if decision.ShouldTermAck {
		if r.hooks.OnQuarantined != nil {
			r.hooks.OnQuarantined(ctx, d, decision, cause)
		}
		r.termWithGrace(ctx, d)
		return
	}
	r.nakWithDelay(ctx, d, r.quarantineCfg.nextRetryDelay(decision.FailureCount))
}

func (r *Runner) nakWithDelay(ctx context.Context, d Delivery, delay time.Duration) {
	nakCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.cfg.GracePeriod)
	defer cancel()
	if err := d.NakWithDelay(nakCtx, delay); err != nil && !errors.Is(err, context.Canceled) {
		r.reportFailure(ctx, d, "nak", err)
	}
}

func (r *Runner) termWithGrace(ctx context.Context, d Delivery) {
	termCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.cfg.GracePeriod)
	defer cancel()
	if err := d.Term(termCtx); err != nil && !errors.Is(err, context.Canceled) {
		r.reportFailure(ctx, d, "term", err)
	}
}

func (r *Runner) reportFailure(ctx context.Context, d Delivery, stage string, err error) {
	if r.hooks.OnFailure != nil {
		r.hooks.OnFailure(ctx, d, stage, err)
	}
}
