package quarantine

import (
	"context"
	"fmt"
	"time"
)

const (
	// defaultWorkerBatchSize 限制每轮领取的重驱记录数。
	defaultWorkerBatchSize = 16
	// defaultWorkerPollInterval 为等待下一轮重驱任务的默认间隔。
	defaultWorkerPollInterval = 2 * time.Second
	// defaultWorkerLeaseDuration 规定每次领取或续租持有记录的时长。
	defaultWorkerLeaseDuration = 30 * time.Second
	// defaultWorkerReplayTimeout 限制单条隔离消息重新执行的时间。
	defaultWorkerReplayTimeout = 15 * time.Second
	// defaultWorkerGracePeriod 为任务停机或超时后的重驱结果写回预留时间。
	defaultWorkerGracePeriod = 10 * time.Second
)

// Replayer 将获准重驱的原始消息交给原订阅或经审计指定的目标订阅。
type Replayer func(ctx context.Context, rec Record) error

// WorkerConfig 配置受控隔离恢复 Worker 的批大小、限速、轮询周期与租约参数。
type WorkerConfig struct {
	// BatchSize 限制一次领取的重驱记录数。
	BatchSize int
	// PollInterval 是轮询待重驱记录的间隔。
	PollInterval time.Duration
	// LeaseDuration 是领取后独占记录的时长。
	LeaseDuration time.Duration
	// ReplayTimeout 是单条重驱的超时上限，须短于租约。
	ReplayTimeout time.Duration
	// MinInterval 控制同一批次内两次重驱的最小间隔，零表示不额外等待。
	MinInterval time.Duration
	// GracePeriod 是停止或超时后仍允许写回结果的时间。
	GracePeriod time.Duration
}

// DefaultWorkerConfig 返回默认隔离恢复 Worker 配置。
func DefaultWorkerConfig() WorkerConfig {
	return WorkerConfig{
		BatchSize:     defaultWorkerBatchSize,
		PollInterval:  defaultWorkerPollInterval,
		LeaseDuration: defaultWorkerLeaseDuration,
		ReplayTimeout: defaultWorkerReplayTimeout,
		MinInterval:   0,
		GracePeriod:   defaultWorkerGracePeriod,
	}
}

func (c WorkerConfig) withDefaults() WorkerConfig {
	if c.BatchSize == 0 {
		c.BatchSize = defaultWorkerBatchSize
	}
	if c.PollInterval == 0 {
		c.PollInterval = defaultWorkerPollInterval
	}
	if c.LeaseDuration == 0 {
		c.LeaseDuration = defaultWorkerLeaseDuration
	}
	if c.ReplayTimeout == 0 {
		c.ReplayTimeout = defaultWorkerReplayTimeout
	}
	if c.GracePeriod == 0 {
		c.GracePeriod = defaultWorkerGracePeriod
	}
	return c
}

// Validate 校验 Worker 配置及租约/超时不变量。
func (c WorkerConfig) Validate() error {
	if c.BatchSize <= 0 {
		return fmt.Errorf("%w: batch_size must be > 0", ErrInvalidConfig)
	}
	if c.PollInterval <= 0 {
		return fmt.Errorf("%w: poll_interval must be > 0", ErrInvalidConfig)
	}
	if c.LeaseDuration <= 0 {
		return fmt.Errorf("%w: lease_duration must be > 0", ErrInvalidConfig)
	}
	if c.ReplayTimeout <= 0 {
		return fmt.Errorf("%w: replay_timeout must be > 0", ErrInvalidConfig)
	}
	if c.ReplayTimeout >= c.LeaseDuration {
		return fmt.Errorf("%w: replay_timeout (%s) must be strictly less than lease_duration (%s)",
			ErrInvalidConfig, c.ReplayTimeout, c.LeaseDuration)
	}
	if c.MinInterval < 0 {
		return fmt.Errorf("%w: min_interval cannot be negative", ErrInvalidConfig)
	}
	if c.GracePeriod <= 0 {
		return fmt.Errorf("%w: grace_period must be > 0", ErrInvalidConfig)
	}
	return nil
}

// WorkerHooks 提供隔离恢复 Worker 的观测回调。
type WorkerHooks struct {
	// OnResolved 在重驱成功且记录已标记为已解决后调用。
	OnResolved func(ctx context.Context, rec Record)
	// OnFailed 在重驱失败且记录已重新隔离后调用。
	OnFailed func(ctx context.Context, rec Record, err error)
	// OnFenceLost 报告续租或写回时令牌失效的阶段。
	OnFenceLost func(ctx context.Context, rec Record, phase string)
	// OnError 报告领取、续租和结果写回时的存储错误。
	OnError func(ctx context.Context, stage string, err error)
}

// WorkerOption 配置隔离恢复 Worker 的可选组件。
type WorkerOption func(*Worker)

// WithWorkerHooks 注入观测回调。
func WithWorkerHooks(hooks WorkerHooks) WorkerOption {
	return func(w *Worker) {
		w.hooks = hooks
	}
}

// WithWorkerClock 注入自定义时钟，便于确定性测试。
func WithWorkerClock(now func() time.Time) WorkerOption {
	return func(w *Worker) {
		if now != nil {
			w.now = now
		}
	}
}

// Worker 是只续跑已批准 RETRYING 隔离任务的 CAS 恢复器。
// RETRY_PENDING 等待消息系统重投，QUARANTINED 等待人工处置。
type Worker struct {
	// store 提供重驱任务的领取、续租与结果写回。
	store RecoveryStore
	// replayer 用原始消息执行获准的重驱命令。
	replayer Replayer
	// cfg 保存生效的重驱时限和轮询参数。
	cfg WorkerConfig
	// hooks 接收重驱结果和运行错误。
	hooks WorkerHooks
	// now 用于判断剩余租期和记录完成时间。
	now func() time.Time
}

// NewWorker 创建受控隔离恢复 Worker。构造不访问数据库，也不执行 AutoMigrate。
func NewWorker(store RecoveryStore, replayer Replayer, cfg WorkerConfig, opts ...WorkerOption) (*Worker, error) {
	if store == nil {
		return nil, ErrNilStore
	}
	if replayer == nil {
		return nil, ErrNilReplayer
	}
	cfg = cfg.withDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	w := &Worker{
		store:    store,
		replayer: replayer,
		cfg:      cfg,
		now:      time.Now,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(w)
		}
	}
	return w, nil
}

// Run 启动周期扫描并续跑已批准的 RETRYING 任务，直到 ctx 取消。
func (w *Worker) Run(ctx context.Context) error {
	ticker := time.NewTicker(w.cfg.PollInterval)
	defer ticker.Stop()

	if _, err := w.ProcessOnce(ctx); err != nil && ctx.Err() == nil {
		w.reportError(ctx, "process_once", err)
	}

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if _, err := w.ProcessOnce(ctx); err != nil && ctx.Err() == nil {
				w.reportError(ctx, "process_once", err)
			}
		}
	}
}

// ProcessOnce 同步领取一批已批准的 RETRYING 任务并逐条重放（支持可选限速与 CAS Fencing）。
func (w *Worker) ProcessOnce(ctx context.Context) (int, error) {
	if ctx.Err() != nil {
		return 0, ctx.Err()
	}

	batch, err := w.store.ClaimRetryingBatch(ctx, w.cfg.BatchSize, w.cfg.LeaseDuration)
	if err != nil {
		return 0, err
	}
	for idx, rec := range batch {
		if ctx.Err() != nil {
			break
		}
		if idx > 0 && w.cfg.MinInterval > 0 {
			timer := time.NewTimer(w.cfg.MinInterval)
			select {
			case <-ctx.Done():
				timer.Stop()
				return len(batch), nil
			case <-timer.C:
			}
		}
		w.processRecord(ctx, rec)
	}
	return len(batch), nil
}

func (w *Worker) processRecord(ctx context.Context, rec Record) {
	if rec.LockedUntil != nil && rec.LockedUntil.Sub(w.now().UTC()) <= w.cfg.ReplayTimeout {
		owned, err := w.store.RenewRetryingLease(ctx, rec.Id, rec.ClaimToken, w.cfg.LeaseDuration)
		if err != nil {
			w.reportError(ctx, "renew_lease", err)
			return
		}
		if !owned {
			w.reportFenceLost(ctx, rec, "renew_lease")
			return
		}
	}

	replayCtx, replayCancel := context.WithTimeout(ctx, w.cfg.ReplayTimeout)
	replayErr := w.replayer(replayCtx, rec)
	replayCancel()

	writeCtx, writeCancel := context.WithTimeout(context.WithoutCancel(ctx), w.cfg.GracePeriod)
	defer writeCancel()

	if replayErr == nil {
		owned, err := w.store.MarkRedriveSucceeded(writeCtx, rec.Id, rec.ClaimToken, rec.LastCommandId, w.now().UTC())
		if err != nil {
			w.reportError(writeCtx, "mark_succeeded", err)
			return
		}
		if !owned {
			w.reportFenceLost(writeCtx, rec, "mark_succeeded")
			return
		}
		if w.hooks.OnResolved != nil {
			w.hooks.OnResolved(writeCtx, rec)
		}
		return
	}

	owned, err := w.store.MarkRedriveFailed(writeCtx, rec.Id, rec.ClaimToken, rec.LastCommandId, replayErr.Error())
	if err != nil {
		w.reportError(writeCtx, "mark_failed", err)
		return
	}
	if !owned {
		w.reportFenceLost(writeCtx, rec, "mark_failed")
		return
	}
	if w.hooks.OnFailed != nil {
		w.hooks.OnFailed(writeCtx, rec, replayErr)
	}
}

func (w *Worker) reportFenceLost(ctx context.Context, rec Record, phase string) {
	if w.hooks.OnFenceLost != nil {
		w.hooks.OnFenceLost(ctx, rec, phase)
	}
}

func (w *Worker) reportError(ctx context.Context, stage string, err error) {
	if w.hooks.OnError != nil {
		w.hooks.OnError(ctx, stage, err)
	}
}
