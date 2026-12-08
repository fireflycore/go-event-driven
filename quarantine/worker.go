package quarantine

import (
	"context"
	"fmt"
	"time"
)

const (
	defaultWorkerBatchSize     = 16
	defaultWorkerPollInterval  = 2 * time.Second
	defaultWorkerLeaseDuration = 30 * time.Second
	defaultWorkerReplayTimeout = 15 * time.Second
	defaultWorkerGracePeriod   = 10 * time.Second
)

// Replayer 通过原 consumer_scope、原 event_id 与同一消费管线重放已批准的隔离记录。
// 绝不允许替换 event_id 绕过去重，也不允许绕过原消费语义与状态机约束。
type Replayer func(ctx context.Context, rec Record) error

// WorkerConfig 配置受控隔离恢复 Worker 的批大小、限速、轮询周期与租约参数。
type WorkerConfig struct {
	BatchSize     int
	PollInterval  time.Duration
	LeaseDuration time.Duration
	ReplayTimeout time.Duration
	MinInterval   time.Duration
	GracePeriod   time.Duration
}

// DefaultWorkerConfig 返回 M1 默认隔离恢复 Worker 配置。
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
	OnResolved  func(ctx context.Context, rec Record)
	OnFailed    func(ctx context.Context, rec Record, err error)
	OnFenceLost func(ctx context.Context, rec Record, phase string)
	OnError     func(ctx context.Context, stage string, err error)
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
// 它绝不执行 RETRY_PENDING（由 Broker 重投驱动），也绝不循环重放未审批的 QUARANTINED 记录。
type Worker struct {
	store    RecoveryStore
	replayer Replayer
	cfg      WorkerConfig
	hooks    WorkerHooks
	now      func() time.Time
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
		now: func() time.Time {
			return time.Now().UTC()
		},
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
	if ctx == nil {
		ctx = context.Background()
	}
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
	if ctx == nil {
		ctx = context.Background()
	}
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
		owned, err := w.store.RenewRetryingLease(ctx, rec.ID, rec.ClaimToken, w.cfg.LeaseDuration)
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
		owned, err := w.store.MarkRedriveSucceeded(writeCtx, rec.ID, rec.ClaimToken, rec.LastCommandID, w.now().UTC())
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

	owned, err := w.store.MarkRedriveFailed(writeCtx, rec.ID, rec.ClaimToken, rec.LastCommandID, replayErr.Error())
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
