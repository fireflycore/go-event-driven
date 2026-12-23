package relay

import (
	"bytes"
	"context"
	"fmt"
	"time"

	"github.com/fireflycore/go-event-driven/outbox"
)

const (
	// defaultBatchSize 限制每轮领取的待发事件数。
	defaultBatchSize = 64
	// defaultPollInterval 为未收到提交唤醒时的轮询间隔。
	defaultPollInterval = 500 * time.Millisecond
	// defaultLeaseDuration 为中继领取一条待发记录后持有的租约时长。
	defaultLeaseDuration = 30 * time.Second
	// defaultPublishTimeout 限制单次发送等待发布确认的时间。
	defaultPublishTimeout = 10 * time.Second
	// defaultMaxRetries 为投递转入 DEAD 的累计失败次数。
	defaultMaxRetries = int32(10)
	// defaultCleanupBatchSize 限制单次清理已发送记录的数量。
	defaultCleanupBatchSize = 500
	// defaultGracePeriod 为发送后的状态写回预留时间。
	defaultGracePeriod = 10 * time.Second
)

// Config 配置 Polling Relay Worker 的批大小、轮询周期、租约、重试预算、安全清理与优雅退出时限。
type Config struct {
	// BatchSize 限制一次领取的事件数。
	BatchSize int
	// PollInterval 是无提交唤醒时的轮询间隔。
	PollInterval time.Duration
	// LeaseDuration 是每次领取或续租获得的独占时长。
	LeaseDuration time.Duration
	// PublishTimeout 是单次发布等待确认的上限，须短于租约。
	PublishTimeout time.Duration
	// MaxRetries 是转入 DEAD 前允许的累计失败次数。
	MaxRetries int32
	// CleanupInterval 为定时清理间隔，零表示关闭自动清理。
	CleanupInterval time.Duration
	// SentRetention 是已发送事件自确认起保留的时长。
	SentRetention time.Duration
	// CleanupBatchSize 限制单次清理的记录数。
	CleanupBatchSize int
	// GracePeriod 是发送后写回投递结果的时间上限。
	GracePeriod time.Duration
}

// DefaultConfig 返回默认 Relay 配置（开启自动清理须同时设置 CleanupInterval 和 SentRetention）。
func DefaultConfig() Config {
	return Config{
		BatchSize:        defaultBatchSize,
		PollInterval:     defaultPollInterval,
		LeaseDuration:    defaultLeaseDuration,
		PublishTimeout:   defaultPublishTimeout,
		MaxRetries:       defaultMaxRetries,
		CleanupInterval:  0,
		SentRetention:    0,
		CleanupBatchSize: defaultCleanupBatchSize,
		GracePeriod:      defaultGracePeriod,
	}
}

func (c Config) withDefaults() Config {
	if c.BatchSize == 0 {
		c.BatchSize = defaultBatchSize
	}
	if c.PollInterval == 0 {
		c.PollInterval = defaultPollInterval
	}
	if c.LeaseDuration == 0 {
		c.LeaseDuration = defaultLeaseDuration
	}
	if c.PublishTimeout == 0 {
		c.PublishTimeout = defaultPublishTimeout
	}
	if c.MaxRetries == 0 {
		c.MaxRetries = defaultMaxRetries
	}
	if c.CleanupBatchSize == 0 {
		c.CleanupBatchSize = defaultCleanupBatchSize
	}
	if c.GracePeriod == 0 {
		c.GracePeriod = defaultGracePeriod
	}
	return c
}

// Validate 校验 Relay 配置合法性与租约/发布超时不变量。
func (c Config) Validate() error {
	if c.BatchSize <= 0 {
		return fmt.Errorf("%w: batch_size must be > 0", ErrInvalidConfig)
	}
	if c.PollInterval <= 0 {
		return fmt.Errorf("%w: poll_interval must be > 0", ErrInvalidConfig)
	}
	if c.LeaseDuration <= 0 {
		return fmt.Errorf("%w: lease_duration must be > 0", ErrInvalidConfig)
	}
	if c.PublishTimeout <= 0 {
		return fmt.Errorf("%w: publish_timeout must be > 0", ErrInvalidConfig)
	}
	if c.PublishTimeout >= c.LeaseDuration {
		return fmt.Errorf("%w: publish_timeout (%s) must be strictly less than lease_duration (%s)",
			ErrInvalidConfig, c.PublishTimeout, c.LeaseDuration)
	}
	if c.MaxRetries <= 0 {
		return fmt.Errorf("%w: max_retries must be > 0", ErrInvalidConfig)
	}
	if c.CleanupInterval < 0 || c.SentRetention < 0 {
		return fmt.Errorf("%w: cleanup_interval and sent_retention cannot be negative", ErrInvalidConfig)
	}
	if c.CleanupInterval > 0 && c.SentRetention <= 0 {
		return fmt.Errorf("%w: sent_retention must be > 0 when cleanup_interval is enabled", ErrInvalidConfig)
	}
	if c.CleanupBatchSize <= 0 {
		return fmt.Errorf("%w: cleanup_batch_size must be > 0", ErrInvalidConfig)
	}
	if c.GracePeriod <= 0 {
		return fmt.Errorf("%w: grace_period must be > 0", ErrInvalidConfig)
	}
	return nil
}

// Hooks 提供非侵入式的观测与指标回调入口（不绑定特定日志或指标后端）。
type Hooks struct {
	// OnPublished 在收到发布确认且状态已写为 SENT 后调用。
	OnPublished func(ctx context.Context, rec outbox.ClaimedRecord)
	// OnRetry 报告已安排的下次投递时间和本次失败原因。
	OnRetry func(ctx context.Context, rec outbox.ClaimedRecord, nextRetryAt time.Time, err error)
	// OnDead 在累计失败达到上限并转入 DEAD 后调用。
	OnDead func(ctx context.Context, rec outbox.ClaimedRecord, err error)
	// OnFenceLost 报告当前令牌失效的处理阶段。
	OnFenceLost func(ctx context.Context, rec outbox.ClaimedRecord, phase string)
	// OnError 报告领取、续租、状态写回或清理错误。
	OnError func(ctx context.Context, stage string, err error)
	// OnPurged 在实际删除过期记录后报告删除数量。
	OnPurged func(ctx context.Context, deleted int64)
}

// WorkerOption 配置 Relay Worker 的可选组件。
type WorkerOption func(*Worker)

// WithWakeup 接入事务提交后的非阻塞可合并唤醒通道（例如 wakeupSignal.C()）。
func WithWakeup(ch <-chan struct{}) WorkerOption {
	return func(w *Worker) {
		w.wakeupCh = ch
	}
}

// WithBackoff 注入自定义退避策略。
func WithBackoff(b Backoff) WorkerOption {
	return func(w *Worker) {
		if b != nil {
			w.backoff = b
		}
	}
}

// WithHooks 注入观测与指标回调。
func WithHooks(h Hooks) WorkerOption {
	return func(w *Worker) {
		w.hooks = h
	}
}

// WithClock 注入自定义时钟，便于确定性测试。
func WithClock(now func() time.Time) WorkerOption {
	return func(w *Worker) {
		if now != nil {
			w.now = now
		}
	}
}

// Worker 实现基于 Polling + AfterCommit 唤醒 + CAS Fencing 的 Outbox 投递器。
type Worker struct {
	// queue 提供事件领取、续租、状态更新和清理。
	queue outbox.RelayQueue
	// publisher 等待消息系统确认事件已持久化。
	publisher Publisher
	// cfg 保存生效的发布、重试和清理参数。
	cfg Config
	// wakeupCh 接收业务事务提交后的唤醒信号，未配置时依赖轮询。
	wakeupCh <-chan struct{}
	// backoff 按累计投递失败次数计算下次重试间隔。
	backoff Backoff
	// hooks 接收发布结果和运行错误。
	hooks Hooks
	// now 用于计算租期、下次重试时间和清理截止时间。
	now func() time.Time
}

// NewWorker 创建 Relay Worker。构造过程不访问数据库或 Broker，也不执行 AutoMigrate。
func NewWorker(queue outbox.RelayQueue, publisher Publisher, cfg Config, opts ...WorkerOption) (*Worker, error) {
	if queue == nil {
		return nil, ErrNilQueue
	}
	if publisher == nil {
		return nil, ErrNilPublisher
	}
	cfg = cfg.withDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	w := &Worker{
		queue:     queue,
		publisher: publisher,
		cfg:       cfg,
		backoff:   DefaultBackoff(),
		now:       time.Now,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(w)
		}
	}
	return w, nil
}

// Run 启动双触发（AfterCommit 唤醒 + 定时轮询）Relay 主循环，直到 ctx 取消。
// 退出时停止领取新批次，并在 GracePeriod 内完成当前已发出记录的状态回写。
func (w *Worker) Run(ctx context.Context) error {
	pollTicker := time.NewTicker(w.cfg.PollInterval)
	defer pollTicker.Stop()

	var cleanupCh <-chan time.Time
	if w.cfg.CleanupInterval > 0 {
		cleanupTicker := time.NewTicker(w.cfg.CleanupInterval)
		defer cleanupTicker.Stop()
		cleanupCh = cleanupTicker.C
	}

	// 启动后立即尝试排空存量待发记录。
	w.drain(ctx)

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-w.wakeupCh:
			w.drain(ctx)
		case <-pollTicker.C:
			w.drain(ctx)
		case <-cleanupCh:
			if _, err := w.PurgeOnce(ctx); err != nil && ctx.Err() == nil {
				w.reportError(ctx, "purge", err)
			}
		}
	}
}

// drain 连续排空待投递批次，直到返回不足一整批或上下文取消。
func (w *Worker) drain(ctx context.Context) {
	for ctx.Err() == nil {
		processed, err := w.ProcessOnce(ctx)
		if err != nil {
			if ctx.Err() == nil {
				w.reportError(ctx, "process_once", err)
			}
			return
		}
		if processed < w.cfg.BatchSize {
			return
		}
	}
}

// ProcessOnce 同步执行单轮短事务抢占、事务外发布及 CAS 状态回写，返回本轮抢占记录数。
func (w *Worker) ProcessOnce(ctx context.Context) (int, error) {
	if ctx.Err() != nil {
		return 0, ctx.Err()
	}

	batch, err := w.queue.ClaimBatch(ctx, w.cfg.BatchSize, w.cfg.LeaseDuration)
	if err != nil {
		return 0, err
	}
	if len(batch) == 0 {
		return 0, nil
	}

	for _, rec := range batch {
		if ctx.Err() != nil {
			// 优雅退出：已取消时不再发起新的网络发布，尚未处理的记录等待租约到期由其他实例接管。
			break
		}
		w.processRecord(ctx, rec)
	}
	return len(batch), nil
}

// PurgeOnce 显式执行一次已发送历史记录的安全清理（仅清理超 SentRetention 且 status='SENT' 记录）。
func (w *Worker) PurgeOnce(ctx context.Context) (int64, error) {
	if w.cfg.SentRetention <= 0 {
		return 0, nil
	}
	cutoff := w.now().UTC().Add(-w.cfg.SentRetention)
	deleted, err := w.queue.PurgeSentBefore(ctx, cutoff, w.cfg.CleanupBatchSize)
	if err != nil {
		return 0, err
	}
	if deleted > 0 && w.hooks.OnPurged != nil {
		w.hooks.OnPurged(ctx, deleted)
	}
	return deleted, nil
}

func (w *Worker) processRecord(ctx context.Context, rec outbox.ClaimedRecord) {
	// 队尾记录临近租约到期时先以 claim_token CAS 续租；失去所有权则立刻停止推进。
	remaining := rec.LockedUntil.Sub(w.now().UTC())
	if remaining <= w.cfg.PublishTimeout {
		owned, err := w.queue.RenewLease(ctx, rec.Id, rec.ClaimToken, w.cfg.LeaseDuration)
		if err != nil {
			w.reportError(ctx, "renew_lease", err)
			return
		}
		if !owned {
			w.reportFenceLost(ctx, rec, "renew_lease")
			return
		}
		rec.LockedUntil = w.now().UTC().Add(w.cfg.LeaseDuration)
	}

	pubCtx, pubCancel := context.WithTimeout(ctx, w.cfg.PublishTimeout)
	pubErr := w.publisher.Publish(pubCtx, Message{
		EventId:       rec.Id,
		Subject:       rec.Subject,
		EventType:     rec.EventType,
		EnvelopeBytes: bytes.Clone(rec.EnvelopeBytes),
	})
	pubCancel()

	// 状态回写使用去除取消信号的 GracePeriod 上下文，确保已获得 PubAck 的记录不会在退出瞬间漏标 SENT。
	writeCtx, writeCancel := context.WithTimeout(context.WithoutCancel(ctx), w.cfg.GracePeriod)
	defer writeCancel()

	if pubErr == nil {
		owned, err := w.queue.MarkSent(writeCtx, rec.Id, rec.ClaimToken, w.now().UTC())
		if err != nil {
			w.reportError(writeCtx, "mark_sent", err)
			return
		}
		if !owned {
			w.reportFenceLost(writeCtx, rec, "mark_sent")
			return
		}
		if w.hooks.OnPublished != nil {
			w.hooks.OnPublished(writeCtx, rec)
		}
		return
	}

	nextAttempt := rec.RetryCount + 1
	nextRetryAt := w.now().UTC().Add(w.backoff.NextDelay(nextAttempt))
	finalStatus, owned, err := w.queue.MarkRetryOrDead(
		writeCtx,
		rec.Id,
		rec.ClaimToken,
		nextRetryAt,
		w.cfg.MaxRetries,
		pubErr.Error(),
	)
	if err != nil {
		w.reportError(writeCtx, "mark_retry_or_dead", err)
		return
	}
	if !owned {
		w.reportFenceLost(writeCtx, rec, "mark_retry_or_dead")
		return
	}

	if finalStatus == outbox.StatusDead {
		if w.hooks.OnDead != nil {
			w.hooks.OnDead(writeCtx, rec, pubErr)
		}
		return
	}
	if w.hooks.OnRetry != nil {
		w.hooks.OnRetry(writeCtx, rec, nextRetryAt, pubErr)
	}
}

func (w *Worker) reportFenceLost(ctx context.Context, rec outbox.ClaimedRecord, phase string) {
	if w.hooks.OnFenceLost != nil {
		w.hooks.OnFenceLost(ctx, rec, phase)
	}
}

func (w *Worker) reportError(ctx context.Context, stage string, err error) {
	if w.hooks.OnError != nil {
		w.hooks.OnError(ctx, stage, err)
	}
}
