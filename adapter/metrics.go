package adapter

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/fireflycore/go-event-driven/inbox"
	"github.com/fireflycore/go-event-driven/natsjs"
	"github.com/fireflycore/go-event-driven/outbox"
	"github.com/fireflycore/go-event-driven/quarantine"
	"github.com/fireflycore/go-micro/logger"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"
)

const (
	defaultMetricsCollectInterval = 10 * time.Second
	defaultMetricsCollectTimeout  = 5 * time.Second
)

// OutboxStatusCounter 抽象只读 Outbox 状态统计能力（*outbox.PGQueue 直接实现）。
type OutboxStatusCounter interface {
	CountByStatus(ctx context.Context) (map[outbox.Status]int64, error)
}

// InboxStatusCounter 抽象只读 Inbox 状态统计能力。
type InboxStatusCounter interface {
	CountByStatus(ctx context.Context) (map[inbox.Status]int64, error)
}

// QuarantineOpenCounter 抽象只读未解决隔离记录统计能力（*quarantine.PGStore 直接实现）。
type QuarantineOpenCounter interface {
	CountOpen(ctx context.Context) (int64, error)
}

// ConsumerStatsInspector 抽象只读 NATS JetStream Consumer 滞后统计能力（*natsjs.PullConsumer 直接实现）。
type ConsumerStatsInspector interface {
	InspectStats(ctx context.Context) (natsjs.ConsumerStats, error)
}

var (
	_ OutboxStatusCounter    = (*outbox.PGQueue)(nil)
	_ QuarantineOpenCounter  = (*quarantine.PGStore)(nil)
	_ ConsumerStatsInspector = (*natsjs.PullConsumer)(nil)
)

type pgInboxStatusCounter struct {
	db *sql.DB
}

// NewPGInboxStatusCounter 构造基于 *sql.DB 的只读 sys_inbox 状态统计器。
func NewPGInboxStatusCounter(db *sql.DB) (InboxStatusCounter, error) {
	if db == nil {
		return nil, inbox.ErrNilSQLDB
	}
	return &pgInboxStatusCounter{
		db: db,
	}, nil
}

func (c *pgInboxStatusCounter) CountByStatus(ctx context.Context) (map[inbox.Status]int64, error) {
	return inbox.CountByStatus(ctx, c.db)
}

// MetricsSnapshot 表示最近一次后台采样得到的 M1 核心指标快照。
type MetricsSnapshot struct {
	CollectedAt   time.Time                       `json:"collected_at"`
	OutboxPending int64                           `json:"outbox_pending_count"`
	OutboxSending int64                           `json:"outbox_sending_count"`
	OutboxDead    int64                           `json:"outbox_dead_count"`
	InboxUnknown  int64                           `json:"inbox_unknown_count"`
	Quarantine    int64                           `json:"quarantine_open_count"`
	Consumers     map[string]natsjs.ConsumerStats `json:"consumers,omitempty"`
}

// MetricsConfig 配置 OTel M1 核心指标注册与周期采样参数。
type MetricsConfig struct {
	Meter           metric.Meter
	CollectInterval time.Duration
	CollectTimeout  time.Duration
	Logger          *logger.ServerLogger
	OutboxCounter   OutboxStatusCounter
	InboxCounter    InboxStatusCounter
	Quarantine      QuarantineOpenCounter
	Consumers       map[string]ConsumerStatsInspector
}

func (c MetricsConfig) withDefaults() MetricsConfig {
	if c.CollectInterval == 0 {
		c.CollectInterval = defaultMetricsCollectInterval
	}
	if c.CollectTimeout == 0 {
		c.CollectTimeout = defaultMetricsCollectTimeout
	}
	return c
}

// Validate 校验指标配置。
func (c MetricsConfig) Validate() error {
	if c.CollectInterval <= 0 {
		return fmt.Errorf("%w: collect_interval must be > 0", ErrInvalidConfig)
	}
	if c.CollectTimeout <= 0 {
		return fmt.Errorf("%w: collect_timeout must be > 0", ErrInvalidConfig)
	}
	return nil
}

// Metrics 注册并维护 M1 规定的 6 项核心观测指标（含 Stream 留存余量）与运行期事件计数器。
// 通过独立周期采样更新内存快照，供 OTel ObservableGauge / Prometheus /metrics 非阻塞拉取。
type Metrics struct {
	cfg MetricsConfig

	mu       sync.RWMutex
	snapshot MetricsSnapshot

	reg metric.Registration

	relayPublishedCounter      metric.Int64Counter
	relayRetryCounter          metric.Int64Counter
	relayDeadCounter           metric.Int64Counter
	relayFenceLostCounter      metric.Int64Counter
	consumerProcessedCounter   metric.Int64Counter
	consumerDuplicateCounter   metric.Int64Counter
	consumerQuarantinedCounter metric.Int64Counter
	consumerFailureCounter     metric.Int64Counter
	consumerPanicCounter       metric.Int64Counter
	quarantineResolvedCounter  metric.Int64Counter
	quarantineRedriveFailed    metric.Int64Counter
}

var _ Runnable = (*Metrics)(nil)

// NewMetrics 在给定 OTel Meter（为空时取全局 MeterProvider）上注册 M1 核心指标。
// 构造不访问数据库或 NATS；采样在 CollectOnce 或 Run 托管循环中执行。
func NewMetrics(cfg MetricsConfig) (*Metrics, error) {
	cfg = cfg.withDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	meter := cfg.Meter
	if meter == nil {
		meter = otel.Meter(TracerName)
	}

	consumersCopy := make(map[string]ConsumerStatsInspector, len(cfg.Consumers))
	for k, v := range cfg.Consumers {
		if k == "" || v == nil {
			return nil, fmt.Errorf("%w: consumer metrics inspector name and instance must be non-empty", ErrInvalidConfig)
		}
		consumersCopy[k] = v
	}
	cfg.Consumers = consumersCopy
	cfg.Meter = meter

	m := &Metrics{
		cfg: cfg,
		snapshot: MetricsSnapshot{
			Consumers: make(map[string]natsjs.ConsumerStats, len(consumersCopy)),
		},
	}

	outboxPendingGauge, err := meter.Int64ObservableGauge(
		"outbox_pending_count",
		metric.WithDescription("Number of outbox records awaiting delivery (PENDING + SENDING)"),
	)
	if err != nil {
		return nil, fmt.Errorf("adapter: register outbox_pending_count: %w", err)
	}
	outboxDeadGauge, err := meter.Int64ObservableGauge(
		"outbox_dead_count",
		metric.WithDescription("Number of outbox records isolated in DEAD status"),
	)
	if err != nil {
		return nil, fmt.Errorf("adapter: register outbox_dead_count: %w", err)
	}
	consumerLagGauge, err := meter.Int64ObservableGauge(
		"consumer_lag",
		metric.WithDescription("Total pending and unacknowledged messages for the JetStream consumer"),
	)
	if err != nil {
		return nil, fmt.Errorf("adapter: register consumer_lag: %w", err)
	}
	consumerOldestUnackedGauge, err := meter.Float64ObservableGauge(
		"consumer_oldest_unacked_age",
		metric.WithUnit("s"),
		metric.WithDescription("Age in seconds of the oldest unacknowledged message for the consumer"),
	)
	if err != nil {
		return nil, fmt.Errorf("adapter: register consumer_oldest_unacked_age: %w", err)
	}
	consumerHeadroomGauge, err := meter.Float64ObservableGauge(
		"consumer_retention_headroom",
		metric.WithUnit("s"),
		metric.WithDescription("Remaining seconds before the oldest unacknowledged message hits stream MaxAge"),
	)
	if err != nil {
		return nil, fmt.Errorf("adapter: register consumer_retention_headroom: %w", err)
	}
	inboxUnknownGauge, err := meter.Int64ObservableGauge(
		"inbox_unknown_count",
		metric.WithDescription("Number of sys_inbox records in UNKNOWN status awaiting recovery"),
	)
	if err != nil {
		return nil, fmt.Errorf("adapter: register inbox_unknown_count: %w", err)
	}
	quarantineOpenGauge, err := meter.Int64ObservableGauge(
		"quarantine_open_count",
		metric.WithDescription("Number of open sys_event_quarantine records (RETRY_PENDING + QUARANTINED + RETRYING)"),
	)
	if err != nil {
		return nil, fmt.Errorf("adapter: register quarantine_open_count: %w", err)
	}

	reg, err := meter.RegisterCallback(
		func(_ context.Context, o metric.Observer) error {
			snap := m.Snapshot()
			o.ObserveInt64(outboxPendingGauge, snap.OutboxPending+snap.OutboxSending)
			o.ObserveInt64(outboxDeadGauge, snap.OutboxDead)
			o.ObserveInt64(inboxUnknownGauge, snap.InboxUnknown)
			o.ObserveInt64(quarantineOpenGauge, snap.Quarantine)
			for name, st := range snap.Consumers {
				attrs := metric.WithAttributes(
					attribute.String("consumer", name),
					attribute.String("stream", st.StreamName),
					attribute.String("durable", st.ConsumerName),
				)
				o.ObserveInt64(consumerLagGauge, int64(st.Lag), attrs)
				o.ObserveFloat64(consumerOldestUnackedGauge, st.OldestUnackedAge.Seconds(), attrs)
				if st.StreamMaxAge > 0 {
					o.ObserveFloat64(consumerHeadroomGauge, st.RetentionHeadroom.Seconds(), attrs)
				}
			}
			return nil
		},
		outboxPendingGauge,
		outboxDeadGauge,
		consumerLagGauge,
		consumerOldestUnackedGauge,
		consumerHeadroomGauge,
		inboxUnknownGauge,
		quarantineOpenGauge,
	)
	if err != nil {
		return nil, fmt.Errorf("adapter: register observable gauge callback: %w", err)
	}
	m.reg = reg

	if err := m.registerCounters(meter); err != nil {
		_ = m.reg.Unregister()
		return nil, err
	}
	return m, nil
}

func (m *Metrics) registerCounters(meter metric.Meter) error {
	var err error
	if m.relayPublishedCounter, err = meter.Int64Counter("event_relay_published_total"); err != nil {
		return err
	}
	if m.relayRetryCounter, err = meter.Int64Counter("event_relay_retry_total"); err != nil {
		return err
	}
	if m.relayDeadCounter, err = meter.Int64Counter("event_relay_dead_total"); err != nil {
		return err
	}
	if m.relayFenceLostCounter, err = meter.Int64Counter("event_relay_fence_lost_total"); err != nil {
		return err
	}
	if m.consumerProcessedCounter, err = meter.Int64Counter("event_consumer_processed_total"); err != nil {
		return err
	}
	if m.consumerDuplicateCounter, err = meter.Int64Counter("event_consumer_duplicate_total"); err != nil {
		return err
	}
	if m.consumerQuarantinedCounter, err = meter.Int64Counter("event_consumer_quarantined_total"); err != nil {
		return err
	}
	if m.consumerFailureCounter, err = meter.Int64Counter("event_consumer_failure_total"); err != nil {
		return err
	}
	if m.consumerPanicCounter, err = meter.Int64Counter("event_consumer_panic_total"); err != nil {
		return err
	}
	if m.quarantineResolvedCounter, err = meter.Int64Counter("event_quarantine_resolved_total"); err != nil {
		return err
	}
	if m.quarantineRedriveFailed, err = meter.Int64Counter("event_quarantine_redrive_failed_total"); err != nil {
		return err
	}
	return nil
}

// CollectOnce 执行单次只读采集并原子刷新内存快照；部分后端失败时保留其上次值并聚合错误返回。
func (m *Metrics) CollectOnce(ctx context.Context) (MetricsSnapshot, error) {
	if m == nil {
		return MetricsSnapshot{}, ErrInvalidConfig
	}
	if ctx == nil {
		ctx = context.Background()
	}
	collectCtx, cancel := context.WithTimeout(ctx, m.cfg.CollectTimeout)
	defer cancel()

	next := m.Snapshot()
	if next.Consumers == nil {
		next.Consumers = make(map[string]natsjs.ConsumerStats, len(m.cfg.Consumers))
	}

	var errs error
	if m.cfg.OutboxCounter != nil {
		counts, err := m.cfg.OutboxCounter.CountByStatus(collectCtx)
		if err != nil {
			errs = errors.Join(errs, fmt.Errorf("outbox metrics: %w", err))
		} else {
			next.OutboxPending = counts[outbox.StatusPending]
			next.OutboxSending = counts[outbox.StatusSending]
			next.OutboxDead = counts[outbox.StatusDead]
		}
	}

	if m.cfg.InboxCounter != nil {
		counts, err := m.cfg.InboxCounter.CountByStatus(collectCtx)
		if err != nil {
			errs = errors.Join(errs, fmt.Errorf("inbox metrics: %w", err))
		} else {
			next.InboxUnknown = counts[inbox.StatusUnknown]
		}
	}

	if m.cfg.Quarantine != nil {
		openCount, err := m.cfg.Quarantine.CountOpen(collectCtx)
		if err != nil {
			errs = errors.Join(errs, fmt.Errorf("quarantine metrics: %w", err))
		} else {
			next.Quarantine = openCount
		}
	}

	for name, inspector := range m.cfg.Consumers {
		st, err := inspector.InspectStats(collectCtx)
		if err != nil {
			errs = errors.Join(errs, fmt.Errorf("consumer %q metrics: %w", name, err))
			continue
		}
		next.Consumers[name] = st
	}

	next.CollectedAt = time.Now().UTC()

	m.mu.Lock()
	m.snapshot = cloneMetricsSnapshot(next)
	m.mu.Unlock()

	return next, errs
}

// Run 实现 Runnable，周期采集 M1 观测快照直到 ctx 取消，可直接注册进 Runtime 托管运行。
func (m *Metrics) Run(ctx context.Context) error {
	if m == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ticker := time.NewTicker(m.cfg.CollectInterval)
	defer ticker.Stop()

	if _, err := m.CollectOnce(ctx); err != nil && ctx.Err() == nil && m.cfg.Logger != nil {
		m.cfg.Logger.WithContextWarn(ctx, "event metrics initial collection partial failure", zap.Error(err))
	}

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if _, err := m.CollectOnce(ctx); err != nil && ctx.Err() == nil && m.cfg.Logger != nil {
				m.cfg.Logger.WithContextWarn(ctx, "event metrics collection partial failure", zap.Error(err))
			}
		}
	}
}

// Snapshot 返回最近一次采样的防御性拷贝，供管理接口（如 /info）或测试读取。
func (m *Metrics) Snapshot() MetricsSnapshot {
	if m == nil {
		return MetricsSnapshot{}
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return cloneMetricsSnapshot(m.snapshot)
}

// Close 注销 OTel ObservableGauge 回调。
func (m *Metrics) Close() error {
	if m == nil || m.reg == nil {
		return nil
	}
	return m.reg.Unregister()
}

func cloneMetricsSnapshot(in MetricsSnapshot) MetricsSnapshot {
	out := in
	if in.Consumers != nil {
		out.Consumers = make(map[string]natsjs.ConsumerStats, len(in.Consumers))
		for k, v := range in.Consumers {
			out.Consumers[k] = v
		}
	}
	return out
}
