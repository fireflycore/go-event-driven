package adapter

import (
	"context"
	"fmt"
	"maps"
	"sync"

	"github.com/fireflycore/go-event-driven/natsjs"
	"github.com/fireflycore/go-micro/logger"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"
)

// Metrics 注册并维护发布、消费、执行未明、隔离和 Stream 留存余量指标。
// 通过独立周期采样更新内存快照，供 OTel ObservableGauge / Prometheus /metrics 非阻塞拉取。
type Metrics struct {
	// cfg 为归一化后的指标采样与数据源配置。
	cfg MetricsConfig

	// mu 保护内存指标快照的并发读写。
	mu sync.RWMutex
	// snapshot 为最近一次后台采样汇总的指标快照。
	snapshot MetricsSnapshot

	// reg 为 OTel ObservableGauge 回调注册句柄（关闭时注销）。
	reg metric.Registration

	// relayPublishedCounter 记录 Outbox 成功投递到 Broker 的累计消息数。
	relayPublishedCounter metric.Int64Counter
	// relayRetryCounter 记录 Outbox 投递进入退避重试的累计次数。
	relayRetryCounter metric.Int64Counter
	// relayDeadCounter 记录 Outbox 耗尽预算进入 DEAD 状态的累计次数。
	relayDeadCounter metric.Int64Counter
	// relayFenceLostCounter 记录 Outbox 中继租约失效被 CAS 拒绝的累计次数。
	relayFenceLostCounter metric.Int64Counter
	// consumerProcessedCounter 记录消费端业务提交成功的累计事件数。
	consumerProcessedCounter metric.Int64Counter
	// consumerDuplicateCounter 记录消费端命中已提交终态并去重复用的累计次数。
	consumerDuplicateCounter metric.Int64Counter
	// consumerQuarantinedCounter 记录消费端落入隔离表的累计消息数。
	consumerQuarantinedCounter metric.Int64Counter
	// consumerFailureCounter 记录消费管线发生可重试或未预期失败的累计次数。
	consumerFailureCounter metric.Int64Counter
	// consumerPanicCounter 记录消费回调触发 panic 被捕获的累计次数。
	consumerPanicCounter metric.Int64Counter
	// quarantineResolvedCounter 记录后台重驱成功并标记为已解决的累计次数。
	quarantineResolvedCounter metric.Int64Counter
	// quarantineRedriveFailed 记录隔离消息重放执行失败的累计次数。
	quarantineRedriveFailed metric.Int64Counter
}

// NewMetrics 在给定 OTel Meter（为空时取全局 MeterProvider）上注册事件总线核心指标。
// 构造不访问数据库或 NATS；采样在 CollectOnce 或 Run 托管循环中执行。
func NewMetrics(cfg MetricsConfig) (*Metrics, error) {
	cfg = cfg.withDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if cfg.Logger == nil {
		cfg.Logger = logger.NewServerLogger(zap.NewNop())
	}
	meter := cfg.Meter
	if meter == nil {
		meter = otel.Meter(TracerName)
	}

	for name, inspector := range cfg.Consumers {
		if name == "" || inspector == nil {
			return nil, fmt.Errorf("%w: consumer metrics inspector name and instance must be non-empty", ErrInvalidConfig)
		}
	}
	cfg.Consumers = maps.Clone(cfg.Consumers)
	cfg.Meter = meter

	m := &Metrics{
		cfg: cfg,
		snapshot: MetricsSnapshot{
			Consumers: make(map[string]natsjs.ConsumerStats, len(cfg.Consumers)),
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
		metric.WithDescription("Number of sys_inbox records in UNKNOWN or UNCERTAIN status awaiting recovery"),
	)
	if err != nil {
		return nil, fmt.Errorf("adapter: register inbox_unknown_count: %w", err)
	}
	quarantineOpenGauge, err := meter.Int64ObservableGauge(
		"quarantine_open_count",
		metric.WithDescription("Number of open sys_event_quarantine records (QUARANTINED + RETRYING)"),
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
