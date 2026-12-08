package adapter

import (
	"context"
	"fmt"
	"time"

	"github.com/fireflycore/go-event-driven/inbox"
	"github.com/fireflycore/go-event-driven/natsjs"
	"github.com/fireflycore/go-event-driven/outbox"
	"github.com/fireflycore/go-event-driven/quarantine"
	"github.com/fireflycore/go-event-driven/saga"
	"github.com/fireflycore/go-micro/logger"
	"go.opentelemetry.io/otel/metric"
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

// SagaManualRequiredCounter 抽象只读 Saga 待人工处理实例数统计能力（*saga.Orchestrator 直接实现）。
type SagaManualRequiredCounter interface {
	CountManualRequired(ctx context.Context) (int64, error)
}

var (
	_ OutboxStatusCounter       = (*outbox.PGQueue)(nil)
	_ QuarantineOpenCounter     = (*quarantine.PGStore)(nil)
	_ ConsumerStatsInspector    = (*natsjs.PullConsumer)(nil)
	_ SagaManualRequiredCounter = (*saga.Orchestrator)(nil)
)

// MetricsSnapshot 表示最近一次后台采样得到的核心观测指标快照。
type MetricsSnapshot struct {
	CollectedAt        time.Time                       `json:"collected_at"`
	OutboxPending      int64                           `json:"outbox_pending_count"`
	OutboxSending      int64                           `json:"outbox_sending_count"`
	OutboxDead         int64                           `json:"outbox_dead_count"`
	InboxUnknown       int64                           `json:"inbox_unknown_count"`
	Quarantine         int64                           `json:"quarantine_open_count"`
	SagaManualRequired int64                           `json:"saga_manual_required_count"`
	Consumers          map[string]natsjs.ConsumerStats `json:"consumers,omitempty"`
}

// MetricsConfig 配置 OTel 核心指标注册与周期采样参数。
type MetricsConfig struct {
	Meter              metric.Meter
	CollectInterval    time.Duration
	CollectTimeout     time.Duration
	Logger             *logger.ServerLogger
	OutboxCounter      OutboxStatusCounter
	InboxCounter       InboxStatusCounter
	Quarantine         QuarantineOpenCounter
	SagaManualRequired SagaManualRequiredCounter
	Consumers          map[string]ConsumerStatsInspector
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

var _ Runnable = (*Metrics)(nil)
