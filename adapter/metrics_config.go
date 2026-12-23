package adapter

import (
	"context"
	"fmt"
	"time"

	"github.com/fireflycore/go-event-driven/inbox"
	"github.com/fireflycore/go-event-driven/natsjs"
	"github.com/fireflycore/go-event-driven/outbox"
	"github.com/fireflycore/go-event-driven/quarantine"
	"github.com/fireflycore/go-micro/logger"
	"go.opentelemetry.io/otel/metric"
)

const (
	// defaultMetricsCollectInterval 两次后台采样之间的默认间隔。
	defaultMetricsCollectInterval = 10 * time.Second
	// defaultMetricsCollectTimeout 限制一次采样访问数据库和消息系统的总时间。
	defaultMetricsCollectTimeout = 5 * time.Second
)

// OutboxStatusCounter 抽象只读 Outbox 状态统计能力（*outbox.Queue 直接实现）。
type OutboxStatusCounter interface {
	// CountByStatus 按投递状态统计发布记录数。
	CountByStatus(ctx context.Context, statuses ...outbox.Status) (map[outbox.Status]int64, error)
}

// InboxStatusCounter 抽象只读 Inbox 状态统计能力。
type InboxStatusCounter interface {
	// CountByStatus 按执行状态统计消费记录数。
	CountByStatus(ctx context.Context, statuses ...inbox.Status) (map[inbox.Status]int64, error)
}

// QuarantineOpenCounter 抽象只读未解决隔离记录统计能力（*quarantine.Store 直接实现）。
type QuarantineOpenCounter interface {
	// CountOpen 统计尚未解决的隔离和重驱记录。
	CountOpen(ctx context.Context) (int64, error)
}

// ConsumerStatsInspector 抽象只读 NATS JetStream Consumer 滞后统计能力（*natsjs.PullConsumer 直接实现）。
type ConsumerStatsInspector interface {
	// InspectStats 读取本服务消费者的积压与待确认数量。
	InspectStats(ctx context.Context) (natsjs.ConsumerStats, error)
}

var (
	_ OutboxStatusCounter    = (*outbox.Queue)(nil)
	_ InboxStatusCounter     = (*inbox.Store)(nil)
	_ QuarantineOpenCounter  = (*quarantine.Store)(nil)
	_ ConsumerStatsInspector = (*natsjs.PullConsumer)(nil)
)

// MetricsSnapshot 表示最近一次后台采样得到的核心观测指标快照。
type MetricsSnapshot struct {
	// CollectedAt 为本次采样完成的 UTC 时间戳。
	CollectedAt time.Time `json:"collected_at"`
	// OutboxPending 为待投递（PENDING）状态的 Outbox 记录数。
	OutboxPending int64 `json:"outbox_pending_count"`
	// OutboxSending 为投递中（SENDING）状态的 Outbox 记录数。
	OutboxSending int64 `json:"outbox_sending_count"`
	// OutboxDead 为死信（DEAD）状态的 Outbox 记录数。
	OutboxDead int64 `json:"outbox_dead_count"`
	// InboxUnknown 为执行结果未明（UNKNOWN/UNCERTAIN）状态的 Inbox 记录数。
	InboxUnknown int64 `json:"inbox_unknown_count"`
	// Quarantine 统计已隔离和正在重驱的记录，不含仍由消息系统重投的记录。
	Quarantine int64 `json:"quarantine_open_count"`
	// Consumers 按消费者名称汇总 NATS JetStream Consumer 滞后与待确认统计。
	Consumers map[string]natsjs.ConsumerStats `json:"consumers,omitempty"`
}

// MetricsConfig 配置 OTel 核心指标注册与周期采样参数。
type MetricsConfig struct {
	// Meter 为注册 OTel 指标使用的 Meter（为空时取全局 MeterProvider）。
	Meter metric.Meter
	// CollectInterval 为后台指标轮询采样周期。
	CollectInterval time.Duration
	// CollectTimeout 为单次指标采样的超时上限。
	CollectTimeout time.Duration
	// Logger 供采样和各类事件回调共用，留空时不写日志。
	Logger *logger.ServerLogger
	// OutboxCounter 为 Outbox 状态只读计数器。
	OutboxCounter OutboxStatusCounter
	// InboxCounter 为 Inbox 状态只读计数器。
	InboxCounter InboxStatusCounter
	// Quarantine 为未解决隔离记录只读计数器。
	Quarantine QuarantineOpenCounter
	// Consumers 按消费者名称映射只读 Consumer 滞后检查器。
	Consumers map[string]ConsumerStatsInspector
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
