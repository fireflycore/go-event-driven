package consumer

import (
	"context"
	"time"
)

// Delivery 抽象来自底层传输（如 NATS JetStream）的单条待确认消息。
// 业务 Handler 不直接接触本接口，由 Runner 在本地事务提交成功后统一决定 Ack 或 NakWithDelay。
type Delivery interface {
	Subject() string
	Data() []byte
	OriginRef() string
	DeliveryCount() uint64
	Ack(ctx context.Context) error
	NakWithDelay(ctx context.Context, delay time.Duration) error
	Term(ctx context.Context) error
	InProgress(ctx context.Context) error
}

// Source 抽象面向受控 Pull Consumer 的批量拉取端口（由 *natsjs.PullConsumer 实现）。
type Source interface {
	Fetch(ctx context.Context, batchSize int, maxWait time.Duration) ([]Delivery, error)
}

// DeliveryPolicy 是 Broker 已核验的实际投递约束，不能仅由订阅能力声明代替。
type DeliveryPolicy struct {
	// AckWait 是服务端实际等待确认的时长，配置退避时使用首个间隔。
	AckWait time.Duration
	// MaxAckPending 是该消费组可同时持有的未确认消息上限。
	MaxAckPending int
	// MaxRequestBatch 是服务端允许一次拉取的最大批量。
	MaxRequestBatch int
}

// DeliveryPolicyProvider 由能够读取实际投递配置的 Source 实现。
type DeliveryPolicyProvider interface {
	DeliveryPolicy(context.Context) (DeliveryPolicy, error)
}
