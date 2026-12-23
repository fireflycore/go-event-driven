package consumer

import (
	"context"
	"time"
)

// Delivery 抽象来自底层传输（如 NATS JetStream）的单条待确认消息。
// 业务 Handler 不直接接触本接口，由 Runner 根据事务结果和隔离状态决定确认、重投或终止。
type Delivery interface {
	// Subject 返回本次投递的原始主题，供执行前核对路由。
	Subject() string
	// Data 返回原始信封字节，解码失败时仍可保存到隔离记录。
	Data() []byte
	// OriginRef 返回重投时保持稳定的消息位置，用于定位无法解码的原始事件。
	OriginRef() string
	// DeliveryCount 返回消息系统记录的累计投递次数，包含本次投递。
	DeliveryCount() uint64
	// Ack 确认处理完成，须先提交业务结果或命中已提交的终态。
	Ack(ctx context.Context) error
	// NakWithDelay 请求在指定延迟后重新投递当前消息。
	NakWithDelay(ctx context.Context, delay time.Duration) error
	// Term 终止后续投递，持久化隔离成功后才可调用。
	Term(ctx context.Context) error
	// InProgress 通知消息系统处理仍在进行，延长确认期限。
	InProgress(ctx context.Context) error
}

// Source 抽象面向受控 Pull Consumer 的批量拉取端口（由 *natsjs.PullConsumer 实现）。
type Source interface {
	// Fetch 在等待上限内拉取至多 batchSize 条待确认事件。
	Fetch(ctx context.Context, batchSize int, maxWait time.Duration) ([]Delivery, error)
}

// DeliveryPolicy 是 Broker 已核验的实际投递约束，不能仅由订阅能力声明代替。
type DeliveryPolicy struct {
	// AckWait 是服务端实际等待确认的时长，配置退避时使用首个间隔。
	AckWait time.Duration
	// MaxAckPending 是该消费者可同时持有的未确认消息上限。
	MaxAckPending int
	// MaxRequestBatch 是服务端允许一次拉取的最大批量。
	MaxRequestBatch int
}

// DeliveryPolicyProvider 由能够读取实际投递配置的 Source 实现。
type DeliveryPolicyProvider interface {
	// DeliveryPolicy 读取实际确认时限、批量与待确认上限。
	DeliveryPolicy(context.Context) (DeliveryPolicy, error)
}
