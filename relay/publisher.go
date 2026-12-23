package relay

import "context"

// Message 表示 Relay 从 sys_outbox 抢占并投递到 Broker 的不可变事件快照。
// EventId 用作 Broker 去重键（例如 Nats-Msg-Id），重试必须沿用原 Id、原 Subject 与原 EnvelopeBytes。
type Message struct {
	// EventId 是原始事件标识，用作消息系统的去重键。
	EventId string
	// Subject 是创建事件时持久化的投递主题。
	Subject string
	// EventType 是注册契约中的逻辑事件名。
	EventType string
	// EnvelopeBytes 是原始信封字节，所有重试均复用。
	EnvelopeBytes []byte
}

// Publisher 抽象底层消息系统的持久化发布端口（例如 natsjs.Publisher）。
// 只有在收到服务端持久化确认（如 JetStream PubAck）后才应返回 nil。
type Publisher interface {
	// Publish 投递已冻结的事件，收到消息系统的持久化确认后返回成功。
	Publish(ctx context.Context, msg Message) error
}

// PublisherFunc 将函数适配为 Publisher。
type PublisherFunc func(ctx context.Context, msg Message) error

// Publish 调用底层函数。
func (f PublisherFunc) Publish(ctx context.Context, msg Message) error {
	return f(ctx, msg)
}
