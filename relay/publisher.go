package relay

import "context"

// Message 表示 Relay 从 sys_outbox 抢占并投递到 Broker 的不可变事件快照。
// EventId 用作 Broker 去重键（例如 Nats-Msg-Id），重试必须沿用原 Id、原 Subject 与原 EnvelopeBytes。
type Message struct {
	EventId       string
	Subject       string
	EventType     string
	EnvelopeBytes []byte
}

// Publisher 抽象底层消息系统的持久化发布端口（例如 natsjs.Publisher）。
// 只有在收到服务端持久化确认（如 JetStream PubAck）后才应返回 nil。
type Publisher interface {
	Publish(ctx context.Context, msg Message) error
}

// PublisherFunc 将函数适配为 Publisher。
type PublisherFunc func(ctx context.Context, msg Message) error

// Publish 调用底层函数。
func (f PublisherFunc) Publish(ctx context.Context, msg Message) error {
	return f(ctx, msg)
}
