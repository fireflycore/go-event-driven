package natsjs

import (
	"context"
	"fmt"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// natsDelivery 将 JetStream 消息适配为消费端的待确认投递。
type natsDelivery struct {
	// msg 提供原始主题、消息字节及投递确认操作。
	msg jetstream.Msg
	// envSlot 标识流所在的部署环境。
	envSlot string
	// streamName 是消息所属的流。
	streamName string
	// streamCreated 是流创建时间的 Unix 纳秒值。
	streamCreated int64
	// streamSeq 是消息在原始流中的序号，重投时保持不变。
	streamSeq uint64
	// deliveryCount 是拉取时读取的累计投递次数。
	deliveryCount uint64
	// onDone 在确认或终止投递后移除本地未确认时间记录。
	onDone func(uint64)
}

// Subject 返回原始投递主题。
func (d *natsDelivery) Subject() string {
	return d.msg.Subject()
}

// Data 返回未解码的消息字节。
func (d *natsDelivery) Data() []byte {
	return d.msg.Data()
}

// OriginRef 组合环境、流名称、流创建时间和流序号来定位原始消息。
func (d *natsDelivery) OriginRef() string {
	return fmt.Sprintf("%s:%s:%d:%d", d.envSlot, d.streamName, d.streamCreated, d.streamSeq)
}

// DeliveryCount 返回本次投递时的累计投递次数。
func (d *natsDelivery) DeliveryCount() uint64 {
	return d.deliveryCount
}

// Ack 等待服务端确认后移除本地跟踪记录。
func (d *natsDelivery) Ack(ctx context.Context) error {
	if err := d.msg.DoubleAck(ctx); err != nil {
		return err
	}
	d.onDone(d.streamSeq)
	return nil
}

// NakWithDelay 请求延迟重投并保留未确认记录。
func (d *natsDelivery) NakWithDelay(_ context.Context, delay time.Duration) error {
	return d.msg.NakWithDelay(delay)
}

// Term 终止后续投递并移除本地跟踪记录。
func (d *natsDelivery) Term(_ context.Context) error {
	if err := d.msg.Term(); err != nil {
		return err
	}
	d.onDone(d.streamSeq)
	return nil
}

// InProgress 通知服务端该消息仍在处理中。
func (d *natsDelivery) InProgress(_ context.Context) error {
	return d.msg.InProgress()
}
