package natsjs

import (
	"context"
	"fmt"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

type natsDelivery struct {
	msg           jetstream.Msg
	envSlot       string
	streamName    string
	streamCreated int64
	streamSeq     uint64
	onDone        func(uint64)
}

func (d *natsDelivery) Subject() string {
	return d.msg.Subject()
}

func (d *natsDelivery) Data() []byte {
	return d.msg.Data()
}

func (d *natsDelivery) OriginRef() string {
	meta, err := d.msg.Metadata()
	if err != nil || meta == nil {
		return fmt.Sprintf("%s:%s:%d:0", d.envSlot, d.streamName, d.streamCreated)
	}
	return fmt.Sprintf("%s:%s:%d:%d", d.envSlot, d.streamName, d.streamCreated, meta.Sequence.Stream)
}

func (d *natsDelivery) DeliveryCount() uint64 {
	meta, err := d.msg.Metadata()
	if err != nil || meta == nil {
		return 0
	}
	return meta.NumDelivered
}

func (d *natsDelivery) Ack(ctx context.Context) error {
	if err := d.msg.DoubleAck(ctx); err != nil {
		return err
	}
	if d.onDone != nil {
		d.onDone(d.streamSeq)
	}
	return nil
}

func (d *natsDelivery) NakWithDelay(_ context.Context, delay time.Duration) error {
	return d.msg.NakWithDelay(delay)
}

func (d *natsDelivery) Term(_ context.Context) error {
	if err := d.msg.Term(); err != nil {
		return err
	}
	if d.onDone != nil {
		d.onDone(d.streamSeq)
	}
	return nil
}

func (d *natsDelivery) InProgress(_ context.Context) error {
	return d.msg.InProgress()
}
