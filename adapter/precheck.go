package adapter

import (
	"context"

	"github.com/fireflycore/go-event-driven/natsjs"
)

// PublisherBindingPrecheck 构造启动前 NATS Stream 只读绑定核验门控。
func PublisherBindingPrecheck(pub *natsjs.Publisher) PrecheckFunc {
	if pub == nil {
		return nil
	}
	return func(ctx context.Context) error {
		_, err := pub.VerifyBinding(ctx)
		return err
	}
}

// ConsumerBindingPrecheck 构造启动前 NATS Pull Consumer 只读绑定核验门控。
func ConsumerBindingPrecheck(cons *natsjs.PullConsumer) PrecheckFunc {
	if cons == nil {
		return nil
	}
	return func(ctx context.Context) error {
		_, err := cons.VerifyBinding(ctx)
		return err
	}
}
