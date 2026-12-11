package adapter

import (
	"context"
	"fmt"

	"github.com/fireflycore/go-event-driven/natsjs"
)

// PublisherBindingPrecheck 构造启动前 NATS Stream 只读绑定核验门控。
func PublisherBindingPrecheck(pub *natsjs.Publisher) PrecheckFunc {
	return func(ctx context.Context) error {
		if pub == nil {
			return fmt.Errorf("%w: nil natsjs publisher", ErrInvalidWorker)
		}
		_, err := pub.VerifyBinding(ctx)
		return err
	}
}

// ConsumerBindingPrecheck 构造启动前 NATS Pull Consumer 只读绑定核验门控。
func ConsumerBindingPrecheck(cons *natsjs.PullConsumer) PrecheckFunc {
	return func(ctx context.Context) error {
		if cons == nil {
			return fmt.Errorf("%w: nil natsjs pull consumer", ErrInvalidWorker)
		}
		_, err := cons.VerifyBinding(ctx)
		return err
	}
}
