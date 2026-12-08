package adapter

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/fireflycore/go-event-driven/migrations"
	"github.com/fireflycore/go-event-driven/natsjs"
)

// MigrationsPrecheck 构造启动前只读迁移核验门控（不执行 AutoMigrate）。
func MigrationsPrecheck(db *sql.DB) PrecheckFunc {
	return func(ctx context.Context) error {
		return migrations.VerifyApplied(ctx, db)
	}
}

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
