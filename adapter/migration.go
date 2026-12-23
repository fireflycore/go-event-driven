package adapter

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// filters 按契约和作用域生成有序过滤列表，声明顺序不影响迁移结果。
func (c *Catalog) filters(env string) ([]string, error) {
	filters := make([]string, 0, len(c.routes))
	for _, route := range c.routes {
		descriptor, err := c.registry.LookupByEventType(route.Subscription.EventType)
		if err != nil {
			return nil, err
		}
		filters = append(filters, eventFilter(env, descriptor))
	}
	slices.Sort(filters)
	return slices.Compact(filters), nil
}

// consumerFilters 统一读取单主题和多主题配置，排序时保留客户端缓存原值。
func consumerFilters(cfg jetstream.ConsumerConfig) []string {
	if cfg.FilterSubject != "" {
		return []string{cfg.FilterSubject}
	}
	filters := slices.Clone(cfg.FilterSubjects)
	slices.Sort(filters)
	return filters
}

// migrateConsumer 首次创建持久消费者，之后只允许原地扩展过滤范围，保留 ACK 参数和消费游标。
func migrateConsumer(ctx context.Context, js jetstream.JetStream, stream, name, kind string, filters []string) error {
	current, err := js.Consumer(ctx, stream, name)
	if errors.Is(err, jetstream.ErrConsumerNotFound) {
		cfg := jetstream.ConsumerConfig{
			Name:          name,
			Durable:       name,
			Description:   "firefly:" + kind,
			DeliverPolicy: jetstream.DeliverAllPolicy,
			AckPolicy:     jetstream.AckExplicitPolicy,
			AckWait:       30 * time.Second,
			MaxDeliver:    -1,
			MaxAckPending: 256,
		}
		// 单主题回执使用带完整 Subject 的 API，服务权限只放行自身的回执地址。
		if kind == "receipts" {
			cfg.FilterSubject = filters[0]
		} else {
			cfg.FilterSubjects = filters
		}
		_, err = js.CreateConsumer(ctx, stream, cfg)
		return err
	}
	if err != nil {
		return err
	}
	existing := current.CachedInfo().Config
	if err := checkManagedConsumer(existing, name, kind); err != nil {
		return err
	}
	old := consumerFilters(existing)
	if slices.Equal(old, filters) {
		return nil
	}
	// 回执地址固定。无过滤条件的消费者已经匹配整个流，增加过滤反而会缩小范围。
	if kind == "receipts" || len(old) == 0 {
		return fmt.Errorf("%w: refusing to replace filters on %q", ErrInvalidConfig, name)
	}
	for _, subject := range old {
		if !slices.Contains(filters, subject) {
			return fmt.Errorf("%w: refusing to remove filter %q from %q", ErrInvalidConfig, subject, name)
		}
	}
	existing.FilterSubject = ""
	existing.FilterSubjects = filters
	_, err = js.UpdateConsumer(ctx, stream, existing)
	return err
}

// checkManagedConsumer 核对消费者归属和投递策略，防止接管同名的其他消费者。
func checkManagedConsumer(cfg jetstream.ConsumerConfig, name, kind string) error {
	if cfg.Durable != name || cfg.Description != "firefly:"+kind || cfg.DeliverSubject != "" ||
		cfg.AckPolicy != jetstream.AckExplicitPolicy || cfg.MaxDeliver > 0 || cfg.HeadersOnly || cfg.InactiveThreshold != 0 {
		return fmt.Errorf("%w: expected persistent pull consumer %q for %q", ErrInvalidConfig, name, kind)
	}
	return nil
}
