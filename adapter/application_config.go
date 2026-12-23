package adapter

import (
	"fmt"
	"strings"

	"github.com/fireflycore/go-event-driven/event"
)

// ReceiptOptions 声明服务使用的回执方向。零值表示不启动回执收发任务。
type ReceiptOptions struct {
	// Publish 向原发布方返回消费结果。
	Publish bool
	// Receive 归集本服务所发事件的业务回执。
	Receive bool
	// FetchBatch 为一次拉取的回执数，0 使用默认批量。
	FetchBatch int
}

// BindingOptions 由业务服务显式声明产品和服务身份。
type BindingOptions struct {
	// Product 为产品标识，例如 lhdht，和环境名共同决定流名称。
	Product string
	// Service 为本服务的 service.name，决定持久消费者名称。
	Service string
	// FetchBatch 为一次拉取的事件数，0 使用默认批量。
	FetchBatch int
	// Receipts 指定本服务是否发送或接收业务回执。
	Receipts ReceiptOptions
}

// Bindings 按产品、环境和服务生成绑定，不连接 NATS。
func (c *Catalog) Bindings(env string, opts BindingOptions) (ApplicationConfig, error) {
	for key, value := range map[string]string{"product": opts.Product, "env": env, "service.name": opts.Service} {
		if err := event.ValidateRouteSlot(key, value); err != nil {
			return ApplicationConfig{}, fmt.Errorf("%w: %w", ErrInvalidConfig, err)
		}
	}
	prefix := strings.ToUpper(opts.Product + "_" + env + "_")
	name := strings.ToUpper(opts.Service)
	var cfg ApplicationConfig
	if len(c.publications) > 0 {
		cfg.Publisher = &PublishConfig{Stream: prefix + "EVENTS"}
	}
	if len(c.routes) > 0 {
		cfg.Subscription = &SubscriptionConfig{
			Stream:     prefix + "EVENTS",
			Consumer:   name,
			FetchBatch: opts.FetchBatch,
		}
	}
	receipts := opts.Receipts
	if receipts.Publish || receipts.Receive {
		cfg.Receipt = &ReceiptConfig{}
		if receipts.Publish {
			cfg.Receipt.PublishStream = prefix + "RECEIPTS"
		}
		if receipts.Receive {
			cfg.Receipt.ReceiveStream = prefix + "RECEIPTS"
			cfg.Receipt.ReceiveConsumer = name + "_RECEIPTS"
			cfg.Receipt.FetchBatch = receipts.FetchBatch
		}
	}
	return cfg, nil
}

// ApplicationConfig 指定事件和回执绑定。连接由调用方注入。
type ApplicationConfig struct {
	// autoMigrate 默认关闭，仅由服务在装配时显式开启。
	autoMigrate bool
	// HomeRegion 为当前应用所属的权威主地区标识（跨地区单权威模式）。
	HomeRegion string `json:"home_region,omitempty"`
	// InstanceId 为当前应用运行实例标识（覆盖默认实例名）。
	InstanceId string `json:"instance_id,omitempty"`
	// Publisher 为发布侧共享 Outbox 与 Relay 绑定的 Stream 配置。
	Publisher *PublishConfig `json:"publisher,omitempty"`
	// Subscription 指定本服务所有事件订阅共用的流和持久消费者。
	Subscription *SubscriptionConfig `json:"subscription,omitempty"`
	// Receipt 绑定回执收发通道，接收地址取本服务的应用 ID。
	Receipt *ReceiptConfig `json:"receipt,omitempty"`
}

// WithAutoMigrate 控制启动时是否创建或扩展本服务的事件和回执消费者。
// 关闭时只核验绑定。此开关不影响 Stream 和数据库表。
func (c *ApplicationConfig) WithAutoMigrate(state bool) {
	c.autoMigrate = state
}

// PublishConfig 对本应用所有发布事件共用一个 Outbox 与 Relay。
type PublishConfig struct {
	// Stream 为发布目标预建 JetStream 名称。
	Stream string `json:"stream"`
}

// SubscriptionConfig 将本服务绑定到产品事件流和持久消费者。
type SubscriptionConfig struct {
	// Stream 为服务绑定的预建 JetStream 名称。
	Stream string `json:"stream"`
	// Consumer 为服务绑定的持久拉取消费者名称。
	Consumer string `json:"consumer"`
	// IntakeScope 为坏消息隔离归集时使用的稳定作用域标识。
	IntakeScope string `json:"intake_scope,omitempty"`
	// FetchBatch 为一次拉取的事件数。0 沿用默认批量，1 收到单条就开始处理。
	FetchBatch int `json:"fetch_batch,omitempty"`
}

// ReceiptConfig 配置独立回执控制通道（rcpt.<env>.<source_service>），与业务事件 Stream/Consumer 物理分离。
type ReceiptConfig struct {
	// PublishStream 为消费方发送业务执行回执的控制 Stream。
	PublishStream string `json:"publish_stream,omitempty"`
	// ReceiveStream 为发布方接收自身事件回执的预建控制 Stream。
	ReceiveStream string `json:"receive_stream,omitempty"`
	// ReceiveConsumer 为发布方接收回执的持久拉取消费者名称。
	ReceiveConsumer string `json:"receive_consumer,omitempty"`
	// FetchBatch 只控制回执接收，0 沿用默认批量，1 收到单条就开始归集。
	FetchBatch int `json:"fetch_batch,omitempty"`
}

// 校验注册表与绑定之间的关系，单个 Stream、Consumer 和处理器由各自的构造函数校验。
func (c ApplicationConfig) validate(catalog *Catalog, identity event.ProducerIdentity) error {
	if catalog == nil {
		return fmt.Errorf("%w: event catalog is required", ErrInvalidConfig)
	}
	if (c.Publisher != nil) != (len(catalog.publications) > 0) {
		return fmt.Errorf("%w: publisher configuration must match publication declarations", ErrInvalidConfig)
	}
	if len(catalog.publications) == 0 && len(catalog.routes) == 0 {
		return fmt.Errorf("%w: at least one publication or subscription is required", ErrInvalidConfig)
	}
	if (c.Subscription != nil) != (len(catalog.routes) > 0) {
		return fmt.Errorf("%w: consumer configuration must match subscriptions", ErrInvalidConfig)
	}
	if sub := c.Subscription; sub != nil {
		if sub.FetchBatch < 0 {
			return fmt.Errorf("%w: event fetch_batch must be non-negative", ErrInvalidConfig)
		}
		if strings.ContainsAny(sub.IntakeScope, " \t\r\n") {
			return fmt.Errorf("%w: invalid intake_scope", ErrInvalidConfig)
		}
		intake := sub.intakeScope(identity.ServiceAppId)
		for _, binding := range catalog.routes {
			if binding.Subscription.ConsumerScope == intake {
				return fmt.Errorf("%w: intake scope %q conflicts with a handler scope", ErrInvalidConfig, intake)
			}
		}
	}
	if r := c.Receipt; r != nil {
		if r.FetchBatch < 0 {
			return fmt.Errorf("%w: receipt fetch_batch must be non-negative", ErrInvalidConfig)
		}
		if (r.ReceiveStream == "") != (r.ReceiveConsumer == "") {
			return fmt.Errorf("%w: receipt receive_stream and receive_consumer must be configured together", ErrInvalidConfig)
		}
	}
	return nil
}

func (c SubscriptionConfig) intakeScope(appId string) string {
	if c.IntakeScope != "" {
		return c.IntakeScope
	}
	return appId + ".events.intake"
}
