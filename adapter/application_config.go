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

// Bindings 按 app.env、service.name 和已注册的事件生成预建资源的绑定。
// 不访问 NATS，也不创建资源。使用自定义资源名时可直接构造 ApplicationConfig。
func (c *Catalog) Bindings(env, service string, receipts ReceiptOptions) (ApplicationConfig, error) {
	if err := event.ValidateRouteSlot("env", env); err != nil {
		return ApplicationConfig{}, fmt.Errorf("%w: %w", ErrInvalidConfig, err)
	}
	if err := event.ValidateRouteSlot("service.name", service); err != nil {
		return ApplicationConfig{}, fmt.Errorf("%w: %w", ErrInvalidConfig, err)
	}
	prefix := "FF_" + strings.ToUpper(env) + "_"
	name := strings.ToUpper(service)
	var cfg ApplicationConfig
	if len(c.publications) > 0 {
		cfg.Publisher = &PublishConfig{Stream: prefix + name + "_EVENTS"}
	}
	if len(c.groups) > 0 {
		cfg.Subscriptions = make(map[string]SubscriptionConfig, len(c.groups))
	}
	for key, group := range c.groups {
		if err := event.ValidateRouteSlot("provider", group.Provider); err != nil {
			return ApplicationConfig{}, fmt.Errorf("%w: subscription %q: %w", ErrInvalidConfig, key, err)
		}
		cfg.Subscriptions[key] = SubscriptionConfig{
			Stream:     prefix + strings.ToUpper(group.Provider) + "_EVENTS",
			Consumer:   name + "_" + strings.ToUpper(key),
			FetchBatch: group.FetchBatch,
		}
	}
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

// ApplicationConfig 指定已部署的事件和回执资源。连接由调用方注入。
type ApplicationConfig struct {
	// HomeRegion 为当前应用所属的权威主地区标识（跨地区单权威模式）。
	HomeRegion string `json:"home_region,omitempty"`
	// InstanceId 为当前应用运行实例标识（覆盖默认实例名）。
	InstanceId string `json:"instance_id,omitempty"`
	// Publisher 为发布侧共享 Outbox 与 Relay 绑定的 Stream 配置。
	Publisher *PublishConfig `json:"publisher,omitempty"`
	// Subscriptions 按订阅组名映射预建 Stream 与 durable pull consumer 配置。
	Subscriptions map[string]SubscriptionConfig `json:"subscriptions,omitempty"`
	// Receipt 为独立回执控制通道（rcpt.<env>.<source_service>）的收发绑定配置。
	Receipt *ReceiptConfig `json:"receipt,omitempty"`
}

// PublishConfig 对本应用所有发布事件共用一个 Outbox 与 Relay。
type PublishConfig struct {
	// Stream 为发布目标预建 JetStream 名称。
	Stream string `json:"stream"`
}

// SubscriptionConfig 按订阅组绑定部署资源（预建 Stream 与 durable pull consumer）；
// 内部事件总线不要求事件级来源白名单，仅核验环境与路由格式一致性。
type SubscriptionConfig struct {
	// Stream 为消费组绑定的预建 JetStream 名称。
	Stream string `json:"stream"`
	// Consumer 为消费组绑定的预建 durable pull consumer 名称。
	Consumer string `json:"consumer"`
	// IntakeScope 为坏消息或未路由消息隔离归集时使用的稳定作用域标识。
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
	// ReceiveConsumer 为发布方接收回执的预建 durable pull consumer 名称。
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
	if len(catalog.publications) == 0 && len(catalog.groups) == 0 {
		return fmt.Errorf("%w: at least one publication or subscription is required", ErrInvalidConfig)
	}
	if len(c.Subscriptions) != len(catalog.groups) {
		return fmt.Errorf("%w: configured subscription groups must match registered groups", ErrInvalidConfig)
	}
	bound := make(map[string]string)
	intakes := make(map[string]string)
	for _, group := range catalog.groupNames() {
		config, exists := c.Subscriptions[group]
		if !exists {
			return fmt.Errorf("%w: missing subscription group %q", ErrInvalidConfig, group)
		}
		if config.FetchBatch < 0 {
			return fmt.Errorf("%w: subscription %q fetch_batch must be non-negative", ErrInvalidConfig, group)
		}
		key := config.Stream + ":" + config.Consumer
		if previous, exists := bound[key]; exists {
			return fmt.Errorf("%w: groups %q and %q share a durable consumer", ErrInvalidConfig, previous, group)
		}
		bound[key] = group
		if config.IntakeScope != "" && strings.ContainsAny(config.IntakeScope, " \t\r\n") {
			return fmt.Errorf("%w: invalid intake_scope", ErrInvalidConfig)
		}
		intake := config.intakeScope(identity.ServiceAppId, group)
		if previous, exists := intakes[intake]; exists {
			return fmt.Errorf("%w: groups %q and %q share an intake scope", ErrInvalidConfig, previous, group)
		}
		intakes[intake] = group
	}
	for _, group := range catalog.groups {
		for _, binding := range group.routes {
			scope := binding.Subscription.ConsumerScope
			if _, exists := intakes[scope]; exists {
				return fmt.Errorf("%w: intake scope %q conflicts with a handler scope", ErrInvalidConfig, scope)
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

func (c SubscriptionConfig) intakeScope(appId, group string) string {
	if c.IntakeScope != "" {
		return c.IntakeScope
	}
	return appId + "." + group + ".intake"
}
