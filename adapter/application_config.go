package adapter

import (
	"cmp"
	"fmt"
	"slices"
	"strings"

	"github.com/fireflycore/go-event-driven/event"
)

// ApplicationConfig 描述事件和回执绑定。开关、地址和凭证由服务在装配前处理。
type ApplicationConfig struct {
	// HomeRegion 为当前应用所属的权威主地区标识（跨地区单权威模式）。
	HomeRegion string `json:"home_region,omitempty"`
	// InstanceId 为当前应用运行实例标识（覆盖默认实例名）。
	InstanceId string `json:"instance_id,omitempty"`
	// Publisher 为发布侧共享 Outbox 与 Relay 绑定的 Stream/角色配置。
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
	// Role 为发布连接使用的 NATS 客户端角色名（默认 publisher）。
	Role string `json:"role,omitempty"`
}

// SubscriptionConfig 按订阅组绑定部署资源（预建 Stream 与 durable pull consumer）；
// 内部事件总线不要求事件级来源白名单，仅核验环境与路由格式一致性。
type SubscriptionConfig struct {
	// Stream 为消费组绑定的预建 JetStream 名称。
	Stream string `json:"stream"`
	// Consumer 为消费组绑定的预建 durable pull consumer 名称。
	Consumer string `json:"consumer"`
	// Role 为消费连接使用的 NATS 客户端角色名（默认 consumer）。
	Role string `json:"role,omitempty"`
	// IntakeScope 为坏消息或未路由消息隔离归集时使用的稳定作用域标识。
	IntakeScope string `json:"intake_scope,omitempty"`
	// FetchBatch 为一次拉取的事件数。0 沿用默认批量，1 收到单条就开始处理。
	FetchBatch int `json:"fetch_batch,omitempty"`
}

// ReceiptConfig 配置独立回执控制通道（rcpt.<env>.<source_service>），与业务事件 Stream/Consumer 物理分离。
type ReceiptConfig struct {
	// PublishStream 为消费方发送业务执行回执的控制 Stream。
	PublishStream string `json:"publish_stream,omitempty"`
	// PublishRole 为回执发送连接使用的角色名（默认复用 publisher）。
	PublishRole string `json:"publish_role,omitempty"`
	// ReceiveStream 为发布方接收自身事件回执的预建控制 Stream。
	ReceiveStream string `json:"receive_stream,omitempty"`
	// ReceiveConsumer 为发布方接收回执的预建 durable pull consumer 名称。
	ReceiveConsumer string `json:"receive_consumer,omitempty"`
	// ReceiveRole 为回执接收连接使用的角色名（默认复用 consumer）。
	ReceiveRole string `json:"receive_role,omitempty"`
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
	for _, bindings := range catalog.groups {
		for _, binding := range bindings {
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

// NATSRoles 返回本应用需要的连接角色，供服务在启动时一次性创建或复用。
func (c ApplicationConfig) NATSRoles() []string {
	var roles []string
	if c.Publisher != nil {
		roles = append(roles, cmp.Or(c.Publisher.Role, "publisher"))
	}
	for _, sub := range c.Subscriptions {
		roles = append(roles, cmp.Or(sub.Role, "consumer"))
	}
	if r := c.Receipt; r != nil {
		if r.PublishStream != "" {
			roles = append(roles, cmp.Or(r.PublishRole, "publisher"))
		}
		if r.ReceiveStream != "" {
			roles = append(roles, cmp.Or(r.ReceiveRole, "consumer"))
		}
	}
	slices.Sort(roles)
	return slices.Compact(roles)
}
