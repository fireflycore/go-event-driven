package adapter

import (
	"fmt"
	"path/filepath"
	"strings"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/natsjs"
)

// ApplicationConfig 是每个应用唯一的内部事件总线配置（建议经既有配置中心 group=messaging, key=events 解码注入）。
// 核心包不直接调用 LHDHT config RPC 或 Consul，运行期连接凭证与 TLS 仍由基础设施配置提供。
type ApplicationConfig struct {
	// Enabled 控制是否启用本应用的内部事件总线运行时。
	Enabled bool `json:"enabled"`
	// URL 为目标 NATS JetStream 服务地址。
	URL string `json:"url"`
	// CertDir 为加载 mTLS 证书与角色凭证的本地目录路径。
	CertDir string `json:"cert_dir"`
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
	// Role 为发布连接使用的 NATS 凭证角色名（默认 publisher）。
	Role string `json:"role,omitempty"`
}

// SubscriptionConfig 按订阅组绑定部署资源（预建 Stream 与 durable pull consumer）；
// 内部事件总线不要求事件级来源白名单，仅核验环境与路由格式一致性。
type SubscriptionConfig struct {
	// Stream 为消费组绑定的预建 JetStream 名称。
	Stream string `json:"stream"`
	// Consumer 为消费组绑定的预建 durable pull consumer 名称。
	Consumer string `json:"consumer"`
	// Role 为消费连接使用的 NATS 凭证角色名（默认 consumer）。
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
	// PublishRole 为回执发送连接使用的凭证角色名（默认复用 publisher）。
	PublishRole string `json:"publish_role,omitempty"`
	// ReceiveStream 为发布方接收自身事件回执的预建控制 Stream。
	ReceiveStream string `json:"receive_stream,omitempty"`
	// ReceiveConsumer 为发布方接收回执的预建 durable pull consumer 名称。
	ReceiveConsumer string `json:"receive_consumer,omitempty"`
	// ReceiveRole 为回执接收连接使用的凭证角色名（默认复用 consumer）。
	ReceiveRole string `json:"receive_role,omitempty"`
	// FetchBatch 只控制回执接收，0 沿用默认批量，1 收到单条就开始归集。
	FetchBatch int `json:"fetch_batch,omitempty"`
}

func (c ApplicationConfig) validate(catalog *Catalog, identity event.ProducerIdentity) error {
	if err := identity.Validate(); err != nil {
		return err
	}
	if catalog == nil {
		return fmt.Errorf("%w: event catalog is required", ErrInvalidConfig)
	}
	if !c.Enabled {
		return nil
	}
	if c.URL == "" || c.CertDir == "" {
		return fmt.Errorf("%w: events requires url/cert_dir", ErrInvalidConfig)
	}
	if (c.Publisher != nil) != (len(catalog.publications) > 0) {
		return fmt.Errorf("%w: publisher configuration must match publication declarations", ErrInvalidConfig)
	}
	if len(catalog.publications) == 0 && len(catalog.groups) == 0 {
		return fmt.Errorf("%w: enabled events requires at least one publication or subscription", ErrInvalidConfig)
	}
	if c.Publisher != nil {
		if err := natsjs.DefaultPublisherConfig(c.Publisher.Stream, "").Validate(); err != nil {
			return err
		}
		if err := validateCredentialRole(c.Publisher.Role, "publisher"); err != nil {
			return err
		}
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
		if err := natsjs.DefaultConsumerConfig(config.Stream, config.Consumer, identity.Env).Validate(); err != nil {
			return err
		}
		if err := validateCredentialRole(config.Role, "consumer"); err != nil {
			return err
		}
		key := config.Stream + ":" + config.Consumer
		if previous, exists := bound[key]; exists {
			return fmt.Errorf("%w: groups %q and %q share a durable consumer", ErrInvalidConfig, previous, group)
		}
		bound[key] = group
		for _, binding := range catalog.groups[group] {
			if _, err := catalog.registry.ValidateSubscription(binding.Subscription); err != nil {
				return err
			}
		}
		if config.IntakeScope != "" && strings.ContainsAny(config.IntakeScope, " \t\r\n") {
			return fmt.Errorf("%w: invalid intake_scope", ErrInvalidConfig)
		}
		intake := config.intakeScope(identity.ServiceAppId, group)
		if previous, exists := intakes[intake]; exists {
			return fmt.Errorf("%w: groups %q and %q share an intake scope", ErrInvalidConfig, previous, group)
		}
		for _, bindings := range catalog.groups {
			for _, binding := range bindings {
				if binding.Subscription.ConsumerScope == intake {
					return fmt.Errorf("%w: intake scope %q conflicts with a handler scope", ErrInvalidConfig, intake)
				}
			}
		}
		intakes[intake] = group
	}
	if c.Receipt != nil {
		if c.Receipt.FetchBatch < 0 {
			return fmt.Errorf("%w: receipt fetch_batch must be non-negative", ErrInvalidConfig)
		}
		if c.Receipt.PublishStream != "" {
			if err := natsjs.DefaultPublisherConfig(c.Receipt.PublishStream, "").Validate(); err != nil {
				return err
			}
			if err := validateCredentialRole(c.Receipt.PublishRole, "publisher"); err != nil {
				return err
			}
		}
		if c.Receipt.ReceiveStream != "" || c.Receipt.ReceiveConsumer != "" {
			if err := natsjs.DefaultConsumerConfig(c.Receipt.ReceiveStream, c.Receipt.ReceiveConsumer, identity.Env).Validate(); err != nil {
				return err
			}
			if err := validateCredentialRole(c.Receipt.ReceiveRole, "consumer"); err != nil {
				return err
			}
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

func validateCredentialRole(role, fallback string) error {
	role = credentialRole(role, fallback)
	if filepath.Base(role) != role || strings.ContainsAny(role, "/\\") {
		return fmt.Errorf("%w: credential role must be a file name", ErrInvalidConfig)
	}
	return event.ValidateRouteSlot("credential role", role)
}

func credentialRole(role, fallback string) string {
	if role == "" {
		return fallback
	}
	return role
}

func (c ApplicationConfig) clientConfig(role string) (natsjs.ClientConfig, error) {
	credentials, err := natsjs.LoadCredentialsFile(filepath.Join(c.CertDir, role+".json"))
	if err != nil {
		return natsjs.ClientConfig{}, err
	}
	return natsjs.ClientConfig{
		URL:         c.URL,
		Credentials: credentials,
		TLS: natsjs.TLSConfig{
			CACertPath:     filepath.Join(c.CertDir, "ca.pem"),
			ClientCertPath: filepath.Join(c.CertDir, role+".pem"),
			ClientKeyPath:  filepath.Join(c.CertDir, role+"-key.pem"),
		},
	}, nil
}
