package adapter

import (
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/natsjs"
	"github.com/fireflycore/go-event-driven/saga"
)

// ApplicationConfig 是每个应用唯一的事件与分布式事务配置，身份和环境沿用应用部署配置。
// Enabled 控制事件/消息 Broker 能力；Transactions 可独立控制分布式事务开关（未指定时沿用 Enabled 保持 v0.0.3 兼容）。
type ApplicationConfig struct {
	Enabled       bool                          `json:"enabled"`
	URL           string                        `json:"url"`
	CertDir       string                        `json:"cert_dir"`
	Publisher     *PublishConfig                `json:"publisher,omitempty"`
	Subscriptions map[string]SubscriptionConfig `json:"subscriptions,omitempty"`
	Transactions  *TransactionConfig            `json:"transactions,omitempty"`
	Saga          *SagaConfig                   `json:"saga,omitempty"`
}

// TransactionConfig 独立控制分布式事务（Saga）开关。
// 当 ApplicationConfig.Enabled == false 且 Transactions.Enabled == true 时，仅启用纯本地/RPC 事务，不建立任何 NATS 连接。
type TransactionConfig struct {
	Enabled bool `json:"enabled"`
}

// SagaConfig 配置嵌入应用的持久化 Saga 编排与后台恢复参数（零值采用安全默认值）。
type SagaConfig struct {
	DefaultStepTimeout           time.Duration `json:"default_step_timeout,omitempty"`
	RetryBackoff                 time.Duration `json:"retry_backoff,omitempty"`
	LeaseDuration                time.Duration `json:"lease_duration,omitempty"`
	DefaultMaxForwardAttempts    int           `json:"default_max_forward_attempts,omitempty"`
	DefaultMaxCompensateAttempts int           `json:"default_max_compensate_attempts,omitempty"`
	WaitPollInterval             time.Duration `json:"wait_poll_interval,omitempty"`
	RecoveryPollInterval         time.Duration `json:"recovery_poll_interval,omitempty"`
	// RecoveryStepTimeout 分别限制每次数据库操作，不覆盖 RPC 步骤期限或整轮扫描。
	RecoveryStepTimeout time.Duration `json:"recovery_step_timeout,omitempty"`
	MaxRPCConcurrency   int           `json:"max_rpc_concurrency,omitempty"`
}

// PublishConfig 对本应用所有发布事件共用一个 Outbox 和 Relay。
type PublishConfig struct {
	Stream string `json:"stream"`
	Role   string `json:"role,omitempty"`
}

// SubscriptionConfig 按订阅组绑定部署资源，同组可以注册多个不同事件。
// Sources 逐事件指定可信生产者，避免为新增事件扩大其他事件的来源权限。
type SubscriptionConfig struct {
	Stream      string              `json:"stream"`
	Consumer    string              `json:"consumer"`
	Role        string              `json:"role,omitempty"`
	Sources     map[string][]string `json:"sources"`
	IntakeScope string              `json:"intake_scope,omitempty"`
}

func (c ApplicationConfig) eventsEnabled() bool {
	return c.Enabled
}

func (c ApplicationConfig) transactionsEnabled() bool {
	if c.Transactions != nil {
		return c.Transactions.Enabled
	}
	// 未显式提供 Transactions 配置时沿用 v0.0.3 行为。
	return c.Enabled
}

func (c ApplicationConfig) anyEnabled() bool {
	return c.eventsEnabled() || c.transactionsEnabled()
}

func (c ApplicationConfig) validate(catalog *Catalog, identity event.ProducerIdentity) error {
	if err := identity.Validate(); err != nil {
		return err
	}
	if catalog == nil {
		return fmt.Errorf("%w: event catalog is required", ErrInvalidConfig)
	}
	eventsOn := c.eventsEnabled()
	txOn := c.transactionsEnabled()

	hasBrokerDecls := len(catalog.publications) > 0 || len(catalog.groups) > 0
	hasTxDecls := len(catalog.sagaWorkflows) > 0 ||
		len(catalog.sagaParticipants) > 0 ||
		len(catalog.sagaRPCParticipants) > 0 ||
		len(catalog.rpcInvokers) > 0

	if !txOn && hasTxDecls {
		return fmt.Errorf("%w: catalog contains saga declarations while transactions are explicitly disabled", ErrInvalidConfig)
	}

	// 纯 RPC 事务模式：事件能力关闭时，拒绝任何普通事件、MESSAGE 步骤或 Broker 配置，不要求 URL/CertDir。
	if !eventsOn {
		if hasBrokerDecls || c.Publisher != nil || len(c.Subscriptions) > 0 {
			return fmt.Errorf("%w: event/message declarations or broker configuration require events enabled", ErrInvalidConfig)
		}
		if !hasTxDecls {
			return fmt.Errorf("%w: enabled transactions requires a saga workflow or participant", ErrInvalidConfig)
		}
		return c.validateRPCBindings(catalog)
	}

	if c.URL == "" || c.CertDir == "" {
		return fmt.Errorf("%w: events requires url/cert_dir", ErrInvalidConfig)
	}
	if (c.Publisher != nil) != (len(catalog.publications) > 0) {
		return fmt.Errorf("%w: publisher configuration must match publication declarations", ErrInvalidConfig)
	}
	if !hasBrokerDecls && !hasTxDecls {
		return fmt.Errorf("%w: enabled events requires a publication, subscription, or saga workflow", ErrInvalidConfig)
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
		bindings, err := catalog.bindings(group, identity.Env, config)
		if err != nil {
			return err
		}
		// 无需连接 Broker 即校验处理语义、来源和事务模式。
		for _, binding := range bindings {
			descriptor, err := catalog.registry.ValidateSubscription(binding.Subscription)
			if err != nil {
				return err
			}
			switch descriptor.Semantics {
			case event.SemanticsSnapshot, event.SemanticsCommand, event.SemanticsReply:
			default:
				return fmt.Errorf("%w: application handler requires SNAPSHOT, COMMAND, or REPLY semantics", ErrInvalidConfig)
			}
			for _, source := range binding.AllowedSourceAppIDs {
				if err := event.ValidateRouteSlot("source_app_id", source); err != nil {
					return err
				}
			}
		}
		if config.IntakeScope != "" && strings.ContainsAny(config.IntakeScope, " \t\r\n") {
			return fmt.Errorf("%w: invalid intake_scope", ErrInvalidConfig)
		}
		intake := config.intakeScope(identity.ServiceAppID, group)
		if previous, exists := intakes[intake]; exists {
			return fmt.Errorf("%w: groups %q and %q share an intake scope", ErrInvalidConfig, previous, group)
		}
		for _, subscriptions := range catalog.groups {
			for _, sub := range subscriptions {
				if sub.scope == intake {
					return fmt.Errorf("%w: intake scope %q conflicts with a handler scope", ErrInvalidConfig, intake)
				}
			}
		}
		intakes[intake] = group
	}
	if txOn {
		if err := c.validateRPCBindings(catalog); err != nil {
			return err
		}
	}
	return nil
}

func (c ApplicationConfig) validateRPCBindings(catalog *Catalog) error {
	for _, wf := range catalog.sagaWorkflows {
		for _, step := range wf.Steps {
			kind := step.Kind
			if kind == "" {
				if step.LocalExecute != nil {
					kind = saga.StepKindLocal
				} else {
					kind = saga.StepKindRemote
				}
			}
			if kind != saga.StepKindRemote {
				continue
			}
			transport := step.Transport
			if transport == "" {
				transport = saga.TransportMessage
			}
			if transport == saga.TransportRPC {
				if _, ok := catalog.rpcInvokers[step.RPCBinding]; !ok {
					return fmt.Errorf("%w: workflow %q step %q requires rpc binding %q",
						saga.ErrMissingRPCBinding, wf.Name, step.Name, step.RPCBinding)
				}
			}
		}
	}
	return nil
}

func (c SubscriptionConfig) intakeScope(appID, group string) string {
	if c.IntakeScope != "" {
		return c.IntakeScope
	}
	return appID + "." + group + ".intake"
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
