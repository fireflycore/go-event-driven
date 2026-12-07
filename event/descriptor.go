package event

import (
	"fmt"
	"strings"
	"sync"
)

// ConsumptionSemantics 声明事件消费语义，禁止对所有事件一刀切使用跳版本过滤。
type ConsumptionSemantics string

const (
	// SemanticsSnapshot 表示完整状态快照，可按完整聚合键执行单调版本 CAS 覆盖。
	SemanticsSnapshot ConsumptionSemantics = "SNAPSHOT"
	// SemanticsDelta 表示单次增量差异；首批 M1 保留描述但拒绝订阅装配。
	SemanticsDelta ConsumptionSemantics = "DELTA"
	// SemanticsInvalidation 表示失效通知；仅在绑定满足水位与版本 CAS 的业务快照端口后允许订阅。
	SemanticsInvalidation ConsumptionSemantics = "INVALIDATION"
)

// ScopePolicy 限制某类事件允许使用的事实作用域。
type ScopePolicy uint8

const (
	ScopePolicyUnspecified ScopePolicy = iota
	// ScopePolicyTenantOnly 仅允许租户作用域事实。
	ScopePolicyTenantOnly
	// ScopePolicyGlobalOnly 仅允许显式全局作用域事实。
	ScopePolicyGlobalOnly
	// ScopePolicyAny 同时允许显式租户或显式全局作用域事实（仍禁止未声明作用域）。
	ScopePolicyAny
)

// HandlerMode 表示订阅在消费端固定的处理模式。
type HandlerMode string

const (
	// HandlerModeTransactional 纯本地 DB 事务投影/状态更新模式。
	HandlerModeTransactional HandlerMode = "TRANSACTIONAL"
	// HandlerModeEffect 外部副作用（Redis/SMTP/HTTP/RPC）模式。
	HandlerModeEffect HandlerMode = "EFFECT"
)

// EventDescriptor 显式绑定稳定事件类型、主版本、Subject 路由及消费语义。
// 领域载荷是由调用方编解码的普通字节，不依赖特定消息类型或协议仓库。
type EventDescriptor struct {
	// EventType 为稳定事件类型标识，例如 "lhdht.user.disabled.v1"。
	// 必须与 Domain、EventName、MajorVersion 路由一致。
	EventType string
	// MajorVersion 主版本号（>= 1），对应 Subject 第六槽位 v<MajorVersion>。
	MajorVersion uint32
	// Domain 对应 Subject 第四槽位。
	Domain string
	// EventName 对应 Subject 第五槽位（过去时业务事实名）。
	EventName string
	// SchemaDigest 可选 Schema 摘要，用于启动绑定核对。
	SchemaDigest string
	// Semantics 显式声明消费语义（SNAPSHOT / DELTA / INVALIDATION）。
	Semantics ConsumptionSemantics
	// ScopePolicy 显式声明允许的事实作用域策略。
	ScopePolicy ScopePolicy
	// AggregateType 可选：若非空，构建事件时校验 aggregate_type 必须一致。
	AggregateType string
	// AggregateKeySeparator 聚合多维隔离键分隔符（默认 ":"）。
	AggregateKeySeparator string
	// MinAggregateKeyParts 可选：若 > 1，要求 aggregate_id 按分隔符拆分后至少包含指定数量非空维度
	// （例如 app_user 要求 app_id:user_id 至少 2 维，防跨应用版本串线）。
	MinAggregateKeyParts int
}

// RequiresOrder 返回该事件是否带有顺序/版本语义。
// SNAPSHOT、DELTA 与 INVALIDATION 均依赖单调聚合版本，aggregate_version 不得为 0。
func (d EventDescriptor) RequiresOrder() bool {
	return d.Semantics == SemanticsSnapshot ||
		d.Semantics == SemanticsDelta ||
		d.Semantics == SemanticsInvalidation
}

// Validate 校验 EventDescriptor 自身的完整性与路由一致性。
func (d EventDescriptor) Validate() error {
	if err := ValidateRouteSlot("domain", d.Domain); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidDescriptor, err)
	}
	if err := ValidateRouteSlot("event_name", d.EventName); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidDescriptor, err)
	}
	if d.MajorVersion == 0 {
		return fmt.Errorf("%w: major_version must be >= 1", ErrInvalidDescriptor)
	}
	if err := validateEventTypeRoute(d.EventType, d.Domain, d.EventName, d.MajorVersion); err != nil {
		return err
	}
	if d.SchemaDigest != "" && strings.ContainsAny(d.SchemaDigest, " \t\r\n") {
		return fmt.Errorf("%w: schema_digest must not contain whitespace", ErrInvalidDescriptor)
	}
	switch d.Semantics {
	case SemanticsSnapshot, SemanticsDelta, SemanticsInvalidation:
	default:
		return fmt.Errorf("%w: unsupported semantics %q", ErrInvalidDescriptor, d.Semantics)
	}
	switch d.ScopePolicy {
	case ScopePolicyTenantOnly, ScopePolicyGlobalOnly, ScopePolicyAny:
	default:
		return fmt.Errorf("%w: explicit scope_policy is required", ErrInvalidDescriptor)
	}
	if d.AggregateType != "" && strings.ContainsAny(d.AggregateType, " \t\r\n") {
		return fmt.Errorf("%w: aggregate_type must not contain whitespace", ErrInvalidDescriptor)
	}
	if d.MinAggregateKeyParts < 0 {
		return fmt.Errorf("%w: min_aggregate_key_parts cannot be negative", ErrInvalidDescriptor)
	}
	return nil
}

// AllowsScope 校验给定事实作用域是否符合 Descriptor 的作用域策略。
func (d EventDescriptor) AllowsScope(scope Scope) error {
	if err := scope.Validate(); err != nil {
		return err
	}
	switch d.ScopePolicy {
	case ScopePolicyTenantOnly:
		if scope.IsGlobal() {
			return fmt.Errorf("%w: event %q forbids global scope", ErrScopeRequired, d.EventType)
		}
	case ScopePolicyGlobalOnly:
		if !scope.IsGlobal() {
			return fmt.Errorf("%w: event %q requires global scope", ErrScopeRequired, d.EventType)
		}
	case ScopePolicyAny:
		return nil
	default:
		return fmt.Errorf("%w: invalid scope policy", ErrInvalidDescriptor)
	}
	return nil
}

// ValidateAggregate 校验聚合引用是否满足 Descriptor 的类型、隔离维度及版本约束。
func (d EventDescriptor) ValidateAggregate(ref AggregateRef) error {
	if strings.TrimSpace(ref.Type) == "" || strings.ContainsAny(ref.Type, " \t\r\n") {
		return fmt.Errorf("%w: aggregate_type is required without whitespace", ErrInvalidAggregate)
	}
	if d.AggregateType != "" && ref.Type != d.AggregateType {
		return fmt.Errorf("%w: expected aggregate_type %q, got %q", ErrInvalidAggregate, d.AggregateType, ref.Type)
	}
	if strings.TrimSpace(ref.ID) == "" || strings.ContainsAny(ref.ID, " \t\r\n") {
		return fmt.Errorf("%w: aggregate_id is required without whitespace", ErrInvalidAggregate)
	}
	if d.MinAggregateKeyParts > 1 {
		sep := d.AggregateKeySeparator
		if sep == "" {
			sep = ":"
		}
		parts := strings.Split(ref.ID, sep)
		if len(parts) < d.MinAggregateKeyParts {
			return fmt.Errorf("%w: aggregate_id %q requires at least %d dimensions separated by %q",
				ErrInvalidAggregate, ref.ID, d.MinAggregateKeyParts, sep)
		}
		for _, part := range parts {
			if strings.TrimSpace(part) == "" {
				return fmt.Errorf("%w: aggregate_id %q contains empty dimension segment", ErrInvalidAggregate, ref.ID)
			}
		}
	}
	if err := ValidateAggregateVersion(ref.Version, d.RequiresOrder()); err != nil {
		return err
	}
	if _, err := ToSignedVersion(ref.BaseVersion); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidBaseVersion, err)
	}
	if d.Semantics == SemanticsDelta {
		if ref.BaseVersion >= ref.Version {
			return fmt.Errorf("%w: DELTA event requires base_version (%d) < aggregate_version (%d)",
				ErrInvalidBaseVersion, ref.BaseVersion, ref.Version)
		}
		if ref.Version > 1 && ref.BaseVersion == 0 {
			return fmt.Errorf("%w: DELTA event with aggregate_version=%d requires base_version > 0",
				ErrInvalidBaseVersion, ref.Version)
		}
	} else if ref.BaseVersion != 0 {
		return fmt.Errorf("%w: non-DELTA event must not set base_version (%d)", ErrInvalidBaseVersion, ref.BaseVersion)
	}
	return nil
}

type routeKey struct {
	domain       string
	eventName    string
	majorVersion uint32
}

// Registry 维护启动期注册的事件描述映射表，防御重复注册与路由/类型冲突。
type Registry struct {
	mu          sync.RWMutex
	byEventType map[string]EventDescriptor
	byRoute     map[routeKey]EventDescriptor
}

// NewRegistry 创建空的事件描述注册表。
func NewRegistry() *Registry {
	return &Registry{
		byEventType: make(map[string]EventDescriptor),
		byRoute:     make(map[routeKey]EventDescriptor),
	}
}

// Register 注册事件描述，拒绝非法描述、重复注册及冲突映射。
func (r *Registry) Register(desc EventDescriptor) error {
	if err := desc.Validate(); err != nil {
		return err
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if existing, exists := r.byEventType[desc.EventType]; exists {
		if existing == desc {
			return fmt.Errorf("%w: event_type %q already registered", ErrDuplicateDescriptor, desc.EventType)
		}
		return fmt.Errorf("%w: event_type %q has a different descriptor", ErrDescriptorConflict, desc.EventType)
	}
	rk := routeKey{
		domain:       desc.Domain,
		eventName:    desc.EventName,
		majorVersion: desc.MajorVersion,
	}
	if existing, exists := r.byRoute[rk]; exists {
		return fmt.Errorf("%w: route %s.%s.v%d already bound to %q",
			ErrDescriptorConflict, desc.Domain, desc.EventName, desc.MajorVersion, existing.EventType)
	}

	r.byEventType[desc.EventType] = desc
	r.byRoute[rk] = desc
	return nil
}

// LookupByEventType 按稳定 event_type 查找已注册的事件描述。
func (r *Registry) LookupByEventType(eventType string) (EventDescriptor, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	desc, ok := r.byEventType[eventType]
	if !ok {
		return EventDescriptor{}, fmt.Errorf("%w: event_type %q", ErrUnregisteredEvent, eventType)
	}
	return desc, nil
}

// LookupByRoute 按 Subject 路由三元组查找已注册的事件描述。
func (r *Registry) LookupByRoute(domain, eventName string, majorVersion uint32) (EventDescriptor, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	desc, ok := r.byRoute[routeKey{
		domain:       domain,
		eventName:    eventName,
		majorVersion: majorVersion,
	}]
	if !ok {
		return EventDescriptor{}, fmt.Errorf("%w: route %s.%s.v%d", ErrUnregisteredEvent, domain, eventName, majorVersion)
	}
	return desc, nil
}

// SubscriptionCapabilities 声明消费端实际已装配的恢复与保护能力。
// 未满足必需能力时，订阅装配必须明确拒绝，绝不误报已支持。
type SubscriptionCapabilities struct {
	// HasWatermarkedSnapshotPort 表示 INVALIDATION 已绑定满足同版本域水位校验与本地版本 CAS 的权威快照端口。
	HasWatermarkedSnapshotPort bool
	// HasDeltaGapRecovery 表示 DELTA 具备持久化缺口缓冲/连续应用恢复器或带版本水位的快照修复。
	// 注意：M1 阶段尚未启用 DELTA 消费路径，仍会在 ValidateSubscription 中被拒绝。
	HasDeltaGapRecovery bool

	// EffectHandler 必需的三项恢复能力（R09）：结果分类、恢复策略与恢复执行器。
	HasEffectResultClassifier bool
	HasEffectRecoveryPolicy   bool
	HasEffectRecoveryExecutor bool

	// MaxDeliver 表示 Consumer 投递次数配置：-1（或 0 视为默认 -1）表示由 SDK 持久预算隔离；
	// 若配置有限正整数（> 0），必须同时满足 HasPersistentMaxDeliverAdvisory 与 HasOriginalMessageRecovery（R11）。
	MaxDeliver                      int
	HasPersistentMaxDeliverAdvisory bool
	HasOriginalMessageRecovery      bool
}

// SubscriptionDescriptor 描述一条逻辑订阅的稳定职责、事件类型、Handler 模式与能力声明。
type SubscriptionDescriptor struct {
	// ConsumerScope 稳定逻辑业务职责 ID，不随实例、durable 名称或发布版本变化。
	ConsumerScope string
	// EventType 订阅目标事件类型（须已注册）。
	EventType string
	// HandlerMode 固定消费模式（TRANSACTIONAL / EFFECT）。
	HandlerMode HandlerMode
	// Capabilities 本订阅实际已绑定的恢复能力。
	Capabilities SubscriptionCapabilities
}

// ValidateSubscription 在订阅注册/启动前执行能力门控校验。
func (r *Registry) ValidateSubscription(sub SubscriptionDescriptor) (EventDescriptor, error) {
	if strings.TrimSpace(sub.ConsumerScope) == "" || strings.ContainsAny(sub.ConsumerScope, " \t\r\n") {
		return EventDescriptor{}, fmt.Errorf("%w: consumer_scope is required without whitespace", ErrInvalidSubscription)
	}
	switch sub.HandlerMode {
	case HandlerModeTransactional, HandlerModeEffect:
	default:
		return EventDescriptor{}, fmt.Errorf("%w: invalid handler_mode %q", ErrInvalidSubscription, sub.HandlerMode)
	}
	if sub.Capabilities.MaxDeliver < -1 {
		return EventDescriptor{}, fmt.Errorf("%w: max_deliver must be -1 (unlimited), 0 (default), or > 0", ErrInvalidSubscription)
	}

	desc, err := r.LookupByEventType(sub.EventType)
	if err != nil {
		return EventDescriptor{}, err
	}

	// M1 能力门控：DELTA 首批明确拒绝，避免缺口消息占满 MaxAckPending。
	switch desc.Semantics {
	case SemanticsSnapshot:
		// M1 首批可用路径。
	case SemanticsDelta:
		return EventDescriptor{}, fmt.Errorf("%w: DELTA subscription for %q is disabled in M1", ErrUnsupportedSemantics, desc.EventType)
	case SemanticsInvalidation:
		if !sub.Capabilities.HasWatermarkedSnapshotPort {
			return EventDescriptor{}, fmt.Errorf("%w: INVALIDATION subscription for %q requires watermarked snapshot port with version CAS",
				ErrMissingCapability, desc.EventType)
		}
	default:
		return EventDescriptor{}, fmt.Errorf("%w: %q", ErrUnsupportedSemantics, desc.Semantics)
	}

	// R09 能力门控：EffectHandler 缺少结果分类、恢复策略或恢复执行器任一项均拒绝装配。
	if sub.HandlerMode == HandlerModeEffect {
		if !sub.Capabilities.HasEffectResultClassifier ||
			!sub.Capabilities.HasEffectRecoveryPolicy ||
			!sub.Capabilities.HasEffectRecoveryExecutor {
			return EventDescriptor{}, fmt.Errorf("%w: EFFECT subscription for %q requires result classifier, recovery policy, and recovery executor",
				ErrMissingCapability, desc.EventType)
		}
	}

	// R11 能力门控：有限 MaxDeliver 必须同时具备持久化 advisory 接收与原消息恢复能力。
	if sub.Capabilities.MaxDeliver > 0 {
		if !sub.Capabilities.HasPersistentMaxDeliverAdvisory || !sub.Capabilities.HasOriginalMessageRecovery {
			return EventDescriptor{}, fmt.Errorf("%w: finite max_deliver=%d for %q requires persistent MaxDeliveries advisory receiver and original message recovery",
				ErrMissingCapability, sub.Capabilities.MaxDeliver, desc.EventType)
		}
	}

	return desc, nil
}

func validateEventTypeRoute(eventType, domain, eventName string, majorVersion uint32) error {
	if eventType == "" || containsForbiddenSubjectChars(eventType) {
		return fmt.Errorf("%w: invalid event_type %q", ErrInvalidDescriptor, eventType)
	}
	parts := strings.Split(eventType, ".")
	if len(parts) < 3 {
		return fmt.Errorf("%w: event_type %q must contain at least domain.event_name.v<major>", ErrInvalidDescriptor, eventType)
	}
	for _, p := range parts {
		if err := ValidateRouteSlot("event_type segment", p); err != nil {
			return fmt.Errorf("%w: invalid event_type %q: %v", ErrInvalidDescriptor, eventType, err)
		}
	}
	expectedSuffix := fmt.Sprintf("%s.%s.v%d", domain, eventName, majorVersion)
	actualSuffix := strings.Join(parts[len(parts)-3:], ".")
	if actualSuffix != expectedSuffix {
		return fmt.Errorf("%w: event_type %q suffix %q does not match route %q",
			ErrInvalidDescriptor, eventType, actualSuffix, expectedSuffix)
	}
	return nil
}
