package event

import (
	"fmt"
	"strings"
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
	// SemanticsCommand 表示事务/流程步骤执行、补偿或查证意图消息；消费端须绑定持久化步骤仲裁，不套用 SNAPSHOT 旧版本跳过规则。
	SemanticsCommand ConsumptionSemantics = "COMMAND"
	// SemanticsReply 表示事务/流程步骤执行、补偿或查证结果回传消息；消费端须绑定持久化编排器核验并推进状态机，不套用 SNAPSHOT 旧版本跳过规则。
	SemanticsReply ConsumptionSemantics = "REPLY"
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
// SNAPSHOT、DELTA 与 INVALIDATION 依赖聚合状态单调版本；COMMAND 与 REPLY 亦要求正数尝试/状态序号（>= 1）以保持信封兼容。
func (d EventDescriptor) RequiresOrder() bool {
	return d.Semantics == SemanticsSnapshot ||
		d.Semantics == SemanticsDelta ||
		d.Semantics == SemanticsInvalidation ||
		d.Semantics == SemanticsCommand ||
		d.Semantics == SemanticsReply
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
	case SemanticsSnapshot, SemanticsDelta, SemanticsInvalidation, SemanticsCommand, SemanticsReply:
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
