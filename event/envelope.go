package event

import (
	"crypto/sha256"
	"fmt"
	"strings"
	"time"

	"bytes"
	"encoding/json"
)

// SpecVersionV1 为本库 JSON Envelope 的协议版本。
const SpecVersionV1 = "1.0"

// Envelope 是基础库自己的事件信封，Payload 是调用方提供的原始字节。
// JSON 编码将 Payload 保存为 Base64 字符串；版本编码为十进制字符串，避免跨语言浮点精度损失。
// 领域载荷的格式由事件类型及其版本约定，本库不导入业务协议或生成代码。
type Envelope struct {
	// EventId 为全局唯一且不可变的事件标识（UUIDv7）。
	EventId string `json:"event_id"`
	// EventType 为已注册的逻辑事件类型名。
	EventType string `json:"event_type"`
	// PayloadVersion 为领域载荷结构版本号（如 v1）。
	PayloadVersion string `json:"payload_version,omitempty"`
	// SpecVersion 为事件信封协议版本号（当前固定为 1.0）。
	SpecVersion string `json:"spec_version"`
	// SourceAppId 为发布事件的稳定服务标识。
	SourceAppId string `json:"source_app_id"`
	// SourceInstanceId 为发布事件的来源实例标识。
	SourceInstanceId string `json:"source_instance_id,omitempty"`
	// SourceRegion 为发布事件的来源地区标识。
	SourceRegion string `json:"source_region,omitempty"`
	// InvokeAppId 为触发本次事件的上游调用方应用标识（归因用途）。
	InvokeAppId string `json:"invoke_app_id,omitempty"`
	// TenantId 为租户作用域标识（全局事件为空）。
	TenantId string `json:"tenant_id,omitempty"`
	// AggregateType 为归属业务聚合根类型名。
	AggregateType string `json:"aggregate_type"`
	// AggregateId 为归属业务聚合根标识。
	AggregateId string `json:"aggregate_id"`
	// AggregateVersion 为聚合版本号（追加事实允许为 0）。
	AggregateVersion uint64 `json:"aggregate_version,string"`
	// BaseVersion 为增量事件的基线版本号。
	BaseVersion uint64 `json:"base_version,string"`
	// OccurredAtMs 为业务事实发生的 UTC 毫秒时间戳。
	OccurredAtMs int64 `json:"occurred_at_ms"`
	// TraceId 为 W3C TraceContext 链路追踪标识。
	TraceId string `json:"trace_id,omitempty"`
	// SpanId 为发布侧当前 Span 标识。
	SpanId string `json:"span_id,omitempty"`
	// ActorUserId 为发起操作的用户归因标识（不含令牌）。
	ActorUserId string `json:"actor_user_id,omitempty"`
	// CorrelationId 为跨服务串联请求的业务关联标识。
	CorrelationId string `json:"correlation_id,omitempty"`
	// CausationId 为触发本事件的直接前置事件或命令标识。
	CausationId string `json:"causation_id,omitempty"`
	// Payload 为调用方序列化后的不可变业务载荷字节。
	Payload []byte `json:"payload"`
	// Extensions 为受白名单与敏感头拦截约束的扩展元数据。
	Extensions map[string]string `json:"extensions,omitempty"`
}

// ProducerIdentity 表示部署绑定的生产者服务身份。
// SourceAppId 来自服务部署绑定（ServiceAppId），不得与在线调用方 InvokeAppId 或 ActorUserId 混用。
type ProducerIdentity struct {
	// Env 为运行环境槽位标识（如 dev、prod）。
	Env string
	// ServiceAppId 为发布方的稳定服务名标识。
	ServiceAppId string
	// InstanceId 为发布方当前运行实例标识。
	InstanceId string
	// HomeRegion 为发布方所属权威地区标识。
	HomeRegion string
}

// Validate 校验生产者部署身份是否满足 Subject 槽位约束。
func (p ProducerIdentity) Validate() error {
	if err := ValidateRouteSlot("env", p.Env); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidProducerIdentity, err)
	}
	if err := ValidateRouteSlot("source_app_id", p.ServiceAppId); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidProducerIdentity, err)
	}
	return nil
}

// AggregateRef 表示事件归属的业务聚合完整身份与单调版本号。
type AggregateRef struct {
	// Type 为聚合根类型名。
	Type string
	// Id 为聚合根业务主键。
	Id string
	// Version 为聚合当前单调版本号（追加事实允许为 0）。
	Version uint64
	// BaseVersion 为增量事件对应的前序基线版本号。
	BaseVersion uint64
}

// Attribution 表示可选的归因与链路追踪上下文。
// 仅承载可信归因与 W3C Trace 标识，严禁携带在线 Token 或短期签名。
type Attribution struct {
	// InvokeAppId 为上游调用方应用标识。
	InvokeAppId string
	// ActorUserId 为操作人用户标识。
	ActorUserId string
	// TraceId 为 W3C Trace 标识。
	TraceId string
	// SpanId 为当前 Span 标识。
	SpanId string
	// CorrelationId 为跨服务业务关联标识。
	CorrelationId string
	// CausationId 为直接因果事件标识。
	CausationId string
}

// BuildInput 为构建不可变 EventEnvelope 与确定 Subject 所需的输入。
type BuildInput struct {
	// EventId 可选：为空时自动生成 UUIDv7；非空时严格校验为规范 UUIDv7。
	EventId string
	// OccurredAt 可选：为零值时使用当前 UTC 时间。
	OccurredAt time.Time
	// Scope 必填：必须通过 TenantScope(...) 或 GlobalScope() 显式构造。
	Scope Scope
	// Aggregate 必填：聚合类型、完整隔离维度聚合键及单调版本号。
	Aggregate AggregateRef
	// Attribution 可选：调用方归因、操作人归因与链路信息。
	Attribution Attribution
	// Extensions 可选：受白名单与敏感头拦截约束的扩展元数据。
	Extensions map[string]string
}

// PreparedEvent 保存构建时的完整事件快照。
// 公共字段可读，但落盘前会核验它们与 EnvelopeBytes 一致，避免修改索引后投递另一份事件。
// 供 Outbox 在业务事务内直接持久化 EnvelopeBytes 与 Subject，后续 Relay 重试不再重建事件身份。
type PreparedEvent struct {
	// EventId 为冻结后的全局唯一事件标识。
	EventId string
	// Subject 为计算确定的目标 NATS Subject。
	Subject string
	// EventType 为已注册逻辑事件类型名。
	EventType string
	// AggregateType 为聚合根类型名。
	AggregateType string
	// AggregateId 为聚合根标识。
	AggregateId string
	// AggregateVersion 为聚合版本号。
	AggregateVersion uint64
	// Envelope 为冻结后的事件信封结构。
	Envelope *Envelope
	// EnvelopeBytes 为不可变的信封 JSON 序列化字节。
	EnvelopeBytes []byte

	// builtSubject 保存构建期原始 Subject，防止写入前被篡改。
	builtSubject string
	// builtDigest 保存构建期 EnvelopeBytes 摘要，防止写入前被篡改。
	builtDigest [32]byte
}

// BuilderOption 配置 Builder 的可选参数。
type BuilderOption func(*Builder) error

// WithExtensionWhitelist 配置允许写入 Envelope.Extensions 的扩展键白名单。
func WithExtensionWhitelist(allowedKeys ...string) BuilderOption {
	return func(b *Builder) error {
		policy, err := NewExtensionPolicy(allowedKeys...)
		if err != nil {
			return err
		}
		b.extPolicy = policy
		return nil
	}
}

// WithClock 注入自定义时钟，便于确定性测试。
func WithClock(now func() time.Time) BuilderOption {
	return func(b *Builder) error {
		if now != nil {
			b.now = now
		}
		return nil
	}
}

// Builder 负责按部署绑定身份、EventDescriptor 与白名单规则构建不可变事件产物。
type Builder struct {
	// identity 为发布方部署绑定的稳定服务与地区身份。
	identity ProducerIdentity
	// registry 为已冻结的事件类型契约注册表。
	registry *Registry
	// extPolicy 为扩展字段白名单与敏感头拦截策略。
	extPolicy *ExtensionPolicy
	// now 为统一 UTC 时钟函数。
	now func() time.Time
}

// NewBuilder 创建事件构建器。
func NewBuilder(identity ProducerIdentity, registry *Registry, opts ...BuilderOption) (*Builder, error) {
	if err := identity.Validate(); err != nil {
		return nil, err
	}
	if registry == nil {
		return nil, fmt.Errorf("%w: nil registry", ErrInvalidDescriptor)
	}
	b := &Builder{
		identity:  identity,
		registry:  registry,
		extPolicy: &ExtensionPolicy{},
		now:       func() time.Time { return time.Now().UTC() },
	}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(b); err != nil {
			return nil, err
		}
	}
	return b, nil
}

// Build 按显式 event_type 与原始载荷字节构建事件，防御性拷贝载荷与扩展字段。
// 业务结构的序列化由调用方完成；重试沿用首次得到的 EnvelopeBytes 与 Subject。
func (b *Builder) Build(eventType string, payload []byte, input BuildInput) (*PreparedEvent, error) {
	desc, err := b.registry.LookupByEventType(eventType)
	if err != nil {
		return nil, err
	}
	if err := desc.AllowsScope(input.Scope); err != nil {
		return nil, err
	}
	if err := desc.ValidateAggregate(input.Aggregate); err != nil {
		return nil, err
	}
	if err := validateAttribution(input.Attribution); err != nil {
		return nil, err
	}
	sanitizedExt, err := b.extPolicy.SanitizeAndValidate(input.Extensions)
	if err != nil {
		return nil, err
	}

	eventId := input.EventId
	if eventId == "" {
		eventId, err = NewEventId()
		if err != nil {
			return nil, err
		}
	} else if err := ValidateEventId(eventId); err != nil {
		return nil, err
	}

	occurredAt := input.OccurredAt
	if occurredAt.IsZero() {
		occurredAt = b.now().UTC()
	} else {
		occurredAt = occurredAt.UTC()
	}
	occurredAtMs := occurredAt.UnixMilli()
	if occurredAtMs <= 0 {
		return nil, fmt.Errorf("%w: occurred_at_ms=%d", ErrInvalidOccurredAt, occurredAtMs)
	}

	subject, err := BuildSubject(SubjectParts{
		Env:           b.identity.Env,
		ProviderAppId: b.identity.ServiceAppId,
		Domain:        desc.Domain,
		EventName:     desc.EventName,
		MajorVersion:  desc.MajorVersion,
		Scope:         input.Scope,
	})
	if err != nil {
		return nil, err
	}

	env := &Envelope{
		EventId:          eventId,
		EventType:        desc.EventType,
		PayloadVersion:   fmt.Sprintf("v%d", desc.MajorVersion),
		SpecVersion:      SpecVersionV1,
		SourceAppId:      b.identity.ServiceAppId,
		SourceInstanceId: b.identity.InstanceId,
		SourceRegion:     b.identity.HomeRegion,
		InvokeAppId:      input.Attribution.InvokeAppId,
		TenantId:         input.Scope.TenantId(),
		AggregateType:    input.Aggregate.Type,
		AggregateId:      input.Aggregate.Id,
		AggregateVersion: input.Aggregate.Version,
		BaseVersion:      input.Aggregate.BaseVersion,
		OccurredAtMs:     occurredAtMs,
		TraceId:          input.Attribution.TraceId,
		SpanId:           input.Attribution.SpanId,
		ActorUserId:      input.Attribution.ActorUserId,
		CorrelationId:    input.Attribution.CorrelationId,
		CausationId:      input.Attribution.CausationId,
		Payload:          bytes.Clone(payload),
		Extensions:       sanitizedExt,
	}

	envBytes, err := MarshalEnvelope(env)
	if err != nil {
		return nil, err
	}

	return &PreparedEvent{
		EventId:          eventId,
		Subject:          subject,
		EventType:        desc.EventType,
		AggregateType:    input.Aggregate.Type,
		AggregateId:      input.Aggregate.Id,
		AggregateVersion: input.Aggregate.Version,
		Envelope:         env,
		EnvelopeBytes:    envBytes,
		builtSubject:     subject,
		builtDigest:      sha256.Sum256(envBytes),
	}, nil
}

// Validate 核验公开字段、Envelope 及已编码快照一致，供 Outbox 写入前调用。
func (p *PreparedEvent) Validate() error {
	if p == nil || p.Envelope == nil {
		return fmt.Errorf("%w: missing prepared envelope", ErrInvalidPayload)
	}
	decoded, err := UnmarshalEnvelope(p.EnvelopeBytes)
	if err != nil {
		return err
	}
	if _, err := ToSignedVersion(p.AggregateVersion); err != nil {
		return err
	}
	if p.Subject != p.builtSubject || sha256.Sum256(p.EnvelopeBytes) != p.builtDigest {
		return fmt.Errorf("%w: prepared routing or encoded snapshot changed after build", ErrEnvelopeMismatch)
	}
	if p.EventId != decoded.EventId || p.EventType != decoded.EventType ||
		p.AggregateType != decoded.AggregateType || p.AggregateId != decoded.AggregateId ||
		p.AggregateVersion != decoded.AggregateVersion {
		return fmt.Errorf("%w: prepared metadata differs from envelope bytes", ErrEnvelopeMismatch)
	}
	snapshot, err := json.Marshal(decoded)
	if err != nil {
		return fmt.Errorf("%w: encode envelope snapshot: %v", ErrInvalidPayload, err)
	}
	current, err := MarshalEnvelope(p.Envelope)
	if err != nil {
		return err
	}
	if !bytes.Equal(snapshot, current) {
		return fmt.Errorf("%w: prepared envelope differs from envelope bytes", ErrEnvelopeMismatch)
	}
	return validateEnvelopeSubject(decoded, p.Subject)
}

func validateAttribution(attr Attribution) error {
	if attr.InvokeAppId != "" && strings.ContainsAny(attr.InvokeAppId, " \t\r\n") {
		return fmt.Errorf("%w: invoke_app_id contains whitespace", ErrInvalidProducerIdentity)
	}
	if attr.ActorUserId != "" && strings.ContainsAny(attr.ActorUserId, " \t\r\n") {
		return fmt.Errorf("%w: actor_user_id contains whitespace", ErrInvalidProducerIdentity)
	}
	if attr.TraceId != "" && !isHexString(attr.TraceId, 32) {
		return fmt.Errorf("%w: trace_id must be 32 lowercase hex chars", ErrInvalidTraceContext)
	}
	if attr.SpanId != "" && !isHexString(attr.SpanId, 16) {
		return fmt.Errorf("%w: span_id must be 16 lowercase hex chars", ErrInvalidTraceContext)
	}
	if attr.CorrelationId != "" && strings.ContainsAny(attr.CorrelationId, " \t\r\n") {
		return fmt.Errorf("%w: correlation_id contains whitespace", ErrInvalidTraceContext)
	}
	if attr.CausationId != "" && strings.ContainsAny(attr.CausationId, " \t\r\n") {
		return fmt.Errorf("%w: causation_id contains whitespace", ErrInvalidTraceContext)
	}
	return nil
}

func isHexString(s string, expectedLen int) bool {
	if len(s) != expectedLen {
		return false
	}
	allZero := true
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c != '0' {
			allZero = false
		}
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return !allZero
}
