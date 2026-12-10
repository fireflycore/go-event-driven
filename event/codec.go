package event

import (
	"fmt"
	"strings"

	"encoding/json"
)

// ValidateEnvelope 校验 EventEnvelope 的基本字段完整性、版本边界、身份语义与扩展安全边界。
func ValidateEnvelope(env *Envelope) error {
	if env == nil {
		return fmt.Errorf("%w: nil envelope", ErrInvalidPayload)
	}
	if err := ValidateEventID(env.EventID); err != nil {
		return err
	}
	if strings.TrimSpace(env.EventType) == "" || containsForbiddenSubjectChars(env.EventType) {
		return fmt.Errorf("%w: invalid event_type %q", ErrInvalidDescriptor, env.EventType)
	}
	if env.SpecVersion != SpecVersionV1 {
		return fmt.Errorf("%w: expected %q, got %q", ErrInvalidSpecVersion, SpecVersionV1, env.SpecVersion)
	}
	if err := ValidateRouteSlot("source_app_id", env.SourceAppID); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidProducerIdentity, err)
	}
	if env.TenantID != "" {
		if err := ValidateTenantID(env.TenantID); err != nil {
			return err
		}
	}
	if strings.TrimSpace(env.AggregateType) == "" || strings.ContainsAny(env.AggregateType, " \t\r\n") {
		return fmt.Errorf("%w: aggregate_type is required without whitespace", ErrInvalidAggregate)
	}
	if strings.TrimSpace(env.AggregateID) == "" || strings.ContainsAny(env.AggregateID, " \t\r\n") {
		return fmt.Errorf("%w: aggregate_id is required without whitespace", ErrInvalidAggregate)
	}
	if err := ValidateAggregateVersion(env.AggregateVersion, false); err != nil {
		return err
	}
	if _, err := ToSignedVersion(env.BaseVersion); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidBaseVersion, err)
	}
	if env.OccurredAtMs <= 0 {
		return fmt.Errorf("%w: occurred_at_ms=%d", ErrInvalidOccurredAt, env.OccurredAtMs)
	}
	if err := validateAttribution(Attribution{
		InvokeAppID:   env.InvokeAppID,
		ActorUserID:   env.ActorUserID,
		TraceID:       env.TraceID,
		SpanID:        env.SpanID,
		CorrelationID: env.CorrelationID,
		CausationID:   env.CausationID,
	}); err != nil {
		return err
	}
	if err := ValidateEnvelopeExtensions(env.Extensions); err != nil {
		return err
	}
	return nil
}

// ValidateEnvelopeBinding 核验 Envelope、EventDescriptor 与 Subject 三者的身份、路由、作用域和版本一致性。
// 消费端不应仅信任 Envelope 自报字段，而应结合受控 Subject 与注册表共同核验。
func ValidateEnvelopeBinding(env *Envelope, desc EventDescriptor, subject string) error {
	if err := ValidateEnvelope(env); err != nil {
		return err
	}
	if err := desc.Validate(); err != nil {
		return err
	}
	parts, err := ParseSubject(subject)
	if err != nil {
		return err
	}
	if env.EventType != desc.EventType {
		return fmt.Errorf("%w: envelope event_type %q != descriptor %q", ErrEnvelopeMismatch, env.EventType, desc.EventType)
	}
	if env.SourceAppID != parts.ProviderAppID {
		return fmt.Errorf("%w: envelope source_app_id %q != subject provider_app_id %q",
			ErrEnvelopeMismatch, env.SourceAppID, parts.ProviderAppID)
	}
	if parts.Domain != desc.Domain || parts.EventName != desc.EventName || parts.MajorVersion != desc.MajorVersion {
		return fmt.Errorf("%w: subject route %s.%s.v%d != descriptor %s.%s.v%d",
			ErrEnvelopeMismatch, parts.Domain, parts.EventName, parts.MajorVersion, desc.Domain, desc.EventName, desc.MajorVersion)
	}
	if err := desc.AllowsScope(parts.Scope); err != nil {
		return err
	}
	if parts.Scope.IsGlobal() {
		if env.TenantID != "" {
			return fmt.Errorf("%w: global subject cannot carry tenant_id %q", ErrEnvelopeMismatch, env.TenantID)
		}
	} else if env.TenantID != parts.Scope.TenantID() {
		return fmt.Errorf("%w: envelope tenant_id %q != subject tenant %q", ErrEnvelopeMismatch, env.TenantID, parts.Scope.TenantID())
	}

	return desc.ValidateAggregate(AggregateRef{
		Type:        env.AggregateType,
		ID:          env.AggregateID,
		Version:     env.AggregateVersion,
		BaseVersion: env.BaseVersion,
	})
}

// MarshalEnvelope 校验并以 JSON 编码本库 Envelope；Payload 字节不作领域解码。
func MarshalEnvelope(env *Envelope) ([]byte, error) {
	if err := ValidateEnvelope(env); err != nil {
		return nil, err
	}
	data, err := json.Marshal(env)
	if err != nil {
		return nil, fmt.Errorf("%w: marshal envelope: %v", ErrInvalidPayload, err)
	}
	return data, nil
}

// UnmarshalEnvelope 反序列化并校验 EventEnvelope。
func UnmarshalEnvelope(data []byte) (*Envelope, error) {
	if len(data) == 0 {
		return nil, fmt.Errorf("%w: empty envelope bytes", ErrInvalidPayload)
	}
	env := &Envelope{}
	if err := json.Unmarshal(data, env); err != nil {
		return nil, fmt.Errorf("%w: unmarshal envelope: %v", ErrInvalidPayload, err)
	}
	if err := ValidateEnvelope(env); err != nil {
		return nil, err
	}
	return env, nil
}

// validateEnvelopeSubject 校验路由、提供方、租户和稳定类型的对应关系。
func validateEnvelopeSubject(env *Envelope, subject string) error {
	parts, err := ParseSubject(subject)
	if err != nil {
		return err
	}
	if err := validateEventTypeRoute(env.EventType, parts.Domain, parts.EventName, parts.MajorVersion); err != nil {
		return fmt.Errorf("%w: %v", ErrEnvelopeMismatch, err)
	}
	if env.SourceAppID != parts.ProviderAppID || env.TenantID != parts.Scope.TenantID() {
		return fmt.Errorf("%w: provider or tenant differs from subject", ErrEnvelopeMismatch)
	}
	return nil
}
