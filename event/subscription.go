package event

import (
	"fmt"
	"strings"
)

// SubscriptionCapabilities 声明消费端实际已装配的恢复与保护能力。
// 未满足必需能力时，订阅装配必须明确拒绝，绝不误报已支持。
type SubscriptionCapabilities struct {
	// HasWatermarkedSnapshotPort 表示 INVALIDATION 已绑定满足同版本域水位校验与本地版本 CAS 的权威快照端口。
	HasWatermarkedSnapshotPort bool
	// HasDeltaGapRecovery 表示 DELTA 具备持久化缺口缓冲/连续应用恢复器或带版本水位的快照修复。
	HasDeltaGapRecovery bool

	// HasEffectResultClassifier 表示 EffectHandler 已装配外部副作用结果分类器。
	HasEffectResultClassifier bool
	// HasEffectRecoveryPolicy 表示 EffectHandler 已装配显式恢复策略。
	HasEffectRecoveryPolicy bool
	// HasEffectRecoveryExecutor 表示 EffectHandler 已装配持久化恢复执行器。
	HasEffectRecoveryExecutor bool

	// MaxDeliver 表示 Consumer 投递次数配置：-1（或 0 视为默认 -1）表示由 SDK 持久预算隔离；
	// 若配置有限正整数（> 0），必须同时满足 HasPersistentMaxDeliverAdvisory 与 HasOriginalMessageRecovery。
	MaxDeliver int
	// HasPersistentMaxDeliverAdvisory 表示已装配持久化 MaxDeliver 告警监听。
	HasPersistentMaxDeliverAdvisory bool
	// HasOriginalMessageRecovery 表示具备按原始消息引用找回载荷的恢复能力。
	HasOriginalMessageRecovery bool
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

	switch desc.Semantics {
	case SemanticsSnapshot, SemanticsAppendFact:
		// 内部事件总线支持的默认消费语义，不强制对所有事件套用 SNAPSHOT 跳旧。
	case SemanticsDelta:
		if !sub.Capabilities.HasDeltaGapRecovery {
			return EventDescriptor{}, fmt.Errorf("%w: DELTA subscription for %q requires delta gap recovery capability",
				ErrMissingCapability, desc.EventType)
		}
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
