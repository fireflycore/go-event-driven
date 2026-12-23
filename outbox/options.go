package outbox

import (
	"fmt"
	"time"

	"github.com/fireflycore/go-event-driven/event"
)

// appendConfig 保存单次追加事件的构建参数。
type appendConfig struct {
	// input 汇总构造事件信封所需的参数。
	input event.BuildInput
	// scopeSet 用于拒绝同一次发布中的重复作用域声明。
	scopeSet bool
}

// AppendOption 配置单次 Outbox.Append 的显式事件元数据选项。
type AppendOption func(*appendConfig) error

// WithTenant 显式指定租户作用域事实。
func WithTenant(tenantId string) AppendOption {
	return WithScope(event.TenantScope(tenantId))
}

// WithGlobalScope 显式声明全局作用域事实；禁止因缺租户自动降级为全局。
func WithGlobalScope() AppendOption {
	return WithScope(event.GlobalScope())
}

// WithScope 显式设置已构造的事实作用域。
func WithScope(scope event.Scope) AppendOption {
	return func(c *appendConfig) error {
		if c.scopeSet {
			return fmt.Errorf("%w: scope already specified", ErrConflictingOption)
		}
		c.input.Scope = scope
		c.scopeSet = true
		return nil
	}
}

// WithAggregate 设置事件归属的聚合类型、完整隔离维度主键及事务内原子递增后的版本号。
// 版本号由业务 data 层在同事务内产生，本库不替业务递增。
func WithAggregate(aggregateType, aggregateId string, version uint64) AppendOption {
	return func(c *appendConfig) error {
		c.input.Aggregate.Type = aggregateType
		c.input.Aggregate.Id = aggregateId
		c.input.Aggregate.Version = version
		return nil
	}
}

// WithAggregateRef 设置完整的聚合引用信息（含可选 BaseVersion）。
func WithAggregateRef(ref event.AggregateRef) AppendOption {
	return func(c *appendConfig) error {
		c.input.Aggregate = ref
		return nil
	}
}

// WithBaseVersion 设置增量事件的前驱版本号。
func WithBaseVersion(baseVersion uint64) AppendOption {
	return func(c *appendConfig) error {
		c.input.Aggregate.BaseVersion = baseVersion
		return nil
	}
}

// WithEventId 显式指定规范 UUIDv7 事件 Id；未指定时自动生成。
func WithEventId(eventId string) AppendOption {
	return func(c *appendConfig) error {
		c.input.EventId = eventId
		return nil
	}
}

// WithOccurredAt 显式指定事件发生时间。
func WithOccurredAt(occurredAt time.Time) AppendOption {
	return func(c *appendConfig) error {
		c.input.OccurredAt = occurredAt
		return nil
	}
}

// WithAttribution 批量设置归因与链路上下文（仅承载可信归因，不含鉴权凭证）。
func WithAttribution(attr event.Attribution) AppendOption {
	return func(c *appendConfig) error {
		c.input.Attribution = attr
		return nil
	}
}

// WithInvokeAppId 设置触发本事实的上游调用方应用 Id（仅归因，与部署绑定 source_app_id 分列）。
func WithInvokeAppId(appId string) AppendOption {
	return func(c *appendConfig) error {
		c.input.Attribution.InvokeAppId = appId
		return nil
	}
}

// WithActorUserId 设置可信触发操作人 Id（仅归因，非授权凭证）。
func WithActorUserId(userId string) AppendOption {
	return func(c *appendConfig) error {
		c.input.Attribution.ActorUserId = userId
		return nil
	}
}

// WithTraceContext 设置 W3C Trace Id 与 Span Id。
func WithTraceContext(traceId, spanId string) AppendOption {
	return func(c *appendConfig) error {
		c.input.Attribution.TraceId = traceId
		c.input.Attribution.SpanId = spanId
		return nil
	}
}

// WithCorrelationId 设置跨步骤流程的全局关联 Id。
func WithCorrelationId(correlationId string) AppendOption {
	return func(c *appendConfig) error {
		c.input.Attribution.CorrelationId = correlationId
		return nil
	}
}

// WithCausationId 设置直接引发本事件的上游事件或命令 Id。
func WithCausationId(causationId string) AppendOption {
	return func(c *appendConfig) error {
		c.input.Attribution.CausationId = causationId
		return nil
	}
}

// WithExtension 添加单个受白名单约束的扩展元数据键值。
func WithExtension(key, value string) AppendOption {
	return func(c *appendConfig) error {
		if key == "" {
			return fmt.Errorf("%w: empty extension key", ErrInvalidOption)
		}
		if c.input.Extensions == nil {
			c.input.Extensions = make(map[string]string)
		}
		c.input.Extensions[key] = value
		return nil
	}
}

// WithExtensions 批量添加受白名单约束的扩展元数据键值（防御性拷贝）。
func WithExtensions(ext map[string]string) AppendOption {
	return func(c *appendConfig) error {
		if len(ext) == 0 {
			return nil
		}
		if c.input.Extensions == nil {
			c.input.Extensions = make(map[string]string, len(ext))
		}
		for k, v := range ext {
			if k == "" {
				return fmt.Errorf("%w: empty extension key", ErrInvalidOption)
			}
			c.input.Extensions[k] = v
		}
		return nil
	}
}

func buildInputFromOptions(opts []AppendOption) (event.BuildInput, error) {
	cfg := appendConfig{}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(&cfg); err != nil {
			return event.BuildInput{}, err
		}
	}
	return cfg.input, nil
}
