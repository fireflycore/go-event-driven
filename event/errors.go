package event

import "errors"

var (
	// ErrInvalidEventID 表示 event_id 不是规范的 UUIDv7 字符串。
	ErrInvalidEventID = errors.New("event: invalid uuidv7 event_id")

	// ErrInvalidSpecVersion 表示 Envelope 协议版本缺失或不受支持。
	ErrInvalidSpecVersion = errors.New("event: invalid spec_version")

	// ErrInvalidSubject 表示 NATS Subject 不符合固定七槽位规范或包含非法字符。
	ErrInvalidSubject = errors.New("event: invalid seven-slot subject")

	// ErrScopeRequired 表示未显式声明事实作用域，禁止因缺少租户信息而静默降级为 global。
	ErrScopeRequired = errors.New("event: explicit fact scope is required")

	// ErrInvalidTenantID 表示租户标识非法或与全局保留标记冲突。
	ErrInvalidTenantID = errors.New("event: invalid tenant_id")

	// ErrInvalidProducerIdentity 表示部署绑定的生产者身份（env / source_app_id）非法。
	ErrInvalidProducerIdentity = errors.New("event: invalid producer identity")

	// ErrInvalidAggregate 表示聚合类型或完整聚合键缺失/不符合隔离维度要求。
	ErrInvalidAggregate = errors.New("event: invalid aggregate reference")

	// ErrInvalidAggregateVersion 表示聚合版本号非法（例如顺序事件版本为 0 或数据库读取负值）。
	ErrInvalidAggregateVersion = errors.New("event: invalid aggregate_version")

	// ErrVersionOverflow 表示 Go uint64 版本号超过 PostgreSQL BIGINT 安全上限（math.MaxInt64）。
	ErrVersionOverflow = errors.New("event: version exceeds PostgreSQL BIGINT max (int64)")

	// ErrInvalidBaseVersion 表示增量事件 base_version 非法或与 aggregate_version 不一致。
	ErrInvalidBaseVersion = errors.New("event: invalid base_version")

	// ErrInvalidOccurredAt 表示事实发生时间戳非法（必须大于 0）。
	ErrInvalidOccurredAt = errors.New("event: invalid occurred_at_ms")

	// ErrInvalidTraceContext 表示 W3C trace_id / span_id 格式非法。
	ErrInvalidTraceContext = errors.New("event: invalid trace context")

	// ErrInvalidPayload 表示事件载荷为空、类型不匹配或 信封编解码失败。
	ErrInvalidPayload = errors.New("event: invalid payload")

	// ErrExtensionNotAllowed 表示扩展键不在允许的白名单中。
	ErrExtensionNotAllowed = errors.New("event: extension key not in whitelist")

	// ErrSensitiveExtensionRejected 表示扩展键疑似携带在线 Token、私钥或短期签名而被硬拦截。
	ErrSensitiveExtensionRejected = errors.New("event: sensitive extension key rejected")

	// ErrInvalidExtension 表示扩展键格式、值长度或数量不合法。
	ErrInvalidExtension = errors.New("event: invalid extension entry")

	// ErrInvalidDescriptor 表示 EventDescriptor 字段缺失、格式非法或路由映射不一致。
	ErrInvalidDescriptor = errors.New("event: invalid event descriptor")

	// ErrDuplicateDescriptor 表示同一事件类型及描述重复注册。
	ErrDuplicateDescriptor = errors.New("event: duplicate event descriptor")

	// ErrDescriptorConflict 表示同一事件类型或 Subject 路由存在冲突描述。
	ErrDescriptorConflict = errors.New("event: conflicting event descriptor mapping")

	// ErrUnregisteredEvent 表示消息或事件类型尚未在 Registry 中显式注册。
	ErrUnregisteredEvent = errors.New("event: unregistered event")

	// ErrEnvelopeMismatch 表示 Envelope、EventDescriptor 与 Subject 之间的身份或路由不一致。
	ErrEnvelopeMismatch = errors.New("event: envelope does not match descriptor or subject")

	// ErrUnsupportedSemantics 表示当前阶段不支持所请求的消费语义（例如 M1 禁用 DELTA 订阅）。
	ErrUnsupportedSemantics = errors.New("event: consumption semantics not supported in current milestone")

	// ErrMissingCapability 表示订阅缺少所声明语义、Handler 模式或有限 MaxDeliver 必需的恢复能力。
	ErrMissingCapability = errors.New("event: missing required recovery capability for subscription")

	// ErrInvalidSubscription 表示 SubscriptionDescriptor 参数非法。
	ErrInvalidSubscription = errors.New("event: invalid subscription descriptor")
)
