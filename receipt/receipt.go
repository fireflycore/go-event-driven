package receipt

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/fireflycore/go-event-driven/event"
)

const (
	// SubjectPrefix 为独立回执控制通道前缀，与业务事件 evt.* 物理隔离，绝不进入普通业务订阅，也不生成回执的回执。
	SubjectPrefix = "rcpt"

	// OutboxTableName 为消费方待发回执表。
	OutboxTableName = "sys_event_receipt_outbox"

	// ReceivedTableName 为发布方已收回执归集表。
	ReceivedTableName = "sys_event_receipt_received"
)

var (
	ErrInvalidReceipt        = errors.New("receipt: invalid receipt envelope")
	ErrInvalidReceiptSubject = errors.New("receipt: invalid receipt control subject")
	ErrStaleRevision         = errors.New("receipt: incoming result_revision is not newer than stored revision")
)

// OutboxStatus 表示待发回执的投递状态。
type OutboxStatus string

const (
	OutboxStatusPending OutboxStatus = "PENDING"
	OutboxStatusSending OutboxStatus = "SENDING"
	OutboxStatusSent    OutboxStatus = "SENT"
	OutboxStatusDead    OutboxStatus = "DEAD"
)

// Envelope 表示跨服务传输的可靠业务执行回执信封。
// 结果只承载结构化码、短摘要和稳定资源引用，不复制敏感业务正文或凭证。
type Envelope struct {
	// ReceiptID 为回执全局唯一标识（UUIDv7，兼作 NATS Msg-ID 去重键）。
	ReceiptID string `json:"receipt_id"`
	// EventID 为对应原事件的唯一标识。
	EventID string `json:"event_id"`
	// EventType 为对应原事件的逻辑类型名。
	EventType string `json:"event_type"`
	// SubscriptionID 为产出本回执的逻辑订阅职责标识。
	SubscriptionID string `json:"subscription_id"`
	// ResultRevision 为单调递增的结果修订号（发布方以此做 CAS 防旧覆新）。
	ResultRevision int64 `json:"result_revision"`
	// Outcome 为消费侧结构化结果分类（SUCCEEDED/REJECTED/QUARANTINED）。
	Outcome event.ExecutionOutcome `json:"outcome"`
	// ResultCode 为稳定业务结果码或确定性拒绝码。
	ResultCode string `json:"result_code,omitempty"`
	// Summary 为精简可读结果摘要。
	Summary string `json:"summary,omitempty"`
	// ResultRef 为关联业务资源或后台任务引用。
	ResultRef string `json:"result_ref,omitempty"`
	// SourceService 为原事件发布方稳定服务名（用于路由至 rcpt.<env>.<source_service>）。
	SourceService string `json:"source_service"`
	// ExecutorService 为实际执行消费的服务名。
	ExecutorService string `json:"executor_service,omitempty"`
	// ExecutorInstance 为实际执行消费的实例标识。
	ExecutorInstance string `json:"executor_instance,omitempty"`
	// ExecutorRegion 为实际执行消费的地区标识。
	ExecutorRegion string `json:"executor_region,omitempty"`
	// OccurredAtMs 为消费侧产生该结果的 UTC 毫秒时间戳。
	OccurredAtMs int64 `json:"occurred_at_ms"`
	// TraceID 为 W3C TraceContext 链路追踪标识。
	TraceID string `json:"trace_id,omitempty"`
	// CorrelationID 为跨服务业务关联标识。
	CorrelationID string `json:"correlation_id,omitempty"`
}

// BuildSubject 构造发布方回执接收控制 Subject：rcpt.<env>.<source_service>。
func BuildSubject(env, sourceService string) (string, error) {
	if err := event.ValidateRouteSlot("env", env); err != nil {
		return "", fmt.Errorf("%w: %v", ErrInvalidReceiptSubject, err)
	}
	if err := event.ValidateRouteSlot("source_service", sourceService); err != nil {
		return "", fmt.Errorf("%w: %v", ErrInvalidReceiptSubject, err)
	}
	return fmt.Sprintf("%s.%s.%s", SubjectPrefix, env, sourceService), nil
}

// ParseSubject 解析并校验控制回执 Subject：rcpt.<env>.<source_service>。
func ParseSubject(raw string) (env, sourceService string, err error) {
	parts := strings.Split(raw, ".")
	if len(parts) != 3 || parts[0] != SubjectPrefix {
		return "", "", fmt.Errorf("%w: expected rcpt.<env>.<source_service>, got %q", ErrInvalidReceiptSubject, raw)
	}
	if err := event.ValidateRouteSlot("env", parts[1]); err != nil {
		return "", "", fmt.Errorf("%w: %v", ErrInvalidReceiptSubject, err)
	}
	if err := event.ValidateRouteSlot("source_service", parts[2]); err != nil {
		return "", "", fmt.Errorf("%w: %v", ErrInvalidReceiptSubject, err)
	}
	return parts[1], parts[2], nil
}

// ValidateEnvelope 核验回执信封必填身份、修订号及终态合法性。
func ValidateEnvelope(env *Envelope) error {
	if env == nil {
		return fmt.Errorf("%w: nil envelope", ErrInvalidReceipt)
	}
	if err := event.ValidateEventID(env.ReceiptID); err != nil {
		return fmt.Errorf("%w: invalid receipt_id: %v", ErrInvalidReceipt, err)
	}
	if err := event.ValidateEventID(env.EventID); err != nil {
		return fmt.Errorf("%w: invalid event_id: %v", ErrInvalidReceipt, err)
	}
	if strings.TrimSpace(env.EventType) == "" {
		return fmt.Errorf("%w: event_type is required", ErrInvalidReceipt)
	}
	if strings.TrimSpace(env.SubscriptionID) == "" || strings.ContainsAny(env.SubscriptionID, " \t\r\n") {
		return fmt.Errorf("%w: subscription_id is required without whitespace", ErrInvalidReceipt)
	}
	if env.ResultRevision <= 0 {
		return fmt.Errorf("%w: result_revision must be > 0", ErrInvalidReceipt)
	}
	switch env.Outcome {
	case event.OutcomeSucceeded, event.OutcomeRejected, event.OutcomeQuarantined:
	default:
		return fmt.Errorf("%w: unsupported receipt outcome %q", ErrInvalidReceipt, env.Outcome)
	}
	if err := event.ValidateRouteSlot("source_service", env.SourceService); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidReceipt, err)
	}
	if env.OccurredAtMs <= 0 {
		return fmt.Errorf("%w: occurred_at_ms must be > 0", ErrInvalidReceipt)
	}
	return nil
}

// MarshalEnvelope 校验并序列化回执信封。
func MarshalEnvelope(env *Envelope) ([]byte, error) {
	if err := ValidateEnvelope(env); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(env)
	if err != nil {
		return nil, fmt.Errorf("%w: marshal: %v", ErrInvalidReceipt, err)
	}
	return raw, nil
}

// UnmarshalEnvelope 反序列化并校验回执信封。
func UnmarshalEnvelope(data []byte) (*Envelope, error) {
	if len(data) == 0 {
		return nil, fmt.Errorf("%w: empty bytes", ErrInvalidReceipt)
	}
	env := &Envelope{}
	if err := json.Unmarshal(data, env); err != nil {
		return nil, fmt.Errorf("%w: unmarshal: %v", ErrInvalidReceipt, err)
	}
	if err := ValidateEnvelope(env); err != nil {
		return nil, err
	}
	return env, nil
}

// PendingRecord 映射消费方待发回执表 sys_event_receipt_outbox。
type PendingRecord struct {
	// ReceiptID 为回执全局唯一标识（主键）。
	ReceiptID string `gorm:"column:receipt_id;type:uuid;primaryKey"`
	// EventID 为对应原事件标识。
	EventID string `gorm:"column:event_id;type:uuid;not null"`
	// EventType 为对应原事件类型名。
	EventType string `gorm:"column:event_type;type:text;not null"`
	// SubscriptionID 为产出回执的逻辑订阅标识。
	SubscriptionID string `gorm:"column:consumer_scope;type:text;not null"`
	// ResultRevision 为结果单调修订号。
	ResultRevision int64 `gorm:"column:result_revision;type:bigint;not null"`
	// Outcome 为结果分类（SUCCEEDED/REJECTED/QUARANTINED）。
	Outcome event.ExecutionOutcome `gorm:"column:outcome;type:text;not null"`
	// ResultCode 为业务结果码或拒绝码。
	ResultCode string `gorm:"column:result_code;type:text;not null;default:''"`
	// ResultSummary 为结果摘要。
	ResultSummary string `gorm:"column:result_summary;type:text;not null;default:''"`
	// ResultRef 为业务单号或任务引用。
	ResultRef string `gorm:"column:result_ref;type:text;not null;default:''"`
	// SourceService 为原发布方稳定服务名。
	SourceService string `gorm:"column:source_service;type:text;not null"`
	// TargetSubject 为隔离回执控制主题（rcpt.<env>.<source_service>）。
	TargetSubject string `gorm:"column:target_subject;type:text;not null"`
	// PayloadBytes 为回执信封序列化字节。
	PayloadBytes []byte `gorm:"column:payload_bytes;type:bytea;not null"`
	// Status 为待发回执中继状态。
	Status OutboxStatus `gorm:"column:status;type:text;not null;default:PENDING"`
	// ClaimToken 为发送中继租约令牌。
	ClaimToken int64 `gorm:"column:claim_token;type:bigint;not null;default:0"`
	// RetryCount 为已尝试重试发送次数。
	RetryCount int32 `gorm:"column:retry_count;type:integer;not null;default:0"`
	// NextRetryAt 为下一次允许发送时间。
	NextRetryAt time.Time `gorm:"column:next_retry_at;type:timestamptz;not null"`
	// LockedUntil 为当前发送租约过期时间。
	LockedUntil *time.Time `gorm:"column:locked_until;type:timestamptz"`
	// LastError 为最近一次发送错误说明。
	LastError string `gorm:"column:last_error;type:text;not null;default:''"`
	// CreatedAt 为待发回执入库时间。
	CreatedAt time.Time `gorm:"column:created_at;type:timestamptz;not null"`
	// SentAt 为回执投递确认时间。
	SentAt *time.Time `gorm:"column:sent_at;type:timestamptz"`
}

func (PendingRecord) TableName() string { return OutboxTableName }

// ReceivedRecord 映射发布方已收回执表 sys_event_receipt_received。
type ReceivedRecord struct {
	// ReceiptID 为最新已接收回执的唯一标识。
	ReceiptID string `gorm:"column:receipt_id;type:uuid;not null"`
	// EventID 为对应原发布事件标识（复合主键之一）。
	EventID string `gorm:"column:event_id;type:uuid;primaryKey"`
	// EventType 为对应原发布事件类型名。
	EventType string `gorm:"column:event_type;type:text;not null"`
	// SubscriptionID 为回执来源逻辑订阅标识（复合主键之一）。
	SubscriptionID string `gorm:"column:consumer_scope;type:text;primaryKey"`
	// ResultRevision 为最新已接受的结果单调修订号。
	ResultRevision int64 `gorm:"column:result_revision;type:bigint;not null"`
	// Outcome 为已接收的结果分类。
	Outcome event.ExecutionOutcome `gorm:"column:outcome;type:text;not null"`
	// ResultCode 为业务结果码或拒绝码。
	ResultCode string `gorm:"column:result_code;type:text;not null;default:''"`
	// ResultSummary 为结果摘要。
	ResultSummary string `gorm:"column:result_summary;type:text;not null;default:''"`
	// ResultRef 为业务单号或任务引用。
	ResultRef string `gorm:"column:result_ref;type:text;not null;default:''"`
	// ExecutorService 为消费执行服务名。
	ExecutorService string `gorm:"column:executor_service;type:text;not null;default:''"`
	// ExecutorInstance 为消费执行实例标识。
	ExecutorInstance string `gorm:"column:executor_instance;type:text;not null;default:''"`
	// ExecutorRegion 为消费执行地区标识。
	ExecutorRegion string `gorm:"column:executor_region;type:text;not null;default:''"`
	// OccurredAt 为消费侧结果产生时间。
	OccurredAt time.Time `gorm:"column:occurred_at;type:timestamptz;not null"`
	// ReceivedAt 为发布侧首次收到回执时间。
	ReceivedAt time.Time `gorm:"column:received_at;type:timestamptz;not null"`
	// UpdatedAt 为发布侧最近更新修订时间。
	UpdatedAt time.Time `gorm:"column:updated_at;type:timestamptz;not null"`
}

func (ReceivedRecord) TableName() string { return ReceivedTableName }
