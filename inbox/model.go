package inbox

import (
	"time"

	"github.com/fireflycore/go-event-driven/event"
)

// TableName 为标准消费幂等与外部动作恢复表名。
const TableName = "sys_inbox"

// Status 表示 sys_inbox 记录的业务处理与恢复状态。
type Status string

const (
	StatusProcessing   Status = "PROCESSING"
	StatusDone         Status = "DONE"
	StatusUnknown      Status = "UNKNOWN"
	StatusRetryPending Status = "RETRY_PENDING"
	StatusFailed       Status = "FAILED"
)

// RecoveryPolicy 表示 EffectHandler 面对 UNKNOWN 结果时的显式恢复策略（R09）。
type RecoveryPolicy string

const (
	// RecoveryPolicyIdempotentQueryOrRetry 下游支持稳定业务键查询或安全幂等重试。
	RecoveryPolicyIdempotentQueryOrRetry RecoveryPolicy = "IDEMPOTENT_QUERY_OR_RETRY"
	// RecoveryPolicyPauseForVerification 无下游幂等保证，进入 UNKNOWN 后暂停自动重发，等待查询或受控处置。
	RecoveryPolicyPauseForVerification RecoveryPolicy = "PAUSE_FOR_VERIFICATION"
	// RecoveryPolicyAllowDuplicateRetry 业务显式接受极少量重复风险，允许自动重发。
	RecoveryPolicyAllowDuplicateRetry RecoveryPolicy = "ALLOW_DUPLICATE_RETRY"
)

// Record 映射 sys_inbox 标准基础设施表。
type Record struct {
	ConsumerScope string            `gorm:"column:consumer_scope;type:text;primaryKey"`
	EventID       string            `gorm:"column:event_id;type:uuid;primaryKey"`
	HandlerMode   event.HandlerMode `gorm:"column:handler_mode;type:text;not null"`
	Status        Status            `gorm:"column:status;type:text;not null"`
	ClaimToken    int64             `gorm:"column:claim_token;type:bigint;not null;default:0"`
	LockedUntil   *time.Time        `gorm:"column:locked_until;type:timestamptz"`
	ProcessedAt   *time.Time        `gorm:"column:processed_at;type:timestamptz"`
	LastError     string            `gorm:"column:last_error;type:text;not null;default:''"`
	CreatedAt     time.Time         `gorm:"column:created_at;type:timestamptz;not null"`
	UpdatedAt     time.Time         `gorm:"column:updated_at;type:timestamptz;not null"`

	// EffectHandler 持久化恢复字段（R09）
	EffectKey            *string         `gorm:"column:effect_key;type:text"`
	RequestDigest        *string         `gorm:"column:request_digest;type:text"`
	EffectRequest        []byte          `gorm:"column:effect_request;type:bytea"`
	EffectPortID         *string         `gorm:"column:effect_port_id;type:text"`
	EffectSchemaVersion  *int32          `gorm:"column:effect_schema_version;type:integer"`
	RecoveryPolicy       *RecoveryPolicy `gorm:"column:recovery_policy;type:text"`
	NextRetryAt          *time.Time      `gorm:"column:next_retry_at;type:timestamptz"`
	RecoveryAttemptCount int32           `gorm:"column:recovery_attempt_count;type:integer;not null;default:0"`
	ExternalResultRef    string          `gorm:"column:external_result_ref;type:text;not null;default:''"`
}

// TableName 返回固定物理表名。
func (Record) TableName() string {
	return TableName
}
