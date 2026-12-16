package entity

import (
	"github.com/fireflycore/go-event-driven/event"
	"time"
)

// Inbox 声明 sys_inbox 的表结构、索引和约束。
type Inbox struct {
	// ConsumerScope 为逻辑订阅职责标识（复合主键之一）。
	ConsumerScope string `gorm:"column:consumer_scope;type:text;primaryKey;not null;check:sys_inbox_consumer_scope_check,btrim(consumer_scope) <> '';index:idx_sys_inbox_query,priority:1;index:idx_sys_inbox_effect_key,priority:1,where:effect_key IS NOT NULL"`
	// EventId 为事件唯一标识（复合主键之一）。
	EventId string `gorm:"column:event_id;type:uuid;primaryKey;not null"`
	// EventType 为消费的逻辑事件类型名。
	EventType string `gorm:"column:event_type;type:text;not null;default:''"`
	// HandlerMode 为处理器执行模式（TRANSACTIONAL / EFFECT）。
	HandlerMode event.HandlerMode `gorm:"column:handler_mode;type:text;not null;check:sys_inbox_handler_mode_check,handler_mode IN ('TRANSACTIONAL', 'EFFECT');index:idx_sys_inbox_recovery,priority:1"`
	// Status 为当前持久化执行状态。
	Status InboxStatus `gorm:"column:status;type:text;not null;check:sys_inbox_status_check,status IN ('PROCESSING', 'SUCCEEDED', 'REJECTED', 'UNKNOWN', 'UNCERTAIN', 'RETRY_PENDING', 'RETRYABLE_FAILED', 'QUARANTINED', 'FAILED');index:idx_sys_inbox_recovery,priority:2;index:idx_sys_inbox_query,priority:2"`
	// ResultRevision 为结果单调修订号（供回执接收侧 CAS 防旧覆新）。
	ResultRevision int64 `gorm:"column:result_revision;type:bigint;not null;default:0;check:sys_inbox_result_revision_check,result_revision >= 0"`
	// ResultCode 为业务结果码或确定性拒绝码。
	ResultCode string `gorm:"column:result_code;type:text;not null;default:''"`
	// ResultSummary 为可读结果摘要。
	ResultSummary string `gorm:"column:result_summary;type:text;not null;default:''"`
	// ResultRef 为关联业务对象或后台任务引用。
	ResultRef string `gorm:"column:result_ref;type:text;not null;default:''"`
	// ClaimToken 为当前执行租约令牌（防旧 worker 覆盖）。
	ClaimToken int64 `gorm:"column:claim_token;type:bigint;not null;default:0;check:sys_inbox_claim_token_check,claim_token >= 0"`
	// OwnerInstance 为当前或最近执行实例标识。
	OwnerInstance string `gorm:"column:owner_instance;type:text;not null;default:''"`
	// OwnerRegion 为当前或最近执行地区标识。
	OwnerRegion string `gorm:"column:owner_region;type:text;not null;default:''"`
	// LockedUntil 为当前执行租约过期时间。
	LockedUntil *time.Time `gorm:"column:locked_until;type:timestamptz;check:chk_sys_inbox_effect_processing_lease,handler_mode <> 'EFFECT' OR status <> 'PROCESSING' OR (claim_token > 0 AND locked_until IS NOT NULL);index:idx_sys_inbox_recovery,priority:4"`
	// ProcessedAt 为终态业务结果提交时间。
	ProcessedAt *time.Time `gorm:"column:processed_at;type:timestamptz;check:chk_sys_inbox_done_processed_at,status NOT IN ('SUCCEEDED', 'REJECTED') OR processed_at IS NOT NULL"`
	// LastError 为最近一次执行错误说明。
	LastError string `gorm:"column:last_error;type:text;not null;default:''"`
	// CreatedAt 为记录创建时间。
	CreatedAt time.Time `gorm:"column:created_at;type:timestamptz;not null;default:now()"`
	// UpdatedAt 为记录最近更新时间。
	UpdatedAt time.Time `gorm:"column:updated_at;type:timestamptz;not null;default:now();index:idx_sys_inbox_query,priority:3,sort:desc"`

	// EffectKey 为外部副作用幂等键（EffectHandler 专用）。
	EffectKey *string `gorm:"column:effect_key;type:text;check:chk_sys_inbox_effect_required_fields,handler_mode <> 'EFFECT' OR ( effect_key IS NOT NULL AND btrim(effect_key) <> '' AND request_digest IS NOT NULL AND btrim(request_digest) <> '' AND effect_request IS NOT NULL AND effect_port_id IS NOT NULL AND btrim(effect_port_id) <> '' AND effect_schema_version IS NOT NULL AND recovery_policy IS NOT NULL );index:idx_sys_inbox_effect_key,priority:2,where:effect_key IS NOT NULL"`
	// RequestDigest 为外部副作用请求摘要（EffectHandler 专用）。
	RequestDigest *string `gorm:"column:request_digest;type:text"`
	// EffectRequest 为持久化外部请求快照（EffectHandler 专用）。
	EffectRequest []byte `gorm:"column:effect_request;type:bytea"`
	// EffectPortId 为目标外部副作用端口标识（EffectHandler 专用）。
	EffectPortId *string `gorm:"column:effect_port_id;type:text"`
	// EffectSchemaVersion 为外部请求结构版本（EffectHandler 专用）。
	EffectSchemaVersion *int32 `gorm:"column:effect_schema_version;type:integer;check:sys_inbox_effect_schema_version_check,effect_schema_version IS NULL OR effect_schema_version > 0"`
	// RecoveryPolicy 为未明结果时的恢复策略（EffectHandler 专用）。
	RecoveryPolicy *RecoveryPolicy `gorm:"column:recovery_policy;type:text;check:sys_inbox_recovery_policy_check,recovery_policy IS NULL OR recovery_policy IN ('IDEMPOTENT_QUERY_OR_RETRY', 'PAUSE_FOR_VERIFICATION', 'ALLOW_DUPLICATE_RETRY')"`
	// NextRetryAt 为下一次恢复扫描时间。
	NextRetryAt *time.Time `gorm:"column:next_retry_at;type:timestamptz;check:chk_sys_inbox_retry_pending_time,status <> 'RETRY_PENDING' OR next_retry_at IS NOT NULL;index:idx_sys_inbox_recovery,priority:3"`
	// RecoveryAttemptCount 为累计恢复尝试次数。
	RecoveryAttemptCount int32 `gorm:"column:recovery_attempt_count;type:integer;not null;default:0;check:sys_inbox_recovery_attempt_count_check,recovery_attempt_count >= 0"`
	// ExternalResultRef 为外部系统返回的确认引用。
	ExternalResultRef string `gorm:"column:external_result_ref;type:text;not null;default:''"`
}

// TableName 返回消费执行记录的表名。
func (Inbox) TableName() string { return "sys_inbox" }
