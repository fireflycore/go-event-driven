package entity

import "time"

// Quarantine 声明 sys_event_quarantine 的表结构、索引和约束。
type Quarantine struct {
	// Id 是隔离记录主键，同一次失败重投沿用此标识。
	Id string `gorm:"column:id;type:uuid;primaryKey;not null"`
	// ConsumerScope 是首次接收消息的逻辑订阅或服务默认隔离作用域。
	ConsumerScope string `gorm:"column:consumer_scope;type:text;not null;check:sys_event_quarantine_consumer_scope_check,btrim(consumer_scope) <> '';uniqueIndex:uq_sys_event_quarantine_scope_key,priority:1;index:idx_sys_event_quarantine_event_id,priority:1,where:event_id IS NOT NULL"`
	// TargetConsumerScope 仅由受控重驱命令设置；ConsumerScope 保留原接收职责。
	TargetConsumerScope string `gorm:"column:target_consumer_scope;type:text;not null;default:''"`
	// RecoveryKey 按原事件标识或投递位置生成，在同一消费职责内唯一。
	RecoveryKey string `gorm:"column:recovery_key;type:text;not null;check:sys_event_quarantine_recovery_key_check,recovery_key ~ '^(event:|origin:).+';uniqueIndex:uq_sys_event_quarantine_scope_key,priority:2"`
	// EventId 是原事件标识，无法解码时为空。
	EventId *string `gorm:"column:event_id;type:uuid;check:chk_sys_event_quarantine_event_recovery_key,event_id IS NULL OR recovery_key = 'event:' || event_id::text;index:idx_sys_event_quarantine_event_id,priority:2,where:event_id IS NOT NULL"`
	// OriginRef 是原消息在流中的位置，包含流的创建时间以区分重建前后的序号。
	OriginRef string `gorm:"column:origin_ref;type:text;not null;check:sys_event_quarantine_origin_ref_check,btrim(origin_ref) <> ''"`
	// Subject 保留原始主题，供重驱时校验环境和路由。
	Subject string `gorm:"column:subject;type:text;not null;check:sys_event_quarantine_subject_check,btrim(subject) <> ''"`
	// RawPayload 保留原始投递字节，重驱时按当前契约重新解码。
	RawPayload []byte `gorm:"column:raw_payload;type:bytea;not null"`
	// SafeHeaders 保存通过校验的扩展元数据 JSON。
	SafeHeaders string `gorm:"column:safe_headers;type:jsonb;not null;default:'{}';check:sys_event_quarantine_safe_headers_check,jsonb_typeof(safe_headers) = 'object'"`
	// PayloadDigest 是原始字节的 SHA-256 摘要，用于发现恢复键冲突。
	PayloadDigest string `gorm:"column:payload_digest;type:text;not null;check:sys_event_quarantine_payload_digest_check,btrim(payload_digest) <> ''"`
	// ReasonCode 记录导致重试或隔离的原因类别。
	ReasonCode string `gorm:"column:reason_code;type:text;not null;check:sys_event_quarantine_reason_code_check,btrim(reason_code) <> ''"`
	// Status 区分等待重投、已隔离、重驱中和已解决。
	Status QuarantineStatus `gorm:"column:status;type:text;not null;check:sys_event_quarantine_status_check,status IN ('RETRY_PENDING', 'QUARANTINED', 'RETRYING', 'RESOLVED');index:idx_sys_event_quarantine_schedule,priority:1"`
	// FailureCount 累计已登记的业务失败与重驱失败次数。
	FailureCount int32 `gorm:"column:failure_count;type:integer;not null;default:1;check:sys_event_quarantine_failure_count_check,failure_count >= 0"`
	// ClaimToken 在每次领取重驱任务时递增，旧令牌无法续租或写回。
	ClaimToken int64 `gorm:"column:claim_token;type:bigint;not null;default:0;check:sys_event_quarantine_claim_token_check,claim_token >= 0"`
	// LockedUntil 是当前重驱租约的截止时间，未领取时为空。
	LockedUntil *time.Time `gorm:"column:locked_until;type:timestamptz;check:chk_sys_event_quarantine_lease_token,locked_until IS NULL OR claim_token > 0;index:idx_sys_event_quarantine_schedule,priority:3"`
	// NextRetryAt 记录下次重试的计划时间，已隔离或已解决时为空。
	NextRetryAt *time.Time `gorm:"column:next_retry_at;type:timestamptz;index:idx_sys_event_quarantine_schedule,priority:2"`
	// LastError 是最近一次失败的本地诊断信息。
	LastError string `gorm:"column:last_error;type:text;not null;default:''"`
	// LastCommandId 关联最近一次获准的重驱或人工处置命令。
	LastCommandId *string `gorm:"column:last_command_id;type:uuid"`
	// CreatedAt 是首次登记失败的时间。
	CreatedAt time.Time `gorm:"column:created_at;type:timestamptz;not null;default:now()"`
	// UpdatedAt 是最近一次记录变更时间，包含领取和续租。
	UpdatedAt time.Time `gorm:"column:updated_at;type:timestamptz;not null;default:now()"`
	// ResolvedAt 是重试成功、重驱完成或人工确认解决的时间。
	ResolvedAt *time.Time `gorm:"column:resolved_at;type:timestamptz;check:chk_sys_event_quarantine_resolved_at,status <> 'RESOLVED' OR resolved_at IS NOT NULL;index:idx_sys_event_quarantine_resolved_cleanup,priority:1,where:status = 'RESOLVED'"`
}

// TableName 返回事件隔离记录的表名。
func (Quarantine) TableName() string { return "sys_event_quarantine" }
