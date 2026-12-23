package entity

import "time"

// Outbox 声明 sys_outbox 的表结构、索引和约束。
type Outbox struct {
	// Id 为事件全局唯一标识（UUID 主键）。
	Id string `gorm:"column:id;type:uuid;primaryKey;not null"`
	// Subject 为投递目标 NATS Subject。
	Subject string `gorm:"column:subject;type:text;not null;check:sys_outbox_subject_check,btrim(subject) <> ''"`
	// EventType 为逻辑事件类型名。
	EventType string `gorm:"column:event_type;type:text;not null;check:sys_outbox_event_type_check,btrim(event_type) <> ''"`
	// PayloadVersion 为领域载荷版本号。
	PayloadVersion string `gorm:"column:payload_version;type:text;not null;default:'v1';check:sys_outbox_payload_version_check,btrim(payload_version) <> ''"`
	// SourceService 保存原事件的 SourceAppId，供发布记录查询。
	SourceService string `gorm:"column:source_service;type:text;not null;default:''"`
	// SourceInstance 为发布方实例标识。
	SourceInstance string `gorm:"column:source_instance;type:text;not null;default:''"`
	// SourceRegion 为发布方所在地区标识。
	SourceRegion string `gorm:"column:source_region;type:text;not null;default:''"`
	// AggregateType 为归属聚合根类型名。
	AggregateType string `gorm:"column:aggregate_type;type:text;not null;check:sys_outbox_aggregate_type_check,btrim(aggregate_type) <> '';index:idx_sys_outbox_aggregate,priority:1"`
	// AggregateId 为归属聚合根业务标识。
	AggregateId string `gorm:"column:aggregate_id;type:text;not null;check:sys_outbox_aggregate_id_check,btrim(aggregate_id) <> '';index:idx_sys_outbox_aggregate,priority:2"`
	// AggregateVersion 为聚合版本号（已做 BIGINT 安全范围校验）。
	AggregateVersion int64 `gorm:"column:aggregate_version;type:bigint;not null;check:sys_outbox_aggregate_version_check,aggregate_version >= 0;index:idx_sys_outbox_aggregate,priority:3"`
	// ContentDigest 为不可变信封字节的 SHA-256 摘要（用于同 Id 异内容冲突校验）。
	ContentDigest string `gorm:"column:content_digest;type:text;not null;default:''"`
	// EnvelopeBytes 为不可变事件信封序列化字节。
	EnvelopeBytes []byte `gorm:"column:envelope_bytes;type:bytea;not null;check:sys_outbox_envelope_bytes_check,octet_length(envelope_bytes) > 0"`
	// Status 为中继投递生命周期状态（PENDING/SENDING/SENT/DEAD）。
	Status OutboxStatus `gorm:"column:status;type:text;not null;default:'PENDING';check:sys_outbox_status_check,status IN ('PENDING', 'SENDING', 'SENT', 'DEAD');index:idx_sys_outbox_dispatch,priority:1"`
	// ClaimToken 为中继 worker 领取租约令牌。
	ClaimToken int64 `gorm:"column:claim_token;type:bigint;not null;default:0;check:sys_outbox_claim_token_check,claim_token >= 0"`
	// RetryCount 为已尝试重试投递次数。
	RetryCount int32 `gorm:"column:retry_count;type:integer;not null;default:0;check:sys_outbox_retry_count_check,retry_count >= 0"`
	// NextRetryAt 为下一次允许投递时间。
	NextRetryAt time.Time `gorm:"column:next_retry_at;type:timestamptz;not null;default:now();index:idx_sys_outbox_dispatch,priority:2"`
	// LockedUntil 为当前发送租约到期时间。
	LockedUntil *time.Time `gorm:"column:locked_until;type:timestamptz;check:chk_sys_outbox_sending_lease,status <> 'SENDING' OR (claim_token > 0 AND locked_until IS NOT NULL);index:idx_sys_outbox_dispatch,priority:3"`
	// LastError 为最近一次投递失败原因。
	LastError string `gorm:"column:last_error;type:text;not null;default:''"`
	// CreatedAt 为本地业务事务写入时间。
	CreatedAt time.Time `gorm:"column:created_at;type:timestamptz;not null;default:now()"`
	// SentAt 为 Broker 确认受理（PubAck）时间。
	SentAt *time.Time `gorm:"column:sent_at;type:timestamptz;check:chk_sys_outbox_sent_timestamp,status <> 'SENT' OR sent_at IS NOT NULL;index:idx_sys_outbox_sent_cleanup,priority:1,where:status = 'SENT'"`
}

// TableName 返回待发事件的表名。
func (Outbox) TableName() string { return "sys_outbox" }
