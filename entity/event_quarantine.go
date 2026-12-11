package entity

import (
	"time"
)

// Quarantine 声明 sys_event_quarantine 的表结构、索引和约束。
type Quarantine struct {
	Id            string `gorm:"column:id;type:uuid;primaryKey;not null"`
	ConsumerScope string `gorm:"column:consumer_scope;type:text;not null;check:sys_event_quarantine_consumer_scope_check,btrim(consumer_scope) <> '';uniqueIndex:uq_sys_event_quarantine_scope_key,priority:1;index:idx_sys_event_quarantine_event_id,priority:1,where:event_id IS NOT NULL"`
	// TargetConsumerScope 仅由受控重驱命令设置；ConsumerScope 保留原接收职责。
	TargetConsumerScope string           `gorm:"column:target_consumer_scope;type:text;not null;default:''"`
	RecoveryKey         string           `gorm:"column:recovery_key;type:text;not null;check:sys_event_quarantine_recovery_key_check,recovery_key ~ '^(event:|origin:).+';uniqueIndex:uq_sys_event_quarantine_scope_key,priority:2"`
	EventId             *string          `gorm:"column:event_id;type:uuid;check:chk_sys_event_quarantine_event_recovery_key,event_id IS NULL OR recovery_key = 'event:' || event_id::text;index:idx_sys_event_quarantine_event_id,priority:2,where:event_id IS NOT NULL"`
	OriginRef           string           `gorm:"column:origin_ref;type:text;not null;check:sys_event_quarantine_origin_ref_check,btrim(origin_ref) <> ''"`
	Subject             string           `gorm:"column:subject;type:text;not null;check:sys_event_quarantine_subject_check,btrim(subject) <> ''"`
	RawPayload          []byte           `gorm:"column:raw_payload;type:bytea;not null"`
	SafeHeaders         string           `gorm:"column:safe_headers;type:jsonb;not null;default:'{}';check:sys_event_quarantine_safe_headers_check,jsonb_typeof(safe_headers) = 'object'"`
	PayloadDigest       string           `gorm:"column:payload_digest;type:text;not null;check:sys_event_quarantine_payload_digest_check,btrim(payload_digest) <> ''"`
	ReasonCode          string           `gorm:"column:reason_code;type:text;not null;check:sys_event_quarantine_reason_code_check,btrim(reason_code) <> ''"`
	Status              QuarantineStatus `gorm:"column:status;type:text;not null;check:sys_event_quarantine_status_check,status IN ('RETRY_PENDING', 'QUARANTINED', 'RETRYING', 'RESOLVED');index:idx_sys_event_quarantine_schedule,priority:1"`
	FailureCount        int32            `gorm:"column:failure_count;type:integer;not null;default:1;check:sys_event_quarantine_failure_count_check,failure_count >= 0"`
	ClaimToken          int64            `gorm:"column:claim_token;type:bigint;not null;default:0;check:sys_event_quarantine_claim_token_check,claim_token >= 0"`
	LockedUntil         *time.Time       `gorm:"column:locked_until;type:timestamptz;check:chk_sys_event_quarantine_lease_token,locked_until IS NULL OR claim_token > 0;index:idx_sys_event_quarantine_schedule,priority:3"`
	NextRetryAt         *time.Time       `gorm:"column:next_retry_at;type:timestamptz;index:idx_sys_event_quarantine_schedule,priority:2"`
	LastError           string           `gorm:"column:last_error;type:text;not null;default:''"`
	LastCommandId       *string          `gorm:"column:last_command_id;type:uuid"`
	CreatedAt           time.Time        `gorm:"column:created_at;type:timestamptz;not null;default:now()"`
	UpdatedAt           time.Time        `gorm:"column:updated_at;type:timestamptz;not null;default:now()"`
	ResolvedAt          *time.Time       `gorm:"column:resolved_at;type:timestamptz;check:chk_sys_event_quarantine_resolved_at,status <> 'RESOLVED' OR resolved_at IS NOT NULL;index:idx_sys_event_quarantine_resolved_cleanup,priority:1,where:status = 'RESOLVED'"`
}

func (Quarantine) TableName() string { return "sys_event_quarantine" }
