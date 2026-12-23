package entity

import (
	"github.com/fireflycore/go-event-driven/event"
	"time"
)

// ReceiptOutbox 声明 sys_event_receipt_outbox 的表结构、索引和约束。
type ReceiptOutbox struct {
	// ReceiptId 为回执全局唯一标识（主键）。
	ReceiptId string `gorm:"column:receipt_id;type:uuid;primaryKey;not null"`
	// EventId 为对应原事件标识。
	EventId string `gorm:"column:event_id;type:uuid;not null;uniqueIndex:uq_sys_event_receipt_outbox_revision,priority:2"`
	// EventType 为对应原事件类型名。
	EventType string `gorm:"column:event_type;type:text;not null;check:sys_event_receipt_outbox_event_type_check,btrim(event_type) <> ''"`
	// SubscriptionId 为产出回执的逻辑订阅标识。
	SubscriptionId string `gorm:"column:consumer_scope;type:text;not null;check:sys_event_receipt_outbox_consumer_scope_check,btrim(consumer_scope) <> '';uniqueIndex:uq_sys_event_receipt_outbox_revision,priority:1"`
	// ResultRevision 为结果单调修订号。
	ResultRevision int64 `gorm:"column:result_revision;type:bigint;not null;check:sys_event_receipt_outbox_result_revision_check,result_revision > 0;uniqueIndex:uq_sys_event_receipt_outbox_revision,priority:3"`
	// Outcome 为结果分类（SUCCEEDED/REJECTED/QUARANTINED）。
	Outcome event.ExecutionOutcome `gorm:"column:outcome;type:text;not null;check:sys_event_receipt_outbox_outcome_check,outcome IN ('SUCCEEDED', 'REJECTED', 'QUARANTINED')"`
	// ResultCode 为业务结果码或拒绝码。
	ResultCode string `gorm:"column:result_code;type:text;not null;default:''"`
	// ResultSummary 为结果摘要。
	ResultSummary string `gorm:"column:result_summary;type:text;not null;default:''"`
	// ResultRef 为业务单号或任务引用。
	ResultRef string `gorm:"column:result_ref;type:text;not null;default:''"`
	// SourceService 为原事件发布方的应用 ID，用于确定回执地址。
	SourceService string `gorm:"column:source_service;type:text;not null;check:sys_event_receipt_outbox_source_service_check,btrim(source_service) <> ''"`
	// TargetSubject 为隔离回执控制主题（rcpt.<env>.<source_service>）。
	TargetSubject string `gorm:"column:target_subject;type:text;not null;check:sys_event_receipt_outbox_target_subject_check,btrim(target_subject) <> ''"`
	// PayloadBytes 为回执信封序列化字节。
	PayloadBytes []byte `gorm:"column:payload_bytes;type:bytea;not null;check:sys_event_receipt_outbox_payload_bytes_check,octet_length(payload_bytes) > 0"`
	// Status 为待发回执中继状态。
	Status ReceiptOutboxStatus `gorm:"column:status;type:text;not null;default:'PENDING';check:sys_event_receipt_outbox_status_check,status IN ('PENDING', 'SENDING', 'SENT', 'DEAD');index:idx_sys_event_receipt_outbox_dispatch,priority:1"`
	// ClaimToken 为发送中继租约令牌。
	ClaimToken int64 `gorm:"column:claim_token;type:bigint;not null;default:0;check:sys_event_receipt_outbox_claim_token_check,claim_token >= 0"`
	// RetryCount 为已尝试重试发送次数。
	RetryCount int32 `gorm:"column:retry_count;type:integer;not null;default:0;check:sys_event_receipt_outbox_retry_count_check,retry_count >= 0"`
	// NextRetryAt 为下一次允许发送时间。
	NextRetryAt time.Time `gorm:"column:next_retry_at;type:timestamptz;not null;default:now();index:idx_sys_event_receipt_outbox_dispatch,priority:2"`
	// LockedUntil 为当前发送租约过期时间。
	LockedUntil *time.Time `gorm:"column:locked_until;type:timestamptz;check:chk_sys_event_receipt_outbox_sending,status <> 'SENDING' OR (claim_token > 0 AND locked_until IS NOT NULL);index:idx_sys_event_receipt_outbox_dispatch,priority:3"`
	// LastError 为最近一次发送错误说明。
	LastError string `gorm:"column:last_error;type:text;not null;default:''"`
	// CreatedAt 为待发回执入库时间。
	CreatedAt time.Time `gorm:"column:created_at;type:timestamptz;not null;default:now()"`
	// SentAt 为回执投递确认时间。
	SentAt *time.Time `gorm:"column:sent_at;type:timestamptz;check:chk_sys_event_receipt_outbox_sent,status <> 'SENT' OR sent_at IS NOT NULL"`
}

// TableName 返回待发回执的表名。
func (ReceiptOutbox) TableName() string { return "sys_event_receipt_outbox" }
