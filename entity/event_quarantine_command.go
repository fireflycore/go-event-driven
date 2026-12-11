package entity

import (
	"time"
)

// QuarantineCommand 声明 sys_event_quarantine_command 的表结构、索引和约束。
type QuarantineCommand struct {
	Id                    string                 `gorm:"column:id;type:uuid;primaryKey;not null"`
	QuarantineId          string                 `gorm:"column:quarantine_id;type:uuid;not null;index:idx_sys_event_quarantine_cmd_qid,priority:1"`
	TargetConsumerScope   string                 `gorm:"column:target_consumer_scope;type:text;not null;default:''"`
	CommandIdempotencyKey string                 `gorm:"column:command_idempotency_key;type:text;not null;check:sys_event_quarantine_command_command_idempotency_key_check,btrim(command_idempotency_key) <> '';uniqueIndex:uq_sys_event_quarantine_cmd_idempotency,priority:1"`
	Action                CommandAction          `gorm:"column:action;type:text;not null;check:sys_event_quarantine_command_action_check,action IN ('REDRIVE', 'MARK_RESOLVED')"`
	ExpectedStatus        QuarantineStatus       `gorm:"column:expected_status;type:text;not null;check:sys_event_quarantine_command_expected_status_check,expected_status IN ('RETRY_PENDING', 'QUARANTINED', 'RETRYING', 'RESOLVED')"`
	ExpectedClaimToken    int64                  `gorm:"column:expected_claim_token;type:bigint;not null;check:sys_event_quarantine_command_expected_claim_token_check,expected_claim_token >= 0"`
	ActorUserId           string                 `gorm:"column:actor_user_id;type:text;not null;check:sys_event_quarantine_command_actor_user_id_check,btrim(actor_user_id) <> ''"`
	Reason                string                 `gorm:"column:reason;type:text;not null;check:sys_event_quarantine_command_reason_check,btrim(reason) <> ''"`
	ExecutionStatus       CommandExecutionStatus `gorm:"column:execution_status;type:text;not null;default:'ACCEPTED';check:sys_event_quarantine_command_execution_status_check,execution_status IN ('ACCEPTED', 'SUCCEEDED', 'FAILED')"`
	ExecutionDetail       string                 `gorm:"column:execution_detail;type:text;not null;default:''"`
	CreatedAt             time.Time              `gorm:"column:created_at;type:timestamptz;not null;default:now();index:idx_sys_event_quarantine_cmd_qid,priority:2,sort:desc"`
	CompletedAt           *time.Time             `gorm:"column:completed_at;type:timestamptz"`
	// Quarantine 保证有审计流水的隔离记录不能被删除。
	Quarantine *Quarantine `gorm:"foreignKey:QuarantineId;references:Id;constraint:fk_sys_event_quarantine_command_quarantine,OnDelete:RESTRICT" json:"-"`
}

func (QuarantineCommand) TableName() string { return "sys_event_quarantine_command" }
