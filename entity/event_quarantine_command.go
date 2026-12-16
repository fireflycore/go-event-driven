package entity

import "time"

// QuarantineCommand 声明 sys_event_quarantine_command 的表结构、索引和约束。
type QuarantineCommand struct {
	// Id 是命令主键，用于关联异步重驱的完成结果。
	Id string `gorm:"column:id;type:uuid;primaryKey;not null"`
	// QuarantineId 指向本次处置的隔离记录。
	QuarantineId string `gorm:"column:quarantine_id;type:uuid;not null;index:idx_sys_event_quarantine_cmd_qid,priority:1"`
	// TargetConsumerScope 记录命令最终选定的消费职责，默认沿用原职责。
	TargetConsumerScope string `gorm:"column:target_consumer_scope;type:text;not null;default:''"`
	// CommandIdempotencyKey 唯一标识一次处置请求，重复提交时据此查询原命令。
	CommandIdempotencyKey string `gorm:"column:command_idempotency_key;type:text;not null;check:sys_event_quarantine_command_command_idempotency_key_check,btrim(command_idempotency_key) <> '';uniqueIndex:uq_sys_event_quarantine_cmd_idempotency,priority:1"`
	// Action 区分重新执行业务与人工确认解决。
	Action CommandAction `gorm:"column:action;type:text;not null;check:sys_event_quarantine_command_action_check,action IN ('REDRIVE', 'MARK_RESOLVED')"`
	// ExpectedStatus 是命令受理时要求的隔离状态。
	ExpectedStatus QuarantineStatus `gorm:"column:expected_status;type:text;not null;check:sys_event_quarantine_command_expected_status_check,expected_status IN ('RETRY_PENDING', 'QUARANTINED', 'RETRYING', 'RESOLVED')"`
	// ExpectedClaimToken 是操作者读取记录时的领取令牌，用于识别过期请求。
	ExpectedClaimToken int64 `gorm:"column:expected_claim_token;type:bigint;not null;check:sys_event_quarantine_command_expected_claim_token_check,expected_claim_token >= 0"`
	// ActorUserId 是发起处置的已认证操作者。
	ActorUserId string `gorm:"column:actor_user_id;type:text;not null;check:sys_event_quarantine_command_actor_user_id_check,btrim(actor_user_id) <> ''"`
	// Reason 记录做出本次处置决定的原因。
	Reason string `gorm:"column:reason;type:text;not null;check:sys_event_quarantine_command_reason_check,btrim(reason) <> ''"`
	// ExecutionStatus 区分已受理、已成功和已失败。
	ExecutionStatus CommandExecutionStatus `gorm:"column:execution_status;type:text;not null;default:'ACCEPTED';check:sys_event_quarantine_command_execution_status_check,execution_status IN ('ACCEPTED', 'SUCCEEDED', 'FAILED')"`
	// ExecutionDetail 保存重驱失败的诊断信息。
	ExecutionDetail string `gorm:"column:execution_detail;type:text;not null;default:''"`
	// CreatedAt 是命令获准并写入审计表的时间。
	CreatedAt time.Time `gorm:"column:created_at;type:timestamptz;not null;default:now();index:idx_sys_event_quarantine_cmd_qid,priority:2,sort:desc"`
	// CompletedAt 记录最终处置时间，等待执行期间为空。
	CompletedAt *time.Time `gorm:"column:completed_at;type:timestamptz"`
	// Quarantine 保证有审计流水的隔离记录不能被删除。
	Quarantine *Quarantine `gorm:"foreignKey:QuarantineId;references:Id;constraint:fk_sys_event_quarantine_command_quarantine,OnDelete:RESTRICT" json:"-"`
}

// TableName 返回隔离处置命令的表名。
func (QuarantineCommand) TableName() string { return "sys_event_quarantine_command" }
