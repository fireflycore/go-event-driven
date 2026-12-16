package entity

import "time"

// ExecutionAttempt 声明 sys_event_execution_attempt 的表结构、索引和约束。
type ExecutionAttempt struct {
	// Id 为尝试记录唯一标识（UUID 主键）。
	Id string `gorm:"column:id;type:uuid;primaryKey;not null"`
	// ConsumerScope 为所属逻辑订阅标识。
	ConsumerScope string `gorm:"column:consumer_scope;type:text;not null;check:sys_event_execution_attempt_consumer_scope_check,btrim(consumer_scope) <> '';uniqueIndex:uq_sys_event_attempt_sequence,priority:1;index:idx_sys_event_attempt_lookup,priority:1"`
	// EventId 为所属事件标识。
	EventId string `gorm:"column:event_id;type:uuid;not null;uniqueIndex:uq_sys_event_attempt_sequence,priority:2;index:idx_sys_event_attempt_lookup,priority:2"`
	// AttemptNo 为订阅内递增尝试序号。
	AttemptNo int32 `gorm:"column:attempt_no;type:integer;not null;check:sys_event_execution_attempt_attempt_no_check,attempt_no > 0;uniqueIndex:uq_sys_event_attempt_sequence,priority:3;index:idx_sys_event_attempt_lookup,priority:3,sort:desc"`
	// ClaimToken 为本次尝试持有的租约令牌。
	ClaimToken int64 `gorm:"column:claim_token;type:bigint;not null;check:sys_event_execution_attempt_claim_token_check,claim_token > 0"`
	// ExecutorInstance 为执行实例标识。
	ExecutorInstance string `gorm:"column:executor_instance;type:text;not null;default:''"`
	// ExecutorRegion 为执行所在地区标识。
	ExecutorRegion string `gorm:"column:executor_region;type:text;not null;default:''"`
	// Status 为本次尝试状态；DUPLICATE 表示仅复用已提交结果，未重做业务。
	Status AttemptStatus `gorm:"column:status;type:text;not null;check:sys_event_execution_attempt_status_check,status IN ('STARTED', 'SUCCEEDED', 'REJECTED', 'FAILED', 'UNCERTAIN', 'DUPLICATE')"`
	// ErrorMessage 为失败或拒绝时的错误详情。
	ErrorMessage string `gorm:"column:error_message;type:text;not null;default:''"`
	// StartedAt 为尝试开始时间。
	StartedAt time.Time `gorm:"column:started_at;type:timestamptz;not null;default:now()"`
	// FinishedAt 为尝试结束时间。
	FinishedAt *time.Time `gorm:"column:finished_at;type:timestamptz"`
	// DurationMs 为单次执行耗时（毫秒）。
	DurationMs int64 `gorm:"column:duration_ms;type:bigint;not null;default:0;check:sys_event_execution_attempt_duration_ms_check,duration_ms >= 0"`
}

// TableName 返回单次执行尝试的表名。
func (ExecutionAttempt) TableName() string { return "sys_event_execution_attempt" }
