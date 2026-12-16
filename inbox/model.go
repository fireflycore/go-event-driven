package inbox

import (
	"time"

	"github.com/fireflycore/go-event-driven/entity"
)

// TableName 为标准消费执行与幂等仲裁表名。
const TableName = "sys_inbox"

// AttemptTableName 为独立尝试追踪表名（与主记录分离，失败尝试在独立短事务留存）。
const AttemptTableName = "sys_event_execution_attempt"

// Status 表示 sys_inbox 记录的业务处理与恢复状态。
type Status = entity.InboxStatus

const (
	StatusProcessing      = entity.InboxStatusProcessing
	StatusSucceeded       = entity.InboxStatusSucceeded
	StatusRejected        = entity.InboxStatusRejected
	StatusUnknown         = entity.InboxStatusUnknown
	StatusUncertain       = entity.InboxStatusUncertain
	StatusRetryPending    = entity.InboxStatusRetryPending
	StatusRetryableFailed = entity.InboxStatusRetryableFailed
	StatusQuarantined     = entity.InboxStatusQuarantined
	StatusFailed          = entity.InboxStatusFailed
)

// RecoveryPolicy 表示 EffectHandler 面对 UNKNOWN 结果时的显式恢复策略。
type RecoveryPolicy = entity.RecoveryPolicy

const (
	RecoveryPolicyIdempotentQueryOrRetry = entity.RecoveryPolicyIdempotentQueryOrRetry
	RecoveryPolicyPauseForVerification   = entity.RecoveryPolicyPauseForVerification
	RecoveryPolicyAllowDuplicateRetry    = entity.RecoveryPolicyAllowDuplicateRetry
)

// Record 映射 sys_inbox 标准执行与幂等仲裁表。
type Record = entity.Inbox

// AttemptStatus 表示单次消费尝试的状态。
type AttemptStatus = entity.AttemptStatus

const (
	AttemptStatusStarted   = entity.AttemptStatusStarted
	AttemptStatusSucceeded = entity.AttemptStatusSucceeded
	AttemptStatusRejected  = entity.AttemptStatusRejected
	AttemptStatusFailed    = entity.AttemptStatusFailed
	AttemptStatusUncertain = entity.AttemptStatusUncertain
	AttemptStatusDuplicate = entity.AttemptStatusDuplicate
)

// AttemptRecord 映射 sys_event_execution_attempt，保留实际执行实例、地区、错误与耗时。
type AttemptRecord = entity.ExecutionAttempt

// ExecutionFilter 描述按订阅、状态与时间范围查询执行记录的条件。
type ExecutionFilter struct {
	// SubscriptionId 为可选逻辑订阅标识精确过滤条件。
	SubscriptionId string
	// Statuses 为可选执行状态集合过滤条件。
	Statuses []Status
	// From 为可选更新时间下界（含）。
	From *time.Time
	// To 为可选更新时间上界（不含）。
	To *time.Time
	// Limit 为最多返回的记录条数（默认 50，上限 200）。
	Limit int
}
