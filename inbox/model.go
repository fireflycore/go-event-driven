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
	// StatusProcessing 执行者已领取事件，业务事务尚未产生终态。
	StatusProcessing = entity.InboxStatusProcessing
	// StatusSucceeded 业务变更和成功结果已提交，重复投递可复用结果。
	StatusSucceeded = entity.InboxStatusSucceeded
	// StatusRejected 业务明确拒绝，业务变更已回滚，拒绝结果已提交。
	StatusRejected = entity.InboxStatusRejected
	// StatusUnknown 外部操作的结果未知，需按恢复策略处置。
	StatusUnknown = entity.InboxStatusUnknown
	// StatusUncertain 当前尝试无法确认提交结果，不能据此判定业务失败。
	StatusUncertain = entity.InboxStatusUncertain
	// StatusRetryPending 处理已暂停，等待下一次重试。
	StatusRetryPending = entity.InboxStatusRetryPending
	// StatusRetryableFailed 本次执行失败，后续投递可以重新尝试。
	StatusRetryableFailed = entity.InboxStatusRetryableFailed
	// StatusQuarantined 消息已由隔离流程接管，等待受控处理。
	StatusQuarantined = entity.InboxStatusQuarantined
	// StatusFailed 执行失败，未形成可用于去重的业务终态。
	StatusFailed = entity.InboxStatusFailed
)

// RecoveryPolicy 为外部操作结果未知时预留恢复策略，当前事务型处理器不使用。
type RecoveryPolicy = entity.RecoveryPolicy

const (
	// RecoveryPolicyIdempotentQueryOrRetry 通过查询结果或幂等重试恢复。
	RecoveryPolicyIdempotentQueryOrRetry = entity.RecoveryPolicyIdempotentQueryOrRetry
	// RecoveryPolicyPauseForVerification 暂停自动执行，等待核实外部结果。
	RecoveryPolicyPauseForVerification = entity.RecoveryPolicyPauseForVerification
	// RecoveryPolicyAllowDuplicateRetry 业务明确允许重复执行时可再次尝试。
	RecoveryPolicyAllowDuplicateRetry = entity.RecoveryPolicyAllowDuplicateRetry
)

// Record 映射 sys_inbox 标准执行与幂等仲裁表。
type Record = entity.Inbox

// AttemptStatus 表示单次消费尝试的状态。
type AttemptStatus = entity.AttemptStatus

const (
	// AttemptStatusStarted 已持久化尝试记录，尚未写回本次结果。
	AttemptStatusStarted = entity.AttemptStatusStarted
	// AttemptStatusSucceeded 本次业务执行成功并已提交。
	AttemptStatusSucceeded = entity.AttemptStatusSucceeded
	// AttemptStatusRejected 本次执行得到确定的业务拒绝。
	AttemptStatusRejected = entity.AttemptStatusRejected
	// AttemptStatusFailed 本次尝试失败，后续重试单独记录。
	AttemptStatusFailed = entity.AttemptStatusFailed
	// AttemptStatusUncertain 本次尝试的提交结果无法确认。
	AttemptStatusUncertain = entity.AttemptStatusUncertain
	// AttemptStatusDuplicate 命中已提交的终态，未再次执行业务回调。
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
