package entity

// OutboxStatus 表示发布方事件从待发到确认或停止重试的投递状态。
type OutboxStatus string

const (
	// OutboxStatusPending 等待首次投递，或等待失败后的下一次重试。
	OutboxStatusPending OutboxStatus = "PENDING"
	// OutboxStatusSending 已由中继领取，租约到期后可被重新领取。
	OutboxStatusSending OutboxStatus = "SENDING"
	// OutboxStatusSent 已收到消息系统的发布确认，业务结果需另查回执。
	OutboxStatusSent OutboxStatus = "SENT"
	// OutboxStatusDead 已耗尽投递重试次数，中继停止自动发送。
	OutboxStatusDead OutboxStatus = "DEAD"
)

// InboxStatus 表示同一逻辑订阅对原事件的当前执行状态。
type InboxStatus string

const (
	// InboxStatusProcessing 执行者已领取事件，业务事务尚未产生终态。
	InboxStatusProcessing InboxStatus = "PROCESSING"
	// InboxStatusSucceeded 业务变更和成功结果已提交，重复投递可复用结果。
	InboxStatusSucceeded InboxStatus = "SUCCEEDED"
	// InboxStatusRejected 业务明确拒绝，业务变更已回滚，拒绝结果已提交。
	InboxStatusRejected InboxStatus = "REJECTED"
	// InboxStatusUnknown 外部操作的结果未知，需按恢复策略处置。
	InboxStatusUnknown InboxStatus = "UNKNOWN"
	// InboxStatusUncertain 当前尝试无法确认提交结果，不能据此判定业务失败。
	InboxStatusUncertain InboxStatus = "UNCERTAIN"
	// InboxStatusRetryPending 处理已暂停，等待下一次重试。
	InboxStatusRetryPending InboxStatus = "RETRY_PENDING"
	// InboxStatusRetryableFailed 本次执行失败，后续投递可以重新尝试。
	InboxStatusRetryableFailed InboxStatus = "RETRYABLE_FAILED"
	// InboxStatusQuarantined 消息已由隔离流程接管，等待受控处理。
	InboxStatusQuarantined InboxStatus = "QUARANTINED"
	// InboxStatusFailed 执行失败，未形成可用于去重的业务终态。
	InboxStatusFailed InboxStatus = "FAILED"
)

// IsTerminalResult 返回该执行状态是否已有已提交的业务终态结果（成功或确定性业务拒绝）。
func (s InboxStatus) IsTerminalResult() bool {
	return s == InboxStatusSucceeded || s == InboxStatusRejected
}

// RecoveryPolicy 为外部操作结果未知时预留恢复策略，当前事务型处理器不执行外部操作恢复。
type RecoveryPolicy string

const (
	// RecoveryPolicyIdempotentQueryOrRetry 通过查询结果或幂等重试恢复。
	RecoveryPolicyIdempotentQueryOrRetry RecoveryPolicy = "IDEMPOTENT_QUERY_OR_RETRY"
	// RecoveryPolicyPauseForVerification 暂停自动执行，等待核实外部结果。
	RecoveryPolicyPauseForVerification RecoveryPolicy = "PAUSE_FOR_VERIFICATION"
	// RecoveryPolicyAllowDuplicateRetry 业务明确允许重复执行时可再次尝试。
	RecoveryPolicyAllowDuplicateRetry RecoveryPolicy = "ALLOW_DUPLICATE_RETRY"
)

// AttemptStatus 记录一次投递的执行结果，同一事件可以有多次尝试。
type AttemptStatus string

const (
	// AttemptStatusStarted 已持久化尝试记录，尚未写回本次结果。
	AttemptStatusStarted AttemptStatus = "STARTED"
	// AttemptStatusSucceeded 本次业务执行成功并已提交。
	AttemptStatusSucceeded AttemptStatus = "SUCCEEDED"
	// AttemptStatusRejected 本次执行得到确定的业务拒绝。
	AttemptStatusRejected AttemptStatus = "REJECTED"
	// AttemptStatusFailed 本次尝试失败，后续重试单独记录。
	AttemptStatusFailed AttemptStatus = "FAILED"
	// AttemptStatusUncertain 本次尝试的提交结果无法确认。
	AttemptStatusUncertain AttemptStatus = "UNCERTAIN"
	// AttemptStatusDuplicate 命中已提交的终态，未再次执行业务回调。
	AttemptStatusDuplicate AttemptStatus = "DUPLICATE"
)

// QuarantineStatus 表示失败消息当前由消息系统重投、由隔离流程接管或已解决。
type QuarantineStatus string

const (
	// QuarantineStatusRetryPending 业务失败次数尚未达到隔离阈值，仍由消息系统重投。
	QuarantineStatusRetryPending QuarantineStatus = "RETRY_PENDING"
	// QuarantineStatusQuarantined 已持久化隔离，等待人工处置或授权重驱。
	QuarantineStatusQuarantined QuarantineStatus = "QUARANTINED"
	// QuarantineStatusRetrying 重驱命令已受理，等待领取或正在执行。
	QuarantineStatusRetrying QuarantineStatus = "RETRYING"
	// QuarantineStatusResolved 重试成功或已人工确认解决，保留记录供审计。
	QuarantineStatusResolved QuarantineStatus = "RESOLVED"
)

// CommandAction 区分重新投递隔离消息和人工确认解决。
type CommandAction string

const (
	// CommandActionRedrive 请求按原事件标识重新执行隔离消息。
	CommandActionRedrive CommandAction = "REDRIVE"
	// CommandActionMarkResolved 人工确认问题已解决，跳过业务重放。
	CommandActionMarkResolved CommandAction = "MARK_RESOLVED"
)

// CommandExecutionStatus 记录单条处置命令的受理和执行结果。
type CommandExecutionStatus string

const (
	// CommandExecutionAccepted 处置命令已持久化，等待执行结果。
	CommandExecutionAccepted CommandExecutionStatus = "ACCEPTED"
	// CommandExecutionSucceeded 命令已完成，处置结果已写回。
	CommandExecutionSucceeded CommandExecutionStatus = "SUCCEEDED"
	// CommandExecutionFailed 本次处置失败，保留错误供后续核对。
	CommandExecutionFailed CommandExecutionStatus = "FAILED"
)

// ReceiptOutboxStatus 表示消费方产生的回执向原发布方投递的进度。
type ReceiptOutboxStatus string

const (
	// ReceiptOutboxStatusPending 业务结果已写入待发队列，等待发送或重试。
	ReceiptOutboxStatusPending ReceiptOutboxStatus = "PENDING"
	// ReceiptOutboxStatusSending 中继已领取回执，正在向原发布方投递。
	ReceiptOutboxStatusSending ReceiptOutboxStatus = "SENDING"
	// ReceiptOutboxStatusSent 消息系统已确认接收回执，原发布方仍需归集。
	ReceiptOutboxStatusSent ReceiptOutboxStatus = "SENT"
	// ReceiptOutboxStatusDead 预留给停止投递的回执，当前回执中继会持续重试。
	ReceiptOutboxStatusDead ReceiptOutboxStatus = "DEAD"
)
