package entity

// OutboxStatus 表示发布方事件从待发到确认或停止重试的投递状态。
type OutboxStatus string

const (
	OutboxStatusPending OutboxStatus = "PENDING"
	OutboxStatusSending OutboxStatus = "SENDING"
	OutboxStatusSent    OutboxStatus = "SENT"
	OutboxStatusDead    OutboxStatus = "DEAD"
)

// InboxStatus 表示同一逻辑订阅对原事件的当前执行状态。
type InboxStatus string

const (
	InboxStatusProcessing      InboxStatus = "PROCESSING"
	InboxStatusSucceeded       InboxStatus = "SUCCEEDED"
	InboxStatusRejected        InboxStatus = "REJECTED"
	InboxStatusUnknown         InboxStatus = "UNKNOWN"
	InboxStatusUncertain       InboxStatus = "UNCERTAIN"
	InboxStatusRetryPending    InboxStatus = "RETRY_PENDING"
	InboxStatusRetryableFailed InboxStatus = "RETRYABLE_FAILED"
	InboxStatusQuarantined     InboxStatus = "QUARANTINED"
	InboxStatusFailed          InboxStatus = "FAILED"
)

// IsTerminalResult 返回该执行状态是否已有已提交的业务终态结果（成功或确定性业务拒绝）。
func (s InboxStatus) IsTerminalResult() bool {
	return s == InboxStatusSucceeded || s == InboxStatusRejected
}

// RecoveryPolicy 规定外部操作结果未知时是否允许重试或需要人工核实。
type RecoveryPolicy string

const (
	RecoveryPolicyIdempotentQueryOrRetry RecoveryPolicy = "IDEMPOTENT_QUERY_OR_RETRY"
	RecoveryPolicyPauseForVerification   RecoveryPolicy = "PAUSE_FOR_VERIFICATION"
	RecoveryPolicyAllowDuplicateRetry    RecoveryPolicy = "ALLOW_DUPLICATE_RETRY"
)

// AttemptStatus 记录一次投递的执行结果，同一事件可以有多次尝试。
type AttemptStatus string

const (
	AttemptStatusStarted   AttemptStatus = "STARTED"
	AttemptStatusSucceeded AttemptStatus = "SUCCEEDED"
	AttemptStatusRejected  AttemptStatus = "REJECTED"
	AttemptStatusFailed    AttemptStatus = "FAILED"
	AttemptStatusUncertain AttemptStatus = "UNCERTAIN"
	AttemptStatusDuplicate AttemptStatus = "DUPLICATE"
)

// QuarantineStatus 表示失败消息当前由消息系统重投、由隔离流程接管或已解决。
type QuarantineStatus string

const (
	QuarantineStatusRetryPending QuarantineStatus = "RETRY_PENDING"
	QuarantineStatusQuarantined  QuarantineStatus = "QUARANTINED"
	QuarantineStatusRetrying     QuarantineStatus = "RETRYING"
	QuarantineStatusResolved     QuarantineStatus = "RESOLVED"
)

// CommandAction 区分重新投递隔离消息和人工确认解决。
type CommandAction string

const (
	CommandActionRedrive      CommandAction = "REDRIVE"
	CommandActionMarkResolved CommandAction = "MARK_RESOLVED"
)

// CommandExecutionStatus 记录单条处置命令的受理和执行结果。
type CommandExecutionStatus string

const (
	CommandExecutionAccepted  CommandExecutionStatus = "ACCEPTED"
	CommandExecutionSucceeded CommandExecutionStatus = "SUCCEEDED"
	CommandExecutionFailed    CommandExecutionStatus = "FAILED"
)

// ReceiptOutboxStatus 表示消费方产生的回执向原发布方投递的进度。
type ReceiptOutboxStatus string

const (
	ReceiptOutboxStatusPending ReceiptOutboxStatus = "PENDING"
	ReceiptOutboxStatusSending ReceiptOutboxStatus = "SENDING"
	ReceiptOutboxStatusSent    ReceiptOutboxStatus = "SENT"
	ReceiptOutboxStatusDead    ReceiptOutboxStatus = "DEAD"
)
