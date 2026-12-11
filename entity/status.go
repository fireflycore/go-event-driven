package entity

// OutboxStatus 为持久化记录使用的状态或策略。
type OutboxStatus string

const (
	OutboxStatusPending OutboxStatus = "PENDING"
	OutboxStatusSending OutboxStatus = "SENDING"
	OutboxStatusSent    OutboxStatus = "SENT"
	OutboxStatusDead    OutboxStatus = "DEAD"
)

// InboxStatus 为持久化记录使用的状态或策略。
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

// RecoveryPolicy 为持久化记录使用的状态或策略。
type RecoveryPolicy string

const (
	RecoveryPolicyIdempotentQueryOrRetry RecoveryPolicy = "IDEMPOTENT_QUERY_OR_RETRY"
	RecoveryPolicyPauseForVerification   RecoveryPolicy = "PAUSE_FOR_VERIFICATION"
	RecoveryPolicyAllowDuplicateRetry    RecoveryPolicy = "ALLOW_DUPLICATE_RETRY"
)

// AttemptStatus 为持久化记录使用的状态或策略。
type AttemptStatus string

const (
	AttemptStatusStarted   AttemptStatus = "STARTED"
	AttemptStatusSucceeded AttemptStatus = "SUCCEEDED"
	AttemptStatusRejected  AttemptStatus = "REJECTED"
	AttemptStatusFailed    AttemptStatus = "FAILED"
	AttemptStatusUncertain AttemptStatus = "UNCERTAIN"
	AttemptStatusDuplicate AttemptStatus = "DUPLICATE"
)

// QuarantineStatus 为持久化记录使用的状态或策略。
type QuarantineStatus string

const (
	QuarantineStatusRetryPending QuarantineStatus = "RETRY_PENDING"
	QuarantineStatusQuarantined  QuarantineStatus = "QUARANTINED"
	QuarantineStatusRetrying     QuarantineStatus = "RETRYING"
	QuarantineStatusResolved     QuarantineStatus = "RESOLVED"
)

// CommandAction 为持久化记录使用的状态或策略。
type CommandAction string

const (
	CommandActionRedrive      CommandAction = "REDRIVE"
	CommandActionMarkResolved CommandAction = "MARK_RESOLVED"
)

// CommandExecutionStatus 为持久化记录使用的状态或策略。
type CommandExecutionStatus string

const (
	CommandExecutionAccepted  CommandExecutionStatus = "ACCEPTED"
	CommandExecutionSucceeded CommandExecutionStatus = "SUCCEEDED"
	CommandExecutionFailed    CommandExecutionStatus = "FAILED"
)

// ReceiptOutboxStatus 为持久化记录使用的状态或策略。
type ReceiptOutboxStatus string

const (
	ReceiptOutboxStatusPending ReceiptOutboxStatus = "PENDING"
	ReceiptOutboxStatusSending ReceiptOutboxStatus = "SENDING"
	ReceiptOutboxStatusSent    ReceiptOutboxStatus = "SENT"
	ReceiptOutboxStatusDead    ReceiptOutboxStatus = "DEAD"
)
