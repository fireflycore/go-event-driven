package quarantine

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/fireflycore/go-event-driven/event"
)

const (
	// TableName 为 M1 持久化失败预算与隔离表名。
	TableName = "sys_event_quarantine"

	// CommandTableName 为受控重驱/处置命令的幂等与不可变审计表名。
	CommandTableName = "sys_event_quarantine_command"
)

// Status 表示 sys_event_quarantine 记录状态。
type Status string

const (
	StatusRetryPending Status = "RETRY_PENDING"
	StatusQuarantined  Status = "QUARANTINED"
	StatusRetrying     Status = "RETRYING"
	StatusResolved     Status = "RESOLVED"
)

// CommandAction 表示受控恢复命令动作类型。
type CommandAction string

const (
	CommandActionRedrive      CommandAction = "REDRIVE"
	CommandActionMarkResolved CommandAction = "MARK_RESOLVED"
)

// CommandExecutionStatus 表示单次受控命令的执行状态。
type CommandExecutionStatus string

const (
	CommandExecutionAccepted  CommandExecutionStatus = "ACCEPTED"
	CommandExecutionSucceeded CommandExecutionStatus = "SUCCEEDED"
	CommandExecutionFailed    CommandExecutionStatus = "FAILED"
)

// Record 映射 sys_event_quarantine 标准基础设施表。
type Record struct {
	ID            string `gorm:"column:id;type:uuid;primaryKey"`
	ConsumerScope string `gorm:"column:consumer_scope;type:text;not null"`
	// TargetConsumerScope 仅由受控重驱命令设置；ConsumerScope 保留原接收职责。
	TargetConsumerScope string     `gorm:"column:target_consumer_scope;type:text;not null;default:''"`
	RecoveryKey         string     `gorm:"column:recovery_key;type:text;not null"`
	EventID             *string    `gorm:"column:event_id;type:uuid"`
	OriginRef           string     `gorm:"column:origin_ref;type:text;not null"`
	Subject             string     `gorm:"column:subject;type:text;not null"`
	RawPayload          []byte     `gorm:"column:raw_payload;type:bytea;not null"`
	SafeHeaders         string     `gorm:"column:safe_headers;type:jsonb;not null;default:'{}'"`
	PayloadDigest       string     `gorm:"column:payload_digest;type:text;not null"`
	ReasonCode          string     `gorm:"column:reason_code;type:text;not null"`
	Status              Status     `gorm:"column:status;type:text;not null"`
	FailureCount        int32      `gorm:"column:failure_count;type:integer;not null;default:1"`
	ClaimToken          int64      `gorm:"column:claim_token;type:bigint;not null;default:0"`
	LockedUntil         *time.Time `gorm:"column:locked_until;type:timestamptz"`
	NextRetryAt         *time.Time `gorm:"column:next_retry_at;type:timestamptz"`
	LastError           string     `gorm:"column:last_error;type:text;not null;default:''"`
	LastCommandID       *string    `gorm:"column:last_command_id;type:uuid"`
	CreatedAt           time.Time  `gorm:"column:created_at;type:timestamptz;not null"`
	UpdatedAt           time.Time  `gorm:"column:updated_at;type:timestamptz;not null"`
	ResolvedAt          *time.Time `gorm:"column:resolved_at;type:timestamptz"`
}

// TableName 返回固定物理表名。
func (Record) TableName() string {
	return TableName
}

// CommandRecord 映射 sys_event_quarantine_command 重驱命令幂等与不可变审计表。
type CommandRecord struct {
	ID                    string                 `gorm:"column:id;type:uuid;primaryKey"`
	QuarantineID          string                 `gorm:"column:quarantine_id;type:uuid;not null"`
	TargetConsumerScope   string                 `gorm:"column:target_consumer_scope;type:text;not null;default:''"`
	CommandIdempotencyKey string                 `gorm:"column:command_idempotency_key;type:text;not null"`
	Action                CommandAction          `gorm:"column:action;type:text;not null"`
	ExpectedStatus        Status                 `gorm:"column:expected_status;type:text;not null"`
	ExpectedClaimToken    int64                  `gorm:"column:expected_claim_token;type:bigint;not null"`
	ActorUserID           string                 `gorm:"column:actor_user_id;type:text;not null"`
	Reason                string                 `gorm:"column:reason;type:text;not null"`
	ExecutionStatus       CommandExecutionStatus `gorm:"column:execution_status;type:text;not null;default:ACCEPTED"`
	ExecutionDetail       string                 `gorm:"column:execution_detail;type:text;not null;default:''"`
	CreatedAt             time.Time              `gorm:"column:created_at;type:timestamptz;not null"`
	CompletedAt           *time.Time             `gorm:"column:completed_at;type:timestamptz"`
}

// TableName 返回固定物理表名。
func (CommandRecord) TableName() string {
	return CommandTableName
}

// EventRecoveryKey 为具有合法 UUIDv7 event_id 的消息构造标准恢复键：event:<event_id>。
func EventRecoveryKey(eventID string) (string, error) {
	if err := event.ValidateEventID(eventID); err != nil {
		return "", err
	}
	return "event:" + eventID, nil
}

// OriginRecoveryKey 为编解码失败或缺少合法 event_id 的毒消息构造标准恢复键：origin:<origin_ref>。
// originRef 应包含环境、Stream 名称及创建代际与 Stream sequence，防重建 Stream 后序号复用。
func OriginRecoveryKey(originRef string) (string, error) {
	if strings.TrimSpace(originRef) == "" || strings.ContainsAny(originRef, " \t\r\n") {
		return "", errors.New("quarantine: invalid origin_ref")
	}
	return fmt.Sprintf("origin:%s", originRef), nil
}
