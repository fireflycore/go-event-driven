package quarantine

import (
	"errors"
	"fmt"
	"strings"

	"github.com/fireflycore/go-event-driven/entity"
	"github.com/fireflycore/go-event-driven/event"
)

const (
	// TableName 为 持久化失败预算与隔离表名。
	TableName = "sys_event_quarantine"

	// CommandTableName 为受控重驱/处置命令的幂等与不可变审计表名。
	CommandTableName = "sys_event_quarantine_command"
)

// Status 表示 sys_event_quarantine 记录状态。
type Status = entity.QuarantineStatus

const (
	StatusRetryPending = entity.QuarantineStatusRetryPending
	StatusQuarantined  = entity.QuarantineStatusQuarantined
	StatusRetrying     = entity.QuarantineStatusRetrying
	StatusResolved     = entity.QuarantineStatusResolved
)

// CommandAction 表示受控恢复命令动作类型。
type CommandAction = entity.CommandAction

const (
	CommandActionRedrive      = entity.CommandActionRedrive
	CommandActionMarkResolved = entity.CommandActionMarkResolved
)

// CommandExecutionStatus 表示单次受控命令的执行状态。
type CommandExecutionStatus = entity.CommandExecutionStatus

const (
	CommandExecutionAccepted  = entity.CommandExecutionAccepted
	CommandExecutionSucceeded = entity.CommandExecutionSucceeded
	CommandExecutionFailed    = entity.CommandExecutionFailed
)

// Record 映射 sys_event_quarantine 标准基础设施表。
type Record = entity.Quarantine

// CommandRecord 映射 sys_event_quarantine_command 重驱命令幂等与不可变审计表。
type CommandRecord = entity.QuarantineCommand

// EventRecoveryKey 为具有合法 UUIDv7 event_id 的消息构造标准恢复键：event:<event_id>。
func EventRecoveryKey(eventId string) (string, error) {
	if err := event.ValidateEventId(eventId); err != nil {
		return "", err
	}
	return "event:" + eventId, nil
}

// OriginRecoveryKey 为编解码失败或缺少合法 event_id 的毒消息构造标准恢复键：origin:<origin_ref>。
// originRef 应包含环境、Stream 名称及创建代际与 Stream sequence，防重建 Stream 后序号复用。
func OriginRecoveryKey(originRef string) (string, error) {
	if strings.TrimSpace(originRef) == "" || strings.ContainsAny(originRef, " \t\r\n") {
		return "", errors.New("quarantine: invalid origin_ref")
	}
	return fmt.Sprintf("origin:%s", originRef), nil
}
