package quarantine

import (
	"errors"
	"fmt"
	"strings"

	"github.com/fireflycore/go-event-driven/entity"
	"github.com/fireflycore/go-event-driven/event"
)

const (
	// TableName 是记录消费失败次数和隔离状态的表名。
	TableName = "sys_event_quarantine"

	// CommandTableName 是记录处置命令及其执行结果的审计表名。
	CommandTableName = "sys_event_quarantine_command"
)

// Status 表示 sys_event_quarantine 记录状态。
type Status = entity.QuarantineStatus

const (
	// StatusRetryPending 业务失败次数尚未达到隔离阈值，仍由消息系统重投。
	StatusRetryPending = entity.QuarantineStatusRetryPending
	// StatusQuarantined 已持久化隔离，等待人工处置或授权重驱。
	StatusQuarantined = entity.QuarantineStatusQuarantined
	// StatusRetrying 重驱命令已受理，等待领取或正在执行。
	StatusRetrying = entity.QuarantineStatusRetrying
	// StatusResolved 重试成功或已人工确认解决，保留记录供审计。
	StatusResolved = entity.QuarantineStatusResolved
)

// CommandAction 表示受控恢复命令动作类型。
type CommandAction = entity.CommandAction

const (
	// CommandActionRedrive 请求按原事件标识重新执行隔离消息。
	CommandActionRedrive = entity.CommandActionRedrive
	// CommandActionMarkResolved 人工确认问题已解决，跳过业务重放。
	CommandActionMarkResolved = entity.CommandActionMarkResolved
)

// CommandExecutionStatus 表示单次受控命令的执行状态。
type CommandExecutionStatus = entity.CommandExecutionStatus

const (
	// CommandExecutionAccepted 处置命令已持久化，等待执行结果。
	CommandExecutionAccepted = entity.CommandExecutionAccepted
	// CommandExecutionSucceeded 命令已完成，处置结果已写回。
	CommandExecutionSucceeded = entity.CommandExecutionSucceeded
	// CommandExecutionFailed 本次处置失败，保留错误供后续核对。
	CommandExecutionFailed = entity.CommandExecutionFailed
)

// Record 映射 sys_event_quarantine 标准基础设施表。
type Record = entity.Quarantine

// CommandRecord 记录处置请求的原始参数及后续写回的执行结果。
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
