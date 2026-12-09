package saga

import (
	"errors"
	"fmt"
	"strings"
)

var (
	// ErrNilTxManager 表示未提供有效的本地事务管理器。
	ErrNilTxManager = errors.New("saga: nil tx manager")

	// ErrNilOutbox 表示未提供有效的事务 Outbox。
	ErrNilOutbox = errors.New("saga: nil outbox")

	// ErrInvalidConfig 表示 Saga 编排器、参与方或恢复 Worker 配置非法。
	ErrInvalidConfig = errors.New("saga: invalid configuration")

	// ErrInvalidWorkflow 表示工作流定义缺失必填项或节点声明不完整。
	ErrInvalidWorkflow = errors.New("saga: invalid workflow definition")

	// ErrDuplicateWorkflow 表示同一 (workflow_name, workflow_version) 已注册。
	ErrDuplicateWorkflow = errors.New("saga: duplicate workflow registration")

	// ErrWorkflowNotRegistered 表示找不到对应版本的流程定义，禁止用新版本静默推进历史实例。
	ErrWorkflowNotRegistered = errors.New("saga: workflow version is not registered")

	// ErrCyclicWorkflow 表示流程节点依赖图存在环。
	ErrCyclicWorkflow = errors.New("saga: workflow dependency graph contains a cycle")

	// ErrInvalidStep 表示参与方步骤或流程节点定义非法。
	ErrInvalidStep = errors.New("saga: invalid step definition")

	// ErrDuplicateStep 表示参与方重复注册相同步骤路由。
	ErrDuplicateStep = errors.New("saga: duplicate step registration")

	// ErrStepNotRegistered 表示收到未在当前参与方注册的步骤命令。
	ErrStepNotRegistered = errors.New("saga: participant step is not registered")

	// ErrSagaNotFound 表示未找到指定的 Saga 实例。
	ErrSagaNotFound = errors.New("saga: instance not found")

	// ErrIdempotencyConflict 表示同一 (workflow_name, idempotency_key) 携带了不同版本或不同请求摘要。
	ErrIdempotencyConflict = errors.New("saga: idempotency key conflict with different workflow version or input digest")

	// ErrRequestDigestMismatch 表示同一 (operation_id, step_id) 收到了不同的请求摘要，拒绝覆写或推进。
	ErrRequestDigestMismatch = errors.New("saga: request digest mismatch for step")

	// ErrUntrustedReply 表示步骤结果消息的来源、租户、参与者、流程/步骤或摘要校验未通过。
	ErrUntrustedReply = errors.New("saga: untrusted or mismatched reply message")

	// ErrInvalidProtocol 表示 Saga 命令或结果消息格式、版本或字段非法。
	ErrInvalidProtocol = errors.New("saga: invalid protocol message")

	// ErrLeaseLost 表示当前恢复执行者的 claim_token 租约已失效，禁止覆盖新状态。
	ErrLeaseLost = errors.New("saga: claim_token lease lost")

	// ErrMissingRPCBinding 表示 RPC 远端步骤缺少已注册的逻辑 RPCInvoker 绑定。
	ErrMissingRPCBinding = errors.New("saga: missing RPC invoker binding for step")

	// ErrWorkflowTransportMismatch 表示在途持久化步骤的传输类型、绑定或参与方声明与当前注册流程版本不一致，禁止同版本热切换传输。
	ErrWorkflowTransportMismatch = errors.New("saga: persisted step transport or binding conflicts with registered workflow version")

	// ErrUntrustedCaller 表示 RPC 参与方收到未经传输认证或与命令声明/白名单不匹配的调用方请求。
	ErrUntrustedCaller = errors.New("saga: untrusted or mismatched RPC caller")

	// ErrTCCNotSupported 显式声明当前版本尚未实现 TCC 预留模型。
	ErrTCCNotSupported = errors.New("saga: TCC mode is not yet supported")
)

// BusinessRejectionError 表示参与方对正向步骤作出的确定业务拒绝。
// 该错误触发本地业务写回滚至 SAVEPOINT，并在同一事务中持久化 REJECTED 仲裁记录与失败回传 Outbox。
type BusinessRejectionError struct {
	Code    string
	Message string
	Cause   error
}

func (e *BusinessRejectionError) Error() string {
	if e == nil {
		return ""
	}
	if e.Cause != nil {
		return fmt.Sprintf("saga business rejection [%s]: %s: %v", e.Code, e.Message, e.Cause)
	}
	return fmt.Sprintf("saga business rejection [%s]: %s", e.Code, e.Message)
}

func (e *BusinessRejectionError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// Reject 构造确定业务拒绝错误，通知编排器触发全局补偿而非仅在消费端抛错重试。
func Reject(code, message string) error {
	code = strings.TrimSpace(code)
	if code == "" {
		code = "BUSINESS_REJECTED"
	}
	return &BusinessRejectionError{
		Code:    code,
		Message: strings.TrimSpace(message),
	}
}

// RejectWrap 构造带原始原因的确定业务拒绝错误。
func RejectWrap(code, message string, cause error) error {
	code = strings.TrimSpace(code)
	if code == "" {
		code = "BUSINESS_REJECTED"
	}
	if strings.TrimSpace(message) == "" && cause != nil {
		message = cause.Error()
	}
	return &BusinessRejectionError{
		Code:    code,
		Message: strings.TrimSpace(message),
		Cause:   cause,
	}
}

// AsBusinessRejection 提取确定业务拒绝错误。
func AsBusinessRejection(err error) (*BusinessRejectionError, bool) {
	var target *BusinessRejectionError
	if errors.As(err, &target) && target != nil {
		return target, true
	}
	return nil, false
}

// IsBusinessRejection 判断错误是否属于确定业务拒绝。
func IsBusinessRejection(err error) bool {
	_, ok := AsBusinessRejection(err)
	return ok
}

// UnknownOutcomeError 表示步骤执行结果不确定（不能证明未执行，亦不能证明已成功）。
// 参与方将持久化 UNKNOWN 并回传编排器，避免盲目跳过或误判未执行。
type UnknownOutcomeError struct {
	Code    string
	Message string
	Cause   error
}

func (e *UnknownOutcomeError) Error() string {
	if e == nil {
		return ""
	}
	if e.Cause != nil {
		return fmt.Sprintf("saga unknown outcome [%s]: %s: %v", e.Code, e.Message, e.Cause)
	}
	return fmt.Sprintf("saga unknown outcome [%s]: %s", e.Code, e.Message)
}

func (e *UnknownOutcomeError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// Unknown 构造结果不确定错误。
func Unknown(code, message string) error {
	code = strings.TrimSpace(code)
	if code == "" {
		code = "OUTCOME_UNKNOWN"
	}
	return &UnknownOutcomeError{
		Code:    code,
		Message: strings.TrimSpace(message),
	}
}

// UnknownWrap 构造带原始原因的结果不确定错误。
func UnknownWrap(code, message string, cause error) error {
	code = strings.TrimSpace(code)
	if code == "" {
		code = "OUTCOME_UNKNOWN"
	}
	if strings.TrimSpace(message) == "" && cause != nil {
		message = cause.Error()
	}
	return &UnknownOutcomeError{
		Code:    code,
		Message: strings.TrimSpace(message),
		Cause:   cause,
	}
}

// AsUnknownOutcome 提取结果不确定错误。
func AsUnknownOutcome(err error) (*UnknownOutcomeError, bool) {
	var target *UnknownOutcomeError
	if errors.As(err, &target) && target != nil {
		return target, true
	}
	return nil, false
}

// IsUnknownOutcome 判断错误是否属于结果不确定。
func IsUnknownOutcome(err error) bool {
	_, ok := AsUnknownOutcome(err)
	return ok
}

// CompensationFailureError 表示补偿遇到确定性不可自动修复错误（例如并发所有权冲突需人工裁决）。
// 触发步骤记录 COMPENSATION_FAILED 并推动 Saga 进入 MANUAL_REQUIRED，绝不返回已补偿。
type CompensationFailureError struct {
	Code    string
	Message string
	Cause   error
}

func (e *CompensationFailureError) Error() string {
	if e == nil {
		return ""
	}
	if e.Cause != nil {
		return fmt.Sprintf("saga compensation failed [%s]: %s: %v", e.Code, e.Message, e.Cause)
	}
	return fmt.Sprintf("saga compensation failed [%s]: %s", e.Code, e.Message)
}

func (e *CompensationFailureError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// FailCompensation 构造确定不可自动补偿的错误，引导进入 MANUAL_REQUIRED。
func FailCompensation(code, message string) error {
	code = strings.TrimSpace(code)
	if code == "" {
		code = "COMPENSATION_FAILED"
	}
	return &CompensationFailureError{
		Code:    code,
		Message: strings.TrimSpace(message),
	}
}

// FailCompensationWrap 构造带原始原因的确定补偿失败错误。
func FailCompensationWrap(code, message string, cause error) error {
	code = strings.TrimSpace(code)
	if code == "" {
		code = "COMPENSATION_FAILED"
	}
	if strings.TrimSpace(message) == "" && cause != nil {
		message = cause.Error()
	}
	return &CompensationFailureError{
		Code:    code,
		Message: strings.TrimSpace(message),
		Cause:   cause,
	}
}

// AsCompensationFailure 提取确定补偿失败错误。
func AsCompensationFailure(err error) (*CompensationFailureError, bool) {
	var target *CompensationFailureError
	if errors.As(err, &target) && target != nil {
		return target, true
	}
	return nil, false
}

// IsCompensationFailure 判断错误是否属于确定补偿失败。
func IsCompensationFailure(err error) bool {
	_, ok := AsCompensationFailure(err)
	return ok
}
