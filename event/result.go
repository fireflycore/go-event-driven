package event

import (
	"errors"
	"fmt"
	"strings"
)

// ExecutionOutcome 表达单次业务订阅回调的处理结果分类。
// 回执仅描述本处理单元的局部事实；后台任务受理应使用明确的受理结果码与引用，不能冒充最终任务完成。
type ExecutionOutcome string

const (
	// OutcomeSucceeded 表示本地业务效果与执行记录已成功提交。
	OutcomeSucceeded ExecutionOutcome = "SUCCEEDED"
	// OutcomeRejected 表示确定性业务拒绝：已通过保存点回滚子业务和钩子，并在父事务持久化拒绝结果与待发回执。
	OutcomeRejected ExecutionOutcome = "REJECTED"
	// OutcomeRetryableError 表示暂时性故障，需回滚当前业务事务并保留尝试记录等待退避重试。
	OutcomeRetryableError ExecutionOutcome = "RETRYABLE_ERROR"
	// OutcomeUncertain 表示提交或执行结果未明，必须按归属与持久化状态查证恢复，不可由旁观者伪造终态。
	OutcomeUncertain ExecutionOutcome = "UNCERTAIN"
	// OutcomeQuarantined 表示坏消息、永久性解析错误或本地重试预算耗尽，已持久隔离并生成可归因的失败回执。
	OutcomeQuarantined ExecutionOutcome = "QUARANTINED"
)

// HandlerResult 是业务回调返回的结构化处理单元结果。
// 字段只承载结构化码、短摘要和稳定资源引用，禁止写入凭证、令牌或整份敏感业务对象。
type HandlerResult struct {
	// Outcome 为本处理单元的结构化结果分类（默认视为 SUCCEEDED）。
	Outcome ExecutionOutcome `json:"outcome"`
	// ResultCode 为稳定业务结果码或受理码（如 TASK_ACCEPTED）。
	ResultCode string `json:"result_code,omitempty"`
	// Summary 为精简可读结果摘要。
	Summary string `json:"summary,omitempty"`
	// ResultRef 为关联业务资源单号或后台任务引用。
	ResultRef string `json:"result_ref,omitempty"`
}

var (
	// ErrRetryableOutcome 表示处理器要求回滚业务并等待重试。
	ErrRetryableOutcome = errors.New("event: retryable handler outcome")
	// ErrUncertainOutcome 表示执行结果未明，须保留尝试记录供后续核实。
	ErrUncertainOutcome = errors.New("event: uncertain handler outcome")
	// ErrInvalidOutcome 表示处理器返回了不支持的结果，事务不能按成功提交。
	ErrInvalidOutcome = errors.New("event: invalid handler outcome")
)

// HandlerResultError 将结构化结果映射为事务控制语义，未知值显式拒绝。
func HandlerResultError(result HandlerResult) error {
	switch result.Outcome {
	case "", OutcomeSucceeded:
		return nil
	case OutcomeRejected:
		return NewRejection(result.ResultCode, result.Summary, result.ResultRef)
	case OutcomeRetryableError:
		return fmt.Errorf("%w: %s", ErrRetryableOutcome, result.Summary)
	case OutcomeUncertain:
		return fmt.Errorf("%w: %s", ErrUncertainOutcome, result.Summary)
	default:
		return fmt.Errorf("%w: %q", ErrInvalidOutcome, result.Outcome)
	}
}

// SucceededResult 构造提交成功的结构化业务结果。
func SucceededResult(code, summary, ref string) HandlerResult {
	return HandlerResult{
		Outcome:    OutcomeSucceeded,
		ResultCode: strings.TrimSpace(code),
		Summary:    strings.TrimSpace(summary),
		ResultRef:  strings.TrimSpace(ref),
	}
}

// TaskAcceptedResult 构造后台任务已受理结果，明确区别于长任务最终完成。
func TaskAcceptedResult(summary, taskRef string) HandlerResult {
	return HandlerResult{
		Outcome:    OutcomeSucceeded,
		ResultCode: "TASK_ACCEPTED",
		Summary:    strings.TrimSpace(summary),
		ResultRef:  strings.TrimSpace(taskRef),
	}
}

// RejectionError 表示确定性业务拒绝，消费执行器将通过 gormx/tx.InSavePoint 回滚子业务与钩子，
// 随后在父事务落盘 REJECTED 执行记录和待发回执并提交。
type RejectionError struct {
	// Code 为稳定的业务拒绝码。
	Code string
	// Summary 为可读拒绝原因摘要。
	Summary string
	// ResultRef 为关联业务对象引用（可选）。
	ResultRef string
	// Cause 为可选底层原因错误。
	Cause error
}

// NewRejection 创建确定性业务拒绝错误。
func NewRejection(code, summary, resultRef string) *RejectionError {
	return &RejectionError{
		Code:      strings.TrimSpace(code),
		Summary:   strings.TrimSpace(summary),
		ResultRef: strings.TrimSpace(resultRef),
	}
}

// Error 返回业务拒绝码及其摘要。
func (e *RejectionError) Error() string {
	if e == nil {
		return "event: rejected"
	}
	if e.Code != "" && e.Summary != "" {
		return fmt.Sprintf("event: business rejected [%s]: %s", e.Code, e.Summary)
	}
	if e.Code != "" {
		return fmt.Sprintf("event: business rejected [%s]", e.Code)
	}
	if e.Summary != "" {
		return fmt.Sprintf("event: business rejected: %s", e.Summary)
	}
	return "event: business rejected"
}

// Unwrap 返回业务拒绝所关联的底层错误。
func (e *RejectionError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// AsRejection 判断错误是否为确定性业务拒绝并提取结构化详情。
func AsRejection(err error) (*RejectionError, bool) {
	if err == nil {
		return nil, false
	}
	var target *RejectionError
	if errors.As(err, &target) && target != nil {
		return target, true
	}
	return nil, false
}
