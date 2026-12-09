package saga

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/fireflycore/go-event-driven/event"
)

const (
	// ProtocolVersionV1 为消息驱动 Saga 协议 v1 版本号。
	ProtocolVersionV1 = 1

	// StepAggregateType 为 Saga 命令与结果消息使用的固定聚合类型。
	StepAggregateType = "saga_step"
)

// ActionPhase 标识步骤消息所处的动作阶段。
// 正向、补偿与查证各自拥有独立 event_id 与阶段标记，禁止共用去重键互相吞并。
type ActionPhase string

const (
	PhaseForward    ActionPhase = "FORWARD"
	PhaseCompensate ActionPhase = "COMPENSATE"
	PhaseProbe      ActionPhase = "PROBE"
)

// ReplyOutcome 标识参与方返回给编排器的明确步骤结果分类。
type ReplyOutcome string

const (
	OutcomeSucceeded          ReplyOutcome = "SUCCEEDED"
	OutcomeRejected           ReplyOutcome = "REJECTED"
	OutcomeUnknown            ReplyOutcome = "UNKNOWN"
	OutcomeCompensated        ReplyOutcome = "COMPENSATED"
	OutcomeCancelled          ReplyOutcome = "CANCELLED"
	OutcomeCompensationFailed ReplyOutcome = "COMPENSATION_FAILED"
)

// OwnershipResult 显式区分步骤对目标资源的所有权语义，防止补偿误删共享主体或覆盖并发修改。
type OwnershipResult string

const (
	OwnershipUnspecified OwnershipResult = ""
	OwnershipCreated     OwnershipResult = "created"
	OwnershipReused      OwnershipResult = "reused"
	OwnershipUpdated     OwnershipResult = "updated"
	OwnershipNone        OwnershipResult = "none"
)

// Validate 校验 OwnershipResult 取值合法性。
func (o OwnershipResult) Validate() error {
	switch o {
	case OwnershipUnspecified, OwnershipCreated, OwnershipReused, OwnershipUpdated, OwnershipNone:
		return nil
	default:
		return fmt.Errorf("%w: invalid ownership_result %q", ErrInvalidProtocol, o)
	}
}

// CommandMessage 是编排器发往参与方的步骤执行、补偿或查证意图载荷（封装在 SemanticsCommand 信封中）。
type CommandMessage struct {
	ProtocolVersion   int             `json:"protocol_version"`
	SagaID            string          `json:"saga_id"`
	OperationID       string          `json:"operation_id"`
	WorkflowName      string          `json:"workflow_name"`
	WorkflowVersion   int             `json:"workflow_version"`
	StepName          string          `json:"step_name"`
	StepID            string          `json:"step_id"`
	Participant       string          `json:"participant"`
	OrchestratorAppID string          `json:"orchestrator_app_id"`
	TenantID          string          `json:"tenant_id,omitempty"`
	GlobalScope       bool            `json:"global_scope,omitempty"`
	Phase             ActionPhase     `json:"phase"`
	Attempt           int             `json:"attempt"`
	RequestDigest     string          `json:"request_digest"`
	Payload           json.RawMessage `json:"payload,omitempty"`
	ForwardResult     json.RawMessage `json:"forward_result,omitempty"`
	ReplyEventType    string          `json:"reply_event_type"`
}

// ReplyMessage 是参与方回传给编排器的步骤结果载荷（封装在 SemanticsReply 信封中）。
type ReplyMessage struct {
	ProtocolVersion   int             `json:"protocol_version"`
	SagaID            string          `json:"saga_id"`
	OperationID       string          `json:"operation_id"`
	WorkflowName      string          `json:"workflow_name"`
	WorkflowVersion   int             `json:"workflow_version"`
	StepName          string          `json:"step_name"`
	StepID            string          `json:"step_id"`
	Participant       string          `json:"participant"`
	OrchestratorAppID string          `json:"orchestrator_app_id"`
	TenantID          string          `json:"tenant_id,omitempty"`
	GlobalScope       bool            `json:"global_scope,omitempty"`
	Phase             ActionPhase     `json:"phase"`
	Outcome           ReplyOutcome    `json:"outcome"`
	RequestDigest     string          `json:"request_digest"`
	Ownership         OwnershipResult `json:"ownership,omitempty"`
	ResourceVersion   uint64          `json:"resource_version,omitempty"`
	ResultPayload     json.RawMessage `json:"result_payload,omitempty"`
	ErrorCode         string          `json:"error_code,omitempty"`
	ErrorMessage      string          `json:"error_message,omitempty"`
	ReplyAttempt      int             `json:"reply_attempt"`
}

// Scope 从命令消息还原显式作用域。
func (m CommandMessage) Scope() event.Scope {
	if m.GlobalScope {
		return event.GlobalScope()
	}
	return event.TenantScope(m.TenantID)
}

// Scope 从结果消息还原显式作用域。
func (m ReplyMessage) Scope() event.Scope {
	if m.GlobalScope {
		return event.GlobalScope()
	}
	return event.TenantScope(m.TenantID)
}

// ComputeSagaDigest 为整个 Saga 请求计算不可变摘要，用于 (workflow_name, idempotency_key) 冲突检测。
// JSON 按 UseNumber 解码、排序对象键后重新编码：忽略空白、键顺序及字符串转义差异，保留数字字面量。
// 空输入等价于 null；非 JSON 字节沿用消息编码规则，转换为 base64 JSON 字符串。
func ComputeSagaDigest(workflowName string, workflowVersion int, scope event.Scope, input []byte) string {
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "saga:%s:v%d:", workflowName, workflowVersion)
	if scope.IsGlobal() {
		_, _ = h.Write([]byte("_global:"))
	} else {
		_, _ = fmt.Fprintf(h, "tenant:%s:", scope.TenantID())
	}
	_, _ = h.Write(normalizeJSONBytes(input))
	return hex.EncodeToString(h.Sum(nil))
}

// ComputeStepDigest 为单个步骤计算不可变请求摘要，跨重试、查证与补偿保持恒定。
// 输入编码与 JSON 规范化规则同 ComputeSagaDigest。
func ComputeStepDigest(workflowName string, workflowVersion int, stepID string, scope event.Scope, payload []byte) string {
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "step:%s:v%d:%s:", workflowName, workflowVersion, stepID)
	if scope.IsGlobal() {
		_, _ = h.Write([]byte("_global:"))
	} else {
		_, _ = fmt.Fprintf(h, "tenant:%s:", scope.TenantID())
	}
	_, _ = h.Write(normalizeJSONBytes(payload))
	return hex.EncodeToString(h.Sum(nil))
}

func normalizeJSONBytes(raw []byte) []byte {
	wire := toRawJSON(raw)
	if len(wire) == 0 {
		return []byte("null")
	}
	decoder := json.NewDecoder(bytes.NewReader(wire))
	decoder.UseNumber()
	var value any
	_ = decoder.Decode(&value) // toRawJSON 始终返回合法 JSON。
	canonical, _ := json.Marshal(value)
	return canonical
}

func toRawJSON(raw []byte) json.RawMessage {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" {
		return nil
	}
	if json.Valid([]byte(trimmed)) {
		return json.RawMessage(trimmed)
	}
	encoded, _ := json.Marshal(raw)
	return json.RawMessage(encoded)
}

// ValidateCommandMessage 校验消息传输步骤命令的协议完整性（要求显式 ReplyEventType）。
func ValidateCommandMessage(m CommandMessage) error {
	if err := validateCommandCore(m); err != nil {
		return err
	}
	if strings.TrimSpace(m.ReplyEventType) == "" {
		return fmt.Errorf("%w: reply_event_type is required", ErrInvalidProtocol)
	}
	return nil
}

// ValidateRPCCommand 校验 RPC 传输步骤命令的协议完整性与摘要一致性，不要求 ReplyEventType。
func ValidateRPCCommand(m CommandMessage) error {
	return validateCommandCore(m)
}

func validateCommandCore(m CommandMessage) error {
	if m.ProtocolVersion != ProtocolVersionV1 {
		return fmt.Errorf("%w: unsupported command protocol_version %d", ErrInvalidProtocol, m.ProtocolVersion)
	}
	if err := event.ValidateEventID(m.SagaID); err != nil {
		return fmt.Errorf("%w: invalid saga_id: %v", ErrInvalidProtocol, err)
	}
	if strings.TrimSpace(m.OperationID) == "" || strings.ContainsAny(m.OperationID, " \t\r\n") {
		return fmt.Errorf("%w: operation_id is required without whitespace", ErrInvalidProtocol)
	}
	if strings.TrimSpace(m.WorkflowName) == "" {
		return fmt.Errorf("%w: workflow_name is required", ErrInvalidProtocol)
	}
	if m.WorkflowVersion <= 0 {
		return fmt.Errorf("%w: workflow_version must be > 0", ErrInvalidProtocol)
	}
	if strings.TrimSpace(m.StepName) == "" || strings.TrimSpace(m.StepID) == "" {
		return fmt.Errorf("%w: step_name and step_id are required", ErrInvalidProtocol)
	}
	if strings.TrimSpace(m.Participant) == "" {
		return fmt.Errorf("%w: participant is required", ErrInvalidProtocol)
	}
	if err := event.ValidateRouteSlot("orchestrator_app_id", m.OrchestratorAppID); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidProtocol, err)
	}
	if m.GlobalScope {
		if m.TenantID != "" {
			return fmt.Errorf("%w: global_scope command cannot carry tenant_id", ErrInvalidProtocol)
		}
	} else if err := event.ValidateTenantID(m.TenantID); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidProtocol, err)
	}
	switch m.Phase {
	case PhaseForward, PhaseCompensate, PhaseProbe:
	default:
		return fmt.Errorf("%w: invalid command phase %q", ErrInvalidProtocol, m.Phase)
	}
	if m.Attempt <= 0 {
		return fmt.Errorf("%w: attempt must be > 0", ErrInvalidProtocol)
	}
	if strings.TrimSpace(m.RequestDigest) == "" {
		return fmt.Errorf("%w: request_digest is required", ErrInvalidProtocol)
	}
	if len(m.Payload) > 0 && !json.Valid(m.Payload) {
		return fmt.Errorf("%w: payload must be valid JSON", ErrInvalidProtocol)
	}
	expectedDigest := ComputeStepDigest(m.WorkflowName, m.WorkflowVersion, m.StepID, m.Scope(), m.Payload)
	if m.RequestDigest != expectedDigest {
		return fmt.Errorf("%w: %w: payload does not match request_digest", ErrInvalidProtocol, ErrRequestDigestMismatch)
	}
	return nil
}

// ValidateReplyMessage 校验步骤结果消息协议完整性。
func ValidateReplyMessage(m ReplyMessage) error {
	if m.ProtocolVersion != ProtocolVersionV1 {
		return fmt.Errorf("%w: unsupported reply protocol_version %d", ErrInvalidProtocol, m.ProtocolVersion)
	}
	if err := event.ValidateEventID(m.SagaID); err != nil {
		return fmt.Errorf("%w: invalid saga_id: %v", ErrInvalidProtocol, err)
	}
	if strings.TrimSpace(m.OperationID) == "" || strings.ContainsAny(m.OperationID, " \t\r\n") {
		return fmt.Errorf("%w: operation_id is required without whitespace", ErrInvalidProtocol)
	}
	if strings.TrimSpace(m.WorkflowName) == "" {
		return fmt.Errorf("%w: workflow_name is required", ErrInvalidProtocol)
	}
	if m.WorkflowVersion <= 0 {
		return fmt.Errorf("%w: workflow_version must be > 0", ErrInvalidProtocol)
	}
	if strings.TrimSpace(m.StepName) == "" || strings.TrimSpace(m.StepID) == "" {
		return fmt.Errorf("%w: step_name and step_id are required", ErrInvalidProtocol)
	}
	if strings.TrimSpace(m.Participant) == "" {
		return fmt.Errorf("%w: participant is required", ErrInvalidProtocol)
	}
	if err := event.ValidateRouteSlot("orchestrator_app_id", m.OrchestratorAppID); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidProtocol, err)
	}
	if m.GlobalScope {
		if m.TenantID != "" {
			return fmt.Errorf("%w: global_scope reply cannot carry tenant_id", ErrInvalidProtocol)
		}
	} else if err := event.ValidateTenantID(m.TenantID); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidProtocol, err)
	}
	switch m.Phase {
	case PhaseForward, PhaseCompensate, PhaseProbe:
	default:
		return fmt.Errorf("%w: invalid reply phase %q", ErrInvalidProtocol, m.Phase)
	}
	switch m.Outcome {
	case OutcomeSucceeded, OutcomeRejected, OutcomeUnknown, OutcomeCompensated, OutcomeCancelled, OutcomeCompensationFailed:
	default:
		return fmt.Errorf("%w: invalid reply outcome %q", ErrInvalidProtocol, m.Outcome)
	}
	if strings.TrimSpace(m.RequestDigest) == "" {
		return fmt.Errorf("%w: request_digest is required", ErrInvalidProtocol)
	}
	if err := m.Ownership.Validate(); err != nil {
		return err
	}
	if m.ReplyAttempt <= 0 {
		return fmt.Errorf("%w: reply_attempt must be > 0", ErrInvalidProtocol)
	}
	return nil
}

// MarshalCommand 校验并编码步骤命令消息。
func MarshalCommand(m CommandMessage) ([]byte, error) {
	if err := ValidateCommandMessage(m); err != nil {
		return nil, err
	}
	m.Payload = normalizeJSONBytes(m.Payload)
	return json.Marshal(m)
}

// UnmarshalCommand 解码并校验步骤命令消息。
func UnmarshalCommand(raw []byte) (CommandMessage, error) {
	var m CommandMessage
	if len(raw) == 0 {
		return m, fmt.Errorf("%w: empty command payload", ErrInvalidProtocol)
	}
	if err := json.Unmarshal(raw, &m); err != nil {
		return m, fmt.Errorf("%w: unmarshal command: %v", ErrInvalidProtocol, err)
	}
	if err := ValidateCommandMessage(m); err != nil {
		return m, err
	}
	m.Payload = normalizeJSONBytes(m.Payload)
	return m, nil
}

// MarshalReply 校验并编码步骤结果消息。
func MarshalReply(m ReplyMessage) ([]byte, error) {
	if err := ValidateReplyMessage(m); err != nil {
		return nil, err
	}
	return json.Marshal(m)
}

// UnmarshalReply 解码并校验步骤结果消息。
func UnmarshalReply(raw []byte) (ReplyMessage, error) {
	var m ReplyMessage
	if len(raw) == 0 {
		return m, fmt.Errorf("%w: empty reply payload", ErrInvalidProtocol)
	}
	if err := json.Unmarshal(raw, &m); err != nil {
		return m, fmt.Errorf("%w: unmarshal reply: %v", ErrInvalidProtocol, err)
	}
	if err := ValidateReplyMessage(m); err != nil {
		return m, err
	}
	return m, nil
}
