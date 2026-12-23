package receipt

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/fireflycore/go-event-driven/entity"
	"github.com/fireflycore/go-event-driven/event"
)

const (
	// SubjectPrefix 为独立回执控制通道前缀，与业务事件 evt.* 物理隔离，绝不进入普通业务订阅，也不生成回执的回执。
	SubjectPrefix = "rcpt"

	// OutboxTableName 为消费方待发回执表。
	OutboxTableName = "sys_event_receipt_outbox"

	// ReceivedTableName 为发布方已收回执归集表。
	ReceivedTableName = "sys_event_receipt_received"
)

var (
	// ErrInvalidReceipt 表示回执信封缺少必要身份、修订号无效或结果不属于可发送的终态。
	ErrInvalidReceipt = errors.New("receipt: invalid receipt envelope")
	// ErrInvalidReceiptSubject 表示控制主题格式错误，或环境、服务与接收方配置不符。
	ErrInvalidReceiptSubject = errors.New("receipt: invalid receipt control subject")
	// ErrStaleRevision 表示收到的结果修订未超过已保存的修订。
	//
	// Deprecated: SaveReceived 对重复和旧修订返回 (false, nil)。
	ErrStaleRevision = errors.New("receipt: incoming result_revision is not newer than stored revision")
)

// OutboxStatus 表示待发回执的投递状态。
type OutboxStatus = entity.ReceiptOutboxStatus

const (
	// OutboxStatusPending 业务结果已写入待发队列，等待发送或重试。
	OutboxStatusPending = entity.ReceiptOutboxStatusPending
	// OutboxStatusSending 中继已领取回执，正在向原发布方投递。
	OutboxStatusSending = entity.ReceiptOutboxStatusSending
	// OutboxStatusSent 消息系统已确认接收回执，原发布方仍需归集。
	OutboxStatusSent = entity.ReceiptOutboxStatusSent
	// OutboxStatusDead 预留给停止投递的回执，当前回执中继会持续重试。
	OutboxStatusDead = entity.ReceiptOutboxStatusDead
)

// Envelope 表示跨服务传输的可靠业务执行回执信封。
// 结果只承载结构化码、短摘要和稳定资源引用，不复制敏感业务正文或凭证。
type Envelope struct {
	// ReceiptId 为回执全局唯一标识（UUIDv7，兼作 NATS Msg-ID 去重键）。
	ReceiptId string `json:"receipt_id"`
	// EventId 为对应原事件的唯一标识。
	EventId string `json:"event_id"`
	// EventType 为对应原事件的逻辑类型名。
	EventType string `json:"event_type"`
	// SubscriptionId 为产出本回执的逻辑订阅职责标识。
	SubscriptionId string `json:"subscription_id"`
	// ResultRevision 为单调递增的结果修订号（发布方以此做 CAS 防旧覆新）。
	ResultRevision int64 `json:"result_revision"`
	// Outcome 为消费侧结构化结果分类（SUCCEEDED/REJECTED/QUARANTINED）。
	Outcome event.ExecutionOutcome `json:"outcome"`
	// ResultCode 为稳定业务结果码或确定性拒绝码。
	ResultCode string `json:"result_code,omitempty"`
	// Summary 为精简可读结果摘要。
	Summary string `json:"summary,omitempty"`
	// ResultRef 为关联业务资源或后台任务引用。
	ResultRef string `json:"result_ref,omitempty"`
	// SourceService 取原事件的 SourceAppId，作为回执主题的最后一段。
	SourceService string `json:"source_service"`
	// ExecutorService 标识实际消费方，应用装配时取其应用 ID。
	ExecutorService string `json:"executor_service,omitempty"`
	// ExecutorInstance 为实际执行消费的实例标识。
	ExecutorInstance string `json:"executor_instance,omitempty"`
	// ExecutorRegion 为实际执行消费的地区标识。
	ExecutorRegion string `json:"executor_region,omitempty"`
	// OccurredAtMs 为消费侧产生该结果的 UTC 毫秒时间戳。
	OccurredAtMs int64 `json:"occurred_at_ms"`
	// TraceId 为 W3C TraceContext 链路追踪标识。
	TraceId string `json:"trace_id,omitempty"`
	// CorrelationId 为跨服务业务关联标识。
	CorrelationId string `json:"correlation_id,omitempty"`
}

// BuildSubject 构造发布方回执接收控制 Subject：rcpt.<env>.<source_service>。
func BuildSubject(env, sourceService string) (string, error) {
	if err := event.ValidateRouteSlot("env", env); err != nil {
		return "", fmt.Errorf("%w: %v", ErrInvalidReceiptSubject, err)
	}
	if err := event.ValidateRouteSlot("source_service", sourceService); err != nil {
		return "", fmt.Errorf("%w: %v", ErrInvalidReceiptSubject, err)
	}
	return fmt.Sprintf("%s.%s.%s", SubjectPrefix, env, sourceService), nil
}

// ParseSubject 解析并校验控制回执 Subject：rcpt.<env>.<source_service>。
func ParseSubject(raw string) (env, sourceService string, err error) {
	parts := strings.Split(raw, ".")
	if len(parts) != 3 || parts[0] != SubjectPrefix {
		return "", "", fmt.Errorf("%w: expected rcpt.<env>.<source_service>, got %q", ErrInvalidReceiptSubject, raw)
	}
	if err := event.ValidateRouteSlot("env", parts[1]); err != nil {
		return "", "", fmt.Errorf("%w: %v", ErrInvalidReceiptSubject, err)
	}
	if err := event.ValidateRouteSlot("source_service", parts[2]); err != nil {
		return "", "", fmt.Errorf("%w: %v", ErrInvalidReceiptSubject, err)
	}
	return parts[1], parts[2], nil
}

// ValidateEnvelope 核验回执信封必填身份、修订号及终态合法性。
func ValidateEnvelope(env *Envelope) error {
	if env == nil {
		return fmt.Errorf("%w: nil envelope", ErrInvalidReceipt)
	}
	if err := event.ValidateEventId(env.ReceiptId); err != nil {
		return fmt.Errorf("%w: invalid receipt_id: %v", ErrInvalidReceipt, err)
	}
	if err := event.ValidateEventId(env.EventId); err != nil {
		return fmt.Errorf("%w: invalid event_id: %v", ErrInvalidReceipt, err)
	}
	if strings.TrimSpace(env.EventType) == "" {
		return fmt.Errorf("%w: event_type is required", ErrInvalidReceipt)
	}
	if strings.TrimSpace(env.SubscriptionId) == "" || strings.ContainsAny(env.SubscriptionId, " \t\r\n") {
		return fmt.Errorf("%w: subscription_id is required without whitespace", ErrInvalidReceipt)
	}
	if env.ResultRevision <= 0 {
		return fmt.Errorf("%w: result_revision must be > 0", ErrInvalidReceipt)
	}
	switch env.Outcome {
	case event.OutcomeSucceeded, event.OutcomeRejected, event.OutcomeQuarantined:
	default:
		return fmt.Errorf("%w: unsupported receipt outcome %q", ErrInvalidReceipt, env.Outcome)
	}
	if err := event.ValidateRouteSlot("source_service", env.SourceService); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidReceipt, err)
	}
	if env.OccurredAtMs <= 0 {
		return fmt.Errorf("%w: occurred_at_ms must be > 0", ErrInvalidReceipt)
	}
	return nil
}

// MarshalEnvelope 校验并序列化回执信封。
func MarshalEnvelope(env *Envelope) ([]byte, error) {
	if err := ValidateEnvelope(env); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(env)
	if err != nil {
		return nil, fmt.Errorf("%w: marshal: %v", ErrInvalidReceipt, err)
	}
	return raw, nil
}

// UnmarshalEnvelope 反序列化并校验回执信封。
func UnmarshalEnvelope(data []byte) (*Envelope, error) {
	if len(data) == 0 {
		return nil, fmt.Errorf("%w: empty bytes", ErrInvalidReceipt)
	}
	env := &Envelope{}
	if err := json.Unmarshal(data, env); err != nil {
		return nil, fmt.Errorf("%w: unmarshal: %v", ErrInvalidReceipt, err)
	}
	if err := ValidateEnvelope(env); err != nil {
		return nil, err
	}
	return env, nil
}

// PendingRecord 映射消费方待发回执表 sys_event_receipt_outbox。
type PendingRecord = entity.ReceiptOutbox

// ReceivedRecord 映射发布方已收回执表 sys_event_receipt_received。
type ReceivedRecord = entity.ReceiptReceived
