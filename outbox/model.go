package outbox

import (
	"bytes"
	"time"

	"github.com/fireflycore/go-event-driven/entity"
	"github.com/fireflycore/go-event-driven/event"
)

// TableName 为事件投递队列表名。
const TableName = "sys_outbox"

// Status 表示 sys_outbox 记录的投递生命周期状态。
type Status = entity.OutboxStatus

const (
	// StatusPending 等待首次投递，或等待失败后的下一次重试。
	StatusPending = entity.OutboxStatusPending
	// StatusSending 已由中继领取，租约到期后可被重新领取。
	StatusSending = entity.OutboxStatusSending
	// StatusSent 已收到消息系统的发布确认，业务结果需另查回执。
	StatusSent = entity.OutboxStatusSent
	// StatusDead 已耗尽投递重试次数，中继停止自动发送。
	StatusDead = entity.OutboxStatusDead
)

// Record 映射 sys_outbox 标准基础设施表。
// AggregateVersion 以 int64 映射 BIGINT，需经 event.ToSignedVersion 安全转换避免 uint64 静默溢出。
type Record = entity.Outbox

// NewRecordFromPrepared 将冻结的 PreparedEvent 转换为待落盘的 sys_outbox 记录。
// 显式执行 uint64 -> BIGINT 安全范围校验并防御性拷贝不可变 EnvelopeBytes。
func NewRecordFromPrepared(prepared *event.PreparedEvent, now time.Time) (*Record, error) {
	if prepared == nil {
		return nil, ErrNilPreparedEvent
	}
	if err := prepared.Validate(); err != nil {
		return nil, err
	}
	rec := recordFromBuilt(prepared, now)
	// 外部调用者仍持有原切片，不能影响返回记录。
	rec.EnvelopeBytes = bytes.Clone(rec.EnvelopeBytes)
	return rec, nil
}

// Builder.Build 和 PreparedEvent.Validate 均已检查 BIGINT 范围和信封内容。
func recordFromBuilt(prepared *event.PreparedEvent, now time.Time) *Record {
	if now.IsZero() {
		now = time.Now()
	}
	now = now.UTC()
	return &Record{
		Id:               prepared.EventId,
		Subject:          prepared.Subject,
		EventType:        prepared.EventType,
		PayloadVersion:   prepared.Envelope.PayloadVersion,
		SourceService:    prepared.Envelope.SourceAppId,
		SourceInstance:   prepared.Envelope.SourceInstanceId,
		SourceRegion:     prepared.Envelope.SourceRegion,
		AggregateType:    prepared.AggregateType,
		AggregateId:      prepared.AggregateId,
		AggregateVersion: int64(prepared.AggregateVersion),
		ContentDigest:    prepared.ContentDigest(),
		EnvelopeBytes:    prepared.EnvelopeBytes,
		Status:           StatusPending,
		NextRetryAt:      now,
		CreatedAt:        now,
	}
}
