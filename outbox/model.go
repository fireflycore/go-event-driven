package outbox

import (
	"crypto/sha256"
	"encoding/hex"
	"time"

	"github.com/fireflycore/go-event-driven/entity"
	"github.com/fireflycore/go-event-driven/event"
)

// TableName 为 普通可变投递队列表名。
const TableName = "sys_outbox"

// Status 表示 sys_outbox 记录的投递生命周期状态。
type Status = entity.OutboxStatus

const (
	StatusPending = entity.OutboxStatusPending
	StatusSending = entity.OutboxStatusSending
	StatusSent    = entity.OutboxStatusSent
	StatusDead    = entity.OutboxStatusDead
)

// Record 映射 sys_outbox 标准基础设施表。
// AggregateVersion 以 int64 映射 PostgreSQL BIGINT，需经 event.ToSignedVersion 安全转换避免 uint64 静默溢出。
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
	signedVer, err := event.ToSignedVersion(prepared.AggregateVersion)
	if err != nil {
		return nil, err
	}
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}
	copiedBytes := make([]byte, len(prepared.EnvelopeBytes))
	copy(copiedBytes, prepared.EnvelopeBytes)
	digest := sha256.Sum256(copiedBytes)
	payloadVersion := prepared.Envelope.PayloadVersion
	if payloadVersion == "" {
		payloadVersion = "v1"
	}

	return &Record{
		Id:               prepared.EventId,
		Subject:          prepared.Subject,
		EventType:        prepared.EventType,
		PayloadVersion:   payloadVersion,
		SourceService:    prepared.Envelope.SourceAppId,
		SourceInstance:   prepared.Envelope.SourceInstanceId,
		SourceRegion:     prepared.Envelope.SourceRegion,
		AggregateType:    prepared.AggregateType,
		AggregateId:      prepared.AggregateId,
		AggregateVersion: signedVer,
		ContentDigest:    hex.EncodeToString(digest[:]),
		EnvelopeBytes:    copiedBytes,
		Status:           StatusPending,
		ClaimToken:       0,
		RetryCount:       0,
		NextRetryAt:      now,
		CreatedAt:        now,
	}, nil
}
