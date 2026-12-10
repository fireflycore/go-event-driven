package outbox

import (
	"crypto/sha256"
	"encoding/hex"
	"time"

	"github.com/fireflycore/go-event-driven/event"
)

// TableName 为 普通可变投递队列表名。
const TableName = "sys_outbox"

// Status 表示 sys_outbox 记录的投递生命周期状态。
type Status string

const (
	StatusPending Status = "PENDING"
	StatusSending Status = "SENDING"
	StatusSent    Status = "SENT"
	StatusDead    Status = "DEAD"
)

// Record 映射 sys_outbox 标准基础设施表。
// AggregateVersion 以 int64 映射 PostgreSQL BIGINT，需经 event.ToSignedVersion 安全转换避免 uint64 静默溢出。
type Record struct {
	// ID 为事件全局唯一标识（UUID 主键）。
	ID string `gorm:"column:id;type:uuid;primaryKey"`
	// Subject 为投递目标 NATS Subject。
	Subject string `gorm:"column:subject;type:text;not null"`
	// EventType 为逻辑事件类型名。
	EventType string `gorm:"column:event_type;type:text;not null"`
	// PayloadVersion 为领域载荷版本号。
	PayloadVersion string `gorm:"column:payload_version;type:text;not null;default:v1"`
	// SourceService 为发布方稳定服务名。
	SourceService string `gorm:"column:source_service;type:text;not null;default:''"`
	// SourceInstance 为发布方实例标识。
	SourceInstance string `gorm:"column:source_instance;type:text;not null;default:''"`
	// SourceRegion 为发布方所在地区标识。
	SourceRegion string `gorm:"column:source_region;type:text;not null;default:''"`
	// AggregateType 为归属聚合根类型名。
	AggregateType string `gorm:"column:aggregate_type;type:text;not null"`
	// AggregateID 为归属聚合根业务标识。
	AggregateID string `gorm:"column:aggregate_id;type:text;not null"`
	// AggregateVersion 为聚合版本号（已做 BIGINT 安全范围校验）。
	AggregateVersion int64 `gorm:"column:aggregate_version;type:bigint;not null"`
	// ContentDigest 为不可变信封字节的 SHA-256 摘要（用于同 ID 异内容冲突校验）。
	ContentDigest string `gorm:"column:content_digest;type:text;not null;default:''"`
	// EnvelopeBytes 为不可变事件信封序列化字节。
	EnvelopeBytes []byte `gorm:"column:envelope_bytes;type:bytea;not null"`
	// Status 为中继投递生命周期状态（PENDING/SENDING/SENT/DEAD）。
	Status Status `gorm:"column:status;type:text;not null;default:PENDING"`
	// ClaimToken 为中继 worker 领取租约令牌。
	ClaimToken int64 `gorm:"column:claim_token;type:bigint;not null;default:0"`
	// RetryCount 为已尝试重试投递次数。
	RetryCount int32 `gorm:"column:retry_count;type:integer;not null;default:0"`
	// NextRetryAt 为下一次允许投递时间。
	NextRetryAt time.Time `gorm:"column:next_retry_at;type:timestamptz;not null"`
	// LockedUntil 为当前发送租约到期时间。
	LockedUntil *time.Time `gorm:"column:locked_until;type:timestamptz"`
	// LastError 为最近一次投递失败原因。
	LastError string `gorm:"column:last_error;type:text;not null;default:''"`
	// CreatedAt 为本地业务事务写入时间。
	CreatedAt time.Time `gorm:"column:created_at;type:timestamptz;not null"`
	// SentAt 为 Broker 确认受理（PubAck）时间。
	SentAt *time.Time `gorm:"column:sent_at;type:timestamptz"`
}

// TableName 返回固定物理表名。
func (Record) TableName() string {
	return TableName
}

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
		ID:               prepared.EventID,
		Subject:          prepared.Subject,
		EventType:        prepared.EventType,
		PayloadVersion:   payloadVersion,
		SourceService:    prepared.Envelope.SourceAppID,
		SourceInstance:   prepared.Envelope.SourceInstanceID,
		SourceRegion:     prepared.Envelope.SourceRegion,
		AggregateType:    prepared.AggregateType,
		AggregateID:      prepared.AggregateID,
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
