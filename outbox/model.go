package outbox

import (
	"errors"
	"time"

	"github.com/fireflycore/go-event-driven/event"
)

// TableName 为 M1 普通可变投递队列表名。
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
	ID               string     `gorm:"column:id;type:uuid;primaryKey"`
	Subject          string     `gorm:"column:subject;type:text;not null"`
	EventType        string     `gorm:"column:event_type;type:text;not null"`
	AggregateType    string     `gorm:"column:aggregate_type;type:text;not null"`
	AggregateID      string     `gorm:"column:aggregate_id;type:text;not null"`
	AggregateVersion int64      `gorm:"column:aggregate_version;type:bigint;not null"`
	EnvelopeBytes    []byte     `gorm:"column:envelope_bytes;type:bytea;not null"`
	Status           Status     `gorm:"column:status;type:text;not null;default:PENDING"`
	ClaimToken       int64      `gorm:"column:claim_token;type:bigint;not null;default:0"`
	RetryCount       int32      `gorm:"column:retry_count;type:integer;not null;default:0"`
	NextRetryAt      time.Time  `gorm:"column:next_retry_at;type:timestamptz;not null"`
	LockedUntil      *time.Time `gorm:"column:locked_until;type:timestamptz"`
	LastError        string     `gorm:"column:last_error;type:text;not null;default:''"`
	CreatedAt        time.Time  `gorm:"column:created_at;type:timestamptz;not null"`
	SentAt           *time.Time `gorm:"column:sent_at;type:timestamptz"`
}

// TableName 返回固定物理表名。
func (Record) TableName() string {
	return TableName
}

// NewRecordFromPrepared 将冻结的 PreparedEvent 转换为待落盘的 sys_outbox 记录。
// 显式执行 uint64 -> BIGINT 安全范围校验并防御性拷贝不可变 EnvelopeBytes。
func NewRecordFromPrepared(prepared *event.PreparedEvent, now time.Time) (*Record, error) {
	if prepared == nil {
		return nil, errors.New("outbox: nil prepared event")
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

	return &Record{
		ID:               prepared.EventID,
		Subject:          prepared.Subject,
		EventType:        prepared.EventType,
		AggregateType:    prepared.AggregateType,
		AggregateID:      prepared.AggregateID,
		AggregateVersion: signedVer,
		EnvelopeBytes:    copiedBytes,
		Status:           StatusPending,
		ClaimToken:       0,
		RetryCount:       0,
		NextRetryAt:      now,
		CreatedAt:        now,
	}, nil
}
