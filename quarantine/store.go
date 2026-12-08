package quarantine

import (
	"context"
	"database/sql"
	"time"

	"gorm.io/gorm"
)

// IntakeStore 抽象消费运行器接入持久化失败预算与隔离接管所需的最小存储接口。
type IntakeStore interface {
	CheckTakeover(ctx context.Context, consumerScope, recoveryKey, payloadDigest string) (TakeoverCheck, error)
	RecordBusinessFailure(
		ctx context.Context,
		in FailureInput,
		maxFailures int32,
		nextRetryAt time.Time,
	) (FailureDecision, error)
	QuarantineImmediately(ctx context.Context, in FailureInput) (FailureDecision, error)
	ResolveRetryPendingInTx(ctx context.Context, txDB *gorm.DB, consumerScope, recoveryKey string, resolvedAt time.Time) (bool, error)
}

// RecoveryStore 抽象 quarantine.Worker 所需的 CAS 领取、续租与状态回写接口。
type RecoveryStore interface {
	ClaimRetryingBatch(ctx context.Context, limit int, lease time.Duration) ([]Record, error)
	RenewRetryingLease(ctx context.Context, id string, claimToken int64, lease time.Duration) (bool, error)
	MarkRedriveSucceeded(ctx context.Context, id string, claimToken int64, commandID *string, resolvedAt time.Time) (bool, error)
	MarkRedriveFailed(ctx context.Context, id string, claimToken int64, commandID *string, lastErr string) (bool, error)
}

// StoreOption 配置 PGStore 的可选参数。
type StoreOption func(*PGStore)

// WithStoreClock 注入自定义时钟，便于确定性测试。
func WithStoreClock(now func() time.Time) StoreOption {
	return func(s *PGStore) {
		if now != nil {
			s.now = now
		}
	}
}

// PGStore 是基于 PostgreSQL sys_event_quarantine 与 sys_event_quarantine_command 的完整存储实现。
// 构造不访问数据库，也不执行 AutoMigrate。
type PGStore struct {
	db  *sql.DB
	now func() time.Time
}

var (
	_ IntakeStore   = (*PGStore)(nil)
	_ RecoveryStore = (*PGStore)(nil)
)

// NewPGStore 创建 PostgreSQL 隔离与审计命令存储。
func NewPGStore(db *sql.DB, opts ...StoreOption) (*PGStore, error) {
	if db == nil {
		return nil, ErrNilSQLDB
	}
	s := &PGStore{
		db: db,
		now: func() time.Time {
			return time.Now().UTC()
		},
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	return s, nil
}
