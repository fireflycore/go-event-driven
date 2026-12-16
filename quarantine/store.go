package quarantine

import (
	"context"
	"time"

	"github.com/fireflycore/gormx/tx"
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
	MarkRedriveSucceeded(ctx context.Context, id string, claimToken int64, commandId *string, resolvedAt time.Time) (bool, error)
	MarkRedriveFailed(ctx context.Context, id string, claimToken int64, commandId *string, lastErr string) (bool, error)
}

// StoreOption 配置 Store 的可选参数。
type StoreOption func(*Store)

// WithStoreClock 注入自定义时钟，便于确定性测试。
func WithStoreClock(now func() time.Time) StoreOption {
	return func(s *Store) {
		if now != nil {
			s.now = now
		}
	}
}

// Store 管理事件隔离记录和审计命令。
// 构造不访问数据库，也不执行 AutoMigrate。
type Store struct {
	// db 是应用提供的根数据库句柄，用于查询和单条续租。
	db *gorm.DB
	// now 提供记录时间和租约计算的基准时间。
	now func() time.Time
	// manager 为失败登记、重驱领取与审计命令提供独立事务。
	manager tx.SavePointManage
}

var (
	_ IntakeStore   = (*Store)(nil)
	_ RecoveryStore = (*Store)(nil)
)

// NewStore 复用应用注入的事务管理器，隔离记录与审计命令共用同一数据库。
func NewStore(manager tx.SavePointManage, opts ...StoreOption) (*Store, error) {
	if manager == nil {
		return nil, tx.ErrNilDB
	}
	db, err := manager.DB(context.Background())
	if err != nil {
		return nil, err
	}
	s := &Store{db: db, manager: manager, now: time.Now}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	return s, nil
}
