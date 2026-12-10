package quarantine

import (
	"context"
	"database/sql"
	"time"

	"github.com/fireflycore/gormx/tx"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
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

// WithTransactionManager 复用应用的本地物理事务所有者，隔离提交回调共享该根事务。
func WithTransactionManager(manager tx.SavePointManage) StoreOption {
	return func(s *PGStore) { s.manager = manager }
}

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
	db      *sql.DB
	now     func() time.Time
	manager tx.SavePointManage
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
	if s.manager == nil {
		root, err := gorm.Open(postgres.New(postgres.Config{Conn: db}), &gorm.Config{
			DisableAutomaticPing: true,
			Logger:               gormlogger.Discard,
		})
		if err != nil {
			return nil, err
		}
		s.manager, err = tx.NewManager(root)
		if err != nil {
			return nil, err
		}
	}
	root, err := s.manager.DB(context.Background())
	if err != nil {
		return nil, err
	}
	pool, err := root.DB()
	if err != nil {
		return nil, err
	}
	if pool != db {
		return nil, tx.ErrDBMismatch
	}
	return s, nil
}
