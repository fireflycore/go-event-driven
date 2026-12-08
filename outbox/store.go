package outbox

import (
	"context"
	"time"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/gormx/tx"
	"gorm.io/gorm"
)

// Outbox 定义面向业务层（UseCase）的最小可靠事件发布接口。
// 业务层仅依赖本接口、稳定 event_type、原始载荷字节及显式选项，不接触底层数据库或消息中间件。
type Outbox interface {
	// Append 必须在目标 DB 的活跃本地事务上下文中调用；
	// 校验描述符、作用域、聚合版本与白名单扩展后写入 sys_outbox，并在最外层成功提交后触发非阻塞唤醒。
	Append(txCtx context.Context, eventType string, payload []byte, opts ...AppendOption) error
}

// TxAccessor 抽象复用 gormx/tx 的活跃事务句柄与提交后回调注册能力。
// *gormx/tx.Manager 直接实现本接口；本库不另建事务 Context Key，也不静默退回非事务连接。
type TxAccessor interface {
	// TxDB 返回当前 context 绑定的同库活跃事务 *gorm.DB；无事务、跨库或已过期均返回错误。
	TxDB(ctx context.Context) (*gorm.DB, error)
	// RegisterAfterCommit 在当前同库活跃事务上注册提交后回调；仅在最外层 Commit 成功后触发。
	RegisterAfterCommit(ctx context.Context, fn func(context.Context)) error
}

// StoreOption 配置事务 Outbox Store 的可选参数。
type StoreOption func(*Store)

// WithNotifier 注入最外层事务提交后的非阻塞唤醒通知器（例如 *WakeupSignal）。
func WithNotifier(notifier Notifier) StoreOption {
	return func(s *Store) {
		s.notifier = notifier
	}
}

// WithClock 注入自定义时钟，用于确定性设置记录创建时间与初始重试时间。
func WithClock(now func() time.Time) StoreOption {
	return func(s *Store) {
		if now != nil {
			s.now = now
		}
	}
}

// Store 是基于 gormx/tx 与 PostgreSQL sys_outbox 的事务 Outbox 存储实现。
// 构造 Store 不会访问数据库，也不会执行 AutoMigrate。
type Store struct {
	tx       TxAccessor
	builder  *event.Builder
	notifier Notifier
	now      func() time.Time
}

var (
	_ Outbox     = (*Store)(nil)
	_ TxAccessor = (*tx.Manager)(nil)
)

// NewStore 创建事务 Outbox Store。
// 调用方应在组合根将同一数据库的 *gormx/tx.Manager 注入业务 Repo 与本 Store，确保业务写入与事件写入共用同一物理事务。
func NewStore(txAccessor TxAccessor, builder *event.Builder, opts ...StoreOption) (*Store, error) {
	if txAccessor == nil {
		return nil, ErrNilTxAccessor
	}
	if builder == nil {
		return nil, ErrNilBuilder
	}
	s := &Store{
		tx:      txAccessor,
		builder: builder,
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

// Append 在活跃本地事务内构建事件并写入 sys_outbox，在最外层事务成功提交后发送非阻塞唤醒信号。
func (s *Store) Append(txCtx context.Context, eventType string, payload []byte, opts ...AppendOption) error {
	if s == nil || s.tx == nil {
		return ErrNilTxAccessor
	}
	if s.builder == nil {
		return ErrNilBuilder
	}
	input, err := buildInputFromOptions(opts)
	if err != nil {
		return err
	}
	prepared, err := s.builder.Build(eventType, payload, input)
	if err != nil {
		return err
	}
	return s.AppendPrepared(txCtx, prepared)
}

// AppendPrepared 核验已构建的 PreparedEvent 未被篡改后，在当前活跃本地事务中写入 sys_outbox 并注册提交后唤醒。
func (s *Store) AppendPrepared(txCtx context.Context, prepared *event.PreparedEvent) error {
	if s == nil || s.tx == nil {
		return ErrNilTxAccessor
	}
	if prepared == nil {
		return ErrNilPreparedEvent
	}

	// 写入前完整核验 PreparedEvent 与不可变快照，并防御性拷贝 EnvelopeBytes。
	rec, err := NewRecordFromPrepared(prepared, s.now())
	if err != nil {
		return err
	}

	// 严格经 gormx/tx.TxDB 获取同库活跃事务句柄；无事务、跨库或过期立即拒绝，绝不退回根连接或另开事务。
	txDB, err := s.tx.TxDB(txCtx)
	if err != nil {
		return err
	}

	if err := txDB.Create(rec).Error; err != nil {
		return err
	}

	if s.notifier != nil {
		notifier := s.notifier
		if err := s.tx.RegisterAfterCommit(txCtx, func(context.Context) {
			notifier.Notify()
		}); err != nil {
			return err
		}
	}

	return nil
}
