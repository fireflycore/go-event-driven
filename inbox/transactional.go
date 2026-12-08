package inbox

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/gormx/tx"
	"gorm.io/gorm"
)

var (
	// ErrNilTxExecutor 表示创建事务 Inbox 处理器时未提供有效的 gormx/tx 执行器。
	ErrNilTxExecutor = errors.New("inbox: nil tx executor")

	// ErrInvalidConsumerScope 表示逻辑消费职责 ID 缺失或包含空白字符。
	ErrInvalidConsumerScope = errors.New("inbox: invalid consumer_scope")

	// ErrNilHandler 表示未提供业务事务处理函数。
	ErrNilHandler = errors.New("inbox: nil transactional handler")

	// ErrHandlerModeMismatch 表示同一 (consumer_scope, event_id) 已由另一种 Handler 模式占用，禁止冒充完成（R10）。
	ErrHandlerModeMismatch = errors.New("inbox: existing record has a different handler_mode")

	// ErrInboxNotDone 表示同一 (consumer_scope, event_id) 处于未决或失败状态而非 DONE，禁止按完成去重（R10）。
	ErrInboxNotDone = errors.New("inbox: existing record is not in DONE status")

	// ErrActiveTransaction 表示消费入口被嵌入尚未提交的外层事务，不能安全确认消息。
	ErrActiveTransaction = errors.New("inbox: consumer must own the physical transaction")
)

// TxExecutor 抽象复用 gormx/tx 的本地事务开启与活跃句柄获取能力。
// *gormx/tx.Manager 直接实现本接口。
type TxExecutor interface {
	InTx(ctx context.Context, fn func(txCtx context.Context) error) error
	TxDB(ctx context.Context) (*gorm.DB, error)
}

var _ TxExecutor = (*tx.Manager)(nil)

// RequireNoTransaction 确保消费入口可以拥有物理提交边界。
// 除缺少事务外，跨库、过期等错误原样返回；不会丢弃调用方上下文或另开旁路事务。
func RequireNoTransaction(ctx context.Context, executor TxExecutor) error {
	if executor == nil {
		return ErrNilTxExecutor
	}
	_, err := executor.TxDB(ctx)
	if err == nil {
		return ErrActiveTransaction
	}
	if errors.Is(err, tx.ErrNoActiveTx) {
		return nil
	}
	return err
}

// TransactionalHandler 表示与 sys_inbox DONE 在同一 PostgreSQL 事务中提交的业务处理函数。
// 业务应在此函数内经同一 gormx/tx 适配器获取 txDB 执行版本化投影 CAS（如 WHERE version < incoming_version）。
type TransactionalHandler func(txCtx context.Context, env *event.Envelope) error

// ProcessResult 描述单条事件在事务型 Inbox 下的执行结果。
type ProcessResult struct {
	// Duplicate 为 true 表示确认已存在同模式的已提交 DONE 记录并安全去重跳过。
	Duplicate bool
}

// ProcessorOption 配置 TransactionalProcessor 的可选参数。
type ProcessorOption func(*TransactionalProcessor)

// WithProcessorClock 注入自定义时钟，便于确定性测试。
func WithProcessorClock(now func() time.Time) ProcessorOption {
	return func(p *TransactionalProcessor) {
		if now != nil {
			p.now = now
		}
	}
}

// TransactionalProcessor 实现设计方案 §3.4.1 的纯 DB 事务型幂等消费处理器。
// 构造不访问数据库，也不执行 AutoMigrate。
type TransactionalProcessor struct {
	txMgr         TxExecutor
	consumerScope string
	now           func() time.Time
}

// NewTransactionalProcessor 创建绑定稳定逻辑职责 ID（consumer_scope）的事务型 Inbox 处理器。
func NewTransactionalProcessor(
	txMgr TxExecutor,
	consumerScope string,
	opts ...ProcessorOption,
) (*TransactionalProcessor, error) {
	if txMgr == nil {
		return nil, ErrNilTxExecutor
	}
	if strings.TrimSpace(consumerScope) == "" || strings.ContainsAny(consumerScope, " \t\r\n") {
		return nil, fmt.Errorf("%w: %q", ErrInvalidConsumerScope, consumerScope)
	}
	p := &TransactionalProcessor{
		txMgr:         txMgr,
		consumerScope: consumerScope,
		now: func() time.Time {
			return time.Now().UTC()
		},
	}
	for _, opt := range opts {
		if opt != nil {
			opt(p)
		}
	}
	return p, nil
}

// ConsumerScope 返回本处理器绑定的稳定逻辑业务职责 ID。
func (p *TransactionalProcessor) ConsumerScope() string {
	if p == nil {
		return ""
	}
	return p.consumerScope
}

// Process 在单一 PostgreSQL 本地事务内完成：
// 1) INSERT ... ON CONFLICT (consumer_scope, event_id) DO NOTHING 抢占处理资格；
// 2) 若冲突则在同一未中止事务内查询已提交状态，仅确认 TRANSACTIONAL + DONE 才去重跳过；
// 3) 若取得资格则执行业务 handler，与 Inbox DONE 一同提交或一同回滚。
func (p *TransactionalProcessor) Process(
	ctx context.Context,
	env *event.Envelope,
	handler TransactionalHandler,
) (ProcessResult, error) {
	if p == nil || p.txMgr == nil {
		return ProcessResult{}, ErrNilTxExecutor
	}
	if handler == nil {
		return ProcessResult{}, ErrNilHandler
	}
	if err := RequireNoTransaction(ctx, p.txMgr); err != nil {
		return ProcessResult{}, err
	}
	if err := event.ValidateEnvelope(env); err != nil {
		return ProcessResult{}, err
	}

	var result ProcessResult
	err := p.txMgr.InTx(ctx, func(txCtx context.Context) error {
		txDB, err := p.txMgr.TxDB(txCtx)
		if err != nil {
			return err
		}

		now := p.now().UTC()
		res := txDB.Exec(`
			INSERT INTO sys_inbox (
				consumer_scope,
				event_id,
				handler_mode,
				status,
				processed_at,
				created_at,
				updated_at
			) VALUES (?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT (consumer_scope, event_id) DO NOTHING`,
			p.consumerScope,
			env.EventID,
			string(event.HandlerModeTransactional),
			string(StatusDone),
			now,
			now,
			now,
		)
		if res.Error != nil {
			return fmt.Errorf("inbox: claim transactional record: %w", res.Error)
		}

		if res.RowsAffected == 0 {
			var existing struct {
				HandlerMode string `gorm:"column:handler_mode"`
				Status      string `gorm:"column:status"`
			}
			queryErr := txDB.Raw(`
				SELECT handler_mode, status
				FROM sys_inbox
				WHERE consumer_scope = ?
				  AND event_id = ?`,
				p.consumerScope,
				env.EventID,
			).Scan(&existing).Error
			if queryErr != nil {
				return fmt.Errorf("inbox: query existing record: %w", queryErr)
			}
			if existing.HandlerMode != string(event.HandlerModeTransactional) {
				return fmt.Errorf("%w: scope=%q event_id=%s existing_mode=%q",
					ErrHandlerModeMismatch, p.consumerScope, env.EventID, existing.HandlerMode)
			}
			if existing.Status != string(StatusDone) {
				return fmt.Errorf("%w: scope=%q event_id=%s existing_status=%q",
					ErrInboxNotDone, p.consumerScope, env.EventID, existing.Status)
			}
			result.Duplicate = true
			return nil
		}

		return handler(txCtx, env)
	})
	if err != nil {
		return ProcessResult{}, err
	}
	return result, nil
}
