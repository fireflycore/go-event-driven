package inbox

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/receipt"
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

	// ErrHandlerModeMismatch 表示同一 (consumer_scope, event_id) 已由另一种 Handler 模式占用，禁止冒充完成。
	ErrHandlerModeMismatch = errors.New("inbox: existing record has a different handler_mode")

	// ErrInboxNotDone 表示同一 (consumer_scope, event_id) 处于未决或失败状态而非已提交终态，禁止按完成去重。
	ErrInboxNotDone = errors.New("inbox: existing record is not in terminal committed status")

	// ErrActiveTransaction 表示消费入口被嵌入尚未提交的外层事务，不能安全确认消息。
	ErrActiveTransaction = errors.New("inbox: consumer must own the physical transaction")

	// ErrClaimContended 表示同一 (consumer_scope, event_id) 正由另一活跃实例持有有效租约。
	ErrClaimContended = errors.New("inbox: execution claim is currently held by another active worker")

	// ErrStaleClaim 表示当前执行者的 claim_token 已失效，禁止覆盖更新后的执行进度。
	ErrStaleClaim = errors.New("inbox: execution claim token is stale")
)

// TxExecutor 抽象复用 gormx/tx 的本地事务开启与活跃句柄获取能力。
// *gormx/tx.Manager 直接实现本接口。
type TxExecutor interface {
	tx.SavePointManage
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

// TransactionalHandler 表示与 sys_inbox 在同一 PostgreSQL 根事务中提交的业务处理函数。
type TransactionalHandler func(txCtx context.Context, env *event.Envelope) error

// ResultHandler 表示返回结构化处理单元结果的事务型业务回调。
type ResultHandler func(txCtx context.Context, env *event.Envelope) (event.HandlerResult, error)

// ProcessResult 描述单条事件在事务型 Inbox 下的执行结果。
type ProcessResult struct {
	// Duplicate 为 true 表示确认已存在同模式的已提交终态记录并安全复用结果。
	Duplicate bool
	// Outcome 为本次或已复用结果的结构化分类。
	Outcome event.ExecutionOutcome
	// ResultRevision 为落盘后的结果修订号。
	ResultRevision int64
	// ResultCode 为业务结果码或确定性拒绝码。
	ResultCode string
	// Summary 为可读结果摘要。
	Summary string
	// ResultRef 为关联业务资源或后台任务引用。
	ResultRef string
	// ClaimToken 为本次执行或接管持有的租约令牌。
	ClaimToken int64
}

// ReceiptOptions 配置在同事务中生成待发业务回执所需的运行身份。
type ReceiptOptions struct {
	// Enabled 为 true 时与业务及执行记录同事务写入待发回执。
	Enabled bool
	// Env 为构造隔离回执控制主题所需的运行环境标识。
	Env string
	// ExecutorService 为执行消费的稳定服务名。
	ExecutorService string
	// ExecutorInstance 为执行消费的实例标识。
	ExecutorInstance string
	// ExecutorRegion 为执行消费的地区标识。
	ExecutorRegion string
	// NotifyRelay 为根事务提交后非阻塞唤醒回执中继器的回调。
	NotifyRelay func()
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

// WithReceiptOptions 启用同事务待发回执生成与提交后唤醒。
func WithReceiptOptions(opts ReceiptOptions) ProcessorOption {
	return func(p *TransactionalProcessor) {
		p.receiptOpts = opts
	}
}

// WithLeaseDuration 配置多实例仲裁租约时长。
func WithLeaseDuration(d time.Duration) ProcessorOption {
	return func(p *TransactionalProcessor) {
		if d > 0 {
			p.lease = d
		}
	}
}

// TransactionalProcessor 实现内部事件总线的纯 DB 事务型幂等消费处理器：
// - 通过 gormx/tx 独占根物理事务；
// - 确定性业务拒绝使用 gormx/tx.InSavePoint 回滚子业务及钩子，再在父事务落盘 REJECTED + 待发回执；
// - 正常成功在同事务落盘 SUCCEEDED + 待发回执，提交确认成功后才允许调用方 ACK；
// - 提交结果未明通过 tx.IsCommitUncertain 暴露，不伪造业务失败。
type TransactionalProcessor struct {
	// txMgr 为共享同一 PostgreSQL 连接池的 gormx 本地事务执行器。
	txMgr TxExecutor
	// consumerScope 为当前逻辑订阅的稳定职责标识（subscription_id）。
	consumerScope string
	// now 为统一 UTC 时钟函数。
	now func() time.Time
	// receiptOpts 为同事务写入待发回执所需的运行身份配置。
	receiptOpts ReceiptOptions
	// lease 为多实例并发仲裁持有的租约时长。
	lease time.Duration
	// attempts 持久化短事务领取、执行尝试和失败归因。
	attempts *AttemptTracker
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
		now:           func() time.Time { return time.Now().UTC() },
		lease:         30 * time.Second,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(p)
		}
	}
	var err error
	p.attempts, err = NewAttemptTracker(txMgr, p.receiptOpts.ExecutorInstance, p.receiptOpts.ExecutorRegion)
	if err != nil {
		return nil, err
	}
	p.attempts.now = p.now
	return p, nil
}

// ConsumerScope 返回本处理器绑定的稳定逻辑业务职责 ID。
func (p *TransactionalProcessor) ConsumerScope() string {
	if p == nil {
		return ""
	}
	return p.consumerScope
}

// Process 执行普通 TransactionalHandler（返回 nil 映射为 SUCCEEDED，返回 *event.RejectionError 映射为 REJECTED）。
func (p *TransactionalProcessor) Process(
	ctx context.Context,
	env *event.Envelope,
	handler TransactionalHandler,
) (ProcessResult, error) {
	if handler == nil {
		return ProcessResult{}, ErrNilHandler
	}
	return p.ProcessWithResult(ctx, env, func(txCtx context.Context, e *event.Envelope) (event.HandlerResult, error) {
		if err := handler(txCtx, e); err != nil {
			return event.HandlerResult{}, err
		}
		return event.HandlerResult{Outcome: event.OutcomeSucceeded}, nil
	})
}

// ProcessWithResult 先独立持久领取和尝试，再在同一业务根事务中提交效果、结果、尝试终态与回执。
func (p *TransactionalProcessor) ProcessWithResult(ctx context.Context, env *event.Envelope, handler ResultHandler) (ProcessResult, error) {
	return p.process(ctx, env, handler, false)
}

// ProcessRedriveWithResult 仅供已通过隔离恢复入口校验的重驱使用；保留原身份并生成新的结果修订。
func (p *TransactionalProcessor) ProcessRedriveWithResult(ctx context.Context, env *event.Envelope, handler ResultHandler) (ProcessResult, error) {
	return p.process(ctx, env, handler, true)
}

func resultFromRecord(rec Record) ProcessResult {
	outcome := event.OutcomeSucceeded
	if rec.Status == StatusRejected {
		outcome = event.OutcomeRejected
	}
	if rec.Status == StatusQuarantined {
		outcome = event.OutcomeQuarantined
	}
	return ProcessResult{
		Duplicate:      true,
		Outcome:        outcome,
		ResultRevision: rec.ResultRevision,
		ResultCode:     rec.ResultCode,
		Summary:        rec.ResultSummary,
		ResultRef:      rec.ResultRef,
		ClaimToken:     rec.ClaimToken,
	}
}

func (p *TransactionalProcessor) process(ctx context.Context, env *event.Envelope, handler ResultHandler, redrive bool) (result ProcessResult, retErr error) {
	if p == nil || p.txMgr == nil {
		return result, ErrNilTxExecutor
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if handler == nil {
		return result, ErrNilHandler
	}
	if err := RequireNoTransaction(ctx, p.txMgr); err != nil {
		return result, err
	}
	if err := event.ValidateEnvelope(env); err != nil {
		return result, err
	}
	claim, err := p.attempts.ClaimExecution(ctx, p.consumerScope, env.EventID, env.EventType, p.lease, redrive)
	if err != nil {
		return result, err
	}
	if claim.Duplicate {
		return resultFromRecord(claim.Record), nil
	}

	committed := false
	defer func() {
		recovered := recover()
		if !committed {
			cause := retErr
			if recovered != nil {
				cause = fmt.Errorf("inbox: handler panicked: %v", recovered)
			}
			uncertain := tx.IsCommitUncertain(cause) || errors.Is(cause, event.ErrUncertainOutcome)
			if cause == nil {
				cause = errors.New("inbox: execution exited before result confirmation")
				uncertain = true
			}
			// 请求取消、panic、Goexit 不能让失败归因随业务事务一起丢失。
			failureCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			failureErr := p.attempts.RecordAttemptFailure(failureCtx, claim, uncertain, cause)
			cancel()
			if failureErr != nil {
				retErr = errors.Join(retErr, failureErr)
			}
		}
		if recovered != nil {
			panic(recovered)
		}
	}()

	retErr = p.txMgr.InRootTx(ctx, func(txCtx context.Context) error {
		db, err := p.txMgr.TxDB(txCtx)
		if err != nil {
			return err
		}
		rec, err := lockExecution(db, p.consumerScope, env.EventID)
		if err != nil {
			return err
		}
		if rec.ClaimToken != claim.Token || rec.Status != StatusProcessing {
			return ErrStaleClaim
		}
		var handlerRes event.HandlerResult
		handlerErr := p.txMgr.InSavePoint(txCtx, func(scopeCtx context.Context) error {
			var err error
			handlerRes, err = handler(scopeCtx, env)
			if err != nil {
				return err
			}
			return event.HandlerResultError(handlerRes)
		})
		outcome, status, attemptStatus := event.OutcomeSucceeded, StatusSucceeded, AttemptStatusSucceeded
		if rejection, ok := event.AsRejection(handlerErr); ok {
			outcome, status, attemptStatus = event.OutcomeRejected, StatusRejected, AttemptStatusRejected
			handlerRes = event.HandlerResult{
				Outcome:    outcome,
				ResultCode: rejection.Code,
				Summary:    rejection.Summary,
				ResultRef:  rejection.ResultRef,
			}
		} else if handlerErr != nil {
			return handlerErr
		}
		now := p.now().UTC()
		result = ProcessResult{
			Outcome:        outcome,
			ResultRevision: rec.ResultRevision + 1,
			ResultCode:     handlerRes.ResultCode,
			Summary:        handlerRes.Summary,
			ResultRef:      handlerRes.ResultRef,
			ClaimToken:     claim.Token,
		}
		res := db.Model(&Record{}).Where("consumer_scope = ? AND event_id = ? AND claim_token = ? AND status = ?",
			p.consumerScope, env.EventID, claim.Token, string(StatusProcessing)).Updates(map[string]any{
			"status":          string(status),
			"result_revision": result.ResultRevision,
			"result_code":     result.ResultCode,
			"result_summary":  result.Summary,
			"result_ref":      result.ResultRef,
			"processed_at":    now,
			"updated_at":      now,
			"last_error":      "",
			"locked_until":    nil,
		})
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected != 1 {
			return ErrStaleClaim
		}
		if err := finishAttemptInTx(db, claim, attemptStatus, result.Summary, now); err != nil {
			return err
		}
		return p.appendReceiptInTx(txCtx, db, env, result, now)
	})
	if retErr != nil {
		return ProcessResult{}, retErr
	}
	committed = true
	return result, nil
}

// RecordQuarantinedInTx 与隔离提交共享根事务，原子保存失败结果修订及其待发回执。
// 已成立的业务终态不被迟到的失败覆盖；重复隔离复用原修订。
func (p *TransactionalProcessor) RecordQuarantinedInTx(ctx context.Context, env *event.Envelope, reasonCode string, cause error) error {
	if err := event.ValidateEnvelope(env); err != nil {
		return err
	}
	db, err := p.txMgr.TxDB(ctx)
	if err != nil {
		return err
	}
	now := p.now().UTC()
	rec, err := ensureExecution(db, p.consumerScope, env.EventID, env.EventType, now)
	if err != nil {
		return err
	}
	if rec.Status.IsTerminalResult() {
		return nil
	}
	result := resultFromRecord(*rec)
	if rec.Status != StatusQuarantined {
		summary := reasonCode
		if cause != nil {
			summary = cause.Error()
		}
		result = ProcessResult{
			Outcome:        event.OutcomeQuarantined,
			ResultRevision: rec.ResultRevision + 1,
			ResultCode:     reasonCode,
			Summary:        summary,
			ClaimToken:     rec.ClaimToken + 1,
		}
		if err := db.Model(&Record{}).Where("consumer_scope = ? AND event_id = ?", p.consumerScope, env.EventID).
			Updates(map[string]any{
				"status":          string(StatusQuarantined),
				"result_revision": result.ResultRevision,
				"result_code":     result.ResultCode,
				"result_summary":  result.Summary,
				"result_ref":      "",
				"claim_token":     result.ClaimToken,
				"owner_instance":  p.receiptOpts.ExecutorInstance,
				"owner_region":    p.receiptOpts.ExecutorRegion,
				"processed_at":    now,
				"updated_at":      now,
				"locked_until":    nil,
				"last_error":      summary,
			}).Error; err != nil {
			return err
		}
	}
	return p.appendReceiptInTx(ctx, db, env, result, now)
}

func (p *TransactionalProcessor) appendReceiptInTx(
	txCtx context.Context,
	txDB *gorm.DB,
	env *event.Envelope,
	res ProcessResult,
	now time.Time,
) error {
	if !p.receiptOpts.Enabled {
		return nil
	}
	targetSubject, err := receipt.BuildSubject(p.receiptOpts.Env, env.SourceAppID)
	if err != nil {
		return fmt.Errorf("inbox: build receipt target subject: %w", err)
	}
	receiptID, err := event.NewEventID()
	if err != nil {
		return err
	}
	rcptEnv := &receipt.Envelope{
		ReceiptID:        receiptID,
		EventID:          env.EventID,
		EventType:        env.EventType,
		SubscriptionID:   p.consumerScope,
		ResultRevision:   res.ResultRevision,
		Outcome:          res.Outcome,
		ResultCode:       res.ResultCode,
		Summary:          res.Summary,
		ResultRef:        res.ResultRef,
		SourceService:    env.SourceAppID,
		ExecutorService:  p.receiptOpts.ExecutorService,
		ExecutorInstance: p.receiptOpts.ExecutorInstance,
		ExecutorRegion:   p.receiptOpts.ExecutorRegion,
		OccurredAtMs:     now.UnixMilli(),
		TraceID:          env.TraceID,
		CorrelationID:    env.CorrelationID,
	}
	if err := receipt.AppendPendingInTx(txDB, rcptEnv, targetSubject, now); err != nil {
		return fmt.Errorf("inbox: append pending receipt: %w", err)
	}
	if p.receiptOpts.NotifyRelay != nil {
		notify := p.receiptOpts.NotifyRelay
		if err := p.txMgr.RegisterAfterCommit(txCtx, func(context.Context) {
			notify()
		}); err != nil {
			return err
		}
	}
	return nil
}
