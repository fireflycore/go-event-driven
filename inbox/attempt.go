package inbox

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/fireflycore/go-event-driven/event"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// AttemptTracker 使用 gormx 独立短事务持久领取与尝试，业务回滚不抹去执行归因。
type AttemptTracker struct {
	txMgr            TxExecutor
	executorInstance string
	executorRegion   string
	now              func() time.Time
}

// ExecutionClaim 是一次已持久确认的执行归属；重复投递只新增尝试，不增加结果修订。
type ExecutionClaim struct {
	// Token 为本次执行归属令牌，业务提交前必须在行锁下重新核验。
	Token int64
	// AttemptID 为本次投递尝试的唯一标识，与原始 event_id 分开记录。
	AttemptID string
	// Duplicate 表示复用已提交结果，本次不再执行业务。
	Duplicate bool
	// Record 保存执行身份及可复用结果，不能替代业务根事务中的归属校验。
	Record Record
	// StartedAt 为尝试开始的 UTC 时间。
	StartedAt time.Time
}

// NewAttemptTracker 创建绑定本地事务管理器及执行实例身份的尝试记录器。
func NewAttemptTracker(manager TxExecutor, executorInstance, executorRegion string) (*AttemptTracker, error) {
	if manager == nil {
		return nil, ErrNilTxExecutor
	}
	return &AttemptTracker{
		txMgr:            manager,
		executorInstance: executorInstance,
		executorRegion:   executorRegion,
		now:              func() time.Time { return time.Now().UTC() },
	}, nil
}

func lockExecution(db *gorm.DB, scope, eventID string) (*Record, error) {
	var rec Record
	err := db.Clauses(clause.Locking{Strength: "UPDATE"}).
		Where("consumer_scope = ? AND event_id = ?", scope, eventID).First(&rec).Error
	return &rec, err
}

func ensureExecution(db *gorm.DB, scope, eventID, eventType string, now time.Time) (*Record, error) {
	if err := db.Exec(`INSERT INTO sys_inbox
        (consumer_scope,event_id,event_type,handler_mode,status,created_at,updated_at)
        VALUES (?,?,?,'TRANSACTIONAL','PROCESSING',?,?)
        ON CONFLICT (consumer_scope,event_id) DO NOTHING`, scope, eventID, eventType, now, now).Error; err != nil {
		return nil, err
	}
	rec, err := lockExecution(db, scope, eventID)
	if err != nil {
		return nil, err
	}
	if rec.HandlerMode != event.HandlerModeTransactional {
		return nil, ErrHandlerModeMismatch
	}
	if rec.EventType != eventType {
		return nil, fmt.Errorf("%w: event type changed", event.ErrEnvelopeMismatch)
	}
	return rec, nil
}

// ClaimExecution 先锁定稳定执行身份；接管与业务持有同一行锁，过期旧 worker 只能在核验 token 后执行业务。
func (t *AttemptTracker) ClaimExecution(ctx context.Context, scope, eventID, eventType string, lease time.Duration, redrive bool) (*ExecutionClaim, error) {
	if lease <= 0 {
		lease = 30 * time.Second
	}
	claim := &ExecutionClaim{StartedAt: t.now().UTC()}
	err := t.txMgr.InRootTx(ctx, func(txCtx context.Context) error {
		db, err := t.txMgr.TxDB(txCtx)
		if err != nil {
			return err
		}
		rec, err := ensureExecution(db, scope, eventID, eventType, claim.StartedAt)
		if err != nil {
			return err
		}
		claim.Duplicate = rec.Status.IsTerminalResult() || rec.Status == StatusQuarantined && !redrive
		if !claim.Duplicate && rec.Status == StatusProcessing && rec.ClaimToken > 0 && rec.LockedUntil != nil && rec.LockedUntil.After(claim.StartedAt) {
			return ErrClaimContended
		}
		if !claim.Duplicate {
			rec.ClaimToken++
			lockUntil := claim.StartedAt.Add(lease)
			if err := db.Model(&Record{}).Where("consumer_scope = ? AND event_id = ?", scope, eventID).
				Updates(map[string]any{
					"status":         string(StatusProcessing),
					"claim_token":    rec.ClaimToken,
					"owner_instance": t.executorInstance,
					"owner_region":   t.executorRegion,
					"locked_until":   lockUntil,
					"updated_at":     claim.StartedAt,
				}).Error; err != nil {
				return err
			}
			// 没有终态的旧尝试保留为结果未明，而非伪造旧业务失败。
			if err := db.Model(&AttemptRecord{}).Where("consumer_scope = ? AND event_id = ? AND status = ?", scope, eventID, string(AttemptStatusStarted)).
				Updates(map[string]any{
					"status":        string(AttemptStatusUncertain),
					"error_message": "execution ownership expired before result confirmation",
					"finished_at":   claim.StartedAt,
				}).Error; err != nil {
				return err
			}
		}
		claim.Token = rec.ClaimToken
		if claim.Token == 0 {
			claim.Token = 1
		}
		claim.Record = *rec
		claim.AttemptID, err = event.NewEventID()
		if err != nil {
			return err
		}
		var seq int32
		if err := db.Raw(`SELECT COALESCE(MAX(attempt_no),0)+1 FROM sys_event_execution_attempt
            WHERE consumer_scope = ? AND event_id = ?`, scope, eventID).Scan(&seq).Error; err != nil {
			return err
		}
		attempt := AttemptRecord{
			ID:               claim.AttemptID,
			ConsumerScope:    scope,
			EventID:          eventID,
			AttemptNo:        seq,
			ClaimToken:       claim.Token,
			ExecutorInstance: t.executorInstance,
			ExecutorRegion:   t.executorRegion,
			Status:           AttemptStatusStarted,
			StartedAt:        claim.StartedAt,
		}
		if claim.Duplicate {
			attempt.Status = AttemptStatusDuplicate
			attempt.FinishedAt = &claim.StartedAt
		}
		return db.Create(&attempt).Error
	})
	if err != nil {
		return nil, err
	}
	return claim, nil
}

func finishAttemptInTx(db *gorm.DB, claim *ExecutionClaim, status AttemptStatus, message string, now time.Time) error {
	duration := max(int64(0), now.Sub(claim.StartedAt).Milliseconds())
	res := db.Model(&AttemptRecord{}).Where("id = ? AND claim_token = ? AND status = ?", claim.AttemptID, claim.Token, string(AttemptStatusStarted)).
		Updates(map[string]any{
			"status":        string(status),
			"error_message": message,
			"finished_at":   now,
			"duration_ms":   duration,
		})
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected != 1 {
		return ErrStaleClaim
	}
	return nil
}

// RecordAttemptFailure 仅更新仍未完成的本次尝试，提交结果未明时绝不覆盖实际已成功提交的结果。
func (t *AttemptTracker) RecordAttemptFailure(ctx context.Context, claim *ExecutionClaim, uncertain bool, cause error) error {
	return t.txMgr.InRootTx(ctx, func(txCtx context.Context) error {
		db, err := t.txMgr.TxDB(txCtx)
		if err != nil {
			return err
		}
		rec, err := lockExecution(db, claim.Record.ConsumerScope, claim.Record.EventID)
		if err != nil {
			return err
		}
		now := t.now().UTC()
		attemptStatus, inboxStatus := AttemptStatusFailed, StatusRetryableFailed
		if uncertain {
			attemptStatus, inboxStatus = AttemptStatusUncertain, StatusUncertain
		}
		message := ""
		if cause != nil {
			message = cause.Error()
		}
		// 自己的历史尝试可以结束；只有仍持有本分支的 worker 能改变主执行记录。
		if err := finishAttemptInTx(db, claim, attemptStatus, message, now); err != nil && !errors.Is(err, ErrStaleClaim) {
			return err
		}
		if rec.ClaimToken != claim.Token || rec.Status != StatusProcessing {
			return nil
		}
		return db.Model(&Record{}).Where("consumer_scope = ? AND event_id = ? AND claim_token = ? AND status = ?",
			rec.ConsumerScope, rec.EventID, claim.Token, string(StatusProcessing)).Updates(map[string]any{
			"status":       string(inboxStatus),
			"locked_until": nil,
			"last_error":   message,
			"updated_at":   now,
		}).Error
	})
}
