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
	// txMgr 在业务事务外独立登记领取和失败结果。
	txMgr TxExecutor
	// executorInstance 记录本次实际执行的服务实例。
	executorInstance string
	// executorRegion 记录该实例所在地区。
	executorRegion string
	// now 用于计算领取时间、租约截止时间和本次执行耗时。
	now func() time.Time
}

// ExecutionClaim 是一次已持久确认的执行归属；重复投递只新增尝试，不增加结果修订。
type ExecutionClaim struct {
	// Token 为本次执行归属令牌，业务提交前必须在行锁下重新核验。
	Token int64
	// AttemptId 为本次投递尝试的唯一标识，与原始 event_id 分开记录。
	AttemptId string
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
		now:              time.Now,
	}, nil
}

func lockExecution(db *gorm.DB, scope, eventId string) (*Record, error) {
	var rec Record
	err := db.Clauses(clause.Locking{Strength: "UPDATE"}).
		Where("consumer_scope = ? AND event_id = ?", scope, eventId).First(&rec).Error
	return &rec, err
}

func ensureExecution(db *gorm.DB, scope, eventId, eventType string, now time.Time) (*Record, error) {
	// 同一订阅的并发投递共享一行，冲突时保留已提交的结果和租约。
	initial := Record{
		ConsumerScope: scope,
		EventId:       eventId,
		EventType:     eventType,
		HandlerMode:   event.HandlerModeTransactional,
		Status:        StatusProcessing,
		CreatedAt:     now,
		UpdatedAt:     now,
	}
	err := db.Select("consumer_scope", "event_id", "event_type", "handler_mode", "status", "created_at", "updated_at").
		Clauses(clause.OnConflict{
			Columns:   []clause.Column{{Name: "consumer_scope"}, {Name: "event_id"}},
			DoNothing: true,
		}).Create(&initial).Error
	if err != nil {
		return nil, err
	}
	rec, err := lockExecution(db, scope, eventId)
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
func (t *AttemptTracker) ClaimExecution(ctx context.Context, scope, eventId, eventType string, lease time.Duration, redrive bool) (*ExecutionClaim, error) {
	if lease <= 0 {
		lease = 30 * time.Second
	}
	claim := &ExecutionClaim{StartedAt: t.now().UTC()}
	err := t.txMgr.InRootTx(ctx, func(txCtx context.Context) error {
		db, err := t.txMgr.TxDB(txCtx)
		if err != nil {
			return err
		}
		rec, err := ensureExecution(db, scope, eventId, eventType, claim.StartedAt)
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
			if err := db.Model(&Record{}).Where("consumer_scope = ? AND event_id = ?", scope, eventId).
				Updates(map[string]any{
					"status":         StatusProcessing,
					"claim_token":    rec.ClaimToken,
					"owner_instance": t.executorInstance,
					"owner_region":   t.executorRegion,
					"locked_until":   lockUntil,
					"updated_at":     claim.StartedAt,
				}).Error; err != nil {
				return err
			}
			// 没有终态的旧尝试保留为结果未明，而非伪造旧业务失败。
			if err := db.Model(&AttemptRecord{}).Where("consumer_scope = ? AND event_id = ? AND status = ?", scope, eventId, AttemptStatusStarted).
				Updates(map[string]any{
					"status":        AttemptStatusUncertain,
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
		claim.AttemptId, err = event.NewEventId()
		if err != nil {
			return err
		}
		var seq int32
		if err := db.Raw(`SELECT COALESCE(MAX(attempt_no),0)+1 FROM sys_event_execution_attempt
            WHERE consumer_scope = ? AND event_id = ?`, scope, eventId).Scan(&seq).Error; err != nil {
			return err
		}
		attempt := AttemptRecord{
			Id:               claim.AttemptId,
			ConsumerScope:    scope,
			EventId:          eventId,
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
	res := db.Model(&AttemptRecord{}).Where("id = ? AND claim_token = ? AND status = ?", claim.AttemptId, claim.Token, AttemptStatusStarted).
		Updates(map[string]any{
			"status":        status,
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
		rec, err := lockExecution(db, claim.Record.ConsumerScope, claim.Record.EventId)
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
			rec.ConsumerScope, rec.EventId, claim.Token, StatusProcessing).Updates(map[string]any{
			"status":       inboxStatus,
			"locked_until": nil,
			"last_error":   message,
			"updated_at":   now,
		}).Error
	})
}
