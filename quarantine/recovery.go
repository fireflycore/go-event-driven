package quarantine

import (
	"context"
	"fmt"
	"time"

	"github.com/fireflycore/go-event-driven/internal/dbtext"
	"gorm.io/gorm"
)

// RenewRetryingLease 按 claim_token CAS 续期 RETRYING 记录租约。
func (s *Store) RenewRetryingLease(ctx context.Context, id string, claimToken int64, lease time.Duration) (bool, error) {
	if id == "" || claimToken <= 0 || lease <= 0 {
		return false, fmt.Errorf("%w: id, claimToken>0 and lease>0 required", ErrInvalidInput)
	}
	now := s.now().UTC()
	res := s.db.WithContext(ctx).Exec(`
		UPDATE sys_event_quarantine
		SET locked_until = ?, updated_at = ?
		WHERE id = ? AND status = 'RETRYING' AND claim_token = ?`,
		now.Add(lease), now, id, claimToken)
	return res.RowsAffected == 1, res.Error
}

// MarkRedriveSucceeded 将隔离记录置为已解决，同步命令结果。
func (s *Store) MarkRedriveSucceeded(ctx context.Context, id string, claimToken int64, commandId *string, resolvedAt time.Time) (bool, error) {
	return s.finishRedrive(ctx, id, claimToken, commandId, CommandExecutionSucceeded, resolvedAt, "")
}

// MarkRedriveFailed 退回隔离状态，等待新的重驱命令。
func (s *Store) MarkRedriveFailed(ctx context.Context, id string, claimToken int64, commandId *string, lastErr string) (bool, error) {
	return s.finishRedrive(ctx, id, claimToken, commandId, CommandExecutionFailed, time.Time{}, dbtext.ErrorSummary(lastErr))
}

// 先核对当前令牌。接管后旧 Worker 既不能改隔离记录，也不能改命令审计。
func (s *Store) finishRedrive(ctx context.Context, id string, token int64, commandId *string,
	status CommandExecutionStatus, at time.Time, detail string,
) (bool, error) {
	if id == "" || token <= 0 {
		return false, fmt.Errorf("%w: id and claimToken>0 required", ErrInvalidInput)
	}
	if at.IsZero() {
		at = s.now()
	}
	at = at.UTC()
	changes := map[string]any{
		"updated_at":    at,
		"last_error":    detail,
		"next_retry_at": nil,
		"locked_until":  nil,
	}
	if status == CommandExecutionSucceeded {
		changes["status"] = StatusResolved
		changes["resolved_at"] = at
	} else {
		changes["status"] = StatusQuarantined
		changes["failure_count"] = gorm.Expr("failure_count + 1")
	}
	var owned bool
	err := s.manager.InRootTx(ctx, func(txCtx context.Context) error {
		db, err := s.manager.TxDB(txCtx)
		if err != nil {
			return err
		}
		res := db.Model(&Record{}).Where("id = ? AND status = ? AND claim_token = ?", id, StatusRetrying, token).Updates(changes)
		if res.Error != nil {
			return res.Error
		}
		owned = res.RowsAffected == 1
		if !owned || commandId == nil || *commandId == "" {
			return nil
		}
		res = db.Model(&CommandRecord{}).Where("id = ? AND quarantine_id = ?", *commandId, id).
			Updates(map[string]any{
				"execution_status": status,
				"execution_detail": detail,
				"completed_at":     at,
			})
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected != 1 {
			return ErrCommandConflict
		}
		return nil
	})
	return owned && err == nil, err
}
