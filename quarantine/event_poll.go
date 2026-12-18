package quarantine

import (
	"context"
	"fmt"
	"time"
)

// ClaimRetryingBatch 仅抢占已由受控命令批准为 RETRYING 且未加锁或租约已过期的任务。
// 等待消息系统重投或等待人工处置的记录不参与领取。
func (s *Store) ClaimRetryingBatch(ctx context.Context, limit int, lease time.Duration) ([]Record, error) {
	if limit <= 0 || lease <= 0 {
		return nil, fmt.Errorf("%w: limit>0 and lease>0 required", ErrInvalidInput)
	}

	now := s.now().UTC()
	lockedUntil := now.Add(lease)

	const query = `
		WITH candidates AS (
			SELECT id
			FROM sys_event_quarantine
			WHERE status = 'RETRYING'
			  AND (next_retry_at IS NULL OR next_retry_at <= ?)
			  AND (locked_until IS NULL OR locked_until <= ?)
			ORDER BY next_retry_at ASC NULLS FIRST, id
			LIMIT ?
			FOR UPDATE SKIP LOCKED
		)
		UPDATE sys_event_quarantine q
		SET claim_token = q.claim_token + 1, locked_until = ?, updated_at = ?
		FROM candidates c
		WHERE q.id = c.id
		RETURNING q.*`
	var claimed []Record
	err := s.manager.InRootTx(ctx, func(txCtx context.Context) error {
		db, err := s.manager.TxDB(txCtx)
		if err != nil {
			return err
		}
		return db.Raw(query, now, now, limit, lockedUntil, now).Scan(&claimed).Error
	})
	if err != nil {
		return nil, fmt.Errorf("quarantine: claim retrying batch: %w", err)
	}
	return claimed, nil
}

// CountOpen 统计未解决的已隔离记录数。
func (s *Store) CountOpen(ctx context.Context) (int64, error) {
	var count int64
	err := s.db.WithContext(ctx).Model(&Record{}).Where("status IN ('QUARANTINED','RETRYING')").Count(&count).Error
	return count, err
}
