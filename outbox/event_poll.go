package outbox

import (
	"context"
	"fmt"
	"time"
)

// ClaimBatch 在独立短事务内抢占可投递批次并提交，避免长事务占锁。
func (q *Queue) ClaimBatch(ctx context.Context, limit int, lease time.Duration) ([]ClaimedRecord, error) {
	if limit <= 0 {
		return nil, fmt.Errorf("%w: limit must be > 0", ErrInvalidQueueArgument)
	}
	if lease <= 0 {
		return nil, fmt.Errorf("%w: lease must be > 0", ErrInvalidQueueArgument)
	}

	now := q.now().UTC()
	lockedUntil := now.Add(lease)

	const query = `
		WITH candidates AS (
			SELECT id
			FROM sys_outbox
			WHERE (status = 'PENDING' AND next_retry_at <= ?)
			   OR (status = 'SENDING' AND locked_until <= ?)
			ORDER BY next_retry_at, id
			LIMIT ?
			FOR UPDATE SKIP LOCKED
		)
		UPDATE sys_outbox o
		SET status = 'SENDING', claim_token = o.claim_token + 1, locked_until = ?
		FROM candidates c
		WHERE o.id = c.id
		RETURNING o.id, o.subject, o.event_type, o.aggregate_type, o.aggregate_id,
				  o.aggregate_version, o.envelope_bytes, o.claim_token, o.retry_count, o.locked_until`
	var claimed []ClaimedRecord
	err := q.manager.InRootTx(ctx, func(txCtx context.Context) error {
		db, err := q.manager.TxDB(txCtx)
		if err != nil {
			return err
		}
		return db.Raw(query, now, now, limit, lockedUntil).Scan(&claimed).Error
	})
	if err != nil {
		return nil, fmt.Errorf("outbox: claim batch: %w", err)
	}
	return claimed, nil
}

// CountByStatus 只统计指定状态，未指定时返回全部状态的计数。
func (q *Queue) CountByStatus(ctx context.Context, statuses ...Status) (map[Status]int64, error) {
	query := q.db.WithContext(ctx).Model(&Record{})
	if len(statuses) > 0 {
		query = query.Where("status IN ?", statuses)
	} else {
		statuses = []Status{StatusPending, StatusSending, StatusSent, StatusDead}
	}
	var totals []struct {
		Status Status
		Total  int64
	}
	err := query.Select("status, count(*) AS total").Group("status").Scan(&totals).Error
	if err != nil {
		return nil, fmt.Errorf("outbox: count by status: %w", err)
	}

	counts := make(map[Status]int64, len(statuses))
	for _, status := range statuses {
		counts[status] = 0
	}
	for _, row := range totals {
		counts[row.Status] = row.Total
	}
	return counts, nil
}
