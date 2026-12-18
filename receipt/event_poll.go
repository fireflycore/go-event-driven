package receipt

import (
	"context"
	"fmt"
	"time"
)

// ClaimPending 领取待发回执并返回完整记录，供需要读取回执明细的调用方使用。
func (q *OutboxQueue) ClaimPending(ctx context.Context, limit int, lease time.Duration, now time.Time) ([]PendingRecord, error) {
	return q.claim(ctx, limit, lease, now, "r.*")
}

// ClaimBatch 只读取中继投递和续租所需的字段，避免重复传输审计信息。
func (q *OutboxQueue) ClaimBatch(ctx context.Context, limit int, lease time.Duration, now time.Time) ([]PendingRecord, error) {
	return q.claim(ctx, limit, lease, now,
		"r.receipt_id, r.event_id, r.target_subject, r.payload_bytes, r.claim_token, r.retry_count, r.locked_until")
}

func (q *OutboxQueue) claim(ctx context.Context, limit int, lease time.Duration, now time.Time, columns string) ([]PendingRecord, error) {
	if limit <= 0 {
		limit = DefaultRelayConfig().BatchSize
	}
	if lease <= 0 {
		lease = DefaultRelayConfig().Lease
	}
	now = now.UTC()
	var out []PendingRecord
	err := q.db.WithContext(ctx).Raw(`
		WITH candidate AS (
			SELECT receipt_id
			FROM sys_event_receipt_outbox
			WHERE (status = 'PENDING' AND next_retry_at <= ?)
			   OR (status = 'SENDING' AND locked_until <= ?)
			ORDER BY next_retry_at, created_at
			FOR UPDATE SKIP LOCKED
			LIMIT ?
		)
		UPDATE sys_event_receipt_outbox r
		SET status = 'SENDING', claim_token = r.claim_token + 1, locked_until = ?
		FROM candidate
		WHERE r.receipt_id = candidate.receipt_id
		RETURNING `+columns, now, now, limit, now.Add(lease)).Scan(&out).Error
	if err != nil {
		return nil, fmt.Errorf("receipt: claim pending: %w", err)
	}
	for i := range out {
		if t := out[i].LockedUntil; t != nil {
			*t = t.UTC()
		}
	}
	return out, nil
}
