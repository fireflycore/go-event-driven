package quarantine

import (
	"context"
	"fmt"
	"time"
)

// ClaimRetryingBatch 仅抢占已由受控命令批准为 RETRYING 且未加锁或租约已过期的任务。
// 绝不抢占 RETRY_PENDING（由 Broker 重投驱动）或未审批的 QUARANTINED 记录。
func (s *PGStore) ClaimRetryingBatch(ctx context.Context, limit int, lease time.Duration) ([]Record, error) {
	if s == nil || s.db == nil {
		return nil, ErrNilSQLDB
	}
	if limit <= 0 || lease <= 0 {
		return nil, fmt.Errorf("%w: limit>0 and lease>0 required", ErrInvalidInput)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	now := s.now().UTC()
	lockedUntil := now.Add(lease)

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("quarantine: begin claim retrying tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback()
	}()

	const query = `
		WITH candidates AS (
			SELECT id
			FROM sys_event_quarantine
			WHERE status = 'RETRYING'
			  AND (next_retry_at IS NULL OR next_retry_at <= $1)
			  AND (locked_until IS NULL OR locked_until <= $1)
			ORDER BY next_retry_at ASC NULLS FIRST, id ASC
			LIMIT $2
			FOR UPDATE SKIP LOCKED
		)
		UPDATE sys_event_quarantine q
		SET claim_token = q.claim_token + 1,
		    locked_until = $3,
		    updated_at = $1
		FROM candidates c
		WHERE q.id = c.id
		RETURNING q.id,
		          q.consumer_scope,
		          q.recovery_key,
		          q.event_id,
		          q.origin_ref,
		          q.subject,
		          q.raw_payload,
		          q.safe_headers::text,
		          q.payload_digest,
		          q.reason_code,
		          q.status,
		          q.failure_count,
		          q.claim_token,
		          q.locked_until,
		          q.next_retry_at,
		          q.last_error,
		          q.last_command_id,
		          q.created_at,
		          q.updated_at,
		          q.resolved_at,
		          q.target_consumer_scope`

	rows, err := tx.QueryContext(ctx, query, now, limit, lockedUntil)
	if err != nil {
		return nil, fmt.Errorf("quarantine: claim retrying batch: %w", err)
	}
	defer rows.Close()

	var claimed []Record
	for rows.Next() {
		rec, err := scanQuarantineRecord(rows)
		if err != nil {
			return nil, fmt.Errorf("quarantine: scan claimed retrying record: %w", err)
		}
		claimed = append(claimed, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("quarantine: iterate claimed retrying records: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("quarantine: commit claim retrying tx: %w", err)
	}
	return claimed, nil
}

// RenewRetryingLease 按 claim_token CAS 续期 RETRYING 记录租约。
func (s *PGStore) RenewRetryingLease(ctx context.Context, id string, claimToken int64, lease time.Duration) (bool, error) {
	if s == nil || s.db == nil {
		return false, ErrNilSQLDB
	}
	if id == "" || claimToken <= 0 || lease <= 0 {
		return false, fmt.Errorf("%w: id, claimToken>0 and lease>0 required", ErrInvalidInput)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	now := s.now().UTC()
	res, err := s.db.ExecContext(ctx, `
		UPDATE sys_event_quarantine
		SET locked_until = $1,
		    updated_at = $2
		WHERE id = $3
		  AND status = 'RETRYING'
		  AND claim_token = $4`,
		now.Add(lease),
		now,
		id,
		claimToken,
	)
	if err != nil {
		return false, fmt.Errorf("quarantine: renew retrying lease: %w", err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("quarantine: renew retrying lease rows affected: %w", err)
	}
	return affected == 1, nil
}

// MarkRedriveSucceeded 在业务与 Inbox 事务成功提交后，以 claim_token CAS 置 RESOLVED 并同步审计命令结果。
func (s *PGStore) MarkRedriveSucceeded(
	ctx context.Context,
	id string,
	claimToken int64,
	commandId *string,
	resolvedAt time.Time,
) (bool, error) {
	if s == nil || s.db == nil {
		return false, ErrNilSQLDB
	}
	if id == "" || claimToken <= 0 {
		return false, fmt.Errorf("%w: id and claimToken>0 required", ErrInvalidInput)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if resolvedAt.IsZero() {
		resolvedAt = s.now().UTC()
	} else {
		resolvedAt = resolvedAt.UTC()
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("quarantine: begin mark redrive succeeded tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback()
	}()

	res, err := tx.ExecContext(ctx, `
		UPDATE sys_event_quarantine
		SET status = 'RESOLVED',
		    resolved_at = $1,
		    next_retry_at = NULL,
		    locked_until = NULL,
		    last_error = '',
		    updated_at = $1
		WHERE id = $2
		  AND status = 'RETRYING'
		  AND claim_token = $3`,
		resolvedAt,
		id,
		claimToken,
	)
	if err != nil {
		return false, fmt.Errorf("quarantine: mark redrive succeeded: %w", err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("quarantine: mark redrive succeeded rows affected: %w", err)
	}
	if affected == 0 {
		return false, nil
	}

	if commandId != nil && *commandId != "" {
		if _, err := tx.ExecContext(ctx, `
			UPDATE sys_event_quarantine_command
			SET execution_status = 'SUCCEEDED',
			    execution_detail = '',
			    completed_at = $1
			WHERE id = $2`,
			resolvedAt,
			*commandId,
		); err != nil {
			return false, fmt.Errorf("quarantine: update succeeded command audit: %w", err)
		}
	}

	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("quarantine: commit mark redrive succeeded: %w", err)
	}
	return true, nil
}

// MarkRedriveFailed 在受控重驱执行失败后，以 claim_token CAS 退回 QUARANTINED（不循环自动重放）并更新审计命令失败详情。
func (s *PGStore) MarkRedriveFailed(
	ctx context.Context,
	id string,
	claimToken int64,
	commandId *string,
	lastErr string,
) (bool, error) {
	if s == nil || s.db == nil {
		return false, ErrNilSQLDB
	}
	if id == "" || claimToken <= 0 {
		return false, fmt.Errorf("%w: id and claimToken>0 required", ErrInvalidInput)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	now := s.now().UTC()
	detail := truncateErr(lastErr)

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("quarantine: begin mark redrive failed tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback()
	}()

	res, err := tx.ExecContext(ctx, `
		UPDATE sys_event_quarantine
		SET status = 'QUARANTINED',
		    failure_count = failure_count + 1,
		    locked_until = NULL,
		    next_retry_at = NULL,
		    last_error = $1,
		    updated_at = $2
		WHERE id = $3
		  AND status = 'RETRYING'
		  AND claim_token = $4`,
		detail,
		now,
		id,
		claimToken,
	)
	if err != nil {
		return false, fmt.Errorf("quarantine: mark redrive failed: %w", err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("quarantine: mark redrive failed rows affected: %w", err)
	}
	if affected == 0 {
		return false, nil
	}

	if commandId != nil && *commandId != "" {
		if _, err := tx.ExecContext(ctx, `
			UPDATE sys_event_quarantine_command
			SET execution_status = 'FAILED',
			    execution_detail = $1,
			    completed_at = $2
			WHERE id = $3`,
			detail,
			now,
			*commandId,
		); err != nil {
			return false, fmt.Errorf("quarantine: update failed command audit: %w", err)
		}
	}

	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("quarantine: commit mark redrive failed: %w", err)
	}
	return true, nil
}
