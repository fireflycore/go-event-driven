package outbox

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

const maxStoredLastErrorLen = 2048

var (
	// ErrNilSQLDB 表示创建 PGQueue 时未提供有效的 *sql.DB。
	ErrNilSQLDB = errors.New("outbox: nil sql.DB")

	// ErrInvalidQueueArgument 表示队列操作参数非法（例如非正批次大小、非正租约或非法 claim_token）。
	ErrInvalidQueueArgument = errors.New("outbox: invalid relay queue argument")
)

// ClaimedRecord 表示由 Relay 在短事务中成功抢占的不可变待发布记录快照。
// ClaimToken 为本次抢占的 Fencing Token，后续续租、标 SENT 或退避重试必须携带该值做 CAS。
type ClaimedRecord struct {
	ID               string
	Subject          string
	EventType        string
	AggregateType    string
	AggregateID      string
	AggregateVersion int64
	EnvelopeBytes    []byte
	ClaimToken       int64
	RetryCount       int32
	LockedUntil      time.Time
}

// RelayQueue 定义 Polling Relay 对 sys_outbox 的短事务队列操作端口。
// 所有写状态流转均携带 claim_token 做 CAS Fencing，防止停顿的旧 Worker 覆盖新状态。
type RelayQueue interface {
	// ClaimBatch 在短事务中通过 FOR UPDATE SKIP LOCKED 抢占到期 PENDING 与租约过期 SENDING 记录，
	// 原子递增 claim_token 并写入新租约，提交后返回快照，绝不持锁做网络发布。
	ClaimBatch(ctx context.Context, limit int, lease time.Duration) ([]ClaimedRecord, error)

	// RenewLease 延长仍由本 Worker 持有的 SENDING 记录租约；失去所有权返回 (false, nil)。
	RenewLease(ctx context.Context, id string, claimToken int64, lease time.Duration) (bool, error)

	// MarkSent 在收到 Broker 持久化确认后，以 claim_token CAS 将记录标记为 SENT 并记录 sent_at。
	// 若已被其他所有者接管或状态已变更，返回 (false, nil)。
	MarkSent(ctx context.Context, id string, claimToken int64, sentAt time.Time) (bool, error)

	// MarkRetryOrDead 在发布失败后原子递增 retry_count：
	// 当 retry_count+1 >= maxRetries 时转入 DEAD 隔离，否则回退 PENDING 并设置 nextRetryAt。
	// 若失去所有权，返回 ("", false, nil)。
	MarkRetryOrDead(
		ctx context.Context,
		id string,
		claimToken int64,
		nextRetryAt time.Time,
		maxRetries int32,
		lastErr string,
	) (Status, bool, error)

	// PurgeSentBefore 仅清理 status = 'SENT' 且 sent_at < before 的历史记录，绝不删除 PENDING/SENDING/DEAD。
	PurgeSentBefore(ctx context.Context, before time.Time, limit int) (int64, error)
}

// PGQueueOption 配置 PGQueue 的可选参数。
type PGQueueOption func(*PGQueue)

// WithQueueClock 注入自定义时钟，便于确定性测试租约到期与清理时间边界。
func WithQueueClock(now func() time.Time) PGQueueOption {
	return func(q *PGQueue) {
		if now != nil {
			q.now = now
		}
	}
}

// PGQueue 是基于 PostgreSQL sys_outbox 的 RelayQueue 实现。
// 构造 PGQueue 不访问数据库，也不执行 AutoMigrate。
type PGQueue struct {
	db  *sql.DB
	now func() time.Time
}

var _ RelayQueue = (*PGQueue)(nil)

// NewPGQueue 创建 PostgreSQL Outbox 队列仓储。
func NewPGQueue(db *sql.DB, opts ...PGQueueOption) (*PGQueue, error) {
	if db == nil {
		return nil, ErrNilSQLDB
	}
	q := &PGQueue{
		db: db,
		now: func() time.Time {
			return time.Now().UTC()
		},
	}
	for _, opt := range opts {
		if opt != nil {
			opt(q)
		}
	}
	return q, nil
}

// ClaimBatch 在独立短事务内抢占可投递批次并提交，避免长事务占锁。
func (q *PGQueue) ClaimBatch(ctx context.Context, limit int, lease time.Duration) ([]ClaimedRecord, error) {
	if q == nil || q.db == nil {
		return nil, ErrNilSQLDB
	}
	if limit <= 0 {
		return nil, fmt.Errorf("%w: limit must be > 0", ErrInvalidQueueArgument)
	}
	if lease <= 0 {
		return nil, fmt.Errorf("%w: lease must be > 0", ErrInvalidQueueArgument)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	now := q.now().UTC()
	lockedUntil := now.Add(lease)

	tx, err := q.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("outbox: begin claim tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback()
	}()

	const query = `
		WITH candidates AS (
			SELECT id
			FROM sys_outbox
			WHERE (status = 'PENDING' AND next_retry_at <= $1)
			   OR (status = 'SENDING' AND locked_until <= $1)
			ORDER BY next_retry_at ASC, id ASC
			LIMIT $2
			FOR UPDATE SKIP LOCKED
		)
		UPDATE sys_outbox o
		SET status = 'SENDING',
		    claim_token = o.claim_token + 1,
		    locked_until = $3
		FROM candidates c
		WHERE o.id = c.id
		RETURNING o.id,
		          o.subject,
		          o.event_type,
		          o.aggregate_type,
		          o.aggregate_id,
		          o.aggregate_version,
		          o.envelope_bytes,
		          o.claim_token,
		          o.retry_count,
		          o.locked_until`

	rows, err := tx.QueryContext(ctx, query, now, limit, lockedUntil)
	if err != nil {
		return nil, fmt.Errorf("outbox: claim batch: %w", err)
	}
	defer rows.Close()

	var claimed []ClaimedRecord
	for rows.Next() {
		var rec ClaimedRecord
		if err := rows.Scan(
			&rec.ID,
			&rec.Subject,
			&rec.EventType,
			&rec.AggregateType,
			&rec.AggregateID,
			&rec.AggregateVersion,
			&rec.EnvelopeBytes,
			&rec.ClaimToken,
			&rec.RetryCount,
			&rec.LockedUntil,
		); err != nil {
			return nil, fmt.Errorf("outbox: scan claimed record: %w", err)
		}
		claimed = append(claimed, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("outbox: iterate claimed records: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("outbox: commit claim tx: %w", err)
	}
	return claimed, nil
}

// RenewLease 按 claim_token CAS 延长在途记录租约。
func (q *PGQueue) RenewLease(ctx context.Context, id string, claimToken int64, lease time.Duration) (bool, error) {
	if q == nil || q.db == nil {
		return false, ErrNilSQLDB
	}
	if id == "" || claimToken <= 0 || lease <= 0 {
		return false, fmt.Errorf("%w: id, claim_token>0 and lease>0 required", ErrInvalidQueueArgument)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	newLockedUntil := q.now().UTC().Add(lease)
	res, err := q.db.ExecContext(ctx, `
		UPDATE sys_outbox
		SET locked_until = $1
		WHERE id = $2
		  AND status = 'SENDING'
		  AND claim_token = $3`,
		newLockedUntil,
		id,
		claimToken,
	)
	if err != nil {
		return false, fmt.Errorf("outbox: renew lease: %w", err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("outbox: renew lease rows affected: %w", err)
	}
	return affected == 1, nil
}

// MarkSent 按 claim_token CAS 将记录标记为已发送。
func (q *PGQueue) MarkSent(ctx context.Context, id string, claimToken int64, sentAt time.Time) (bool, error) {
	if q == nil || q.db == nil {
		return false, ErrNilSQLDB
	}
	if id == "" || claimToken <= 0 {
		return false, fmt.Errorf("%w: id and claim_token>0 required", ErrInvalidQueueArgument)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if sentAt.IsZero() {
		sentAt = q.now().UTC()
	} else {
		sentAt = sentAt.UTC()
	}

	res, err := q.db.ExecContext(ctx, `
		UPDATE sys_outbox
		SET status = 'SENT',
		    sent_at = $1,
		    locked_until = NULL,
		    last_error = ''
		WHERE id = $2
		  AND status = 'SENDING'
		  AND claim_token = $3`,
		sentAt,
		id,
		claimToken,
	)
	if err != nil {
		return false, fmt.Errorf("outbox: mark sent: %w", err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("outbox: mark sent rows affected: %w", err)
	}
	return affected == 1, nil
}

// MarkRetryOrDead 按 claim_token CAS 推进重试计数；超限转 DEAD，否则回退 PENDING 并安排下次重试时间。
func (q *PGQueue) MarkRetryOrDead(
	ctx context.Context,
	id string,
	claimToken int64,
	nextRetryAt time.Time,
	maxRetries int32,
	lastErr string,
) (Status, bool, error) {
	if q == nil || q.db == nil {
		return "", false, ErrNilSQLDB
	}
	if id == "" || claimToken <= 0 || maxRetries <= 0 {
		return "", false, fmt.Errorf("%w: id, claim_token>0 and maxRetries>0 required", ErrInvalidQueueArgument)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if nextRetryAt.IsZero() {
		nextRetryAt = q.now().UTC()
	} else {
		nextRetryAt = nextRetryAt.UTC()
	}
	if len(lastErr) > maxStoredLastErrorLen {
		lastErr = lastErr[:maxStoredLastErrorLen]
	}

	var nextStatus string
	err := q.db.QueryRowContext(ctx, `
		UPDATE sys_outbox
		SET retry_count = retry_count + 1,
		    status = CASE WHEN retry_count + 1 >= $1 THEN 'DEAD' ELSE 'PENDING' END,
		    next_retry_at = CASE WHEN retry_count + 1 >= $1 THEN next_retry_at ELSE $2 END,
		    locked_until = NULL,
		    last_error = $3
		WHERE id = $4
		  AND status = 'SENDING'
		  AND claim_token = $5
		RETURNING status`,
		maxRetries,
		nextRetryAt,
		lastErr,
		id,
		claimToken,
	).Scan(&nextStatus)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("outbox: mark retry or dead: %w", err)
	}
	return Status(nextStatus), true, nil
}

// PurgeSentBefore 仅清理早于 before 且状态为 SENT 的历史记录，绝不删除 PENDING/SENDING/DEAD。
func (q *PGQueue) PurgeSentBefore(ctx context.Context, before time.Time, limit int) (int64, error) {
	if q == nil || q.db == nil {
		return 0, ErrNilSQLDB
	}
	if before.IsZero() || limit <= 0 {
		return 0, fmt.Errorf("%w: before and limit>0 required", ErrInvalidQueueArgument)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	res, err := q.db.ExecContext(ctx, `
		WITH doomed AS (
			SELECT id
			FROM sys_outbox
			WHERE status = 'SENT'
			  AND sent_at < $1
			ORDER BY sent_at ASC
			LIMIT $2
		)
		DELETE FROM sys_outbox o
		USING doomed d
		WHERE o.id = d.id
		  AND o.status = 'SENT'`,
		before.UTC(),
		limit,
	)
	if err != nil {
		return 0, fmt.Errorf("outbox: purge sent records: %w", err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("outbox: purge rows affected: %w", err)
	}
	return affected, nil
}

// CountByStatus 按状态统计 sys_outbox 记录数，供观测指标（如 outbox_pending_count、outbox_dead_count）读取。
func (q *PGQueue) CountByStatus(ctx context.Context) (map[Status]int64, error) {
	if q == nil || q.db == nil {
		return nil, ErrNilSQLDB
	}
	if ctx == nil {
		ctx = context.Background()
	}

	rows, err := q.db.QueryContext(ctx, `SELECT status, COUNT(*) FROM sys_outbox GROUP BY status`)
	if err != nil {
		return nil, fmt.Errorf("outbox: count by status: %w", err)
	}
	defer rows.Close()

	counts := map[Status]int64{
		StatusPending: 0,
		StatusSending: 0,
		StatusSent:    0,
		StatusDead:    0,
	}
	for rows.Next() {
		var status string
		var count int64
		if err := rows.Scan(&status, &count); err != nil {
			return nil, fmt.Errorf("outbox: scan status count: %w", err)
		}
		counts[Status(status)] = count
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("outbox: iterate status counts: %w", err)
	}
	return counts, nil
}
