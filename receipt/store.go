package receipt

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/fireflycore/go-event-driven/event"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// AppendPendingInTx 在与业务效果、执行记录共享的同一活跃数据库事务中幂等写入待发回执。
// 唯一约束 (consumer_scope, event_id, result_revision) 防止重复创建同一修订的回执。
func AppendPendingInTx(txDB *gorm.DB, env *Envelope, targetSubject string, now time.Time) error {
	if txDB == nil {
		return errors.New("receipt: nil tx db")
	}
	raw, err := MarshalEnvelope(env)
	if err != nil {
		return err
	}
	if _, _, err := ParseSubject(targetSubject); err != nil {
		return err
	}
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}
	rec := &PendingRecord{
		ReceiptId:      env.ReceiptId,
		EventId:        env.EventId,
		EventType:      env.EventType,
		SubscriptionId: env.SubscriptionId,
		ResultRevision: env.ResultRevision,
		Outcome:        env.Outcome,
		ResultCode:     env.ResultCode,
		ResultSummary:  env.Summary,
		ResultRef:      env.ResultRef,
		SourceService:  env.SourceService,
		TargetSubject:  targetSubject,
		PayloadBytes:   raw,
		Status:         OutboxStatusPending,
		NextRetryAt:    now,
		CreatedAt:      now,
	}
	return txDB.Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "consumer_scope"}, {Name: "event_id"}, {Name: "result_revision"}},
		DoNothing: true,
	}).Create(rec).Error
}

// OutboxQueue 抽象消费方待发回执的领取与投递状态更新接口。
type OutboxQueue interface {
	ClaimPending(ctx context.Context, limit int, lease time.Duration, now time.Time) ([]PendingRecord, error)
	MarkSent(ctx context.Context, receiptId string, claimToken int64, sentAt time.Time) (bool, error)
	MarkRetry(ctx context.Context, receiptId string, claimToken int64, nextRetryAt time.Time, lastErr string) (bool, error)
}

// ReceiverStore 抽象发布方回执幂等归集接口。
type ReceiverStore interface {
	SaveReceived(ctx context.Context, env *Envelope, now time.Time) (updated bool, err error)
	ListByEventId(ctx context.Context, eventId string) ([]ReceivedRecord, error)
}

// PGOutboxQueue 是基于 PostgreSQL sys_event_receipt_outbox 的待发回执队列。
type PGOutboxQueue struct {
	// db 为待发回执队列使用的数据库连接池。
	db *sql.DB
}

func NewPGOutboxQueue(db *sql.DB) (*PGOutboxQueue, error) {
	if db == nil {
		return nil, errors.New("receipt: nil sql.DB")
	}
	return &PGOutboxQueue{db: db}, nil
}

func (q *PGOutboxQueue) ClaimPending(ctx context.Context, limit int, lease time.Duration, now time.Time) ([]PendingRecord, error) {
	if limit <= 0 {
		limit = 32
	}
	if lease <= 0 {
		lease = 30 * time.Second
	}
	now = now.UTC()
	lockedUntil := now.Add(lease)

	rows, err := q.db.QueryContext(ctx, `
		WITH candidate AS (
			SELECT receipt_id
			FROM sys_event_receipt_outbox
			WHERE (status = 'PENDING' AND next_retry_at <= $1)
			   OR (status = 'SENDING' AND locked_until <= $1)
			ORDER BY next_retry_at ASC, created_at ASC
			FOR UPDATE SKIP LOCKED
			LIMIT $2
		)
		UPDATE sys_event_receipt_outbox r
		SET status = 'SENDING',
		    claim_token = r.claim_token + 1,
		    locked_until = $3
		FROM candidate
		WHERE r.receipt_id = candidate.receipt_id
		RETURNING r.receipt_id, r.event_id, r.event_type, r.consumer_scope, r.result_revision,
		          r.outcome, r.result_code, r.result_summary, r.result_ref,
		          r.source_service, r.target_subject, r.payload_bytes,
		          r.status, r.claim_token, r.retry_count, r.next_retry_at, r.locked_until, r.last_error, r.created_at
	`, now, limit, lockedUntil)
	if err != nil {
		return nil, fmt.Errorf("receipt: claim pending: %w", err)
	}
	defer rows.Close()

	var out []PendingRecord
	for rows.Next() {
		var rec PendingRecord
		var expiry time.Time
		if err := rows.Scan(
			&rec.ReceiptId, &rec.EventId, &rec.EventType, &rec.SubscriptionId, &rec.ResultRevision,
			&rec.Outcome, &rec.ResultCode, &rec.ResultSummary, &rec.ResultRef,
			&rec.SourceService, &rec.TargetSubject, &rec.PayloadBytes,
			&rec.Status, &rec.ClaimToken, &rec.RetryCount, &rec.NextRetryAt, &expiry, &rec.LastError, &rec.CreatedAt,
		); err != nil {
			return nil, fmt.Errorf("receipt: scan pending: %w", err)
		}
		expiry = expiry.UTC()
		rec.LockedUntil = &expiry
		out = append(out, rec)
	}
	return out, rows.Err()
}

func (q *PGOutboxQueue) MarkSent(ctx context.Context, receiptId string, claimToken int64, sentAt time.Time) (bool, error) {
	res, err := q.db.ExecContext(ctx, `
		UPDATE sys_event_receipt_outbox
		SET status = 'SENT',
		    sent_at = $3,
		    locked_until = NULL,
		    last_error = ''
		WHERE receipt_id = $1
		  AND status = 'SENDING'
		  AND claim_token = $2
	`, receiptId, claimToken, sentAt.UTC())
	if err != nil {
		return false, fmt.Errorf("receipt: mark sent: %w", err)
	}
	n, err := res.RowsAffected()
	return n > 0, err
}

func (q *PGOutboxQueue) MarkRetry(ctx context.Context, receiptId string, claimToken int64, nextRetryAt time.Time, lastErr string) (bool, error) {
	res, err := q.db.ExecContext(ctx, `
		UPDATE sys_event_receipt_outbox
		SET status = 'PENDING',
		    retry_count = retry_count + 1,
		    next_retry_at = $3,
		    locked_until = NULL,
		    last_error = $4
		WHERE receipt_id = $1
		  AND status = 'SENDING'
		  AND claim_token = $2
	`, receiptId, claimToken, nextRetryAt.UTC(), lastErr)
	if err != nil {
		return false, fmt.Errorf("receipt: mark retry: %w", err)
	}
	n, err := res.RowsAffected()
	return n > 0, err
}

// PGReceiverStore 是基于 PostgreSQL sys_event_receipt_received 的幂等回执归集存储。
// 同一 (event_id, consumer_scope) 仅允许更高 result_revision 更新，迟到旧修订不会覆盖新结果。
type PGReceiverStore struct {
	// db 为已收回执归集表使用的数据库连接池。
	db *sql.DB
}

func NewPGReceiverStore(db *sql.DB) (*PGReceiverStore, error) {
	if db == nil {
		return nil, errors.New("receipt: nil sql.DB")
	}
	return &PGReceiverStore{db: db}, nil
}

func (s *PGReceiverStore) SaveReceived(ctx context.Context, env *Envelope, now time.Time) (bool, error) {
	if err := ValidateEnvelope(env); err != nil {
		return false, err
	}
	now = now.UTC()
	occurredAt := time.UnixMilli(env.OccurredAtMs).UTC()

	res, err := s.db.ExecContext(ctx, `
		INSERT INTO sys_event_receipt_received (
			receipt_id, event_id, event_type, consumer_scope, result_revision,
			outcome, result_code, result_summary, result_ref,
			executor_service, executor_instance, executor_region,
			occurred_at, received_at, updated_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $14)
		ON CONFLICT (event_id, consumer_scope) DO UPDATE
		SET receipt_id        = EXCLUDED.receipt_id,
		    event_type        = EXCLUDED.event_type,
		    result_revision   = EXCLUDED.result_revision,
		    outcome           = EXCLUDED.outcome,
		    result_code       = EXCLUDED.result_code,
		    result_summary    = EXCLUDED.result_summary,
		    result_ref        = EXCLUDED.result_ref,
		    executor_service  = EXCLUDED.executor_service,
		    executor_instance = EXCLUDED.executor_instance,
		    executor_region   = EXCLUDED.executor_region,
		    occurred_at       = EXCLUDED.occurred_at,
		    updated_at        = EXCLUDED.updated_at
		WHERE sys_event_receipt_received.result_revision < EXCLUDED.result_revision
	`,
		env.ReceiptId, env.EventId, env.EventType, env.SubscriptionId, env.ResultRevision,
		string(env.Outcome), env.ResultCode, env.Summary, env.ResultRef,
		env.ExecutorService, env.ExecutorInstance, env.ExecutorRegion,
		occurredAt, now,
	)
	if err != nil {
		return false, fmt.Errorf("receipt: save received: %w", err)
	}
	n, err := res.RowsAffected()
	return n > 0, err
}

const selectReceived = `
	SELECT receipt_id, event_id, event_type, consumer_scope, result_revision,
	       outcome, result_code, result_summary, result_ref,
	       executor_service, executor_instance, executor_region,
	       occurred_at, received_at, updated_at
	FROM sys_event_receipt_received
	WHERE event_id = $1`

func scanReceived(row interface{ Scan(...any) error }) (ReceivedRecord, error) {
	var rec ReceivedRecord
	if err := row.Scan(
		&rec.ReceiptId, &rec.EventId, &rec.EventType, &rec.SubscriptionId, &rec.ResultRevision,
		&rec.Outcome, &rec.ResultCode, &rec.ResultSummary, &rec.ResultRef,
		&rec.ExecutorService, &rec.ExecutorInstance, &rec.ExecutorRegion,
		&rec.OccurredAt, &rec.ReceivedAt, &rec.UpdatedAt,
	); err != nil {
		if err == sql.ErrNoRows {
			return ReceivedRecord{}, err
		}
		return ReceivedRecord{}, fmt.Errorf("receipt: scan received: %w", err)
	}
	return rec, nil
}

// GetBySubscription 按回执表复合主键读取最新修订，尚未归集时返回 sql.ErrNoRows。
func (s *PGReceiverStore) GetBySubscription(ctx context.Context, eventId, subscriptionId string) (ReceivedRecord, error) {
	if err := event.ValidateEventId(eventId); err != nil {
		return ReceivedRecord{}, err
	}
	row := s.db.QueryRowContext(ctx, selectReceived+` AND consumer_scope = $2`, eventId, subscriptionId)
	return scanReceived(row)
}

func (s *PGReceiverStore) ListByEventId(ctx context.Context, eventId string) ([]ReceivedRecord, error) {
	if err := event.ValidateEventId(eventId); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, selectReceived+` ORDER BY received_at ASC, consumer_scope ASC`, eventId)
	if err != nil {
		return nil, fmt.Errorf("receipt: list received for %s: %w", eventId, err)
	}
	defer rows.Close()

	var out []ReceivedRecord
	for rows.Next() {
		rec, err := scanReceived(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	return out, rows.Err()
}
