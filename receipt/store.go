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
		now = time.Now()
	}
	now = now.UTC()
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

// RelayQueue 抽象消费方待发回执的领取与投递状态更新接口。
type RelayQueue interface {
	// ClaimBatch 领取本轮需要投递的回执及其租约信息。
	ClaimBatch(ctx context.Context, limit int, lease time.Duration, now time.Time) ([]PendingRecord, error)
	// MarkSent 在收到持久化确认后按领取令牌写回成功。
	MarkSent(ctx context.Context, receiptId string, claimToken int64, sentAt time.Time) (bool, error)
	// MarkRetry 在投递失败后释放租约并安排下次领取时间。
	MarkRetry(ctx context.Context, receiptId string, claimToken int64, nextRetryAt time.Time, lastErr string) (bool, error)
}

// Writer 抽象发布方回执幂等归集接口。
type Writer interface {
	// SaveReceived 仅在首次写入或更新为更高修订时返回 true。
	SaveReceived(ctx context.Context, env *Envelope, now time.Time) (updated bool, err error)
}

// OutboxQueue 从 sys_event_receipt_outbox 领取并更新待发回执。
type OutboxQueue struct {
	// db 是应用注入的数据库句柄，用于领取和更新待发回执。
	db *gorm.DB
}

// NewOutboxQueue 复用消费方的数据库连接池，领取已提交的待发回执。
func NewOutboxQueue(db *gorm.DB) (*OutboxQueue, error) {
	if db == nil {
		return nil, errors.New("receipt: nil gorm.DB")
	}
	return &OutboxQueue{db: db}, nil
}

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

// RenewLease 只延长当前令牌仍持有的有效租约。
func (q *OutboxQueue) RenewLease(ctx context.Context, id string, token int64, now, until time.Time) (bool, error) {
	res := q.db.WithContext(ctx).Exec(`
		UPDATE sys_event_receipt_outbox SET locked_until = ?
		WHERE receipt_id = ? AND status = 'SENDING' AND claim_token = ? AND locked_until > ?`,
		until.UTC(), id, token, now.UTC())
	return res.RowsAffected == 1, res.Error
}

// MarkSent 在收到发布确认后记录发送时间，令牌已失效时返回 false。
func (q *OutboxQueue) MarkSent(ctx context.Context, receiptId string, claimToken int64, sentAt time.Time) (bool, error) {
	res := q.db.WithContext(ctx).Exec(`
		UPDATE sys_event_receipt_outbox
		SET status = 'SENT', sent_at = ?, locked_until = NULL, last_error = ''
		WHERE receipt_id = ? AND status = 'SENDING' AND claim_token = ?`, sentAt.UTC(), receiptId, claimToken)
	return res.RowsAffected == 1, res.Error
}

// MarkRetry 在投递失败后累计次数并释放租约，令牌已失效时返回 false。
func (q *OutboxQueue) MarkRetry(ctx context.Context, receiptId string, claimToken int64, nextRetryAt time.Time, lastErr string) (bool, error) {
	res := q.db.WithContext(ctx).Exec(`
		UPDATE sys_event_receipt_outbox
		SET status = 'PENDING', retry_count = retry_count + 1, next_retry_at = ?, locked_until = NULL, last_error = ?
		WHERE receipt_id = ? AND status = 'SENDING' AND claim_token = ?`, nextRetryAt.UTC(), lastErr, receiptId, claimToken)
	return res.RowsAffected == 1, res.Error
}

// ReceiverStore 将各订阅的最新回执归集到 sys_event_receipt_received。
// 同一 (event_id, consumer_scope) 仅允许更高 result_revision 更新，迟到旧修订不会覆盖新结果。
type ReceiverStore struct {
	// db 是发布方注入的数据库句柄，归集和查询共享同一存储。
	db *gorm.DB
}

// NewReceiverStore 复用发布方的数据库连接池，按事件和订阅归集回执。
func NewReceiverStore(db *gorm.DB) (*ReceiverStore, error) {
	if db == nil {
		return nil, errors.New("receipt: nil gorm.DB")
	}
	return &ReceiverStore{db: db}, nil
}

// SaveReceived 保存首次回执或更高修订，重复和过期修订返回 (false, nil)。
func (s *ReceiverStore) SaveReceived(ctx context.Context, env *Envelope, now time.Time) (bool, error) {
	if err := ValidateEnvelope(env); err != nil {
		return false, err
	}
	now = now.UTC()
	record := ReceivedRecord{
		ReceiptId:        env.ReceiptId,
		EventId:          env.EventId,
		EventType:        env.EventType,
		SubscriptionId:   env.SubscriptionId,
		ResultRevision:   env.ResultRevision,
		Outcome:          env.Outcome,
		ResultCode:       env.ResultCode,
		ResultSummary:    env.Summary,
		ResultRef:        env.ResultRef,
		ExecutorService:  env.ExecutorService,
		ExecutorInstance: env.ExecutorInstance,
		ExecutorRegion:   env.ExecutorRegion,
		OccurredAt:       time.UnixMilli(env.OccurredAtMs).UTC(),
		ReceivedAt:       now,
		UpdatedAt:        now,
	}
	// received_at 保留首次归集时间。旧修订不更新，也不触发观察回调。
	res := s.db.WithContext(ctx).Clauses(clause.OnConflict{
		Columns: []clause.Column{{Name: "event_id"}, {Name: "consumer_scope"}},
		DoUpdates: clause.AssignmentColumns([]string{
			"receipt_id", "event_type", "result_revision", "outcome", "result_code", "result_summary", "result_ref",
			"executor_service", "executor_instance", "executor_region", "occurred_at", "updated_at",
		}),
		Where: clause.Where{Exprs: []clause.Expression{
			gorm.Expr("sys_event_receipt_received.result_revision < EXCLUDED.result_revision"),
		}},
	}).Create(&record)
	if res.Error != nil {
		return false, fmt.Errorf("receipt: save received: %w", res.Error)
	}
	return res.RowsAffected == 1, nil
}

// GetBySubscription 按回执表复合主键读取最新修订，尚未归集时返回 sql.ErrNoRows。
func (s *ReceiverStore) GetBySubscription(ctx context.Context, eventId, subscriptionId string) (ReceivedRecord, error) {
	if err := event.ValidateEventId(eventId); err != nil {
		return ReceivedRecord{}, err
	}
	var rec ReceivedRecord
	// 等待期间尚无回执是正常状态，避免每次轮询都产生 GORM 的记录不存在日志。
	res := s.db.WithContext(ctx).Where("event_id = ? AND consumer_scope = ?", eventId, subscriptionId).Limit(1).Find(&rec)
	if res.Error != nil {
		return ReceivedRecord{}, res.Error
	}
	if res.RowsAffected == 0 {
		return ReceivedRecord{}, sql.ErrNoRows
	}
	return rec, nil
}

// ListByEventId 按首次接收时间列出该事件每个订阅的最新回执。
func (s *ReceiverStore) ListByEventId(ctx context.Context, eventId string) ([]ReceivedRecord, error) {
	if err := event.ValidateEventId(eventId); err != nil {
		return nil, err
	}
	var out []ReceivedRecord
	err := s.db.WithContext(ctx).Where("event_id = ?", eventId).Order("received_at, consumer_scope").Find(&out).Error
	if err != nil {
		return nil, fmt.Errorf("receipt: list received for %s: %w", eventId, err)
	}
	return out, nil
}
