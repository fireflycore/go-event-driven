package outbox

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/gormx/tx"
	"gorm.io/gorm"
)

const maxStoredLastErrorLen = 2048

// ErrInvalidQueueArgument 表示批次大小、租约或领取令牌无效。
var ErrInvalidQueueArgument = errors.New("outbox: invalid relay queue argument")

// ClaimedRecord 表示由 Relay 在短事务中成功抢占的不可变待发布记录快照。
// ClaimToken 为本次抢占的 Fencing Token，后续续租、标 SENT 或退避重试必须携带该值做 CAS。
type ClaimedRecord struct {
	// Id 是原事件标识，发布和重试使用同一去重键。
	Id string
	// Subject 是事件创建时确定的投递主题。
	Subject string
	// EventType 是注册的逻辑事件类型。
	EventType string
	// AggregateType 是事件所属的业务聚合类型。
	AggregateType string
	// AggregateId 标识产生事件的聚合实例。
	AggregateId string
	// AggregateVersion 是发布事务写入的聚合版本。
	AggregateVersion int64
	// EnvelopeBytes 为已序列化的完整信封，重试时直接复用。
	EnvelopeBytes []byte
	// ClaimToken 在领取时递增，后续续租和写回须匹配本次令牌。
	ClaimToken int64
	// RetryCount 是本次领取前已登记的投递失败次数。
	RetryCount int32
	// LockedUntil 是本次领取的租约截止时间。
	LockedUntil time.Time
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

// QueueOption 配置 Queue 的可选参数。
type QueueOption func(*Queue)

// WithQueueClock 注入自定义时钟，便于确定性测试租约到期与清理时间边界。
func WithQueueClock(now func() time.Time) QueueOption {
	return func(q *Queue) {
		if now != nil {
			q.now = now
		}
	}
}

// Queue 负责 sys_outbox 中的事件领取、投递确认和历史记录清理。
type Queue struct {
	// db 用于事务外的投递状态更新、查询和清理。
	db *gorm.DB
	// manager 用于开启独立的领取事务，发布前释放行锁。
	manager tx.SavePointManage
	// now 为租约和退避时间提供时钟。
	now func() time.Time
}

var _ RelayQueue = (*Queue)(nil)

// NewQueue 使用应用注入的事务管理器领取事件，在事务外更新投递状态。
func NewQueue(manager tx.SavePointManage, opts ...QueueOption) (*Queue, error) {
	if manager == nil {
		return nil, tx.ErrNilDB
	}
	db, err := manager.DB(context.Background())
	if err != nil {
		return nil, err
	}
	q := &Queue{db: db, manager: manager, now: time.Now}
	for _, opt := range opts {
		if opt != nil {
			opt(q)
		}
	}
	return q, nil
}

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

// RenewLease 按 claim_token CAS 延长在途记录租约。
func (q *Queue) RenewLease(ctx context.Context, id string, claimToken int64, lease time.Duration) (bool, error) {
	if id == "" || claimToken <= 0 || lease <= 0 {
		return false, fmt.Errorf("%w: id, claim_token>0 and lease>0 required", ErrInvalidQueueArgument)
	}

	newLockedUntil := q.now().UTC().Add(lease)
	res := q.db.WithContext(ctx).Exec(`
		UPDATE sys_outbox SET locked_until = ?
		WHERE id = ? AND status = 'SENDING' AND claim_token = ?`,
		newLockedUntil, id, claimToken)
	if res.Error != nil {
		return false, fmt.Errorf("outbox: renew lease: %w", res.Error)
	}
	return res.RowsAffected == 1, nil
}

// MarkSent 按 claim_token CAS 将记录标记为已发送。
func (q *Queue) MarkSent(ctx context.Context, id string, claimToken int64, sentAt time.Time) (bool, error) {
	if id == "" || claimToken <= 0 {
		return false, fmt.Errorf("%w: id and claim_token>0 required", ErrInvalidQueueArgument)
	}
	if sentAt.IsZero() {
		sentAt = q.now()
	}
	sentAt = sentAt.UTC()

	res := q.db.WithContext(ctx).Exec(`
		UPDATE sys_outbox
		SET status = 'SENT', sent_at = ?, locked_until = NULL, last_error = ''
		WHERE id = ? AND status = 'SENDING' AND claim_token = ?`,
		sentAt, id, claimToken)
	if res.Error != nil {
		return false, fmt.Errorf("outbox: mark sent: %w", res.Error)
	}
	return res.RowsAffected == 1, nil
}

// MarkRetryOrDead 按 claim_token CAS 推进重试计数；超限转 DEAD，否则回退 PENDING 并安排下次重试时间。
func (q *Queue) MarkRetryOrDead(
	ctx context.Context,
	id string,
	claimToken int64,
	nextRetryAt time.Time,
	maxRetries int32,
	lastErr string,
) (Status, bool, error) {
	if id == "" || claimToken <= 0 || maxRetries <= 0 {
		return "", false, fmt.Errorf("%w: id, claim_token>0 and maxRetries>0 required", ErrInvalidQueueArgument)
	}
	if nextRetryAt.IsZero() {
		nextRetryAt = q.now()
	}
	nextRetryAt = nextRetryAt.UTC()
	if len(lastErr) > maxStoredLastErrorLen {
		lastErr = lastErr[:maxStoredLastErrorLen]
	}

	var nextStatus Status
	err := q.db.WithContext(ctx).Raw(`
		UPDATE sys_outbox
		SET retry_count = retry_count + 1,
		    status = CASE WHEN retry_count + 1 >= ? THEN 'DEAD' ELSE 'PENDING' END,
		    next_retry_at = CASE WHEN retry_count + 1 >= ? THEN next_retry_at ELSE ? END,
		    locked_until = NULL,
		    last_error = ?
		WHERE id = ? AND status = 'SENDING' AND claim_token = ?
		RETURNING status`,
		maxRetries, maxRetries, nextRetryAt, lastErr, id, claimToken,
	).Row().Scan(&nextStatus)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("outbox: mark retry or dead: %w", err)
	}
	return nextStatus, true, nil
}

// PurgeSentBefore 仅清理早于 before 且状态为 SENT 的历史记录，绝不删除 PENDING/SENDING/DEAD。
func (q *Queue) PurgeSentBefore(ctx context.Context, before time.Time, limit int) (int64, error) {
	if before.IsZero() || limit <= 0 {
		return 0, fmt.Errorf("%w: before and limit>0 required", ErrInvalidQueueArgument)
	}

	res := q.db.WithContext(ctx).Exec(`
		WITH doomed AS (
			SELECT id
			FROM sys_outbox
			WHERE status = 'SENT'
			  AND sent_at < ?
			ORDER BY sent_at ASC
			LIMIT ?
		)
		DELETE FROM sys_outbox o
		USING doomed d
		WHERE o.id = d.id
		  AND o.status = 'SENT'`,
		before.UTC(),
		limit,
	)
	if res.Error != nil {
		return 0, fmt.Errorf("outbox: purge sent records: %w", res.Error)
	}
	return res.RowsAffected, nil
}

// GetByEventId 按稳定 event_id 查询持久化发布记录（包含已送达 Broker 的不可变发布事实）。
func (q *Queue) GetByEventId(ctx context.Context, eventId string) (Record, error) {
	if err := event.ValidateEventId(eventId); err != nil {
		return Record{}, err
	}
	var rec Record
	err := q.db.WithContext(ctx).Where("id = ?", eventId).Take(&rec).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return Record{}, ErrNotFound
	}
	if err != nil {
		return Record{}, fmt.Errorf("outbox: query event %s: %w", eventId, err)
	}
	if t := rec.LockedUntil; t != nil {
		*t = t.UTC()
	}
	if t := rec.SentAt; t != nil {
		*t = t.UTC()
	}
	return rec, nil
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
