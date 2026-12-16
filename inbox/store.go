package inbox

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"gorm.io/gorm"
)

// ErrNilSQLDB 表示 Inbox 缺少数据库句柄。
var ErrNilSQLDB = errors.New("inbox: nil database")

// Store 复用应用的 GORM 句柄，查询消费执行、尝试记录和状态统计。
type Store struct {
	// db 供事务外读取已提交的执行结果。
	db *gorm.DB
}

// NewStore 绑定应用数据库，不开启新连接。
func NewStore(db *gorm.DB) (*Store, error) {
	if db == nil {
		return nil, ErrNilSQLDB
	}
	return &Store{db: db}, nil
}

// QueryExecutions 按逻辑订阅、状态与时间范围查询持久化执行记录。
func (s *Store) QueryExecutions(ctx context.Context, filter ExecutionFilter) ([]Record, error) {
	limit := filter.Limit
	if limit <= 0 {
		limit = 50
	}
	// 执行列表只展示事务执行结果，不读取预留的外部请求快照。
	query := s.db.WithContext(ctx).Model(&Record{}).Select(`
		consumer_scope, event_id, event_type, handler_mode, status,
		result_revision, result_code, result_summary, result_ref,
		claim_token, owner_instance, owner_region, locked_until, processed_at,
		last_error, created_at, updated_at`)
	if strings.TrimSpace(filter.SubscriptionId) != "" {
		query = query.Where("consumer_scope = ?", filter.SubscriptionId)
	}
	if len(filter.Statuses) > 0 {
		query = query.Where("status IN ?", filter.Statuses)
	}
	if filter.From != nil {
		query = query.Where("updated_at >= ?", filter.From.UTC())
	}
	if filter.To != nil {
		query = query.Where("updated_at < ?", filter.To.UTC())
	}
	var records []Record
	err := query.Order("updated_at DESC, consumer_scope, event_id").Limit(min(limit, 200)).Find(&records).Error
	if err != nil {
		return nil, fmt.Errorf("inbox: query executions: %w", err)
	}
	for i := range records {
		if t := records[i].LockedUntil; t != nil {
			*t = t.UTC()
		}
		if t := records[i].ProcessedAt; t != nil {
			*t = t.UTC()
		}
	}
	return records, nil
}

// ListAttempts 查询指定订阅与事件的全部尝试记录（按尝试序号升序）。
func (s *Store) ListAttempts(ctx context.Context, subscriptionId, eventId string) ([]AttemptRecord, error) {
	var attempts []AttemptRecord
	err := s.db.WithContext(ctx).Where("consumer_scope = ? AND event_id = ?", subscriptionId, eventId).
		Order("attempt_no").Find(&attempts).Error
	if err != nil {
		return nil, fmt.Errorf("inbox: list attempts: %w", err)
	}
	for i := range attempts {
		if t := attempts[i].FinishedAt; t != nil {
			*t = t.UTC()
		}
	}
	return attempts, nil
}

// CountByStatus 只统计指定状态，未指定时返回全部状态的计数。
func (s *Store) CountByStatus(ctx context.Context, statuses ...Status) (map[Status]int64, error) {
	query := s.db.WithContext(ctx).Model(&Record{})
	if len(statuses) > 0 {
		query = query.Where("status IN ?", statuses)
	} else {
		statuses = []Status{StatusProcessing, StatusSucceeded, StatusRejected, StatusUnknown, StatusUncertain,
			StatusRetryPending, StatusRetryableFailed, StatusQuarantined, StatusFailed}
	}
	var totals []struct {
		Status Status
		Total  int64
	}
	err := query.Select("status, count(*) AS total").Group("status").Scan(&totals).Error
	if err != nil {
		return nil, fmt.Errorf("inbox: count by status: %w", err)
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
