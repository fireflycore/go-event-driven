package quarantine

import (
	"context"
	"errors"
	"fmt"

	"gorm.io/gorm"
)

// ListFilter 描述最小隔离记录查询条件。
type ListFilter struct {
	// ConsumerScope 按原始消费职责精确匹配，留空查询所有职责。
	ConsumerScope string
	// Status 限定隔离状态，留空查询全部状态。
	Status Status
	// Limit 默认返回 50 条，最多 500 条。
	Limit int
	// Offset 是按创建时间和主键升序排列后跳过的行数。
	Offset int
}

// GetById 按隔离记录 Id 查询详情。
func (s *Store) GetById(ctx context.Context, id string) (Record, error) {
	var rec Record
	err := s.db.WithContext(ctx).Where("id = ?", id).Take(&rec).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return Record{}, ErrNotFound
	}
	if err != nil {
		return Record{}, fmt.Errorf("quarantine: get by id: %w", err)
	}
	return rec, nil
}

// List 按消费职责与状态分页查询隔离记录。
func (s *Store) List(ctx context.Context, filter ListFilter) ([]Record, error) {
	limit := filter.Limit
	if limit <= 0 {
		limit = 50
	}
	query := s.db.WithContext(ctx)
	if filter.ConsumerScope != "" {
		query = query.Where("consumer_scope = ?", filter.ConsumerScope)
	}
	if filter.Status != "" {
		query = query.Where("status = ?", filter.Status)
	}
	var records []Record
	err := query.Order("created_at, id").Limit(min(limit, 500)).Offset(max(filter.Offset, 0)).Find(&records).Error
	if err != nil {
		return nil, fmt.Errorf("quarantine: list records: %w", err)
	}
	return records, nil
}

// ListCommands 查询指定隔离记录的受控恢复命令审计流水。
func (s *Store) ListCommands(ctx context.Context, quarantineId string) ([]CommandRecord, error) {
	var records []CommandRecord
	err := s.db.WithContext(ctx).Where("quarantine_id = ?", quarantineId).
		Order("created_at DESC, id DESC").Find(&records).Error
	if err != nil {
		return nil, fmt.Errorf("quarantine: list commands: %w", err)
	}
	return records, nil
}

// CountOpen 统计未解决的已隔离记录数。
func (s *Store) CountOpen(ctx context.Context) (int64, error) {
	var count int64
	err := s.db.WithContext(ctx).Model(&Record{}).Where("status IN ('QUARANTINED','RETRYING')").Count(&count).Error
	return count, err
}
