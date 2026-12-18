package inbox

import (
	"context"
	"fmt"
)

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
