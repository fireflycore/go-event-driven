package inbox

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// ErrNilSQLDB 表示调用只读统计接口时传入了空的 *sql.DB。
var ErrNilSQLDB = errors.New("inbox: nil sql.DB")

// CountByStatus 按状态统计 sys_inbox 记录数，供可观测性指标（如 inbox_unknown_count）只读采集。
func CountByStatus(ctx context.Context, db *sql.DB) (map[Status]int64, error) {
	if db == nil {
		return nil, ErrNilSQLDB
	}
	if ctx == nil {
		ctx = context.Background()
	}

	rows, err := db.QueryContext(ctx, `SELECT status, COUNT(*) FROM sys_inbox GROUP BY status`)
	if err != nil {
		return nil, fmt.Errorf("inbox: count by status: %w", err)
	}
	defer rows.Close()

	counts := map[Status]int64{
		StatusProcessing:      0,
		StatusSucceeded:       0,
		StatusRejected:        0,
		StatusUnknown:         0,
		StatusUncertain:       0,
		StatusRetryPending:    0,
		StatusRetryableFailed: 0,
		StatusQuarantined:     0,
		StatusFailed:          0,
	}
	for rows.Next() {
		var status string
		var count int64
		if err := rows.Scan(&status, &count); err != nil {
			return nil, fmt.Errorf("inbox: scan status count: %w", err)
		}
		counts[Status(status)] = count
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("inbox: iterate status counts: %w", err)
	}
	return counts, nil
}
