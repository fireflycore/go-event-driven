package quarantine

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
)

// ListFilter 描述最小隔离记录查询条件。
type ListFilter struct {
	ConsumerScope string
	Status        Status
	Limit         int
	Offset        int
}

// GetById 按隔离记录 Id 查询详情。
func (s *PGStore) GetById(ctx context.Context, id string) (Record, error) {
	if s == nil || s.db == nil {
		return Record{}, ErrNilSQLDB
	}
	if ctx == nil {
		ctx = context.Background()
	}
	row := s.db.QueryRowContext(ctx, selectQuarantineColumns+` WHERE id = $1`, id)
	rec, err := scanQuarantineRecord(row)
	if errors.Is(err, sql.ErrNoRows) {
		return Record{}, ErrNotFound
	}
	if err != nil {
		return Record{}, fmt.Errorf("quarantine: get by id: %w", err)
	}
	return rec, nil
}

// List 按消费职责与状态分页查询隔离记录（最小治理查询端口）。
func (s *PGStore) List(ctx context.Context, filter ListFilter) ([]Record, error) {
	if s == nil || s.db == nil {
		return nil, ErrNilSQLDB
	}
	if ctx == nil {
		ctx = context.Background()
	}
	limit := filter.Limit
	if limit <= 0 {
		limit = 50
	}
	if limit > 500 {
		limit = 500
	}
	offset := filter.Offset
	if offset < 0 {
		offset = 0
	}

	var conds []string
	var args []any
	argIdx := 1
	if filter.ConsumerScope != "" {
		conds = append(conds, fmt.Sprintf("consumer_scope = $%d", argIdx))
		args = append(args, filter.ConsumerScope)
		argIdx++
	}
	if filter.Status != "" {
		conds = append(conds, fmt.Sprintf("status = $%d", argIdx))
		args = append(args, string(filter.Status))
		argIdx++
	}

	query := selectQuarantineColumns
	if len(conds) > 0 {
		query += " WHERE " + strings.Join(conds, " AND ")
	}
	query += fmt.Sprintf(" ORDER BY created_at ASC, id ASC LIMIT $%d OFFSET $%d", argIdx, argIdx+1)
	args = append(args, limit, offset)

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("quarantine: list records: %w", err)
	}
	defer rows.Close()

	var out []Record
	for rows.Next() {
		rec, err := scanQuarantineRecord(rows)
		if err != nil {
			return nil, fmt.Errorf("quarantine: scan list record: %w", err)
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("quarantine: iterate list records: %w", err)
	}
	return out, nil
}

// ListCommands 查询指定隔离记录的不可变受控恢复命令审计流水。
func (s *PGStore) ListCommands(ctx context.Context, quarantineId string) ([]CommandRecord, error) {
	if s == nil || s.db == nil {
		return nil, ErrNilSQLDB
	}
	if ctx == nil {
		ctx = context.Background()
	}

	rows, err := s.db.QueryContext(ctx, `
		SELECT id,
		       quarantine_id,
		       command_idempotency_key,
		       action,
		       expected_status,
		       expected_claim_token,
		       actor_user_id,
		       reason,
		       execution_status,
		       execution_detail,
		       created_at,
		       completed_at,
		       target_consumer_scope
		FROM sys_event_quarantine_command
		WHERE quarantine_id = $1
		ORDER BY created_at DESC, id DESC`,
		quarantineId,
	)
	if err != nil {
		return nil, fmt.Errorf("quarantine: list commands: %w", err)
	}
	defer rows.Close()

	var out []CommandRecord
	for rows.Next() {
		var rec CommandRecord
		var action, expStatus, execStatus string
		var completedAt sql.NullTime
		if err := rows.Scan(
			&rec.Id,
			&rec.QuarantineId,
			&rec.CommandIdempotencyKey,
			&action,
			&expStatus,
			&rec.ExpectedClaimToken,
			&rec.ActorUserId,
			&rec.Reason,
			&execStatus,
			&rec.ExecutionDetail,
			&rec.CreatedAt,
			&completedAt,
			&rec.TargetConsumerScope,
		); err != nil {
			return nil, fmt.Errorf("quarantine: scan command record: %w", err)
		}
		rec.Action = CommandAction(action)
		rec.ExpectedStatus = Status(expStatus)
		rec.ExecutionStatus = CommandExecutionStatus(execStatus)
		if completedAt.Valid {
			t := completedAt.Time
			rec.CompletedAt = &t
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("quarantine: iterate commands: %w", err)
	}
	return out, nil
}

// CountOpen 统计未解决的已隔离记录数（QUARANTINED + RETRYING），对应指标 quarantine_open_count。
func (s *PGStore) CountOpen(ctx context.Context) (int64, error) {
	if s == nil || s.db == nil {
		return 0, ErrNilSQLDB
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var count int64
	if err := s.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM sys_event_quarantine WHERE status IN ('QUARANTINED', 'RETRYING')`,
	).Scan(&count); err != nil {
		return 0, fmt.Errorf("quarantine: count open records: %w", err)
	}
	return count, nil
}
