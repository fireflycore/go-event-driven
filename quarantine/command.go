package quarantine

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/fireflycore/go-event-driven/event"
)

// RedriveRequest 描述受控重驱命令输入（必须携带命令幂等键、预期 token、可信操作者与原因）。
type RedriveRequest struct {
	// TargetConsumerScope 显式指定已补齐 Handler 的目标职责；空值沿用原职责。
	TargetConsumerScope   string
	QuarantineID          string
	CommandIdempotencyKey string
	ExpectedClaimToken    int64
	ActorUserID           string
	Reason                string
}

// AuditResolveRequest 描述明确人工审计处置终结隔离记录的受控命令输入。
type AuditResolveRequest struct {
	QuarantineID          string
	CommandIdempotencyKey string
	ExpectedClaimToken    int64
	ActorUserID           string
	Reason                string
}

// RequestRedrive 执行受控重驱命令：
// 校验命令幂等键、可信操作者与原因，在同事务中将 QUARANTINED CAS 推进为 RETRYING 并持久化审计命令。
// 相同 command_idempotency_key 且参数一致时幂等返回原命令记录；参数冲突返回 ErrCommandConflict。
func (s *PGStore) RequestRedrive(ctx context.Context, req RedriveRequest) (CommandRecord, error) {
	return s.executeControlCommand(
		ctx,
		req.QuarantineID,
		req.CommandIdempotencyKey,
		CommandActionRedrive,
		req.ExpectedClaimToken,
		req.ActorUserID,
		req.Reason,
		req.TargetConsumerScope,
	)
}

// MarkResolvedByAudit 执行受控人工审计处置命令：
// 在同事务中将 QUARANTINED CAS 置为 RESOLVED 并写入不可变 MARK_RESOLVED 审计命令。
func (s *PGStore) MarkResolvedByAudit(ctx context.Context, req AuditResolveRequest) (CommandRecord, error) {
	return s.executeControlCommand(
		ctx,
		req.QuarantineID,
		req.CommandIdempotencyKey,
		CommandActionMarkResolved,
		req.ExpectedClaimToken,
		req.ActorUserID,
		req.Reason,
		"",
	)
}

func (s *PGStore) executeControlCommand(
	ctx context.Context,
	quarantineID string,
	idempotencyKey string,
	action CommandAction,
	expectedClaimToken int64,
	actorUserID string,
	reason string,
	targetConsumerScope string,
) (CommandRecord, error) {
	if s == nil || s.db == nil {
		return CommandRecord{}, ErrNilSQLDB
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if strings.TrimSpace(quarantineID) == "" ||
		strings.TrimSpace(idempotencyKey) == "" ||
		strings.TrimSpace(actorUserID) == "" ||
		strings.TrimSpace(reason) == "" ||
		expectedClaimToken < 0 {
		return CommandRecord{}, fmt.Errorf("%w: quarantine_id, command_idempotency_key, actor_user_id, reason and expected_claim_token>=0 are required", ErrInvalidInput)
	}

	now := s.now().UTC()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return CommandRecord{}, fmt.Errorf("quarantine: begin control command tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback()
	}()

	// 同名命令串行化，避免并发重试在首个命令提交前误报 CAS 冲突。
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, "event-quarantine-command:"+idempotencyKey); err != nil {
		return CommandRecord{}, fmt.Errorf("quarantine: lock command key: %w", err)
	}
	var intakeScope, reasonCode string
	if err := tx.QueryRowContext(ctx, `SELECT consumer_scope, reason_code FROM sys_event_quarantine WHERE id = $1 FOR UPDATE`, quarantineID).Scan(&intakeScope, &reasonCode); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return CommandRecord{}, ErrNotFound
		}
		return CommandRecord{}, fmt.Errorf("quarantine: lock command target: %w", err)
	}
	if targetConsumerScope == "" {
		targetConsumerScope = intakeScope
	}
	if strings.TrimSpace(targetConsumerScope) == "" || strings.ContainsAny(targetConsumerScope, " \t\r\n") {
		return CommandRecord{}, fmt.Errorf("%w: invalid target_consumer_scope", ErrInvalidInput)
	}
	// 仅尚未找到业务路由的接收隔离可映射到新职责；已确定职责的业务失败不能换 scope 绕过去重。
	if targetConsumerScope != intakeScope && reasonCode != "UNBOUND_EVENT" && reasonCode != "DECODE_ERROR" {
		return CommandRecord{}, fmt.Errorf("%w: cannot change an established consumer_scope", ErrInvalidInput)
	}

	// 1. 幂等键检查：先查是否已有同名命令。
	existing, found, err := findCommandByKeyTx(ctx, tx, idempotencyKey)
	if err != nil {
		return CommandRecord{}, err
	}
	if found {
		if existing.QuarantineID != quarantineID ||
			existing.Action != action ||
			existing.ActorUserID != actorUserID ||
			existing.Reason != reason ||
			existing.ExpectedClaimToken != expectedClaimToken ||
			existing.TargetConsumerScope != targetConsumerScope {
			return CommandRecord{}, fmt.Errorf("%w: key=%q already used for quarantine_id=%s action=%s",
				ErrCommandConflict, idempotencyKey, existing.QuarantineID, existing.Action)
		}
		if err := tx.Commit(); err != nil {
			return CommandRecord{}, fmt.Errorf("quarantine: commit idempotent command lookup: %w", err)
		}
		return existing, nil
	}

	// 2. 核验目标隔离记录存在并执行状态/token CAS。
	cmdID, err := event.NewEventID()
	if err != nil {
		return CommandRecord{}, err
	}

	var res sql.Result
	var execStatus CommandExecutionStatus
	var completedAt *time.Time
	if action == CommandActionRedrive {
		execStatus = CommandExecutionAccepted
		res, err = tx.ExecContext(ctx, `
			UPDATE sys_event_quarantine
			SET status = 'RETRYING',
			    target_consumer_scope = $5,
			    next_retry_at = $1,
			    locked_until = NULL,
			    last_command_id = $2,
			    updated_at = $1
			WHERE id = $3
			  AND status = 'QUARANTINED'
			  AND claim_token = $4`,
			now,
			cmdID,
			quarantineID,
			expectedClaimToken,
			targetConsumerScope,
		)
	} else {
		execStatus = CommandExecutionSucceeded
		t := now
		completedAt = &t
		res, err = tx.ExecContext(ctx, `
			UPDATE sys_event_quarantine
			SET status = 'RESOLVED',
			    resolved_at = $1,
			    next_retry_at = NULL,
			    locked_until = NULL,
			    last_command_id = $2,
			    updated_at = $1
			WHERE id = $3
			  AND status = 'QUARANTINED'
			  AND claim_token = $4`,
			now,
			cmdID,
			quarantineID,
			expectedClaimToken,
		)
	}
	if err != nil {
		return CommandRecord{}, fmt.Errorf("quarantine: apply control command CAS: %w", err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return CommandRecord{}, fmt.Errorf("quarantine: control command rows affected: %w", err)
	}
	if affected == 0 {
		var exists bool
		_ = tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM sys_event_quarantine WHERE id = $1)`, quarantineID).Scan(&exists)
		if !exists {
			return CommandRecord{}, ErrNotFound
		}
		return CommandRecord{}, fmt.Errorf("%w: quarantine_id=%s expected status=QUARANTINED claim_token=%d",
			ErrCommandCASConflict, quarantineID, expectedClaimToken)
	}

	// 3. 同事务写入不可变审计命令记录。
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO sys_event_quarantine_command (
			id,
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
		) VALUES ($1,$2,$3,$4,'QUARANTINED',$5,$6,$7,$8,'',$9,$10,$11)`,
		cmdID,
		quarantineID,
		idempotencyKey,
		string(action),
		expectedClaimToken,
		actorUserID,
		reason,
		string(execStatus),
		now,
		completedAt,
		targetConsumerScope,
	); err != nil {
		return CommandRecord{}, fmt.Errorf("quarantine: insert command audit: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return CommandRecord{}, fmt.Errorf("quarantine: commit control command: %w", err)
	}

	return CommandRecord{
		ID:                    cmdID,
		QuarantineID:          quarantineID,
		CommandIdempotencyKey: idempotencyKey,
		TargetConsumerScope:   targetConsumerScope,
		Action:                action,
		ExpectedStatus:        StatusQuarantined,
		ExpectedClaimToken:    expectedClaimToken,
		ActorUserID:           actorUserID,
		Reason:                reason,
		ExecutionStatus:       execStatus,
		CreatedAt:             now,
		CompletedAt:           completedAt,
	}, nil
}

func findCommandByKeyTx(ctx context.Context, tx *sql.Tx, key string) (CommandRecord, bool, error) {
	var rec CommandRecord
	var action, expStatus, execStatus string
	var completedAt sql.NullTime
	err := tx.QueryRowContext(ctx, `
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
		WHERE command_idempotency_key = $1`,
		key,
	).Scan(
		&rec.ID,
		&rec.QuarantineID,
		&rec.CommandIdempotencyKey,
		&action,
		&expStatus,
		&rec.ExpectedClaimToken,
		&rec.ActorUserID,
		&rec.Reason,
		&execStatus,
		&rec.ExecutionDetail,
		&rec.CreatedAt,
		&completedAt,
		&rec.TargetConsumerScope,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return CommandRecord{}, false, nil
	}
	if err != nil {
		return CommandRecord{}, false, fmt.Errorf("quarantine: query command by key: %w", err)
	}
	rec.Action = CommandAction(action)
	rec.ExpectedStatus = Status(expStatus)
	rec.ExecutionStatus = CommandExecutionStatus(execStatus)
	if completedAt.Valid {
		t := completedAt.Time
		rec.CompletedAt = &t
	}
	return rec, true, nil
}
