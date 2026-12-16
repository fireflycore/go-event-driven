package quarantine

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/fireflycore/go-event-driven/event"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// RedriveRequest 请求按原始事件重新执行一次已隔离的消息。
type RedriveRequest struct {
	// TargetConsumerScope 显式指定已补齐 Handler 的目标职责；空值沿用原职责。
	TargetConsumerScope string
	// QuarantineId 是需要处置的隔离记录主键。
	QuarantineId string
	// CommandIdempotencyKey 标识一次处置请求，重试时沿用相同的键与参数。
	CommandIdempotencyKey string
	// ExpectedClaimToken 是操作前读取的领取令牌，防止覆盖其他实例的新进度。
	ExpectedClaimToken int64
	// ActorUserId 是发起处置的已认证操作者。
	ActorUserId string
	// Reason 记录做出本次处置决定的原因，供后续审计。
	Reason string
}

// AuditResolveRequest 请求在人工核实后直接结束隔离，不再执行业务。
type AuditResolveRequest struct {
	// QuarantineId 是需要处置的隔离记录主键。
	QuarantineId string
	// CommandIdempotencyKey 标识一次处置请求，重试时沿用相同的键与参数。
	CommandIdempotencyKey string
	// ExpectedClaimToken 是操作前读取的领取令牌，防止覆盖其他实例的新进度。
	ExpectedClaimToken int64
	// ActorUserId 是发起处置的已认证操作者。
	ActorUserId string
	// Reason 记录做出本次处置决定的原因，供后续审计。
	Reason string
}

// RequestRedrive 在同一事务内将记录从 QUARANTINED 改为 RETRYING 并写入重驱命令。
// 重复请求返回原命令，幂等键对应的参数不一致时返回 ErrCommandConflict。
func (s *Store) RequestRedrive(ctx context.Context, req RedriveRequest) (CommandRecord, error) {
	return s.executeControlCommand(ctx, CommandRecord{
		Action:                CommandActionRedrive,
		QuarantineId:          req.QuarantineId,
		CommandIdempotencyKey: req.CommandIdempotencyKey,
		ExpectedClaimToken:    req.ExpectedClaimToken,
		ActorUserId:           req.ActorUserId,
		Reason:                req.Reason,
		TargetConsumerScope:   req.TargetConsumerScope,
	})
}

// MarkResolvedByAudit 在同一事务中标记已解决并写入处置命令。
func (s *Store) MarkResolvedByAudit(ctx context.Context, req AuditResolveRequest) (CommandRecord, error) {
	return s.executeControlCommand(ctx, CommandRecord{
		Action:                CommandActionMarkResolved,
		QuarantineId:          req.QuarantineId,
		CommandIdempotencyKey: req.CommandIdempotencyKey,
		ExpectedClaimToken:    req.ExpectedClaimToken,
		ActorUserId:           req.ActorUserId,
		Reason:                req.Reason,
	})
}

func (s *Store) executeControlCommand(ctx context.Context, cmd CommandRecord) (CommandRecord, error) {
	if strings.TrimSpace(cmd.QuarantineId) == "" || strings.TrimSpace(cmd.CommandIdempotencyKey) == "" ||
		strings.TrimSpace(cmd.ActorUserId) == "" || strings.TrimSpace(cmd.Reason) == "" || cmd.ExpectedClaimToken < 0 {
		return CommandRecord{}, fmt.Errorf("%w: quarantine_id, command_idempotency_key, actor_user_id, reason and expected_claim_token>=0 are required", ErrInvalidInput)
	}
	err := s.manager.InRootTx(ctx, func(txCtx context.Context) error {
		db, err := s.manager.TxDB(txCtx)
		if err != nil {
			return err
		}

		// 同一幂等键可能指向不同隔离记录，先串行化命令，再锁定目标。
		if err := db.Exec("SELECT pg_advisory_xact_lock(hashtextextended(?, 0))", "event-quarantine-command:"+cmd.CommandIdempotencyKey).Error; err != nil {
			return fmt.Errorf("quarantine: lock command key: %w", err)
		}
		var target Record
		err = db.Select("consumer_scope", "reason_code").Clauses(clause.Locking{Strength: "UPDATE"}).
			Where("id = ?", cmd.QuarantineId).Take(&target).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("quarantine: lock command target: %w", err)
		}
		if cmd.TargetConsumerScope == "" {
			cmd.TargetConsumerScope = target.ConsumerScope
		}
		if strings.ContainsAny(cmd.TargetConsumerScope, " \t\r\n") {
			return fmt.Errorf("%w: invalid target_consumer_scope", ErrInvalidInput)
		}
		if cmd.TargetConsumerScope != target.ConsumerScope && target.ReasonCode != "UNBOUND_EVENT" && target.ReasonCode != "DECODE_ERROR" {
			return fmt.Errorf("%w: cannot change an established consumer_scope", ErrInvalidInput)
		}
		var prior CommandRecord
		existing := db.Where("command_idempotency_key = ?", cmd.CommandIdempotencyKey).Limit(1).Find(&prior)
		if existing.Error != nil {
			return existing.Error
		}
		if existing.RowsAffected > 0 {
			if prior.QuarantineId != cmd.QuarantineId || prior.Action != cmd.Action ||
				prior.ActorUserId != cmd.ActorUserId || prior.Reason != cmd.Reason ||
				prior.ExpectedClaimToken != cmd.ExpectedClaimToken || prior.TargetConsumerScope != cmd.TargetConsumerScope {
				return fmt.Errorf("%w: key=%q", ErrCommandConflict, cmd.CommandIdempotencyKey)
			}
			cmd = prior
			return nil
		}

		cmd.Id, err = event.NewEventId()
		if err != nil {
			return err
		}
		now := s.now().UTC()
		cmd.CreatedAt = now
		cmd.ExpectedStatus = StatusQuarantined
		changes := map[string]any{
			"locked_until":    nil,
			"last_command_id": cmd.Id,
			"updated_at":      now,
		}
		if cmd.Action == CommandActionRedrive {
			cmd.ExecutionStatus = CommandExecutionAccepted
			changes["status"] = StatusRetrying
			changes["target_consumer_scope"] = cmd.TargetConsumerScope
			changes["next_retry_at"] = now
		} else {
			cmd.ExecutionStatus = CommandExecutionSucceeded
			cmd.CompletedAt = &now
			changes["status"] = StatusResolved
			changes["resolved_at"] = now
			changes["next_retry_at"] = nil
		}
		update := db.Model(&Record{}).Where("id = ? AND status = ? AND claim_token = ?",
			cmd.QuarantineId, cmd.ExpectedStatus, cmd.ExpectedClaimToken).Updates(changes)
		if update.Error != nil {
			return update.Error
		}
		if update.RowsAffected != 1 {
			return fmt.Errorf("%w: quarantine_id=%s claim_token=%d", ErrCommandCASConflict, cmd.QuarantineId, cmd.ExpectedClaimToken)
		}
		return db.Create(&cmd).Error
	})
	if err != nil {
		return CommandRecord{}, err
	}
	return cmd, nil
}
