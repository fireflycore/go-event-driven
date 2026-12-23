package quarantine

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/internal/dbtext"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// FailureInput 描述一次可记录的消费失败或毒消息隔离输入。
type FailureInput struct {
	// ConsumerScope 是执行订阅的稳定标识，无法确定业务路由时使用服务的默认隔离作用域。
	ConsumerScope string
	// EventId 是成功解码的原事件标识，缺失时按 OriginRef 去重。
	EventId string
	// OriginRef 标识消息所在的流、创建时间和序号，供解码失败时定位原消息。
	OriginRef string
	// Subject 保留原始投递主题，重驱时重新核验路由。
	Subject string
	// RawPayload 是包含信封的原始消息字节，用于校验摘要和重驱。
	RawPayload []byte
	// SafeHeaders 仅包含允许随隔离记录保存的扩展字段。
	SafeHeaders map[string]string
	// ReasonCode 标识失败类别，可作为隔离回执的结果码。
	ReasonCode string
	// LastError 保存本地诊断信息，不进入跨服务回执。
	LastError string
	// OnQuarantined 在隔离事务内保存执行结果和待发回执，失败时整笔回滚。
	OnQuarantined func(txCtx context.Context) error
}

// FailureDecision 描述独立短事务记录失败预算或毒消息后的最终隔离决策。
type FailureDecision struct {
	// RecordId 是本次新增或复用的隔离记录主键。
	RecordId string
	// RecoveryKey 与 ConsumerScope 共同标识同一条消息。
	RecoveryKey string
	// Status 是事务提交后可见的处理状态。
	Status Status
	// FailureCount 是已持久化的失败次数，独立于消息系统的投递次数。
	FailureCount int32
	// AlreadyTaken 表示先前已有隔离、重驱或解决记录，本次未追加失败次数。
	AlreadyTaken bool
	// ShouldTermAck 表示消息已由隔离流程接管，可停止消息系统的重投。
	ShouldTermAck bool
}

// TakeoverCheck 描述投递前检查目标消息是否已被隔离/恢复层接管的结果。
type TakeoverCheck struct {
	// Found 表示找到了相同消费职责和恢复键的记录。
	Found bool
	// RecordId 是匹配到的隔离记录主键。
	RecordId string
	// Status 是当前持久化状态，仅在 Found 为真时有效。
	Status Status
	// AlreadyTaken 表示无需再次执行业务，等待重试的记录仍允许消费。
	AlreadyTaken bool
}

// PayloadDigest 计算原始载荷的确定 SHA-256 十六进制摘要（带 sha256: 前缀）。
func PayloadDigest(raw []byte) string {
	sum := sha256.Sum256(raw)
	return "sha256:" + hex.EncodeToString(sum[:])
}

// ResolveRecoveryKey 优先使用合法的 UUIDv7 事件标识，无法取得时回退到原始投递位置。
func ResolveRecoveryKey(eventId, originRef string) (string, *string, error) {
	if key, err := EventRecoveryKey(eventId); err == nil {
		return key, &eventId, nil
	}
	key, err := OriginRecoveryKey(originRef)
	if err != nil {
		return "", nil, fmt.Errorf("%w: %v", ErrInvalidInput, err)
	}
	return key, nil, nil
}

// CheckTakeover 只读核验指定 (consumer_scope, recovery_key) 是否已进入持久化接管状态（QUARANTINED / RETRYING / RESOLVED）。
// 若存在记录但载荷摘要不一致，直接返回 ErrPayloadDigestMismatch。
func (s *Store) CheckTakeover(
	ctx context.Context,
	consumerScope string,
	recoveryKey string,
	payloadDigest string,
) (TakeoverCheck, error) {
	if strings.TrimSpace(consumerScope) == "" || strings.TrimSpace(recoveryKey) == "" || strings.TrimSpace(payloadDigest) == "" {
		return TakeoverCheck{}, fmt.Errorf("%w: consumer_scope, recovery_key and payload_digest are required", ErrInvalidInput)
	}

	var check TakeoverCheck
	var storedDigest string
	err := s.db.WithContext(ctx).Raw(`
		SELECT id, status, payload_digest
		FROM sys_event_quarantine
		WHERE consumer_scope = ?
		  AND recovery_key = ?`,
		consumerScope,
		recoveryKey,
	).Row().Scan(&check.RecordId, &check.Status, &storedDigest)
	if errors.Is(err, sql.ErrNoRows) {
		return TakeoverCheck{}, nil
	}
	if err != nil {
		return TakeoverCheck{}, fmt.Errorf("quarantine: check takeover: %w", err)
	}
	if storedDigest != payloadDigest {
		return TakeoverCheck{}, fmt.Errorf("%w: scope=%q key=%q stored=%s incoming=%s",
			ErrPayloadDigestMismatch, consumerScope, recoveryKey, storedDigest, payloadDigest)
	}

	check.Found = true
	check.AlreadyTaken = check.Status != StatusRetryPending
	return check, nil
}

// QuarantineImmediately 将不可重试的消息直接隔离，提交成功后才允许终止投递。
func (s *Store) QuarantineImmediately(ctx context.Context, in FailureInput) (FailureDecision, error) {
	return s.RecordBusinessFailure(ctx, in, 1, time.Time{})
}

// RecordBusinessFailure 在独立事务中累计失败次数，达到上限时同时提交隔离记录与回执。
func (s *Store) RecordBusinessFailure(ctx context.Context, in FailureInput, maxFailures int32, nextRetryAt time.Time) (FailureDecision, error) {
	if maxFailures <= 0 {
		return FailureDecision{}, fmt.Errorf("%w: maxFailures must be > 0", ErrInvalidInput)
	}
	if strings.TrimSpace(in.ConsumerScope) == "" || strings.ContainsAny(in.ConsumerScope, " \t\r\n") {
		return FailureDecision{}, fmt.Errorf("%w: invalid consumer_scope", ErrInvalidInput)
	}
	if strings.TrimSpace(in.OriginRef) == "" || strings.TrimSpace(in.Subject) == "" {
		return FailureDecision{}, fmt.Errorf("%w: origin_ref and subject are required", ErrInvalidInput)
	}
	if strings.TrimSpace(in.ReasonCode) == "" {
		return FailureDecision{}, fmt.Errorf("%w: reason_code is required", ErrInvalidInput)
	}

	recoveryKey, eventIdPtr, err := ResolveRecoveryKey(in.EventId, in.OriginRef)
	if err != nil {
		return FailureDecision{}, err
	}
	safeHeadersJSON, err := marshalSafeHeaders(in.SafeHeaders)
	if err != nil {
		return FailureDecision{}, err
	}
	id, err := event.NewEventId()
	if err != nil {
		return FailureDecision{}, err
	}
	if in.RawPayload == nil {
		// 无内容的投递也要保留原始字节，表中 raw_payload 不允许 NULL。
		in.RawPayload = []byte{}
	}
	now := s.now().UTC()
	seed := Record{
		Id:            id,
		ConsumerScope: in.ConsumerScope,
		RecoveryKey:   recoveryKey,
		EventId:       eventIdPtr,
		OriginRef:     in.OriginRef,
		Subject:       in.Subject,
		RawPayload:    in.RawPayload,
		SafeHeaders:   safeHeadersJSON,
		PayloadDigest: PayloadDigest(in.RawPayload),
		ReasonCode:    in.ReasonCode,
		Status:        StatusQuarantined,
		FailureCount:  1,
		LastError:     dbtext.ErrorSummary(in.LastError),
		CreatedAt:     now,
		UpdatedAt:     now,
	}
	if maxFailures > 1 {
		if nextRetryAt.IsZero() {
			nextRetryAt = now
		}
		nextRetryAt = nextRetryAt.UTC()
		seed.Status = StatusRetryPending
		seed.NextRetryAt = &nextRetryAt
	}

	decision := FailureDecision{RecoveryKey: recoveryKey}
	err = s.manager.InRootTx(ctx, func(txCtx context.Context) error {
		db, err := s.manager.TxDB(txCtx)
		if err != nil {
			return err
		}
		res := db.Clauses(clause.OnConflict{
			Columns:   []clause.Column{{Name: "consumer_scope"}, {Name: "recovery_key"}},
			DoNothing: true,
		}).Create(&seed)
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected == 0 {
			// 同一恢复键的并发失败必须在行锁下累计，已经接管的记录保持原状态。
			var existing Record
			if err := db.Select("id", "status", "failure_count", "payload_digest").
				Clauses(clause.Locking{Strength: "UPDATE"}).
				Where("consumer_scope = ? AND recovery_key = ?", in.ConsumerScope, recoveryKey).Take(&existing).Error; err != nil {
				return err
			}
			if existing.PayloadDigest != seed.PayloadDigest {
				return fmt.Errorf("%w: scope=%q key=%q", ErrPayloadDigestMismatch, in.ConsumerScope, recoveryKey)
			}
			seed.Id = existing.Id
			if existing.Status != StatusRetryPending {
				decision.AlreadyTaken = true
				seed.Status, seed.FailureCount = existing.Status, existing.FailureCount
			} else {
				seed.FailureCount = existing.FailureCount + 1
				if seed.FailureCount >= maxFailures {
					seed.Status = StatusQuarantined
					seed.NextRetryAt = nil
				}
				if err := db.Model(&seed).Updates(map[string]any{
					"failure_count": seed.FailureCount,
					"status":        seed.Status,
					"reason_code":   seed.ReasonCode,
					"next_retry_at": seed.NextRetryAt,
					"last_error":    seed.LastError,
					"updated_at":    now,
				}).Error; err != nil {
					return err
				}
			}
		}
		decision.RecordId = seed.Id
		decision.Status = seed.Status
		decision.FailureCount = seed.FailureCount
		decision.ShouldTermAck = seed.Status != StatusRetryPending
		if decision.Status == StatusQuarantined && in.OnQuarantined != nil {
			if err := in.OnQuarantined(txCtx); err != nil {
				return fmt.Errorf("quarantine: persist result and receipt: %w", err)
			}
		}
		return nil
	})
	if err != nil {
		return FailureDecision{}, err
	}
	return decision, nil
}

// ResolveRetryPendingInTx 在业务与 Inbox 同一个本地事务内，将尚处于 RETRY_PENDING 的失败预算记录 CAS 核销为 RESOLVED。
// 业务事务回滚时保留原失败次数，已经隔离或进入重驱的记录不受影响。
func (s *Store) ResolveRetryPendingInTx(
	ctx context.Context,
	txDB *gorm.DB,
	consumerScope string,
	recoveryKey string,
	resolvedAt time.Time,
) (bool, error) {
	if txDB == nil {
		return false, fmt.Errorf("%w: %w", ErrInvalidInput, ErrNilSQLDB)
	}
	if strings.TrimSpace(consumerScope) == "" || strings.TrimSpace(recoveryKey) == "" {
		return false, fmt.Errorf("%w: consumer_scope and recovery_key are required", ErrInvalidInput)
	}
	if resolvedAt.IsZero() {
		resolvedAt = s.now()
	}
	resolvedAt = resolvedAt.UTC()

	res := txDB.WithContext(ctx).Exec(`
		UPDATE sys_event_quarantine
		SET status = 'RESOLVED',
		    resolved_at = ?,
		    next_retry_at = NULL,
		    locked_until = NULL,
		    updated_at = ?
		WHERE consumer_scope = ?
		  AND recovery_key = ?
		  AND status = 'RETRY_PENDING'`,
		resolvedAt,
		resolvedAt,
		consumerScope,
		recoveryKey,
	)
	if res.Error != nil {
		return false, fmt.Errorf("quarantine: resolve retry_pending in tx: %w", res.Error)
	}
	return res.RowsAffected == 1, nil
}
