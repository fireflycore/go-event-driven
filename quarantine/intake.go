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
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// FailureInput 描述一次可记录的消费失败或毒消息隔离输入。
type FailureInput struct {
	ConsumerScope string
	EventId       string
	OriginRef     string
	Subject       string
	RawPayload    []byte
	SafeHeaders   map[string]string
	ReasonCode    string
	LastError     string
	// OnQuarantined 在隔离终态的同一根事务内保存执行结果和待发回执；失败则整笔隔离回滚。
	OnQuarantined func(txCtx context.Context) error
}

// FailureDecision 描述独立短事务记录失败预算或毒消息后的最终隔离决策。
type FailureDecision struct {
	RecordId      string
	RecoveryKey   string
	Status        Status
	FailureCount  int32
	AlreadyTaken  bool
	ShouldTermAck bool
}

// TakeoverCheck 描述投递前检查目标消息是否已被隔离/恢复层接管的结果。
type TakeoverCheck struct {
	Found        bool
	RecordId     string
	Status       Status
	AlreadyTaken bool
}

// PayloadDigest 计算原始载荷的确定 SHA-256 十六进制摘要（带 sha256: 前缀）。
func PayloadDigest(raw []byte) string {
	sum := sha256.Sum256(raw)
	return "sha256:" + hex.EncodeToString(sum[:])
}

// ResolveRecoveryKey 按 R11 规则生成恢复键：
// 有合法 UUIDv7 event_id 时使用 event:<event_id>，否则使用 origin:<origin_ref>。
func ResolveRecoveryKey(eventId, originRef string) (string, *string, error) {
	if eventId != "" && event.ValidateEventId(eventId) == nil {
		key, err := EventRecoveryKey(eventId)
		if err != nil {
			return "", nil, err
		}
		idCopy := eventId
		return key, &idCopy, nil
	}
	key, err := OriginRecoveryKey(originRef)
	if err != nil {
		return "", nil, fmt.Errorf("%w: %v", ErrInvalidInput, err)
	}
	return key, nil, nil
}

// CheckTakeover 只读核验指定 (consumer_scope, recovery_key) 是否已进入持久化接管状态（QUARANTINED / RETRYING / RESOLVED）。
// 若存在记录但载荷摘要不一致，直接返回 ErrPayloadDigestMismatch。
func (s *PGStore) CheckTakeover(
	ctx context.Context,
	consumerScope string,
	recoveryKey string,
	payloadDigest string,
) (TakeoverCheck, error) {
	if s == nil || s.db == nil {
		return TakeoverCheck{}, ErrNilSQLDB
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if strings.TrimSpace(consumerScope) == "" || strings.TrimSpace(recoveryKey) == "" || strings.TrimSpace(payloadDigest) == "" {
		return TakeoverCheck{}, fmt.Errorf("%w: consumer_scope, recovery_key and payload_digest are required", ErrInvalidInput)
	}

	var id, status, storedDigest string
	err := s.db.QueryRowContext(ctx, `
		SELECT id, status, payload_digest
		FROM sys_event_quarantine
		WHERE consumer_scope = $1
		  AND recovery_key = $2`,
		consumerScope,
		recoveryKey,
	).Scan(&id, &status, &storedDigest)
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

	st := Status(status)
	return TakeoverCheck{
		Found:        true,
		RecordId:     id,
		Status:       st,
		AlreadyTaken: st == StatusQuarantined || st == StatusRetrying || st == StatusResolved,
	}, nil
}

// RecordBusinessFailure 在独立短事务中记录业务失败预算；
// 达到 maxFailures 时先提交为 QUARANTINED 并告知调用方可 Term/ACK，否则持久化为 RETRY_PENDING。
func (s *PGStore) RecordBusinessFailure(
	ctx context.Context,
	in FailureInput,
	maxFailures int32,
	nextRetryAt time.Time,
) (FailureDecision, error) {
	if maxFailures <= 0 {
		return FailureDecision{}, fmt.Errorf("%w: maxFailures must be > 0", ErrInvalidInput)
	}
	return s.recordFailure(ctx, in, maxFailures, nextRetryAt, false)
}

// QuarantineImmediately 在独立短事务中将确定毒消息直接持久化为 QUARANTINED，提交后调用方可 Term/ACK。
func (s *PGStore) QuarantineImmediately(ctx context.Context, in FailureInput) (FailureDecision, error) {
	return s.recordFailure(ctx, in, 1, time.Time{}, true)
}

func (s *PGStore) recordFailure(
	ctx context.Context,
	in FailureInput,
	maxFailures int32,
	nextRetryAt time.Time,
	forceQuarantine bool,
) (FailureDecision, error) {
	if s == nil || s.db == nil {
		return FailureDecision{}, ErrNilSQLDB
	}
	if ctx == nil {
		ctx = context.Background()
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
	digest := PayloadDigest(in.RawPayload)
	rawPayload := in.RawPayload
	if rawPayload == nil {
		rawPayload = []byte{}
	}
	lastErr := truncateErr(in.LastError)
	now := s.now().UTC()
	var nextRetryPtr *time.Time
	if !forceQuarantine {
		if nextRetryAt.IsZero() {
			t := now
			nextRetryPtr = &t
		} else {
			t := nextRetryAt.UTC()
			nextRetryPtr = &t
		}
	}

	var decision FailureDecision
	err = s.manager.InRootTx(ctx, func(txCtx context.Context) error {
		db, err := s.manager.TxDB(txCtx)
		if err != nil {
			return err
		}
		newId, err := event.NewEventId()
		if err != nil {
			return err
		}
		initialStatus := StatusRetryPending
		if forceQuarantine || maxFailures <= 1 {
			initialStatus = StatusQuarantined
			nextRetryPtr = nil
		}
		seed := Record{
			Id:            newId,
			ConsumerScope: in.ConsumerScope,
			RecoveryKey:   recoveryKey,
			EventId:       eventIdPtr,
			OriginRef:     in.OriginRef,
			Subject:       in.Subject,
			RawPayload:    rawPayload,
			SafeHeaders:   string(safeHeadersJSON),
			PayloadDigest: digest,
			ReasonCode:    in.ReasonCode,
			Status:        initialStatus,
			FailureCount:  1,
			NextRetryAt:   nextRetryPtr,
			LastError:     lastErr,
			CreatedAt:     now,
			UpdatedAt:     now,
		}
		res := db.Clauses(clause.OnConflict{
			Columns:   []clause.Column{{Name: "consumer_scope"}, {Name: "recovery_key"}},
			DoNothing: true,
		}).Create(&seed)
		if res.Error != nil {
			return res.Error
		}
		decision = FailureDecision{
			RecordId:      seed.Id,
			RecoveryKey:   recoveryKey,
			Status:        initialStatus,
			FailureCount:  1,
			ShouldTermAck: initialStatus == StatusQuarantined,
		}
		if res.RowsAffected == 0 {
			var existing Record
			if err := db.Clauses(clause.Locking{Strength: "UPDATE"}).
				Where("consumer_scope = ? AND recovery_key = ?", in.ConsumerScope, recoveryKey).First(&existing).Error; err != nil {
				return err
			}
			if existing.PayloadDigest != digest {
				return fmt.Errorf("%w: scope=%q key=%q", ErrPayloadDigestMismatch, in.ConsumerScope, recoveryKey)
			}
			decision.RecordId, decision.Status, decision.FailureCount = existing.Id, existing.Status, existing.FailureCount
			if existing.Status == StatusQuarantined || existing.Status == StatusRetrying || existing.Status == StatusResolved {
				decision.AlreadyTaken, decision.ShouldTermAck = true, true
			} else {
				decision.FailureCount++
				decision.Status = StatusRetryPending
				if forceQuarantine || decision.FailureCount >= maxFailures {
					decision.Status = StatusQuarantined
					nextRetryPtr = nil
				}
				if err := db.Model(&Record{}).Where("id = ?", existing.Id).Updates(map[string]any{
					"failure_count": decision.FailureCount,
					"status":        string(decision.Status),
					"reason_code":   in.ReasonCode,
					"next_retry_at": nextRetryPtr,
					"last_error":    lastErr,
					"updated_at":    now,
				}).Error; err != nil {
					return err
				}
				decision.ShouldTermAck = decision.Status == StatusQuarantined
			}
		}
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
// 若业务事务回滚，该更新自动回滚，不会抹去失败预算；且绝不修改 QUARANTINED / RETRYING 记录。
func (s *PGStore) ResolveRetryPendingInTx(
	ctx context.Context,
	txDB *gorm.DB,
	consumerScope string,
	recoveryKey string,
	resolvedAt time.Time,
) (bool, error) {
	if txDB == nil {
		return false, fmt.Errorf("%w: nil txDB", ErrInvalidInput)
	}
	if strings.TrimSpace(consumerScope) == "" || strings.TrimSpace(recoveryKey) == "" {
		return false, fmt.Errorf("%w: consumer_scope and recovery_key are required", ErrInvalidInput)
	}
	if resolvedAt.IsZero() {
		resolvedAt = s.now().UTC()
	} else {
		resolvedAt = resolvedAt.UTC()
	}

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
