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
)

// FailureInput 描述一次可记录的消费失败或毒消息隔离输入。
type FailureInput struct {
	ConsumerScope string
	EventID       string
	OriginRef     string
	Subject       string
	RawPayload    []byte
	SafeHeaders   map[string]string
	ReasonCode    string
	LastError     string
}

// FailureDecision 描述独立短事务记录失败预算或毒消息后的最终隔离决策。
type FailureDecision struct {
	RecordID      string
	RecoveryKey   string
	Status        Status
	FailureCount  int32
	AlreadyTaken  bool
	ShouldTermAck bool
}

// TakeoverCheck 描述投递前检查目标消息是否已被隔离/恢复层接管的结果。
type TakeoverCheck struct {
	Found        bool
	RecordID     string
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
func ResolveRecoveryKey(eventID, originRef string) (string, *string, error) {
	if eventID != "" && event.ValidateEventID(eventID) == nil {
		key, err := EventRecoveryKey(eventID)
		if err != nil {
			return "", nil, err
		}
		idCopy := eventID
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
		RecordID:     id,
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

	recoveryKey, eventIDPtr, err := ResolveRecoveryKey(in.EventID, in.OriginRef)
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

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return FailureDecision{}, fmt.Errorf("quarantine: begin record failure tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback()
	}()

	// 先查锁已有记录（或插入新记录），严禁相同恢复键携带不同摘要时覆盖。
	newID, err := event.NewEventID()
	if err != nil {
		return FailureDecision{}, err
	}
	initialStatus := StatusRetryPending
	if forceQuarantine || maxFailures <= 1 {
		initialStatus = StatusQuarantined
		nextRetryPtr = nil
	}

	var insertedID string
	err = tx.QueryRowContext(ctx, `
		INSERT INTO sys_event_quarantine (
			id,
			consumer_scope,
			recovery_key,
			event_id,
			origin_ref,
			subject,
			raw_payload,
			safe_headers,
			payload_digest,
			reason_code,
			status,
			failure_count,
			next_retry_at,
			last_error,
			created_at,
			updated_at
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8::jsonb,$9,$10,$11,1,$12,$13,$14,$14)
		ON CONFLICT (consumer_scope, recovery_key) DO NOTHING
		RETURNING id`,
		newID,
		in.ConsumerScope,
		recoveryKey,
		eventIDPtr,
		in.OriginRef,
		in.Subject,
		rawPayload,
		safeHeadersJSON,
		digest,
		in.ReasonCode,
		string(initialStatus),
		nextRetryPtr,
		lastErr,
		now,
	).Scan(&insertedID)
	if err == nil {
		if err := tx.Commit(); err != nil {
			return FailureDecision{}, fmt.Errorf("quarantine: commit initial failure record: %w", err)
		}
		return FailureDecision{
			RecordID:      insertedID,
			RecoveryKey:   recoveryKey,
			Status:        initialStatus,
			FailureCount:  1,
			AlreadyTaken:  false,
			ShouldTermAck: initialStatus == StatusQuarantined,
		}, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return FailureDecision{}, fmt.Errorf("quarantine: insert failure record: %w", err)
	}

	// 记录已存在：行锁核验载荷摘要与当前状态（首次失败已留存输入，后续仅更新状态/诊断）。
	var existingID, existingStatus, existingDigest string
	var existingFailures int32
	if err := tx.QueryRowContext(ctx, `
		SELECT id, status, payload_digest, failure_count
		FROM sys_event_quarantine
		WHERE consumer_scope = $1
		  AND recovery_key = $2
		FOR UPDATE`,
		in.ConsumerScope,
		recoveryKey,
	).Scan(&existingID, &existingStatus, &existingDigest, &existingFailures); err != nil {
		return FailureDecision{}, fmt.Errorf("quarantine: lock existing failure record: %w", err)
	}
	if existingDigest != digest {
		return FailureDecision{}, fmt.Errorf("%w: scope=%q key=%q stored=%s incoming=%s",
			ErrPayloadDigestMismatch, in.ConsumerScope, recoveryKey, existingDigest, digest)
	}

	curStatus := Status(existingStatus)
	if curStatus == StatusQuarantined || curStatus == StatusRetrying || curStatus == StatusResolved {
		// 已被持久化接管（例如上次 Term/ACK 丢失导致重投）：跳过重复搬运，允许直接 Term/ACK。
		if err := tx.Commit(); err != nil {
			return FailureDecision{}, fmt.Errorf("quarantine: commit takeover check: %w", err)
		}
		return FailureDecision{
			RecordID:      existingID,
			RecoveryKey:   recoveryKey,
			Status:        curStatus,
			FailureCount:  existingFailures,
			AlreadyTaken:  true,
			ShouldTermAck: true,
		}, nil
	}

	// 当前为 RETRY_PENDING：递增失败计数，超预算或强制隔离则转 QUARANTINED。
	nextFailures := existingFailures + 1
	targetStatus := StatusRetryPending
	if forceQuarantine || nextFailures >= maxFailures {
		targetStatus = StatusQuarantined
		nextRetryPtr = nil
	}

	if _, err := tx.ExecContext(ctx, `
		UPDATE sys_event_quarantine
		SET failure_count = $1,
		    status = $2,
		    reason_code = $3,
		    next_retry_at = $4,
		    last_error = $5,
		    updated_at = $6
		WHERE id = $7
		  AND status = 'RETRY_PENDING'`,
		nextFailures,
		string(targetStatus),
		in.ReasonCode,
		nextRetryPtr,
		lastErr,
		now,
		existingID,
	); err != nil {
		return FailureDecision{}, fmt.Errorf("quarantine: update failure budget: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return FailureDecision{}, fmt.Errorf("quarantine: commit failure budget update: %w", err)
	}
	return FailureDecision{
		RecordID:      existingID,
		RecoveryKey:   recoveryKey,
		Status:        targetStatus,
		FailureCount:  nextFailures,
		AlreadyTaken:  false,
		ShouldTermAck: targetStatus == StatusQuarantined,
	}, nil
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
