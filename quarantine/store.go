package quarantine

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/fireflycore/go-event-driven/event"
	"gorm.io/gorm"
)

const maxQuarantineErrorLen = 2048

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

// ListFilter 描述最小隔离记录查询条件。
type ListFilter struct {
	ConsumerScope string
	Status        Status
	Limit         int
	Offset        int
}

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

// IntakeStore 抽象消费运行器接入持久化失败预算与隔离接管所需的最小存储接口。
type IntakeStore interface {
	CheckTakeover(ctx context.Context, consumerScope, recoveryKey, payloadDigest string) (TakeoverCheck, error)
	RecordBusinessFailure(
		ctx context.Context,
		in FailureInput,
		maxFailures int32,
		nextRetryAt time.Time,
	) (FailureDecision, error)
	QuarantineImmediately(ctx context.Context, in FailureInput) (FailureDecision, error)
	ResolveRetryPendingInTx(ctx context.Context, txDB *gorm.DB, consumerScope, recoveryKey string, resolvedAt time.Time) (bool, error)
}

// RecoveryStore 抽象 quarantine.Worker 所需的 CAS 领取、续租与状态回写接口。
type RecoveryStore interface {
	ClaimRetryingBatch(ctx context.Context, limit int, lease time.Duration) ([]Record, error)
	RenewRetryingLease(ctx context.Context, id string, claimToken int64, lease time.Duration) (bool, error)
	MarkRedriveSucceeded(ctx context.Context, id string, claimToken int64, commandID *string, resolvedAt time.Time) (bool, error)
	MarkRedriveFailed(ctx context.Context, id string, claimToken int64, commandID *string, lastErr string) (bool, error)
}

// StoreOption 配置 PGStore 的可选参数。
type StoreOption func(*PGStore)

// WithStoreClock 注入自定义时钟，便于确定性测试。
func WithStoreClock(now func() time.Time) StoreOption {
	return func(s *PGStore) {
		if now != nil {
			s.now = now
		}
	}
}

// PGStore 是基于 PostgreSQL sys_event_quarantine 与 sys_event_quarantine_command 的完整存储实现。
// 构造不访问数据库，也不执行 AutoMigrate。
type PGStore struct {
	db  *sql.DB
	now func() time.Time
}

var (
	_ IntakeStore   = (*PGStore)(nil)
	_ RecoveryStore = (*PGStore)(nil)
)

// NewPGStore 创建 PostgreSQL 隔离与审计命令存储。
func NewPGStore(db *sql.DB, opts ...StoreOption) (*PGStore, error) {
	if db == nil {
		return nil, ErrNilSQLDB
	}
	s := &PGStore{
		db: db,
		now: func() time.Time {
			return time.Now().UTC()
		},
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	return s, nil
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

// GetByID 按隔离记录 ID 查询详情。
func (s *PGStore) GetByID(ctx context.Context, id string) (Record, error) {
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
func (s *PGStore) ListCommands(ctx context.Context, quarantineID string) ([]CommandRecord, error) {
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
		quarantineID,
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

// ClaimRetryingBatch 仅抢占已由受控命令批准为 RETRYING 且未加锁或租约已过期的任务。
// 绝不抢占 RETRY_PENDING（由 Broker 重投驱动）或未审批的 QUARANTINED 记录。
func (s *PGStore) ClaimRetryingBatch(ctx context.Context, limit int, lease time.Duration) ([]Record, error) {
	if s == nil || s.db == nil {
		return nil, ErrNilSQLDB
	}
	if limit <= 0 || lease <= 0 {
		return nil, fmt.Errorf("%w: limit>0 and lease>0 required", ErrInvalidInput)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	now := s.now().UTC()
	lockedUntil := now.Add(lease)

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("quarantine: begin claim retrying tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback()
	}()

	const query = `
		WITH candidates AS (
			SELECT id
			FROM sys_event_quarantine
			WHERE status = 'RETRYING'
			  AND (next_retry_at IS NULL OR next_retry_at <= $1)
			  AND (locked_until IS NULL OR locked_until <= $1)
			ORDER BY next_retry_at ASC NULLS FIRST, id ASC
			LIMIT $2
			FOR UPDATE SKIP LOCKED
		)
		UPDATE sys_event_quarantine q
		SET claim_token = q.claim_token + 1,
		    locked_until = $3,
		    updated_at = $1
		FROM candidates c
		WHERE q.id = c.id
		RETURNING q.id,
		          q.consumer_scope,
		          q.recovery_key,
		          q.event_id,
		          q.origin_ref,
		          q.subject,
		          q.raw_payload,
		          q.safe_headers::text,
		          q.payload_digest,
		          q.reason_code,
		          q.status,
		          q.failure_count,
		          q.claim_token,
		          q.locked_until,
		          q.next_retry_at,
		          q.last_error,
		          q.last_command_id,
		          q.created_at,
		          q.updated_at,
		          q.resolved_at,
		          q.target_consumer_scope`

	rows, err := tx.QueryContext(ctx, query, now, limit, lockedUntil)
	if err != nil {
		return nil, fmt.Errorf("quarantine: claim retrying batch: %w", err)
	}
	defer rows.Close()

	var claimed []Record
	for rows.Next() {
		rec, err := scanQuarantineRecord(rows)
		if err != nil {
			return nil, fmt.Errorf("quarantine: scan claimed retrying record: %w", err)
		}
		claimed = append(claimed, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("quarantine: iterate claimed retrying records: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("quarantine: commit claim retrying tx: %w", err)
	}
	return claimed, nil
}

// RenewRetryingLease 按 claim_token CAS 续期 RETRYING 记录租约。
func (s *PGStore) RenewRetryingLease(ctx context.Context, id string, claimToken int64, lease time.Duration) (bool, error) {
	if s == nil || s.db == nil {
		return false, ErrNilSQLDB
	}
	if id == "" || claimToken <= 0 || lease <= 0 {
		return false, fmt.Errorf("%w: id, claimToken>0 and lease>0 required", ErrInvalidInput)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	now := s.now().UTC()
	res, err := s.db.ExecContext(ctx, `
		UPDATE sys_event_quarantine
		SET locked_until = $1,
		    updated_at = $2
		WHERE id = $3
		  AND status = 'RETRYING'
		  AND claim_token = $4`,
		now.Add(lease),
		now,
		id,
		claimToken,
	)
	if err != nil {
		return false, fmt.Errorf("quarantine: renew retrying lease: %w", err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("quarantine: renew retrying lease rows affected: %w", err)
	}
	return affected == 1, nil
}

// MarkRedriveSucceeded 在业务与 Inbox 事务成功提交后，以 claim_token CAS 置 RESOLVED 并同步审计命令结果。
func (s *PGStore) MarkRedriveSucceeded(
	ctx context.Context,
	id string,
	claimToken int64,
	commandID *string,
	resolvedAt time.Time,
) (bool, error) {
	if s == nil || s.db == nil {
		return false, ErrNilSQLDB
	}
	if id == "" || claimToken <= 0 {
		return false, fmt.Errorf("%w: id and claimToken>0 required", ErrInvalidInput)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if resolvedAt.IsZero() {
		resolvedAt = s.now().UTC()
	} else {
		resolvedAt = resolvedAt.UTC()
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("quarantine: begin mark redrive succeeded tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback()
	}()

	res, err := tx.ExecContext(ctx, `
		UPDATE sys_event_quarantine
		SET status = 'RESOLVED',
		    resolved_at = $1,
		    next_retry_at = NULL,
		    locked_until = NULL,
		    last_error = '',
		    updated_at = $1
		WHERE id = $2
		  AND status = 'RETRYING'
		  AND claim_token = $3`,
		resolvedAt,
		id,
		claimToken,
	)
	if err != nil {
		return false, fmt.Errorf("quarantine: mark redrive succeeded: %w", err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("quarantine: mark redrive succeeded rows affected: %w", err)
	}
	if affected == 0 {
		return false, nil
	}

	if commandID != nil && *commandID != "" {
		if _, err := tx.ExecContext(ctx, `
			UPDATE sys_event_quarantine_command
			SET execution_status = 'SUCCEEDED',
			    execution_detail = '',
			    completed_at = $1
			WHERE id = $2`,
			resolvedAt,
			*commandID,
		); err != nil {
			return false, fmt.Errorf("quarantine: update succeeded command audit: %w", err)
		}
	}

	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("quarantine: commit mark redrive succeeded: %w", err)
	}
	return true, nil
}

// MarkRedriveFailed 在受控重驱执行失败后，以 claim_token CAS 退回 QUARANTINED（不循环自动重放）并更新审计命令失败详情。
func (s *PGStore) MarkRedriveFailed(
	ctx context.Context,
	id string,
	claimToken int64,
	commandID *string,
	lastErr string,
) (bool, error) {
	if s == nil || s.db == nil {
		return false, ErrNilSQLDB
	}
	if id == "" || claimToken <= 0 {
		return false, fmt.Errorf("%w: id and claimToken>0 required", ErrInvalidInput)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	now := s.now().UTC()
	detail := truncateErr(lastErr)

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("quarantine: begin mark redrive failed tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback()
	}()

	res, err := tx.ExecContext(ctx, `
		UPDATE sys_event_quarantine
		SET status = 'QUARANTINED',
		    failure_count = failure_count + 1,
		    locked_until = NULL,
		    next_retry_at = NULL,
		    last_error = $1,
		    updated_at = $2
		WHERE id = $3
		  AND status = 'RETRYING'
		  AND claim_token = $4`,
		detail,
		now,
		id,
		claimToken,
	)
	if err != nil {
		return false, fmt.Errorf("quarantine: mark redrive failed: %w", err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("quarantine: mark redrive failed rows affected: %w", err)
	}
	if affected == 0 {
		return false, nil
	}

	if commandID != nil && *commandID != "" {
		if _, err := tx.ExecContext(ctx, `
			UPDATE sys_event_quarantine_command
			SET execution_status = 'FAILED',
			    execution_detail = $1,
			    completed_at = $2
			WHERE id = $3`,
			detail,
			now,
			*commandID,
		); err != nil {
			return false, fmt.Errorf("quarantine: update failed command audit: %w", err)
		}
	}

	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("quarantine: commit mark redrive failed: %w", err)
	}
	return true, nil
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

const selectQuarantineColumns = `
	SELECT id,
	       consumer_scope,
	       recovery_key,
	       event_id,
	       origin_ref,
	       subject,
	       raw_payload,
	       safe_headers::text,
	       payload_digest,
	       reason_code,
	       status,
	       failure_count,
	       claim_token,
	       locked_until,
	       next_retry_at,
	       last_error,
	       last_command_id,
	       created_at,
	       updated_at,
	       resolved_at,
	       target_consumer_scope
	FROM sys_event_quarantine`

type rowScanner interface {
	Scan(dest ...any) error
}

func scanQuarantineRecord(r rowScanner) (Record, error) {
	var rec Record
	var eventID, lastCmdID sql.NullString
	var status string
	var lockedUntil, nextRetryAt, resolvedAt sql.NullTime
	if err := r.Scan(
		&rec.ID,
		&rec.ConsumerScope,
		&rec.RecoveryKey,
		&eventID,
		&rec.OriginRef,
		&rec.Subject,
		&rec.RawPayload,
		&rec.SafeHeaders,
		&rec.PayloadDigest,
		&rec.ReasonCode,
		&status,
		&rec.FailureCount,
		&rec.ClaimToken,
		&lockedUntil,
		&nextRetryAt,
		&rec.LastError,
		&lastCmdID,
		&rec.CreatedAt,
		&rec.UpdatedAt,
		&resolvedAt,
		&rec.TargetConsumerScope,
	); err != nil {
		return Record{}, err
	}
	rec.Status = Status(status)
	if eventID.Valid {
		v := eventID.String
		rec.EventID = &v
	}
	if lastCmdID.Valid {
		v := lastCmdID.String
		rec.LastCommandID = &v
	}
	if lockedUntil.Valid {
		t := lockedUntil.Time
		rec.LockedUntil = &t
	}
	if nextRetryAt.Valid {
		t := nextRetryAt.Time
		rec.NextRetryAt = &t
	}
	if resolvedAt.Valid {
		t := resolvedAt.Time
		rec.ResolvedAt = &t
	}
	return rec, nil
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

func marshalSafeHeaders(headers map[string]string) (string, error) {
	if len(headers) == 0 {
		return "{}", nil
	}
	if err := event.ValidateEnvelopeExtensions(headers); err != nil {
		return "", fmt.Errorf("%w: unsafe header rejected: %v", ErrInvalidInput, err)
	}
	raw, err := json.Marshal(headers)
	if err != nil {
		return "", fmt.Errorf("%w: marshal safe_headers: %v", ErrInvalidInput, err)
	}
	return string(raw), nil
}

func truncateErr(s string) string {
	if len(s) <= maxQuarantineErrorLen {
		return s
	}
	return s[:maxQuarantineErrorLen]
}
