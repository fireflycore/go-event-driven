package inbox

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/fireflycore/go-event-driven/event"
)

// TableName 为标准消费执行与幂等仲裁表名。
const TableName = "sys_inbox"

// AttemptTableName 为独立尝试追踪表名（与主记录分离，失败尝试在独立短事务留存）。
const AttemptTableName = "sys_event_execution_attempt"

// Status 表示 sys_inbox 记录的业务处理与恢复状态。
type Status string

const (
	StatusProcessing      Status = "PROCESSING"
	StatusSucceeded       Status = "SUCCEEDED"
	StatusRejected        Status = "REJECTED"
	StatusUnknown         Status = "UNKNOWN"
	StatusUncertain       Status = "UNCERTAIN"
	StatusRetryPending    Status = "RETRY_PENDING"
	StatusRetryableFailed Status = "RETRYABLE_FAILED"
	StatusQuarantined     Status = "QUARANTINED"
	StatusFailed          Status = "FAILED"
)

// IsTerminalResult 返回该执行状态是否已有已提交的业务终态结果（成功或确定性业务拒绝）。
func (s Status) IsTerminalResult() bool {
	return s == StatusSucceeded || s == StatusRejected
}

// RecoveryPolicy 表示 EffectHandler 面对 UNKNOWN 结果时的显式恢复策略。
type RecoveryPolicy string

const (
	RecoveryPolicyIdempotentQueryOrRetry RecoveryPolicy = "IDEMPOTENT_QUERY_OR_RETRY"
	RecoveryPolicyPauseForVerification   RecoveryPolicy = "PAUSE_FOR_VERIFICATION"
	RecoveryPolicyAllowDuplicateRetry    RecoveryPolicy = "ALLOW_DUPLICATE_RETRY"
)

// Record 映射 sys_inbox 标准执行与幂等仲裁表。
type Record struct {
	// ConsumerScope 为逻辑订阅职责标识（复合主键之一）。
	ConsumerScope string `gorm:"column:consumer_scope;type:text;primaryKey"`
	// EventID 为事件唯一标识（复合主键之一）。
	EventID string `gorm:"column:event_id;type:uuid;primaryKey"`
	// EventType 为消费的逻辑事件类型名。
	EventType string `gorm:"column:event_type;type:text;not null;default:''"`
	// HandlerMode 为处理器执行模式（TRANSACTIONAL / EFFECT）。
	HandlerMode event.HandlerMode `gorm:"column:handler_mode;type:text;not null"`
	// Status 为当前持久化执行状态。
	Status Status `gorm:"column:status;type:text;not null"`
	// ResultRevision 为结果单调修订号（供回执接收侧 CAS 防旧覆新）。
	ResultRevision int64 `gorm:"column:result_revision;type:bigint;not null;default:0"`
	// ResultCode 为业务结果码或确定性拒绝码。
	ResultCode string `gorm:"column:result_code;type:text;not null;default:''"`
	// ResultSummary 为可读结果摘要。
	ResultSummary string `gorm:"column:result_summary;type:text;not null;default:''"`
	// ResultRef 为关联业务对象或后台任务引用。
	ResultRef string `gorm:"column:result_ref;type:text;not null;default:''"`
	// ClaimToken 为当前执行租约令牌（防旧 worker 覆盖）。
	ClaimToken int64 `gorm:"column:claim_token;type:bigint;not null;default:0"`
	// OwnerInstance 为当前或最近执行实例标识。
	OwnerInstance string `gorm:"column:owner_instance;type:text;not null;default:''"`
	// OwnerRegion 为当前或最近执行地区标识。
	OwnerRegion string `gorm:"column:owner_region;type:text;not null;default:''"`
	// LockedUntil 为当前执行租约过期时间。
	LockedUntil *time.Time `gorm:"column:locked_until;type:timestamptz"`
	// ProcessedAt 为终态业务结果提交时间。
	ProcessedAt *time.Time `gorm:"column:processed_at;type:timestamptz"`
	// LastError 为最近一次执行错误说明。
	LastError string `gorm:"column:last_error;type:text;not null;default:''"`
	// CreatedAt 为记录创建时间。
	CreatedAt time.Time `gorm:"column:created_at;type:timestamptz;not null"`
	// UpdatedAt 为记录最近更新时间。
	UpdatedAt time.Time `gorm:"column:updated_at;type:timestamptz;not null"`

	// EffectKey 为外部副作用幂等键（EffectHandler 专用）。
	EffectKey *string `gorm:"column:effect_key;type:text"`
	// RequestDigest 为外部副作用请求摘要（EffectHandler 专用）。
	RequestDigest *string `gorm:"column:request_digest;type:text"`
	// EffectRequest 为持久化外部请求快照（EffectHandler 专用）。
	EffectRequest []byte `gorm:"column:effect_request;type:bytea"`
	// EffectPortID 为目标外部副作用端口标识（EffectHandler 专用）。
	EffectPortID *string `gorm:"column:effect_port_id;type:text"`
	// EffectSchemaVersion 为外部请求结构版本（EffectHandler 专用）。
	EffectSchemaVersion *int32 `gorm:"column:effect_schema_version;type:integer"`
	// RecoveryPolicy 为未明结果时的恢复策略（EffectHandler 专用）。
	RecoveryPolicy *RecoveryPolicy `gorm:"column:recovery_policy;type:text"`
	// NextRetryAt 为下一次恢复扫描时间。
	NextRetryAt *time.Time `gorm:"column:next_retry_at;type:timestamptz"`
	// RecoveryAttemptCount 为累计恢复尝试次数。
	RecoveryAttemptCount int32 `gorm:"column:recovery_attempt_count;type:integer;not null;default:0"`
	// ExternalResultRef 为外部系统返回的确认引用。
	ExternalResultRef string `gorm:"column:external_result_ref;type:text;not null;default:''"`
}

func (Record) TableName() string { return TableName }

// AttemptStatus 表示单次消费尝试的状态。
type AttemptStatus string

const (
	AttemptStatusStarted   AttemptStatus = "STARTED"
	AttemptStatusSucceeded AttemptStatus = "SUCCEEDED"
	AttemptStatusRejected  AttemptStatus = "REJECTED"
	AttemptStatusFailed    AttemptStatus = "FAILED"
	AttemptStatusUncertain AttemptStatus = "UNCERTAIN"
	AttemptStatusDuplicate AttemptStatus = "DUPLICATE"
)

// AttemptRecord 映射 sys_event_execution_attempt，保留实际执行实例、地区、错误与耗时。
type AttemptRecord struct {
	// ID 为尝试记录唯一标识（UUID 主键）。
	ID string `gorm:"column:id;type:uuid;primaryKey"`
	// ConsumerScope 为所属逻辑订阅标识。
	ConsumerScope string `gorm:"column:consumer_scope;type:text;not null"`
	// EventID 为所属事件标识。
	EventID string `gorm:"column:event_id;type:uuid;not null"`
	// AttemptNo 为订阅内递增尝试序号。
	AttemptNo int32 `gorm:"column:attempt_no;type:integer;not null"`
	// ClaimToken 为本次尝试持有的租约令牌。
	ClaimToken int64 `gorm:"column:claim_token;type:bigint;not null"`
	// ExecutorInstance 为执行实例标识。
	ExecutorInstance string `gorm:"column:executor_instance;type:text;not null;default:''"`
	// ExecutorRegion 为执行所在地区标识。
	ExecutorRegion string `gorm:"column:executor_region;type:text;not null;default:''"`
	// Status 为本次尝试状态；DUPLICATE 表示仅复用已提交结果，未重做业务。
	Status AttemptStatus `gorm:"column:status;type:text;not null"`
	// ErrorMessage 为失败或拒绝时的错误详情。
	ErrorMessage string `gorm:"column:error_message;type:text;not null;default:''"`
	// StartedAt 为尝试开始时间。
	StartedAt time.Time `gorm:"column:started_at;type:timestamptz;not null"`
	// FinishedAt 为尝试结束时间。
	FinishedAt *time.Time `gorm:"column:finished_at;type:timestamptz"`
	// DurationMs 为单次执行耗时（毫秒）。
	DurationMs int64 `gorm:"column:duration_ms;type:bigint;not null;default:0"`
}

func (AttemptRecord) TableName() string { return AttemptTableName }

// ExecutionFilter 描述按订阅、状态与时间范围查询执行记录的条件。
type ExecutionFilter struct {
	// SubscriptionID 为可选逻辑订阅标识精确过滤条件。
	SubscriptionID string
	// Statuses 为可选执行状态集合过滤条件。
	Statuses []Status
	// From 为可选更新时间下界（含）。
	From *time.Time
	// To 为可选更新时间上界（不含）。
	To *time.Time
	// Limit 为最多返回的记录条数（默认 50，上限 200）。
	Limit int
}

// QueryExecutions 按逻辑订阅、状态与时间范围查询持久化执行记录。
func QueryExecutions(ctx context.Context, db *sql.DB, filter ExecutionFilter) ([]Record, error) {
	if db == nil {
		return nil, errors.New("inbox: nil sql.DB")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	limit := filter.Limit
	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}

	var where []string
	var args []any
	argIdx := 1
	if strings.TrimSpace(filter.SubscriptionID) != "" {
		where = append(where, fmt.Sprintf("consumer_scope = $%d", argIdx))
		args = append(args, filter.SubscriptionID)
		argIdx++
	}
	if len(filter.Statuses) > 0 {
		placeholders := make([]string, 0, len(filter.Statuses))
		for _, st := range filter.Statuses {
			placeholders = append(placeholders, fmt.Sprintf("$%d", argIdx))
			args = append(args, string(st))
			argIdx++
		}
		where = append(where, fmt.Sprintf("status IN (%s)", strings.Join(placeholders, ",")))
	}
	if filter.From != nil {
		where = append(where, fmt.Sprintf("updated_at >= $%d", argIdx))
		args = append(args, filter.From.UTC())
		argIdx++
	}
	if filter.To != nil {
		where = append(where, fmt.Sprintf("updated_at <= $%d", argIdx))
		args = append(args, filter.To.UTC())
		argIdx++
	}

	query := `
		SELECT consumer_scope, event_id, event_type, handler_mode, status,
		       result_revision, result_code, result_summary, result_ref,
		       claim_token, owner_instance, owner_region, locked_until, processed_at,
		       last_error, created_at, updated_at
		FROM sys_inbox`
	if len(where) > 0 {
		query += " WHERE " + strings.Join(where, " AND ")
	}
	query += fmt.Sprintf(" ORDER BY updated_at DESC LIMIT $%d", argIdx)
	args = append(args, limit)

	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("inbox: query executions: %w", err)
	}
	defer rows.Close()

	var out []Record
	for rows.Next() {
		var rec Record
		var mode, status string
		var lu, pa sql.NullTime
		if err := rows.Scan(
			&rec.ConsumerScope, &rec.EventID, &rec.EventType, &mode, &status,
			&rec.ResultRevision, &rec.ResultCode, &rec.ResultSummary, &rec.ResultRef,
			&rec.ClaimToken, &rec.OwnerInstance, &rec.OwnerRegion, &lu, &pa,
			&rec.LastError, &rec.CreatedAt, &rec.UpdatedAt,
		); err != nil {
			return nil, fmt.Errorf("inbox: scan execution: %w", err)
		}
		rec.HandlerMode = event.HandlerMode(mode)
		rec.Status = Status(status)
		if lu.Valid {
			t := lu.Time.UTC()
			rec.LockedUntil = &t
		}
		if pa.Valid {
			t := pa.Time.UTC()
			rec.ProcessedAt = &t
		}
		out = append(out, rec)
	}
	return out, rows.Err()
}

// ListAttempts 查询指定订阅与事件的全部尝试记录（按尝试序号升序）。
func ListAttempts(ctx context.Context, db *sql.DB, subscriptionID, eventID string) ([]AttemptRecord, error) {
	if db == nil {
		return nil, errors.New("inbox: nil sql.DB")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	rows, err := db.QueryContext(ctx, `
		SELECT id, consumer_scope, event_id, attempt_no, claim_token,
		       executor_instance, executor_region, status, error_message,
		       started_at, finished_at, duration_ms
		FROM sys_event_execution_attempt
		WHERE consumer_scope = $1 AND event_id = $2
		ORDER BY attempt_no ASC
	`, subscriptionID, eventID)
	if err != nil {
		return nil, fmt.Errorf("inbox: list attempts: %w", err)
	}
	defer rows.Close()

	var out []AttemptRecord
	for rows.Next() {
		var rec AttemptRecord
		var status string
		var finished sql.NullTime
		if err := rows.Scan(
			&rec.ID, &rec.ConsumerScope, &rec.EventID, &rec.AttemptNo, &rec.ClaimToken,
			&rec.ExecutorInstance, &rec.ExecutorRegion, &status, &rec.ErrorMessage,
			&rec.StartedAt, &finished, &rec.DurationMs,
		); err != nil {
			return nil, fmt.Errorf("inbox: scan attempt: %w", err)
		}
		rec.Status = AttemptStatus(status)
		if finished.Valid {
			t := finished.Time.UTC()
			rec.FinishedAt = &t
		}
		out = append(out, rec)
	}
	return out, rows.Err()
}
