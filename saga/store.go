package saga

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/gormx/tx"
	"gorm.io/gorm"
)

// TxManager 抽象复用 gormx/tx 的本地事务、活跃句柄与提交后回调能力。
// *gormx/tx.Manager 直接实现本接口。
type TxManager interface {
	InTx(ctx context.Context, fn func(txCtx context.Context) error) error
	InSavepoint(ctx context.Context, fn func(scopeCtx context.Context) error) error
	TxDB(ctx context.Context) (*gorm.DB, error)
	DB(ctx context.Context) (*gorm.DB, error)
	RegisterAfterCommit(ctx context.Context, fn func(context.Context)) error
}

var _ TxManager = (*tx.Manager)(nil)

type instanceRow struct {
	ID                 string     `gorm:"column:id;primaryKey"`
	OperationID        string     `gorm:"column:operation_id"`
	IdempotencyKey     string     `gorm:"column:idempotency_key"`
	WorkflowName       string     `gorm:"column:workflow_name"`
	WorkflowVersion    int        `gorm:"column:workflow_version"`
	StateSchemaVersion int        `gorm:"column:state_schema_version"`
	OrchestratorAppID  string     `gorm:"column:orchestrator_app_id"`
	TenantID           string     `gorm:"column:tenant_id"`
	GlobalScope        bool       `gorm:"column:global_scope"`
	Status             string     `gorm:"column:status"`
	RequestDigest      string     `gorm:"column:request_digest"`
	InputPayload       []byte     `gorm:"column:input_payload"`
	StateVersion       int64      `gorm:"column:state_version"`
	ClaimToken         int64      `gorm:"column:claim_token"`
	LockedUntil        *time.Time `gorm:"column:locked_until"`
	NextWakeAt         time.Time  `gorm:"column:next_wake_at"`
	FailureStep        string     `gorm:"column:failure_step"`
	FailureCode        string     `gorm:"column:failure_code"`
	LastError          string     `gorm:"column:last_error"`
	CreatedAt          time.Time  `gorm:"column:created_at"`
	UpdatedAt          time.Time  `gorm:"column:updated_at"`
	CompletedAt        *time.Time `gorm:"column:completed_at"`
}

func (instanceRow) TableName() string { return InstanceTableName }

func (r instanceRow) toModel(steps []StepState) Instance {
	return Instance{
		ID:                 r.ID,
		OperationID:        r.OperationID,
		IdempotencyKey:     r.IdempotencyKey,
		WorkflowName:       r.WorkflowName,
		WorkflowVersion:    r.WorkflowVersion,
		StateSchemaVersion: r.StateSchemaVersion,
		OrchestratorAppID:  r.OrchestratorAppID,
		TenantID:           r.TenantID,
		GlobalScope:        r.GlobalScope,
		Status:             InstanceStatus(r.Status),
		RequestDigest:      r.RequestDigest,
		InputPayload:       append([]byte(nil), r.InputPayload...),
		StateVersion:       r.StateVersion,
		ClaimToken:         r.ClaimToken,
		LockedUntil:        cloneTimePtr(r.LockedUntil),
		NextWakeAt:         r.NextWakeAt.UTC(),
		FailureStep:        r.FailureStep,
		FailureCode:        r.FailureCode,
		LastError:          r.LastError,
		CreatedAt:          r.CreatedAt.UTC(),
		UpdatedAt:          r.UpdatedAt.UTC(),
		CompletedAt:        cloneTimePtr(r.CompletedAt),
		Steps:              steps,
	}
}

type stepRow struct {
	ID                 string     `gorm:"column:id;primaryKey"`
	SagaID             string     `gorm:"column:saga_id"`
	StepName           string     `gorm:"column:step_name"`
	StepID             string     `gorm:"column:step_id"`
	StepKind           string     `gorm:"column:step_kind"`
	Transport          string     `gorm:"column:transport"`
	RPCBinding         string     `gorm:"column:rpc_binding"`
	DispatchToken      int64      `gorm:"column:dispatch_token"`
	StepOrder          int        `gorm:"column:step_order"`
	DependsOn          []byte     `gorm:"column:depends_on"`
	Participant        string     `gorm:"column:participant"`
	ExpectedSourceApp  string     `gorm:"column:expected_source_app"`
	CommandEventType   string     `gorm:"column:command_event_type"`
	ReplyEventType     string     `gorm:"column:reply_event_type"`
	Status             string     `gorm:"column:status"`
	RequestDigest      string     `gorm:"column:request_digest"`
	InputPayload       []byte     `gorm:"column:input_payload"`
	OwnershipResult    string     `gorm:"column:ownership_result"`
	ResourceVersion    int64      `gorm:"column:resource_version"`
	ResultPayload      []byte     `gorm:"column:result_payload"`
	ForwardAttempts    int        `gorm:"column:forward_attempts"`
	CompensateAttempts int        `gorm:"column:compensate_attempts"`
	ProbeAttempts      int        `gorm:"column:probe_attempts"`
	NextActionAt       *time.Time `gorm:"column:next_action_at"`
	TimeoutAt          *time.Time `gorm:"column:timeout_at"`
	ErrorCode          string     `gorm:"column:error_code"`
	LastError          string     `gorm:"column:last_error"`
	CreatedAt          time.Time  `gorm:"column:created_at"`
	UpdatedAt          time.Time  `gorm:"column:updated_at"`
}

func (stepRow) TableName() string { return StepTableName }

func (r stepRow) toModel() (StepState, error) {
	var deps []string
	if len(r.DependsOn) > 0 {
		if err := json.Unmarshal(r.DependsOn, &deps); err != nil {
			return StepState{}, fmt.Errorf("saga: decode depends_on for step %s: %w", r.StepName, err)
		}
	}
	resVer, err := event.FromSignedVersion(r.ResourceVersion)
	if err != nil {
		return StepState{}, err
	}
	transport := StepTransport(r.Transport)
	if StepKind(r.StepKind) == StepKindRemote && transport == "" {
		transport = TransportMessage
	}
	return StepState{
		ID:                 r.ID,
		SagaID:             r.SagaID,
		StepName:           r.StepName,
		StepID:             r.StepID,
		StepKind:           StepKind(r.StepKind),
		Transport:          transport,
		RPCBinding:         r.RPCBinding,
		DispatchToken:      r.DispatchToken,
		StepOrder:          r.StepOrder,
		DependsOn:          deps,
		Participant:        r.Participant,
		ExpectedSourceApp:  r.ExpectedSourceApp,
		CommandEventType:   r.CommandEventType,
		ReplyEventType:     r.ReplyEventType,
		Status:             StepStatus(r.Status),
		RequestDigest:      r.RequestDigest,
		InputPayload:       append([]byte(nil), r.InputPayload...),
		Ownership:          OwnershipResult(r.OwnershipResult),
		ResourceVersion:    resVer,
		ResultPayload:      append([]byte(nil), r.ResultPayload...),
		ForwardAttempts:    r.ForwardAttempts,
		CompensateAttempts: r.CompensateAttempts,
		ProbeAttempts:      r.ProbeAttempts,
		NextActionAt:       cloneTimePtr(r.NextActionAt),
		TimeoutAt:          cloneTimePtr(r.TimeoutAt),
		ErrorCode:          r.ErrorCode,
		LastError:          r.LastError,
		CreatedAt:          r.CreatedAt.UTC(),
		UpdatedAt:          r.UpdatedAt.UTC(),
	}, nil
}

type participantStepRow struct {
	ParticipantScope    string    `gorm:"column:participant_scope;primaryKey"`
	OperationID         string    `gorm:"column:operation_id;primaryKey"`
	StepID              string    `gorm:"column:step_id;primaryKey"`
	SagaID              string    `gorm:"column:saga_id"`
	WorkflowName        string    `gorm:"column:workflow_name"`
	WorkflowVersion     int       `gorm:"column:workflow_version"`
	StepName            string    `gorm:"column:step_name"`
	OrchestratorAppID   string    `gorm:"column:orchestrator_app_id"`
	TenantID            string    `gorm:"column:tenant_id"`
	GlobalScope         bool      `gorm:"column:global_scope"`
	Status              string    `gorm:"column:status"`
	RequestDigest       string    `gorm:"column:request_digest"`
	RequestPayload      []byte    `gorm:"column:request_payload"`
	OwnershipResult     string    `gorm:"column:ownership_result"`
	ResourceVersion     int64     `gorm:"column:resource_version"`
	ResultPayload       []byte    `gorm:"column:result_payload"`
	CompensationPayload []byte    `gorm:"column:compensation_payload"`
	ErrorCode           string    `gorm:"column:error_code"`
	ErrorMessage        string    `gorm:"column:error_message"`
	ReplyAttempt        int       `gorm:"column:reply_attempt"`
	CreatedAt           time.Time `gorm:"column:created_at"`
	UpdatedAt           time.Time `gorm:"column:updated_at"`
}

func (participantStepRow) TableName() string { return ParticipantStepTableName }

func (r participantStepRow) toModel() (ParticipantStepRecord, error) {
	resVer, err := event.FromSignedVersion(r.ResourceVersion)
	if err != nil {
		return ParticipantStepRecord{}, err
	}
	return ParticipantStepRecord{
		ParticipantScope:    r.ParticipantScope,
		OperationID:         r.OperationID,
		StepID:              r.StepID,
		SagaID:              r.SagaID,
		WorkflowName:        r.WorkflowName,
		WorkflowVersion:     r.WorkflowVersion,
		StepName:            r.StepName,
		OrchestratorAppID:   r.OrchestratorAppID,
		TenantID:            r.TenantID,
		GlobalScope:         r.GlobalScope,
		Status:              ParticipantStatus(r.Status),
		RequestDigest:       r.RequestDigest,
		RequestPayload:      append([]byte(nil), r.RequestPayload...),
		Ownership:           OwnershipResult(r.OwnershipResult),
		ResourceVersion:     resVer,
		ResultPayload:       append([]byte(nil), r.ResultPayload...),
		CompensationPayload: append([]byte(nil), r.CompensationPayload...),
		ErrorCode:           r.ErrorCode,
		ErrorMessage:        r.ErrorMessage,
		ReplyAttempt:        r.ReplyAttempt,
		CreatedAt:           r.CreatedAt.UTC(),
		UpdatedAt:           r.UpdatedAt.UTC(),
	}, nil
}

func cloneTimePtr(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	cp := t.UTC()
	return &cp
}

func loadStepsInDB(db *gorm.DB, sagaID string) ([]StepState, error) {
	var rows []stepRow
	if err := db.Raw(`
		SELECT id, saga_id, step_name, step_id, step_kind, transport, rpc_binding, dispatch_token,
		       step_order, depends_on,
		       participant, expected_source_app, command_event_type, reply_event_type,
		       status, request_digest, input_payload, ownership_result, resource_version,
		       result_payload, forward_attempts, compensate_attempts, probe_attempts,
		       next_action_at, timeout_at, error_code, last_error, created_at, updated_at
		FROM sys_saga_step
		WHERE saga_id = ?
		ORDER BY step_order ASC`, sagaID).Scan(&rows).Error; err != nil {
		return nil, fmt.Errorf("saga: query steps for %s: %w", sagaID, err)
	}
	out := make([]StepState, 0, len(rows))
	for _, r := range rows {
		st, err := r.toModel()
		if err != nil {
			return nil, err
		}
		out = append(out, st)
	}
	return out, nil
}

func updateStepInTx(txDB *gorm.DB, st StepState, now time.Time) error {
	resVer, err := event.ToSignedVersion(st.ResourceVersion)
	if err != nil {
		return err
	}
	res := txDB.Exec(`
		UPDATE sys_saga_step
		SET status = ?,
		    dispatch_token = ?,
		    request_digest = ?,
		    input_payload = ?,
		    ownership_result = ?,
		    resource_version = ?,
		    result_payload = ?,
		    forward_attempts = ?,
		    compensate_attempts = ?,
		    probe_attempts = ?,
		    next_action_at = ?,
		    timeout_at = ?,
		    error_code = ?,
		    last_error = ?,
		    updated_at = ?
		WHERE id = ?`,
		string(st.Status),
		st.DispatchToken,
		st.RequestDigest,
		st.InputPayload,
		string(st.Ownership),
		resVer,
		st.ResultPayload,
		st.ForwardAttempts,
		st.CompensateAttempts,
		st.ProbeAttempts,
		st.NextActionAt,
		st.TimeoutAt,
		st.ErrorCode,
		st.LastError,
		now.UTC(),
		st.ID,
	)
	if res.Error != nil {
		return fmt.Errorf("saga: update step %s: %w", st.StepName, res.Error)
	}
	if res.RowsAffected != 1 {
		return fmt.Errorf("saga: step %s update affected %d rows", st.StepName, res.RowsAffected)
	}
	return nil
}

func loadInstanceByQuery(db *gorm.DB, query string, args ...any) (*Instance, error) {
	var row instanceRow
	res := db.Raw(query, args...).Scan(&row)
	if res.Error != nil {
		return nil, res.Error
	}
	if res.RowsAffected == 0 || row.ID == "" {
		return nil, ErrSagaNotFound
	}
	steps, err := loadStepsInDB(db, row.ID)
	if err != nil {
		return nil, err
	}
	inst := row.toModel(steps)
	return &inst, nil
}

func lockInstanceByID(txDB *gorm.DB, sagaID string) (instanceRow, error) {
	var row instanceRow
	res := txDB.Raw(`
		SELECT id, operation_id, idempotency_key, workflow_name, workflow_version, state_schema_version,
		       orchestrator_app_id, tenant_id, global_scope, status, request_digest, input_payload,
		       state_version, claim_token, locked_until, next_wake_at, failure_step, failure_code,
		       last_error, created_at, updated_at, completed_at
		FROM sys_saga_instance
		WHERE id = ?
		FOR UPDATE`, sagaID).Scan(&row)
	if res.Error != nil {
		return instanceRow{}, res.Error
	}
	if res.RowsAffected == 0 || row.ID == "" {
		return instanceRow{}, ErrSagaNotFound
	}
	return row, nil
}

func lockInstanceByClaim(txDB *gorm.DB, sagaID string, claimToken int64) (instanceRow, error) {
	var row instanceRow
	res := txDB.Raw(`
		SELECT id, operation_id, idempotency_key, workflow_name, workflow_version, state_schema_version,
		       orchestrator_app_id, tenant_id, global_scope, status, request_digest, input_payload,
		       state_version, claim_token, locked_until, next_wake_at, failure_step, failure_code,
		       last_error, created_at, updated_at, completed_at
		FROM sys_saga_instance
		WHERE id = ? AND claim_token = ?
		FOR UPDATE`, sagaID, claimToken).Scan(&row)
	if res.Error != nil {
		return instanceRow{}, res.Error
	}
	if res.RowsAffected == 0 || row.ID == "" {
		return instanceRow{}, ErrLeaseLost
	}
	return row, nil
}

func insertStepInTx(txDB *gorm.DB, st StepState, now time.Time) error {
	deps := st.DependsOn
	if deps == nil {
		deps = []string{}
	}
	depsJSON, err := json.Marshal(deps)
	if err != nil {
		return fmt.Errorf("saga: marshal depends_on for step %s: %w", st.StepName, err)
	}
	resVer, err := event.ToSignedVersion(st.ResourceVersion)
	if err != nil {
		return err
	}
	transport := string(st.Transport)
	if st.StepKind == StepKindRemote && transport == "" {
		transport = string(TransportMessage)
	}
	return txDB.Exec(`
		INSERT INTO sys_saga_step (
			id, saga_id, step_name, step_id, step_kind, transport, rpc_binding, dispatch_token,
			step_order, depends_on,
			participant, expected_source_app, command_event_type, reply_event_type,
			status, request_digest, input_payload, ownership_result, resource_version,
			result_payload, forward_attempts, compensate_attempts, probe_attempts,
			next_action_at, timeout_at, error_code, last_error, created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?::jsonb, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		st.ID,
		st.SagaID,
		st.StepName,
		st.StepID,
		string(st.StepKind),
		transport,
		st.RPCBinding,
		st.DispatchToken,
		st.StepOrder,
		string(depsJSON),
		st.Participant,
		st.ExpectedSourceApp,
		st.CommandEventType,
		st.ReplyEventType,
		string(st.Status),
		st.RequestDigest,
		st.InputPayload,
		string(st.Ownership),
		resVer,
		st.ResultPayload,
		st.ForwardAttempts,
		st.CompensateAttempts,
		st.ProbeAttempts,
		st.NextActionAt,
		st.TimeoutAt,
		st.ErrorCode,
		st.LastError,
		now.UTC(),
		now.UTC(),
	).Error
}

func isDuplicateKeyError(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, gorm.ErrDuplicatedKey)
}
