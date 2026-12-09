package saga

import (
	"time"

	"github.com/fireflycore/go-event-driven/event"
)

const (
	// InstanceTableName 为 Saga 编排实例标准表名（迁移 0003）。
	InstanceTableName = "sys_saga_instance"
	// StepTableName 为 Saga DAG 节点状态标准表名（迁移 0003）。
	StepTableName = "sys_saga_step"
	// ParticipantStepTableName 为 Saga 参与方本地步骤仲裁标准表名（迁移 0003）。
	ParticipantStepTableName = "sys_saga_participant_step"
)

// InstanceStatus 表示 Saga 全局实例状态。
type InstanceStatus string

const (
	// StatusRunning 表示正向 DAG 正在推进或等待参与方结果。
	StatusRunning InstanceStatus = "RUNNING"
	// StatusSucceeded 表示全部必要节点均已 APPLIED，全局成功。
	StatusSucceeded InstanceStatus = "SUCCEEDED"
	// StatusCompensating 表示已停止派发新后续节点，正在收口在途/未知节点并按反向依赖补偿已提交节点。
	StatusCompensating InstanceStatus = "COMPENSATING"
	// StatusCompensated 表示全部已提交节点已完成补偿、其余在途/未决节点已确认取消或未生效。
	StatusCompensated InstanceStatus = "COMPENSATED"
	// StatusManualRequired 表示补偿失败、未知结果无法自动收口或超限，需要人工介入，绝不伪报已补偿。
	StatusManualRequired InstanceStatus = "MANUAL_REQUIRED"
)

// IsTerminal 返回实例是否已到达终态（前台 Wait 可返回）。
func (s InstanceStatus) IsTerminal() bool {
	return s == StatusSucceeded || s == StatusCompensated || s == StatusManualRequired
}

// StepKind 区分发起方本地步骤与跨服务消息参与步骤。
type StepKind string

const (
	// StepKindLocal 表示在编排器所在应用本地数据库事务内执行与补偿的步骤。
	StepKindLocal StepKind = "LOCAL"
	// StepKindRemote 表示通过可靠 COMMAND / REPLY 消息驱动的远端参与方步骤。
	StepKindRemote StepKind = "REMOTE"
)

// StepStatus 表示编排器视角下单个 DAG 节点的状态。
type StepStatus string

const (
	StepPending            StepStatus = "PENDING"
	StepDispatched         StepStatus = "DISPATCHED"
	StepApplied            StepStatus = "APPLIED"
	StepRejected           StepStatus = "REJECTED"
	StepUnknown            StepStatus = "UNKNOWN"
	StepSkipped            StepStatus = "SKIPPED"
	StepCompensating       StepStatus = "COMPENSATING"
	StepCompensated        StepStatus = "COMPENSATED"
	StepCancelled          StepStatus = "CANCELLED"
	StepCompensationFailed StepStatus = "COMPENSATION_FAILED"
)

// IsCompensationSettled 返回在补偿阶段该节点是否已收口（允许其前置依赖开始反向补偿）。
func (s StepStatus) IsCompensationSettled() bool {
	return s == StepRejected || s == StepSkipped || s == StepCompensated || s == StepCancelled
}

// ParticipantStatus 表示参与方本地 sys_saga_participant_step 的权威仲裁状态。
type ParticipantStatus string

const (
	ParticipantApplied            ParticipantStatus = "APPLIED"
	ParticipantRejected           ParticipantStatus = "REJECTED"
	ParticipantUnknown            ParticipantStatus = "UNKNOWN"
	ParticipantCancelled          ParticipantStatus = "CANCELLED"
	ParticipantCompensated        ParticipantStatus = "COMPENSATED"
	ParticipantCompensationFailed ParticipantStatus = "COMPENSATION_FAILED"
)

// Instance 表示持久化 Saga 实例及各节点状态的只读快照。
type Instance struct {
	ID                 string         `json:"id"`
	OperationID        string         `json:"operation_id"`
	IdempotencyKey     string         `json:"idempotency_key"`
	WorkflowName       string         `json:"workflow_name"`
	WorkflowVersion    int            `json:"workflow_version"`
	StateSchemaVersion int            `json:"state_schema_version"`
	OrchestratorAppID  string         `json:"orchestrator_app_id"`
	TenantID           string         `json:"tenant_id,omitempty"`
	GlobalScope        bool           `json:"global_scope,omitempty"`
	Status             InstanceStatus `json:"status"`
	RequestDigest      string         `json:"request_digest"`
	InputPayload       []byte         `json:"input_payload,omitempty"`
	StateVersion       int64          `json:"state_version"`
	ClaimToken         int64          `json:"claim_token"`
	LockedUntil        *time.Time     `json:"locked_until,omitempty"`
	NextWakeAt         time.Time      `json:"next_wake_at"`
	FailureStep        string         `json:"failure_step,omitempty"`
	FailureCode        string         `json:"failure_code,omitempty"`
	LastError          string         `json:"last_error,omitempty"`
	CreatedAt          time.Time      `json:"created_at"`
	UpdatedAt          time.Time      `json:"updated_at"`
	CompletedAt        *time.Time     `json:"completed_at,omitempty"`
	Steps              []StepState    `json:"steps,omitempty"`
}

// Scope 还原该实例显式绑定的事实作用域。
func (i Instance) Scope() event.Scope {
	if i.GlobalScope {
		return event.GlobalScope()
	}
	return event.TenantScope(i.TenantID)
}

// StepByName 按节点名查找只读节点状态快照。
func (i Instance) StepByName(name string) (StepState, bool) {
	for _, st := range i.Steps {
		if st.StepName == name {
			return st, true
		}
	}
	return StepState{}, false
}

// StepState 表示编排器持久化的单个 DAG 节点快照。
type StepState struct {
	ID                 string          `json:"id"`
	SagaID             string          `json:"saga_id"`
	StepName           string          `json:"step_name"`
	StepID             string          `json:"step_id"`
	StepKind           StepKind        `json:"step_kind"`
	Transport          StepTransport   `json:"transport,omitempty"`
	RPCBinding         string          `json:"rpc_binding,omitempty"`
	DispatchToken      int64           `json:"dispatch_token,omitempty"`
	StepOrder          int             `json:"step_order"`
	DependsOn          []string        `json:"depends_on"`
	Participant        string          `json:"participant,omitempty"`
	ExpectedSourceApp  string          `json:"expected_source_app,omitempty"`
	CommandEventType   string          `json:"command_event_type,omitempty"`
	ReplyEventType     string          `json:"reply_event_type,omitempty"`
	Status             StepStatus      `json:"status"`
	RequestDigest      string          `json:"request_digest,omitempty"`
	InputPayload       []byte          `json:"input_payload,omitempty"`
	Ownership          OwnershipResult `json:"ownership_result,omitempty"`
	ResourceVersion    uint64          `json:"resource_version,omitempty"`
	ResultPayload      []byte          `json:"result_payload,omitempty"`
	ForwardAttempts    int             `json:"forward_attempts"`
	CompensateAttempts int             `json:"compensate_attempts"`
	ProbeAttempts      int             `json:"probe_attempts"`
	NextActionAt       *time.Time      `json:"next_action_at,omitempty"`
	TimeoutAt          *time.Time      `json:"timeout_at,omitempty"`
	ErrorCode          string          `json:"error_code,omitempty"`
	LastError          string          `json:"last_error,omitempty"`
	CreatedAt          time.Time       `json:"created_at"`
	UpdatedAt          time.Time       `json:"updated_at"`
}

// ParticipantStepRecord 表示参与方本地 sys_saga_participant_step 的持久化记录。
type ParticipantStepRecord struct {
	ParticipantScope    string            `json:"participant_scope"`
	OperationID         string            `json:"operation_id"`
	StepID              string            `json:"step_id"`
	SagaID              string            `json:"saga_id"`
	WorkflowName        string            `json:"workflow_name"`
	WorkflowVersion     int               `json:"workflow_version"`
	StepName            string            `json:"step_name"`
	OrchestratorAppID   string            `json:"orchestrator_app_id"`
	TenantID            string            `json:"tenant_id,omitempty"`
	GlobalScope         bool              `json:"global_scope,omitempty"`
	Status              ParticipantStatus `json:"status"`
	RequestDigest       string            `json:"request_digest"`
	RequestPayload      []byte            `json:"request_payload,omitempty"`
	Ownership           OwnershipResult   `json:"ownership_result,omitempty"`
	ResourceVersion     uint64            `json:"resource_version,omitempty"`
	ResultPayload       []byte            `json:"result_payload,omitempty"`
	CompensationPayload []byte            `json:"compensation_payload,omitempty"`
	ErrorCode           string            `json:"error_code,omitempty"`
	ErrorMessage        string            `json:"error_message,omitempty"`
	ReplyAttempt        int               `json:"reply_attempt"`
	CreatedAt           time.Time         `json:"created_at"`
	UpdatedAt           time.Time         `json:"updated_at"`
}

// ClaimedSaga 表示恢复 Worker 通过租约抢占取得的带 Fencing 令牌的待推进实例。
type ClaimedSaga struct {
	SagaID       string
	ClaimToken   int64
	StateVersion int64
	LockedUntil  time.Time
}
