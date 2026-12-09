package saga

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/inbox"
	"github.com/fireflycore/go-event-driven/outbox"
	"gorm.io/gorm"
)

// ExecuteRequest 是参与方正向步骤业务处理函数的输入。
type ExecuteRequest struct {
	SagaID            string
	OperationID       string
	WorkflowName      string
	WorkflowVersion   int
	StepName          string
	StepID            string
	Participant       string
	OrchestratorAppID string
	Scope             event.Scope
	RequestDigest     string
	Payload           []byte // 规范化后的 JSON 输入，与编排器本地步骤及消息摘要一致。
	Attempt           int
}

// CompensateRequest 是参与方补偿步骤业务处理函数的输入，携带本地已提交的正向业务结果与所有权元数据。
type CompensateRequest struct {
	SagaID            string
	OperationID       string
	WorkflowName      string
	WorkflowVersion   int
	StepName          string
	StepID            string
	Participant       string
	OrchestratorAppID string
	Scope             event.Scope
	RequestDigest     string
	OriginalPayload   []byte
	Ownership         OwnershipResult
	ResourceVersion   uint64
	ForwardResult     []byte
	Attempt           int
}

// ExecuteFunc 在参与方本地事务上下文中执行正向业务动作。
// 成功返回 StepOutput（含 Ownership / ResourceVersion / Payload）；
// 确定业务拒绝返回 Reject(...) 或 Rejected(...)；
// 结果不确定返回 Unknown(...)；
// 普通错误视为可重试故障，整事务回滚交由调用方或消费重试。
type ExecuteFunc func(txCtx context.Context, req ExecuteRequest) (StepOutput, error)

func validateStepOutput(out StepOutput, err error) error {
	if err != nil {
		return err
	}
	if out.Rejected {
		return Reject(out.RejectCode, out.RejectMessage)
	}
	return out.Ownership.Validate()
}

// CompensateFunc 在参与方本地事务上下文中执行业务撤销动作。
// 仅在正向已 APPLIED 时调用；补偿应只撤销本次操作产生且仍归本操作所有的效果，保护并发修改与共享资源。
// 确定不可自动修复返回 FailCompensation(...)；普通错误回滚保留补偿进度并重试。
type CompensateFunc func(txCtx context.Context, req CompensateRequest) error

// ParticipantStep 描述消息传输参与方实现的一个逻辑 Saga 步骤（兼容 v0.0.3 入口）。
type ParticipantStep struct {
	// WorkflowName 绑定的流程名；为空时仅按 CommandEventType + StepName 匹配（仅限消息兼容路径）。
	WorkflowName string
	// WorkflowVersion 绑定的流程版本；0 表示匹配该流程任意版本（仅限消息兼容路径）。
	WorkflowVersion int
	// StepName 绑定的流程节点名（必填）。
	StepName string
	// Participant 逻辑参与方标识（可选；非空时校验与命令中 participant 一致）。
	Participant string
	// CommandEventType 接收该步骤命令的 SemanticsCommand 事件类型（必填）。
	CommandEventType string
	// ReplyEventType 回传结果的 SemanticsReply 事件类型（必填）。
	ReplyEventType string
	// Execute 本地正向执行函数（必填）。
	Execute ExecuteFunc
	// Compensate 本地补偿函数（必填）。
	Compensate CompensateFunc
}

// RPCParticipantStep 描述通过 RPC 入口接收的 Saga 参与方步骤。
// 强制显式流程名、正版本号、步骤名与逻辑参与者，不扩大旧消息通配语义，不要求任何事件描述符或 Outbox。
type RPCParticipantStep struct {
	WorkflowName    string
	WorkflowVersion int
	StepName        string
	// StepID 可选；非空时严格核验命令 step_id 一致。
	StepID string
	// Participant 必填：与编排器 StepSpec.Participant 一致的逻辑参与方标识。
	Participant string
	// AllowedCallers 可选：允许调用的已认证 OrchestratorAppID 白名单。
	AllowedCallers []string
	Execute        ExecuteFunc
	Compensate     CompensateFunc
}

type participantRouteKey struct {
	commandEventType string
	workflowName     string
	workflowVersion  int
	stepName         string
}

type rpcParticipantRouteKey struct {
	workflowName    string
	workflowVersion int
	stepName        string
	participant     string
}

type compiledRPCStep struct {
	step           RPCParticipantStep
	allowedCallers map[string]struct{}
}

// ParticipantOption 配置参与方运行器的可选参数。
type ParticipantOption func(*Participant)

// WithParticipantClock 注入自定义时钟，便于确定性测试。
func WithParticipantClock(now func() time.Time) ParticipantOption {
	return func(p *Participant) {
		if now != nil {
			p.now = now
		}
	}
}

// WithParticipantOutbox 为中立构造的参与方注入事务 Outbox（仅当同时承接消息传输命令时需要）。
func WithParticipantOutbox(ob outbox.Outbox) ParticipantOption {
	return func(p *Participant) {
		if ob != nil {
			p.outbox = ob
		}
	}
}

// Participant 负责参与方本地步骤仲裁（sys_saga_participant_step）、幂等去重、
// 确定业务拒绝受控回滚，并共用内核同时支持消息（HandleCommand）与 RPC（HandleRPC）两种接收入口。
type Participant struct {
	txMgr            TxManager
	outbox           outbox.Outbox
	participantScope string
	now              func() time.Time

	mu        sync.RWMutex
	routes    map[participantRouteKey]ParticipantStep
	rpcRoutes map[rpcParticipantRouteKey]compiledRPCStep
}

// NewParticipant 创建消息传输兼容的 Saga 参与方执行器（保持 v0.0.3 对 nil Outbox 返回 ErrNilOutbox 的行为）。
func NewParticipant(txMgr TxManager, ob outbox.Outbox, participantScope string, opts ...ParticipantOption) (*Participant, error) {
	if txMgr == nil {
		return nil, ErrNilTxManager
	}
	if ob == nil {
		return nil, ErrNilOutbox
	}
	combined := make([]ParticipantOption, 0, len(opts)+1)
	combined = append(combined, WithParticipantOutbox(ob))
	combined = append(combined, opts...)
	return NewStepParticipant(txMgr, participantScope, combined...)
}

// NewStepParticipant 创建传输中立的 Saga 参与方执行器：
// 纯 RPC 参与方无需传入 Outbox；如需同时承接消息命令，可通过 WithParticipantOutbox 注入。
func NewStepParticipant(txMgr TxManager, participantScope string, opts ...ParticipantOption) (*Participant, error) {
	if txMgr == nil {
		return nil, ErrNilTxManager
	}
	if strings.TrimSpace(participantScope) == "" || strings.ContainsAny(participantScope, " \t\r\n") {
		return nil, fmt.Errorf("%w: participant_scope is required without whitespace", ErrInvalidConfig)
	}
	p := &Participant{
		txMgr:            txMgr,
		participantScope: participantScope,
		now:              func() time.Time { return time.Now().UTC() },
		routes:           make(map[participantRouteKey]ParticipantStep),
		rpcRoutes:        make(map[rpcParticipantRouteKey]compiledRPCStep),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(p)
		}
	}
	return p, nil
}

// Scope 返回参与方持久化仲裁使用的稳定逻辑职责标识。
func (p *Participant) Scope() string {
	if p == nil {
		return ""
	}
	return p.participantScope
}

// RegisterStep 注册消息传输参与方步骤（保持 v0.0.3 行为）。
func (p *Participant) RegisterStep(step ParticipantStep) error {
	if p == nil {
		return ErrInvalidConfig
	}
	step.WorkflowName = strings.TrimSpace(step.WorkflowName)
	step.StepName = strings.TrimSpace(step.StepName)
	step.Participant = strings.TrimSpace(step.Participant)
	step.CommandEventType = strings.TrimSpace(step.CommandEventType)
	step.ReplyEventType = strings.TrimSpace(step.ReplyEventType)
	if step.StepName == "" || step.CommandEventType == "" || step.ReplyEventType == "" {
		return fmt.Errorf("%w: step_name, command_event_type, and reply_event_type are required", ErrInvalidStep)
	}
	if step.WorkflowVersion < 0 {
		return fmt.Errorf("%w: workflow_version cannot be negative", ErrInvalidStep)
	}
	if step.Execute == nil || step.Compensate == nil {
		return fmt.Errorf("%w: participant step %q requires Execute and Compensate", ErrInvalidStep, step.StepName)
	}

	key := participantRouteKey{
		commandEventType: step.CommandEventType,
		workflowName:     step.WorkflowName,
		workflowVersion:  step.WorkflowVersion,
		stepName:         step.StepName,
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, dup := p.routes[key]; dup {
		return fmt.Errorf("%w: %+v", ErrDuplicateStep, key)
	}
	p.routes[key] = step
	return nil
}

// RegisterRPCStep 注册基于 (WorkflowName, WorkflowVersion, StepName, Participant) 精确路由的 RPC 参与步骤。
func (p *Participant) RegisterRPCStep(step RPCParticipantStep) error {
	if p == nil {
		return ErrInvalidConfig
	}
	step.WorkflowName = strings.TrimSpace(step.WorkflowName)
	step.StepName = strings.TrimSpace(step.StepName)
	step.StepID = strings.TrimSpace(step.StepID)
	step.Participant = strings.TrimSpace(step.Participant)
	if step.WorkflowName == "" || strings.ContainsAny(step.WorkflowName, " \t\r\n") {
		return fmt.Errorf("%w: RPC participant step requires explicit workflow_name without whitespace", ErrInvalidStep)
	}
	if step.WorkflowVersion <= 0 {
		return fmt.Errorf("%w: RPC participant step requires workflow_version > 0", ErrInvalidStep)
	}
	if step.StepName == "" || strings.ContainsAny(step.StepName, " \t\r\n:") {
		return fmt.Errorf("%w: RPC participant step requires valid step_name", ErrInvalidStep)
	}
	if step.StepID != "" && strings.ContainsAny(step.StepID, " \t\r\n") {
		return fmt.Errorf("%w: RPC participant step_id must not contain whitespace", ErrInvalidStep)
	}
	if step.Participant == "" || strings.ContainsAny(step.Participant, " \t\r\n") {
		return fmt.Errorf("%w: RPC participant step requires explicit participant without whitespace", ErrInvalidStep)
	}
	if step.Execute == nil || step.Compensate == nil {
		return fmt.Errorf("%w: RPC participant step %q requires Execute and Compensate", ErrInvalidStep, step.StepName)
	}

	var allowed map[string]struct{}
	if len(step.AllowedCallers) > 0 {
		allowed = make(map[string]struct{}, len(step.AllowedCallers))
		callers := make([]string, 0, len(step.AllowedCallers))
		for _, caller := range step.AllowedCallers {
			caller = strings.TrimSpace(caller)
			if err := event.ValidateRouteSlot("allowed_caller", caller); err != nil {
				return fmt.Errorf("%w: RPC participant step %q: %v", ErrInvalidStep, step.StepName, err)
			}
			if _, exists := allowed[caller]; !exists {
				allowed[caller] = struct{}{}
				callers = append(callers, caller)
			}
		}
		step.AllowedCallers = callers
	}

	key := rpcParticipantRouteKey{
		workflowName:    step.WorkflowName,
		workflowVersion: step.WorkflowVersion,
		stepName:        step.StepName,
		participant:     step.Participant,
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, dup := p.rpcRoutes[key]; dup {
		return fmt.Errorf("%w: rpc %+v", ErrDuplicateStep, key)
	}
	p.rpcRoutes[key] = compiledRPCStep{
		step:           step,
		allowedCallers: allowed,
	}
	return nil
}

func (p *Participant) lookupStep(cmdEventType, workflowName string, workflowVersion int, stepName string) (ParticipantStep, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	candidates := []participantRouteKey{
		{cmdEventType, workflowName, workflowVersion, stepName},
		{cmdEventType, workflowName, 0, stepName},
		{cmdEventType, "", 0, stepName},
	}
	for _, key := range candidates {
		if step, ok := p.routes[key]; ok {
			return step, nil
		}
	}
	return ParticipantStep{}, fmt.Errorf("%w: event=%q workflow=%s v%d step=%s",
		ErrStepNotRegistered, cmdEventType, workflowName, workflowVersion, stepName)
}

func (p *Participant) lookupRPCStep(workflowName string, workflowVersion int, stepName, participant string) (compiledRPCStep, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	key := rpcParticipantRouteKey{
		workflowName:    workflowName,
		workflowVersion: workflowVersion,
		stepName:        stepName,
		participant:     participant,
	}
	entry, ok := p.rpcRoutes[key]
	if !ok {
		return compiledRPCStep{}, fmt.Errorf("%w: rpc workflow=%s v%d step=%s participant=%s",
			ErrStepNotRegistered, workflowName, workflowVersion, stepName, participant)
	}
	return entry, nil
}

// GetStepRecord 只读查询参与方本地步骤仲裁记录（适用于审计、对账与故障验证）。
func (p *Participant) GetStepRecord(ctx context.Context, operationID, stepID string) (*ParticipantStepRecord, error) {
	if p == nil {
		return nil, ErrInvalidConfig
	}
	db, err := p.txMgr.DB(ctx)
	if err != nil {
		return nil, err
	}
	var row participantStepRow
	res := db.Raw(`
		SELECT participant_scope, operation_id, step_id, saga_id, workflow_name, workflow_version,
		       step_name, orchestrator_app_id, tenant_id, global_scope, status, request_digest,
		       request_payload, ownership_result, resource_version, result_payload, compensation_payload,
		       error_code, error_message, reply_attempt, created_at, updated_at
		FROM sys_saga_participant_step
		WHERE participant_scope = ? AND operation_id = ? AND step_id = ?`,
		p.participantScope, operationID, stepID,
	).Scan(&row)
	if res.Error != nil {
		return nil, res.Error
	}
	if res.RowsAffected == 0 {
		return nil, ErrSagaNotFound
	}
	rec, err := row.toModel()
	if err != nil {
		return nil, err
	}
	return &rec, nil
}

var _ inbox.TransactionalHandler = (*Participant)(nil).HandleCommand

// HandleCommand 作为 SemanticsCommand 的事务型消费处理器：
// 在当前本地数据库事务内调用共用仲裁内核，并将持久化结果原子写入 Outbox。
func (p *Participant) HandleCommand(txCtx context.Context, env *event.Envelope) error {
	if p == nil {
		return ErrInvalidConfig
	}
	if p.outbox == nil {
		return ErrNilOutbox
	}
	if env == nil {
		return fmt.Errorf("%w: nil envelope", ErrInvalidProtocol)
	}
	cmd, err := UnmarshalCommand(env.Payload)
	if err != nil {
		return err
	}
	if cmd.GlobalScope {
		if env.TenantID != "" {
			return fmt.Errorf("%w: global command carried tenant_id %q", ErrInvalidProtocol, env.TenantID)
		}
	} else if env.TenantID != cmd.TenantID {
		return fmt.Errorf("%w: envelope tenant %q != command tenant %q", ErrInvalidProtocol, env.TenantID, cmd.TenantID)
	}
	if cmd.OrchestratorAppID != env.SourceAppID {
		return fmt.Errorf("%w: command orchestrator_app_id %q != envelope source_app_id %q", ErrInvalidProtocol, cmd.OrchestratorAppID, env.SourceAppID)
	}

	step, err := p.lookupStep(env.EventType, cmd.WorkflowName, cmd.WorkflowVersion, cmd.StepName)
	if err != nil {
		return err
	}
	if step.Participant != "" && step.Participant != cmd.Participant {
		return fmt.Errorf("%w: command participant %q != registered %q", ErrInvalidProtocol, cmd.Participant, step.Participant)
	}
	if step.ReplyEventType != cmd.ReplyEventType {
		return fmt.Errorf("%w: command reply_event_type %q != registered %q", ErrInvalidProtocol, cmd.ReplyEventType, step.ReplyEventType)
	}

	txDB, err := p.txMgr.TxDB(txCtx)
	if err != nil {
		return err
	}
	reply, err := p.arbitrateInTx(txCtx, txDB, cmd, step.Execute, step.Compensate, p.now().UTC())
	if err != nil {
		return err
	}
	return p.appendReplyOutbox(txCtx, env.EventID, cmd, step.ReplyEventType, reply)
}

// HandleRPC 是参与方 RPC 服务入口，拥有本地物理事务提交边界：
// 1. 拒绝调用方传入未提交的外层数据库事务上下文，杜绝未提交结果冒充成功；
// 2. 校验经传输认证的调用方身份与可选租户、白名单及命令协议/摘要；
// 3. 在独立本地数据库事务内复用同一套仲裁、InSavepoint 回滚与结果落盘逻辑；
// 4. 仅在 PostgreSQL 物理 COMMIT 成功后返回持久化 ReplyMessage。
func (p *Participant) HandleRPC(ctx context.Context, req RPCRequest) (ReplyMessage, error) {
	if p == nil {
		return ReplyMessage{}, ErrInvalidConfig
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := inbox.RequireNoTransaction(ctx, p.txMgr); err != nil {
		return ReplyMessage{}, err
	}

	caller := strings.TrimSpace(req.AuthenticatedCallerAppID)
	if err := event.ValidateRouteSlot("authenticated_caller_app_id", caller); err != nil {
		return ReplyMessage{}, fmt.Errorf("%w: %v", ErrUntrustedCaller, err)
	}
	if err := ValidateRPCCommand(req.Command); err != nil {
		return ReplyMessage{}, err
	}
	cmd := req.Command
	cmd.Payload = normalizeJSONBytes(cmd.Payload)

	if cmd.OrchestratorAppID != caller {
		return ReplyMessage{}, fmt.Errorf("%w: authenticated caller %q != command orchestrator_app_id %q",
			ErrUntrustedCaller, caller, cmd.OrchestratorAppID)
	}
	if authTenant := strings.TrimSpace(req.AuthenticatedTenantID); authTenant != "" {
		if cmd.GlobalScope {
			return ReplyMessage{}, fmt.Errorf("%w: tenant-scoped caller %q cannot invoke global_scope command",
				ErrUntrustedCaller, authTenant)
		}
		if cmd.TenantID != authTenant {
			return ReplyMessage{}, fmt.Errorf("%w: authenticated tenant %q != command tenant %q",
				ErrUntrustedCaller, authTenant, cmd.TenantID)
		}
	}

	entry, err := p.lookupRPCStep(cmd.WorkflowName, cmd.WorkflowVersion, cmd.StepName, cmd.Participant)
	if err != nil {
		return ReplyMessage{}, err
	}
	if entry.step.StepID != "" && entry.step.StepID != cmd.StepID {
		return ReplyMessage{}, fmt.Errorf("%w: command step_id %q != registered %q", ErrInvalidProtocol, cmd.StepID, entry.step.StepID)
	}
	if len(entry.allowedCallers) > 0 {
		if _, ok := entry.allowedCallers[caller]; !ok {
			return ReplyMessage{}, fmt.Errorf("%w: caller %q is not allowed for step %q", ErrUntrustedCaller, caller, cmd.StepName)
		}
	}

	var reply ReplyMessage
	if err := p.txMgr.InTx(ctx, func(txCtx context.Context) error {
		txDB, err := p.txMgr.TxDB(txCtx)
		if err != nil {
			return err
		}
		reply, err = p.arbitrateInTx(txCtx, txDB, cmd, entry.step.Execute, entry.step.Compensate, p.now().UTC())
		return err
	}); err != nil {
		return ReplyMessage{}, err
	}
	// 仅在物理事务提交成功后返回持久化结果。
	return reply, nil
}

// arbitrateInTx 是消息入口与 RPC 入口共用的本地步骤仲裁内核。
func (p *Participant) arbitrateInTx(
	txCtx context.Context,
	txDB *gorm.DB,
	cmd CommandMessage,
	execFn ExecuteFunc,
	compFn CompensateFunc,
	now time.Time,
) (ReplyMessage, error) {
	// 序列化同一 (participant_scope, operation_id, step_id) 的并发正向/取消/补偿/查证到达。
	lockKey := fmt.Sprintf("saga_participant:%s:%s:%s", p.participantScope, cmd.OperationID, cmd.StepID)
	if err := txDB.Exec(`SELECT pg_advisory_xact_lock(hashtext(?))`, lockKey).Error; err != nil {
		return ReplyMessage{}, fmt.Errorf("saga: acquire participant step lock: %w", err)
	}

	var existing participantStepRow
	res := txDB.Raw(`
		SELECT participant_scope, operation_id, step_id, saga_id, workflow_name, workflow_version,
		       step_name, orchestrator_app_id, tenant_id, global_scope, status, request_digest,
		       request_payload, ownership_result, resource_version, result_payload, compensation_payload,
		       error_code, error_message, reply_attempt, created_at, updated_at
		FROM sys_saga_participant_step
		WHERE participant_scope = ? AND operation_id = ? AND step_id = ?
		FOR UPDATE`,
		p.participantScope, cmd.OperationID, cmd.StepID,
	).Scan(&existing)
	if res.Error != nil {
		return ReplyMessage{}, fmt.Errorf("saga: query participant step: %w", res.Error)
	}

	exists := res.RowsAffected > 0
	if exists {
		if existing.RequestDigest != cmd.RequestDigest {
			return ReplyMessage{}, fmt.Errorf("%w: operation=%s step=%s existing=%s incoming=%s",
				ErrRequestDigestMismatch, cmd.OperationID, cmd.StepID, existing.RequestDigest, cmd.RequestDigest)
		}
		if existing.SagaID != cmd.SagaID || existing.WorkflowName != cmd.WorkflowName || existing.WorkflowVersion != cmd.WorkflowVersion {
			return ReplyMessage{}, fmt.Errorf("%w: operation=%s step=%s belongs to saga %s",
				ErrRequestDigestMismatch, cmd.OperationID, cmd.StepID, existing.SagaID)
		}
		if existing.OrchestratorAppID != cmd.OrchestratorAppID || existing.GlobalScope != cmd.GlobalScope || existing.TenantID != cmd.TenantID {
			return ReplyMessage{}, fmt.Errorf("%w: operation=%s step=%s caller or tenant mismatch",
				ErrUntrustedCaller, cmd.OperationID, cmd.StepID)
		}
	}

	switch cmd.Phase {
	case PhaseForward:
		return p.handleForwardInTx(txCtx, txDB, cmd, execFn, exists, &existing, now)
	case PhaseCompensate:
		return p.handleCompensateInTx(txCtx, txDB, cmd, compFn, exists, &existing, now)
	case PhaseProbe:
		return p.handleProbeInTx(txDB, cmd, exists, &existing, now)
	default:
		return ReplyMessage{}, fmt.Errorf("%w: unsupported command phase %q", ErrInvalidProtocol, cmd.Phase)
	}
}

func (p *Participant) handleForwardInTx(
	txCtx context.Context,
	txDB *gorm.DB,
	cmd CommandMessage,
	execFn ExecuteFunc,
	exists bool,
	existing *participantStepRow,
	now time.Time,
) (ReplyMessage, error) {
	if exists {
		// 已有持久化仲裁记录：绝不重复执行正向业务或复活已取消操作，可靠重传权威结果。
		existing.ReplyAttempt++
		if err := txDB.Exec(`
			UPDATE sys_saga_participant_step
			SET reply_attempt = ?, updated_at = ?
			WHERE participant_scope = ? AND operation_id = ? AND step_id = ?`,
			existing.ReplyAttempt, now, p.participantScope, cmd.OperationID, cmd.StepID,
		).Error; err != nil {
			return ReplyMessage{}, err
		}
		return buildReplyFromRow(cmd, PhaseForward, *existing)
	}

	// 业务写、嵌套事务状态和提交回调使用同一个受控子作用域。
	var out StepOutput
	execErr := p.txMgr.InSavepoint(txCtx, func(scopeCtx context.Context) error {
		var execErr error
		out, execErr = execFn(scopeCtx, ExecuteRequest{
			SagaID:            cmd.SagaID,
			OperationID:       cmd.OperationID,
			WorkflowName:      cmd.WorkflowName,
			WorkflowVersion:   cmd.WorkflowVersion,
			StepName:          cmd.StepName,
			StepID:            cmd.StepID,
			Participant:       cmd.Participant,
			OrchestratorAppID: cmd.OrchestratorAppID,
			Scope:             cmd.Scope(),
			RequestDigest:     cmd.RequestDigest,
			Payload:           bytes.Clone(cmd.Payload),
			Attempt:           cmd.Attempt,
		})
		return validateStepOutput(out, execErr)
	})

	var row participantStepRow
	if execErr == nil {
		resVer, err := event.ToSignedVersion(out.ResourceVersion)
		if err != nil {
			return ReplyMessage{}, err
		}
		row = newParticipantStepRow(p.participantScope, cmd, ParticipantApplied, out.Ownership, resVer, out.Payload, "", "", now)
	} else if rej, ok := AsBusinessRejection(execErr); ok {
		row = newParticipantStepRow(p.participantScope, cmd, ParticipantRejected, OwnershipNone, 0, nil, rej.Code, rej.Message, now)
	} else if unk, ok := AsUnknownOutcome(execErr); ok {
		row = newParticipantStepRow(p.participantScope, cmd, ParticipantUnknown, OwnershipUnspecified, 0, nil, unk.Code, unk.Message, now)
	} else {
		// 可重试/临时故障：返回错误让外层本地事务整笔回滚，交由调用方或消费端重试。
		return ReplyMessage{}, execErr
	}

	if err := insertParticipantStepRow(txDB, row); err != nil {
		return ReplyMessage{}, err
	}
	return buildReplyFromRow(cmd, PhaseForward, row)
}

func (p *Participant) handleCompensateInTx(
	txCtx context.Context,
	txDB *gorm.DB,
	cmd CommandMessage,
	compFn CompensateFunc,
	exists bool,
	existing *participantStepRow,
	now time.Time,
) (ReplyMessage, error) {
	if !exists {
		// 取消先到于正向（防悬挂）：持久化 CANCELLED tombstone，迟到正向将直接被拒。
		row := newParticipantStepRow(p.participantScope, cmd, ParticipantCancelled, OwnershipNone, 0, nil, "", "cancelled before forward execution", now)
		if err := insertParticipantStepRow(txDB, row); err != nil {
			return ReplyMessage{}, err
		}
		return buildReplyFromRow(cmd, PhaseCompensate, row)
	}

	switch ParticipantStatus(existing.Status) {
	case ParticipantCancelled, ParticipantCompensated, ParticipantCompensationFailed:
		// 幂等重传最终仲裁结果，绝不重复补偿。
		existing.ReplyAttempt++
		if err := txDB.Exec(`
			UPDATE sys_saga_participant_step
			SET reply_attempt = ?, updated_at = ?
			WHERE participant_scope = ? AND operation_id = ? AND step_id = ?`,
			existing.ReplyAttempt, now, p.participantScope, cmd.OperationID, cmd.StepID,
		).Error; err != nil {
			return ReplyMessage{}, err
		}
		return buildReplyFromRow(cmd, PhaseCompensate, *existing)

	case ParticipantRejected:
		// 正向确定未生效，无需执行业务撤销，回传 CANCELLED 收口。
		existing.ReplyAttempt++
		if err := txDB.Exec(`
			UPDATE sys_saga_participant_step
			SET reply_attempt = ?, updated_at = ?
			WHERE participant_scope = ? AND operation_id = ? AND step_id = ?`,
			existing.ReplyAttempt, now, p.participantScope, cmd.OperationID, cmd.StepID,
		).Error; err != nil {
			return ReplyMessage{}, err
		}
		return buildReply(cmd, PhaseCompensate, OutcomeCancelled, *existing)

	case ParticipantUnknown:
		// 参与方状态本身不确定，严禁伪报已补偿，回传 UNKNOWN 由编排器转人工处理。
		existing.ReplyAttempt++
		if err := txDB.Exec(`
			UPDATE sys_saga_participant_step
			SET reply_attempt = ?, updated_at = ?
			WHERE participant_scope = ? AND operation_id = ? AND step_id = ?`,
			existing.ReplyAttempt, now, p.participantScope, cmd.OperationID, cmd.StepID,
		).Error; err != nil {
			return ReplyMessage{}, err
		}
		return buildReply(cmd, PhaseCompensate, OutcomeUnknown, *existing)

	case ParticipantApplied:
		resVer, err := event.FromSignedVersion(existing.ResourceVersion)
		if err != nil {
			return ReplyMessage{}, err
		}
		compErr := p.txMgr.InSavepoint(txCtx, func(scopeCtx context.Context) error {
			return compFn(scopeCtx, CompensateRequest{
				SagaID:            cmd.SagaID,
				OperationID:       cmd.OperationID,
				WorkflowName:      cmd.WorkflowName,
				WorkflowVersion:   cmd.WorkflowVersion,
				StepName:          cmd.StepName,
				StepID:            cmd.StepID,
				Participant:       cmd.Participant,
				OrchestratorAppID: cmd.OrchestratorAppID,
				Scope:             cmd.Scope(),
				RequestDigest:     existing.RequestDigest,
				OriginalPayload:   bytes.Clone(existing.RequestPayload),
				Ownership:         OwnershipResult(existing.OwnershipResult),
				ResourceVersion:   resVer,
				ForwardResult:     bytes.Clone(existing.ResultPayload),
				Attempt:           cmd.Attempt,
			})
		})
		if compErr == nil {
			existing.Status = string(ParticipantCompensated)
			existing.ErrorCode = ""
			existing.ErrorMessage = ""
			existing.ReplyAttempt++
			if err := txDB.Exec(`
				UPDATE sys_saga_participant_step
				SET status = ?, error_code = '', error_message = '', reply_attempt = ?, updated_at = ?
				WHERE participant_scope = ? AND operation_id = ? AND step_id = ?`,
				existing.Status, existing.ReplyAttempt, now, p.participantScope, cmd.OperationID, cmd.StepID,
			).Error; err != nil {
				return ReplyMessage{}, err
			}
			return buildReply(cmd, PhaseCompensate, OutcomeCompensated, *existing)
		}

		if cf, ok := AsCompensationFailure(compErr); ok {
			existing.Status = string(ParticipantCompensationFailed)
			existing.ErrorCode = cf.Code
			existing.ErrorMessage = cf.Message
			existing.ReplyAttempt++
			if err := txDB.Exec(`
				UPDATE sys_saga_participant_step
				SET status = ?, error_code = ?, error_message = ?, reply_attempt = ?, updated_at = ?
				WHERE participant_scope = ? AND operation_id = ? AND step_id = ?`,
				existing.Status, existing.ErrorCode, existing.ErrorMessage, existing.ReplyAttempt, now,
				p.participantScope, cmd.OperationID, cmd.StepID,
			).Error; err != nil {
				return ReplyMessage{}, err
			}
			return buildReply(cmd, PhaseCompensate, OutcomeCompensationFailed, *existing)
		}

		// 临时补偿故障：回滚整笔事务，保持 APPLIED 状态不丢补偿进度，等待重试。
		return ReplyMessage{}, compErr
	default:
		return ReplyMessage{}, fmt.Errorf("%w: unexpected participant status %q", ErrInvalidProtocol, existing.Status)
	}
}

func (p *Participant) handleProbeInTx(
	txDB *gorm.DB,
	cmd CommandMessage,
	exists bool,
	existing *participantStepRow,
	now time.Time,
) (ReplyMessage, error) {
	if !exists {
		// 尚未见到该步骤记录：不写 tombstone，仅如实回报 UNKNOWN 供编排器决定重传或取消。
		placeholder := newParticipantStepRow(p.participantScope, cmd, ParticipantUnknown, OwnershipUnspecified, 0, nil, "STEP_NOT_FOUND", "step not yet recorded on participant", now)
		placeholder.ReplyAttempt = cmd.Attempt
		return buildReply(cmd, PhaseProbe, OutcomeUnknown, placeholder)
	}
	existing.ReplyAttempt++
	if err := txDB.Exec(`
		UPDATE sys_saga_participant_step
		SET reply_attempt = ?, updated_at = ?
		WHERE participant_scope = ? AND operation_id = ? AND step_id = ?`,
		existing.ReplyAttempt, now, p.participantScope, cmd.OperationID, cmd.StepID,
	).Error; err != nil {
		return ReplyMessage{}, err
	}
	return buildReplyFromRow(cmd, PhaseProbe, *existing)
}

func buildReplyFromRow(cmd CommandMessage, phase ActionPhase, row participantStepRow) (ReplyMessage, error) {
	var outcome ReplyOutcome
	switch ParticipantStatus(row.Status) {
	case ParticipantApplied:
		outcome = OutcomeSucceeded
	case ParticipantRejected:
		outcome = OutcomeRejected
	case ParticipantUnknown:
		outcome = OutcomeUnknown
	case ParticipantCancelled:
		outcome = OutcomeCancelled
	case ParticipantCompensated:
		outcome = OutcomeCompensated
	case ParticipantCompensationFailed:
		outcome = OutcomeCompensationFailed
	default:
		return ReplyMessage{}, fmt.Errorf("%w: unknown participant status %q", ErrInvalidProtocol, row.Status)
	}
	return buildReply(cmd, phase, outcome, row)
}

func buildReply(cmd CommandMessage, phase ActionPhase, outcome ReplyOutcome, row participantStepRow) (ReplyMessage, error) {
	resVer, err := event.FromSignedVersion(row.ResourceVersion)
	if err != nil {
		return ReplyMessage{}, err
	}
	attempt := row.ReplyAttempt
	if attempt <= 0 {
		attempt = 1
	}
	reply := ReplyMessage{
		ProtocolVersion:   ProtocolVersionV1,
		SagaID:            cmd.SagaID,
		OperationID:       cmd.OperationID,
		WorkflowName:      cmd.WorkflowName,
		WorkflowVersion:   cmd.WorkflowVersion,
		StepName:          cmd.StepName,
		StepID:            cmd.StepID,
		Participant:       cmd.Participant,
		OrchestratorAppID: cmd.OrchestratorAppID,
		TenantID:          cmd.TenantID,
		GlobalScope:       cmd.GlobalScope,
		Phase:             phase,
		Outcome:           outcome,
		RequestDigest:     row.RequestDigest,
		Ownership:         OwnershipResult(row.OwnershipResult),
		ResourceVersion:   resVer,
		ResultPayload:     toRawJSON(row.ResultPayload),
		ErrorCode:         row.ErrorCode,
		ErrorMessage:      row.ErrorMessage,
		ReplyAttempt:      attempt,
	}
	if err := ValidateReplyMessage(reply); err != nil {
		return ReplyMessage{}, err
	}
	return reply, nil
}

func (p *Participant) appendReplyOutbox(
	txCtx context.Context,
	causeEventID string,
	cmd CommandMessage,
	replyEventType string,
	reply ReplyMessage,
) error {
	payload, err := MarshalReply(reply)
	if err != nil {
		return err
	}
	return p.outbox.Append(txCtx, replyEventType, payload,
		outbox.WithScope(cmd.Scope()),
		outbox.WithAggregate(StepAggregateType, cmd.SagaID+":"+cmd.StepName, uint64(reply.ReplyAttempt)),
		outbox.WithCorrelationID(cmd.OperationID),
		outbox.WithCausationID(causeEventID),
	)
}

func newParticipantStepRow(
	scope string,
	cmd CommandMessage,
	status ParticipantStatus,
	ownership OwnershipResult,
	resourceVersion int64,
	resultPayload []byte,
	errorCode, errorMessage string,
	now time.Time,
) participantStepRow {
	reqPayload := bytes.Clone(cmd.Payload)
	if reqPayload == nil {
		reqPayload = []byte{}
	}
	return participantStepRow{
		ParticipantScope:  scope,
		OperationID:       cmd.OperationID,
		StepID:            cmd.StepID,
		SagaID:            cmd.SagaID,
		WorkflowName:      cmd.WorkflowName,
		WorkflowVersion:   cmd.WorkflowVersion,
		StepName:          cmd.StepName,
		OrchestratorAppID: cmd.OrchestratorAppID,
		TenantID:          cmd.TenantID,
		GlobalScope:       cmd.GlobalScope,
		Status:            string(status),
		RequestDigest:     cmd.RequestDigest,
		RequestPayload:    reqPayload,
		OwnershipResult:   string(ownership),
		ResourceVersion:   resourceVersion,
		ResultPayload:     bytes.Clone(resultPayload),
		ErrorCode:         errorCode,
		ErrorMessage:      errorMessage,
		ReplyAttempt:      1,
		CreatedAt:         now,
		UpdatedAt:         now,
	}
}

func insertParticipantStepRow(txDB *gorm.DB, row participantStepRow) error {
	return txDB.Exec(`
		INSERT INTO sys_saga_participant_step (
			participant_scope, operation_id, step_id, saga_id, workflow_name, workflow_version,
			step_name, orchestrator_app_id, tenant_id, global_scope, status, request_digest,
			request_payload, ownership_result, resource_version, result_payload, compensation_payload,
			error_code, error_message, reply_attempt, created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		row.ParticipantScope,
		row.OperationID,
		row.StepID,
		row.SagaID,
		row.WorkflowName,
		row.WorkflowVersion,
		row.StepName,
		row.OrchestratorAppID,
		row.TenantID,
		row.GlobalScope,
		row.Status,
		row.RequestDigest,
		row.RequestPayload,
		row.OwnershipResult,
		row.ResourceVersion,
		row.ResultPayload,
		row.CompensationPayload,
		row.ErrorCode,
		row.ErrorMessage,
		row.ReplyAttempt,
		row.CreatedAt,
		row.UpdatedAt,
	).Error
}
