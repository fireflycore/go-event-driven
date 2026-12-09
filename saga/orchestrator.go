package saga

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/inbox"
	"github.com/fireflycore/go-event-driven/outbox"
	"gorm.io/gorm"
)

const (
	defaultStepTimeout           = 30 * time.Second
	defaultRetryBackoff          = 2 * time.Second
	defaultLeaseDuration         = 15 * time.Second
	defaultMaxForwardAttempts    = 5
	defaultMaxCompensateAttempts = 8
	defaultWaitPollInterval      = 25 * time.Millisecond
	defaultClaimBatchSize        = 16
	defaultMaxRPCConcurrency     = 8
)

// OrchestratorConfig 配置嵌入式持久化 Saga 编排器的运行与恢复参数。
type OrchestratorConfig struct {
	OrchestratorAppID            string
	DefaultStepTimeout           time.Duration
	RetryBackoff                 time.Duration
	LeaseDuration                time.Duration
	DefaultMaxForwardAttempts    int
	DefaultMaxCompensateAttempts int
	WaitPollInterval             time.Duration
	ClaimBatchSize               int
	MaxRPCConcurrency            int
}

// DefaultOrchestratorConfig 返回安全的编排器默认配置。
func DefaultOrchestratorConfig(orchestratorAppID string) OrchestratorConfig {
	return OrchestratorConfig{
		OrchestratorAppID:            orchestratorAppID,
		DefaultStepTimeout:           defaultStepTimeout,
		RetryBackoff:                 defaultRetryBackoff,
		LeaseDuration:                defaultLeaseDuration,
		DefaultMaxForwardAttempts:    defaultMaxForwardAttempts,
		DefaultMaxCompensateAttempts: defaultMaxCompensateAttempts,
		WaitPollInterval:             defaultWaitPollInterval,
		ClaimBatchSize:               defaultClaimBatchSize,
		MaxRPCConcurrency:            defaultMaxRPCConcurrency,
	}
}

func (c OrchestratorConfig) withDefaults() OrchestratorConfig {
	if c.DefaultStepTimeout == 0 {
		c.DefaultStepTimeout = defaultStepTimeout
	}
	if c.RetryBackoff == 0 {
		c.RetryBackoff = defaultRetryBackoff
	}
	if c.LeaseDuration == 0 {
		c.LeaseDuration = defaultLeaseDuration
	}
	if c.DefaultMaxForwardAttempts == 0 {
		c.DefaultMaxForwardAttempts = defaultMaxForwardAttempts
	}
	if c.DefaultMaxCompensateAttempts == 0 {
		c.DefaultMaxCompensateAttempts = defaultMaxCompensateAttempts
	}
	if c.WaitPollInterval == 0 {
		c.WaitPollInterval = defaultWaitPollInterval
	}
	if c.ClaimBatchSize == 0 {
		c.ClaimBatchSize = defaultClaimBatchSize
	}
	if c.MaxRPCConcurrency == 0 {
		c.MaxRPCConcurrency = defaultMaxRPCConcurrency
	}
	return c
}

// Validate 校验编排器配置。
func (c OrchestratorConfig) Validate() error {
	if err := event.ValidateRouteSlot("orchestrator_app_id", c.OrchestratorAppID); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidConfig, err)
	}
	if c.DefaultStepTimeout <= 0 {
		return fmt.Errorf("%w: default_step_timeout must be > 0", ErrInvalidConfig)
	}
	if c.RetryBackoff <= 0 {
		return fmt.Errorf("%w: retry_backoff must be > 0", ErrInvalidConfig)
	}
	if c.LeaseDuration <= 0 {
		return fmt.Errorf("%w: lease_duration must be > 0", ErrInvalidConfig)
	}
	if c.DefaultMaxForwardAttempts <= 0 {
		return fmt.Errorf("%w: default_max_forward_attempts must be > 0", ErrInvalidConfig)
	}
	if c.DefaultMaxCompensateAttempts <= 0 {
		return fmt.Errorf("%w: default_max_compensate_attempts must be > 0", ErrInvalidConfig)
	}
	if c.WaitPollInterval <= 0 {
		return fmt.Errorf("%w: wait_poll_interval must be > 0", ErrInvalidConfig)
	}
	if c.ClaimBatchSize <= 0 {
		return fmt.Errorf("%w: claim_batch_size must be > 0", ErrInvalidConfig)
	}
	if c.MaxRPCConcurrency <= 0 {
		return fmt.Errorf("%w: max_rpc_concurrency must be > 0", ErrInvalidConfig)
	}
	return nil
}

// OrchestratorOption 配置编排器可选参数。
type OrchestratorOption func(*Orchestrator)

// WithOrchestratorClock 注入自定义时钟，便于确定性超时与租约测试。
func WithOrchestratorClock(now func() time.Time) OrchestratorOption {
	return func(o *Orchestrator) {
		if now != nil {
			o.now = now
		}
	}
}

// WithOutbox 为中立构造的编排器注入事务 Outbox（仅当流程包含 MESSAGE 传输步骤时需要）。
func WithOutbox(ob outbox.Outbox) OrchestratorOption {
	return func(o *Orchestrator) {
		if ob != nil {
			o.outbox = ob
		}
	}
}

// WithRPCInvoker 为编排器绑定逻辑 RPC 调用端口（与 StepSpec.RPCBinding 对应）。
func WithRPCInvoker(binding string, invoker RPCInvoker) OrchestratorOption {
	return func(o *Orchestrator) {
		binding = strings.TrimSpace(binding)
		if binding == "" || invoker == nil {
			o.optErr = errors.Join(o.optErr, fmt.Errorf("%w: rpc binding name and invoker are required", ErrInvalidConfig))
			return
		}
		if err := validateRPCBindingName(binding); err != nil {
			o.optErr = errors.Join(o.optErr, err)
			return
		}
		if _, dup := o.rpcInvokers[binding]; dup {
			o.optErr = errors.Join(o.optErr, fmt.Errorf("%w: duplicate rpc binding %q", ErrInvalidConfig, binding))
			return
		}
		o.rpcInvokers[binding] = invoker
	}
}

// WithMaxRPCConcurrency 设置单实例并发执行并行分支 RPC 的上限。
func WithMaxRPCConcurrency(n int) OrchestratorOption {
	return func(o *Orchestrator) {
		if n <= 0 {
			o.optErr = errors.Join(o.optErr, fmt.Errorf("%w: max_rpc_concurrency must be > 0", ErrInvalidConfig))
			return
		}
		o.cfg.MaxRPCConcurrency = n
	}
}

// StartRequest 描述一次 Saga 事务发起请求。
type StartRequest struct {
	WorkflowName    string
	WorkflowVersion int
	IdempotencyKey  string
	OperationID     string
	Scope           event.Scope
	Input           []byte // 进入持久化及步骤处理前统一规范为 JSON；空输入为 null，非 JSON 字节编码为 base64 JSON 字符串。
}

// Orchestrator 是嵌入发起应用的持久化 Saga 编排器，同时支持 MESSAGE 与 RPC 远端传输。
// 构造不访问数据库，也不执行 AutoMigrate。
type Orchestrator struct {
	txMgr  TxManager
	outbox outbox.Outbox
	cfg    OrchestratorConfig
	now    func() time.Time
	optErr error

	rpcMu       sync.RWMutex
	rpcInvokers map[string]RPCInvoker

	wfMu      sync.RWMutex
	workflows map[workflowKey]*compiledWorkflow

	waitMu  sync.Mutex
	waiters map[string][]chan struct{}

	wakeupCh chan struct{}
}

// NewOrchestrator 创建消息传输兼容的持久化 Saga 编排器（保持 v0.0.3 对 nil Outbox 返回 ErrNilOutbox 的行为）。
func NewOrchestrator(txMgr TxManager, ob outbox.Outbox, cfg OrchestratorConfig, opts ...OrchestratorOption) (*Orchestrator, error) {
	if txMgr == nil {
		return nil, ErrNilTxManager
	}
	if ob == nil {
		return nil, ErrNilOutbox
	}
	combined := make([]OrchestratorOption, 0, len(opts)+1)
	combined = append(combined, WithOutbox(ob))
	combined = append(combined, opts...)
	return NewStepOrchestrator(txMgr, cfg, combined...)
}

// NewStepOrchestrator 创建传输中立的持久化 Saga 编排器：
// 纯 RPC 或纯本地流程无需传入 Outbox；通过 WithRPCInvoker 绑定 RPC 调用端口，通过 WithOutbox 按需启用消息传输。
func NewStepOrchestrator(txMgr TxManager, cfg OrchestratorConfig, opts ...OrchestratorOption) (*Orchestrator, error) {
	if txMgr == nil {
		return nil, ErrNilTxManager
	}
	cfg = cfg.withDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	o := &Orchestrator{
		txMgr:       txMgr,
		cfg:         cfg,
		now:         func() time.Time { return time.Now().UTC() },
		rpcInvokers: make(map[string]RPCInvoker),
		workflows:   make(map[workflowKey]*compiledWorkflow),
		waiters:     make(map[string][]chan struct{}),
		wakeupCh:    make(chan struct{}, 1),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(o)
		}
	}
	if o.optErr != nil {
		return nil, o.optErr
	}
	return o, nil
}

// RegisterRPCInvoker 登记逻辑 RPCBinding 对应的客户端调用端口（须在注册依赖该绑定的流程前调用）。
func (o *Orchestrator) RegisterRPCInvoker(binding string, invoker RPCInvoker) error {
	if o == nil {
		return ErrInvalidConfig
	}
	binding = strings.TrimSpace(binding)
	if err := validateRPCBindingName(binding); err != nil {
		return err
	}
	if invoker == nil {
		return fmt.Errorf("%w: nil rpc invoker for binding %q", ErrInvalidConfig, binding)
	}
	o.rpcMu.Lock()
	defer o.rpcMu.Unlock()
	if _, dup := o.rpcInvokers[binding]; dup {
		return fmt.Errorf("%w: duplicate rpc binding %q", ErrInvalidConfig, binding)
	}
	o.rpcInvokers[binding] = invoker
	return nil
}

func (o *Orchestrator) lookupRPCInvoker(binding string) (RPCInvoker, bool) {
	o.rpcMu.RLock()
	defer o.rpcMu.RUnlock()
	inv, ok := o.rpcInvokers[binding]
	return inv, ok
}

// WakeupChannel 返回本地状态变化后的非阻塞唤醒通道，供 RecoveryWorker 使用。
func (o *Orchestrator) WakeupChannel() <-chan struct{} {
	if o == nil {
		return nil
	}
	return o.wakeupCh
}

func (o *Orchestrator) signalWakeup() {
	if o == nil || o.wakeupCh == nil {
		return
	}
	select {
	case o.wakeupCh <- struct{}{}:
	default:
	}
}

func (o *Orchestrator) notifyWaiters(sagaID string) {
	o.waitMu.Lock()
	list := o.waiters[sagaID]
	delete(o.waiters, sagaID)
	o.waitMu.Unlock()
	for _, ch := range list {
		close(ch)
	}
}

func (o *Orchestrator) subscribeWaiter(sagaID string) (<-chan struct{}, func()) {
	ch := make(chan struct{})
	o.waitMu.Lock()
	o.waiters[sagaID] = append(o.waiters[sagaID], ch)
	o.waitMu.Unlock()
	cleanup := func() {
		o.waitMu.Lock()
		defer o.waitMu.Unlock()
		list := o.waiters[sagaID]
		for i, c := range list {
			if c == ch {
				list = append(list[:i], list[i+1:]...)
				break
			}
		}
		if len(list) == 0 {
			delete(o.waiters, sagaID)
		} else {
			o.waiters[sagaID] = list
		}
	}
	return ch, cleanup
}

// RegisterWorkflow 注册一个版本化的 Saga 流程定义。
// 同一流程的不同版本可同时注册，确保历史实例在终结前继续使用原版本定义。
// 若流程包含 MESSAGE 步骤则要求已装配 Outbox；若包含 RPC 步骤则要求对应 RPCBinding 已注册。
func (o *Orchestrator) RegisterWorkflow(wf Workflow) error {
	if o == nil {
		return ErrInvalidConfig
	}
	compiled, err := compileWorkflow(wf)
	if err != nil {
		return err
	}
	for _, step := range compiled.spec.Steps {
		if step.Kind != StepKindRemote {
			continue
		}
		switch step.Transport {
		case TransportMessage:
			if o.outbox == nil {
				return fmt.Errorf("%w: workflow %q step %q uses MESSAGE transport without outbox", ErrNilOutbox, compiled.spec.Name, step.Name)
			}
		case TransportRPC:
			if _, ok := o.lookupRPCInvoker(step.RPCBinding); !ok {
				return fmt.Errorf("%w: workflow %q step %q requires rpc_binding %q", ErrMissingRPCBinding, compiled.spec.Name, step.Name, step.RPCBinding)
			}
		}
	}
	key := workflowKey{name: compiled.spec.Name, version: compiled.spec.Version}
	o.wfMu.Lock()
	defer o.wfMu.Unlock()
	if _, dup := o.workflows[key]; dup {
		return fmt.Errorf("%w: %s v%d", ErrDuplicateWorkflow, key.name, key.version)
	}
	o.workflows[key] = compiled
	return nil
}

func (o *Orchestrator) lookupWorkflow(name string, version int) (*compiledWorkflow, error) {
	o.wfMu.RLock()
	defer o.wfMu.RUnlock()
	cw, ok := o.workflows[workflowKey{name: name, version: version}]
	if !ok {
		return nil, fmt.Errorf("%w: %s v%d", ErrWorkflowNotRegistered, name, version)
	}
	return cw, nil
}

// Start 在单一本地数据库事务内原子完成：
// 幂等检查、事务与 DAG 节点持久化、本地首步执行（如有）以及首批待发 COMMAND Outbox 写入。
// 本地动作或 Outbox 任一失败时整笔事务回滚，不留下孤儿记录或可执行远端意图。
func (o *Orchestrator) Start(ctx context.Context, req StartRequest) (*Instance, error) {
	if o == nil {
		return nil, ErrInvalidConfig
	}
	if ctx == nil {
		ctx = context.Background()
	}
	req.WorkflowName = strings.TrimSpace(req.WorkflowName)
	req.IdempotencyKey = strings.TrimSpace(req.IdempotencyKey)
	req.OperationID = strings.TrimSpace(req.OperationID)
	if req.WorkflowName == "" || req.WorkflowVersion <= 0 {
		return nil, fmt.Errorf("%w: workflow_name and workflow_version (>0) are required", ErrInvalidWorkflow)
	}
	if req.IdempotencyKey == "" || strings.ContainsAny(req.IdempotencyKey, " \t\r\n") {
		return nil, fmt.Errorf("%w: idempotency_key is required without whitespace", ErrInvalidConfig)
	}
	if req.OperationID != "" && strings.ContainsAny(req.OperationID, " \t\r\n") {
		return nil, fmt.Errorf("%w: operation_id must not contain whitespace", ErrInvalidConfig)
	}

	cw, err := o.lookupWorkflow(req.WorkflowName, req.WorkflowVersion)
	if err != nil {
		return nil, err
	}
	if err := cw.allowsScope(req.Scope); err != nil {
		return nil, err
	}

	// 本地动作、远端命令与幂等摘要使用同一 JSON 输入，避免原始字节与线编码分叉。
	inputCopy := normalizeJSONBytes(req.Input)
	sagaDigest := ComputeSagaDigest(cw.spec.Name, cw.spec.Version, req.Scope, inputCopy)

	sagaID, err := event.NewEventID()
	if err != nil {
		return nil, err
	}
	opID := req.OperationID
	if opID == "" {
		opID = sagaID
	}

	var result *Instance
	err = o.txMgr.InTx(ctx, func(txCtx context.Context) error {
		txDB, err := o.txMgr.TxDB(txCtx)
		if err != nil {
			return err
		}
		now := o.now().UTC()

		res := txDB.Exec(`
			INSERT INTO sys_saga_instance (
				id, operation_id, idempotency_key, workflow_name, workflow_version, state_schema_version,
				orchestrator_app_id, tenant_id, global_scope, status, request_digest, input_payload,
				state_version, claim_token, next_wake_at, created_at, updated_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, 0, ?, ?, ?)
			ON CONFLICT (workflow_name, idempotency_key) DO NOTHING`,
			sagaID,
			opID,
			req.IdempotencyKey,
			cw.spec.Name,
			cw.spec.Version,
			cw.spec.StateSchemaVersion,
			o.cfg.OrchestratorAppID,
			req.Scope.TenantID(),
			req.Scope.IsGlobal(),
			string(StatusRunning),
			sagaDigest,
			inputCopy,
			now,
			now,
			now,
		)
		if res.Error != nil {
			return fmt.Errorf("saga: insert instance: %w", res.Error)
		}
		if res.RowsAffected == 0 {
			existing, err := loadInstanceByQuery(txDB, `
				SELECT id, operation_id, idempotency_key, workflow_name, workflow_version, state_schema_version,
				       orchestrator_app_id, tenant_id, global_scope, status, request_digest, input_payload,
				       state_version, claim_token, locked_until, next_wake_at, failure_step, failure_code,
				       last_error, created_at, updated_at, completed_at
				FROM sys_saga_instance
				WHERE workflow_name = ? AND idempotency_key = ?`, cw.spec.Name, req.IdempotencyKey)
			if err != nil {
				return err
			}
			if existing.WorkflowVersion != cw.spec.Version ||
				existing.RequestDigest != sagaDigest ||
				existing.GlobalScope != req.Scope.IsGlobal() ||
				existing.TenantID != req.Scope.TenantID() {
				return fmt.Errorf("%w: workflow=%s key=%s", ErrIdempotencyConflict, cw.spec.Name, req.IdempotencyKey)
			}
			result = existing
			return nil
		}

		inst := Instance{
			ID:                 sagaID,
			OperationID:        opID,
			IdempotencyKey:     req.IdempotencyKey,
			WorkflowName:       cw.spec.Name,
			WorkflowVersion:    cw.spec.Version,
			StateSchemaVersion: cw.spec.StateSchemaVersion,
			OrchestratorAppID:  o.cfg.OrchestratorAppID,
			TenantID:           req.Scope.TenantID(),
			GlobalScope:        req.Scope.IsGlobal(),
			Status:             StatusRunning,
			RequestDigest:      sagaDigest,
			InputPayload:       inputCopy,
			StateVersion:       1,
			NextWakeAt:         now,
			CreatedAt:          now,
			UpdatedAt:          now,
		}

		steps := make([]StepState, 0, len(cw.spec.Steps))
		for idx, spec := range cw.spec.Steps {
			stepRowID, err := event.NewEventID()
			if err != nil {
				return err
			}
			st := StepState{
				ID:                stepRowID,
				SagaID:            sagaID,
				StepName:          spec.Name,
				StepID:            spec.StepID,
				StepKind:          spec.Kind,
				Transport:         spec.Transport,
				RPCBinding:        spec.RPCBinding,
				StepOrder:         idx,
				DependsOn:         append([]string(nil), spec.DependsOn...),
				Participant:       spec.Participant,
				ExpectedSourceApp: spec.ExpectedSourceAppID,
				CommandEventType:  spec.CommandEventType,
				ReplyEventType:    spec.ReplyEventType,
				Status:            StepPending,
				CreatedAt:         now,
				UpdatedAt:         now,
			}
			if err := insertStepInTx(txDB, st, now); err != nil {
				return fmt.Errorf("saga: insert step %s: %w", spec.Name, err)
			}
			steps = append(steps, st)
		}

		// 执行全部无前置依赖的本地首步；失败则整笔 Start 事务回滚，不发送任何远端意图。
		if err := o.progressForwardInTx(txCtx, txDB, cw, &inst, steps, now, true); err != nil {
			return err
		}

		inst.NextWakeAt = o.computeNextWakeAt(inst.Status, steps, now)
		if err := txDB.Exec(`
			UPDATE sys_saga_instance
			SET status = ?,
			    next_wake_at = ?,
			    failure_step = ?,
			    failure_code = ?,
			    last_error = ?,
			    updated_at = ?,
			    completed_at = ?
			WHERE id = ?`,
			string(inst.Status),
			inst.NextWakeAt,
			inst.FailureStep,
			inst.FailureCode,
			inst.LastError,
			now,
			inst.CompletedAt,
			inst.ID,
		).Error; err != nil {
			return fmt.Errorf("saga: update initial instance state: %w", err)
		}

		inst.Steps = steps
		result = &inst

		if err := o.txMgr.RegisterAfterCommit(txCtx, func(context.Context) {
			o.notifyWaiters(sagaID)
			o.signalWakeup()
		}); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

// Wait 等待指定 Saga 实例进入终态（SUCCEEDED / COMPENSATED / MANUAL_REQUIRED）。
// 前台 ctx 超时或取消只结束本次等待并返回最后已知快照（可能为 nil），绝不终止后台推进或补偿恢复。
func (o *Orchestrator) Wait(ctx context.Context, sagaID string) (*Instance, error) {
	if o == nil {
		return nil, ErrInvalidConfig
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var lastKnown *Instance
	for {
		if err := ctx.Err(); err != nil {
			return lastKnown, err
		}
		ch, cleanup := o.subscribeWaiter(sagaID)
		inst, err := o.Get(ctx, sagaID)
		if err != nil {
			cleanup()
			if ctx.Err() != nil {
				return lastKnown, ctx.Err()
			}
			return nil, err
		}
		lastKnown = inst
		if inst.Status.IsTerminal() {
			cleanup()
			return inst, nil
		}
		timer := time.NewTimer(o.cfg.WaitPollInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			cleanup()
			return lastKnown, ctx.Err()
		case <-ch:
			timer.Stop()
		case <-timer.C:
			cleanup()
		}
	}
}

// StartAndWait 发起持久化 Saga 并等待其终结；若前台 ctx 超时或取消，返回当前快照（含 operation_id）与 ctx.Err()。
func (o *Orchestrator) StartAndWait(ctx context.Context, req StartRequest) (*Instance, error) {
	inst, err := o.Start(ctx, req)
	if err != nil {
		return nil, err
	}
	if inst.Status.IsTerminal() {
		return inst, nil
	}
	snapshot, err := o.Wait(ctx, inst.ID)
	if snapshot == nil {
		snapshot = inst
	}
	return snapshot, err
}

// Get 按 saga_id 只读查询持久化 Saga 实例及各节点状态。
func (o *Orchestrator) Get(ctx context.Context, sagaID string) (*Instance, error) {
	if o == nil {
		return nil, ErrInvalidConfig
	}
	db, err := o.txMgr.DB(ctx)
	if err != nil {
		return nil, err
	}
	return loadInstanceByQuery(db, `
		SELECT id, operation_id, idempotency_key, workflow_name, workflow_version, state_schema_version,
		       orchestrator_app_id, tenant_id, global_scope, status, request_digest, input_payload,
		       state_version, claim_token, locked_until, next_wake_at, failure_step, failure_code,
		       last_error, created_at, updated_at, completed_at
		FROM sys_saga_instance
		WHERE id = ?`, sagaID)
}

// GetByOperationID 按稳定 operation_id 只读查询 Saga 状态。
func (o *Orchestrator) GetByOperationID(ctx context.Context, operationID string) (*Instance, error) {
	if o == nil {
		return nil, ErrInvalidConfig
	}
	db, err := o.txMgr.DB(ctx)
	if err != nil {
		return nil, err
	}
	return loadInstanceByQuery(db, `
		SELECT id, operation_id, idempotency_key, workflow_name, workflow_version, state_schema_version,
		       orchestrator_app_id, tenant_id, global_scope, status, request_digest, input_payload,
		       state_version, claim_token, locked_until, next_wake_at, failure_step, failure_code,
		       last_error, created_at, updated_at, completed_at
		FROM sys_saga_instance
		WHERE operation_id = ?`, operationID)
}

// GetByIdempotencyKey 按 (workflow_name, idempotency_key) 只读查询 Saga 状态。
func (o *Orchestrator) GetByIdempotencyKey(ctx context.Context, workflowName, idempotencyKey string) (*Instance, error) {
	if o == nil {
		return nil, ErrInvalidConfig
	}
	db, err := o.txMgr.DB(ctx)
	if err != nil {
		return nil, err
	}
	return loadInstanceByQuery(db, `
		SELECT id, operation_id, idempotency_key, workflow_name, workflow_version, state_schema_version,
		       orchestrator_app_id, tenant_id, global_scope, status, request_digest, input_payload,
		       state_version, claim_token, locked_until, next_wake_at, failure_step, failure_code,
		       last_error, created_at, updated_at, completed_at
		FROM sys_saga_instance
		WHERE workflow_name = ? AND idempotency_key = ?`, workflowName, idempotencyKey)
}

// CountByStatus 按状态只读统计当前库中 Saga 实例数。
func (o *Orchestrator) CountByStatus(ctx context.Context) (map[InstanceStatus]int64, error) {
	if o == nil {
		return nil, ErrInvalidConfig
	}
	db, err := o.txMgr.DB(ctx)
	if err != nil {
		return nil, err
	}
	type countRow struct {
		Status string `gorm:"column:status"`
		Count  int64  `gorm:"column:cnt"`
	}
	var rows []countRow
	if err := db.Raw(`SELECT status, COUNT(*) AS cnt FROM sys_saga_instance GROUP BY status`).Scan(&rows).Error; err != nil {
		return nil, fmt.Errorf("saga: count instances by status: %w", err)
	}
	out := make(map[InstanceStatus]int64, len(rows))
	for _, r := range rows {
		out[InstanceStatus(r.Status)] = r.Count
	}
	return out, nil
}

// CountManualRequired 只读统计当前处于 MANUAL_REQUIRED 的 Saga 实例数，供观测指标使用。
func (o *Orchestrator) CountManualRequired(ctx context.Context) (int64, error) {
	if o == nil {
		return 0, ErrInvalidConfig
	}
	db, err := o.txMgr.DB(ctx)
	if err != nil {
		return 0, err
	}
	var count int64
	if err := db.Raw(`SELECT COUNT(*) FROM sys_saga_instance WHERE status = ?`, string(StatusManualRequired)).Scan(&count).Error; err != nil {
		return 0, fmt.Errorf("saga: count manual_required instances: %w", err)
	}
	return count, nil
}

var _ inbox.TransactionalHandler = (*Orchestrator)(nil).HandleReply

// HandleReply 作为 SemanticsReply 的事务型消费处理器：
// 严格核验来源、租户、逻辑参与者、流程版本、步骤与请求摘要后，在同一事务内推进 DAG 状态并写入下一条待发意图。
func (o *Orchestrator) HandleReply(txCtx context.Context, env *event.Envelope) error {
	if o == nil {
		return ErrInvalidConfig
	}
	if env == nil {
		return fmt.Errorf("%w: nil envelope", ErrInvalidProtocol)
	}
	reply, err := UnmarshalReply(env.Payload)
	if err != nil {
		return err
	}
	if reply.OrchestratorAppID != o.cfg.OrchestratorAppID {
		return fmt.Errorf("%w: reply orchestrator_app_id %q != %q", ErrUntrustedReply, reply.OrchestratorAppID, o.cfg.OrchestratorAppID)
	}
	if reply.GlobalScope {
		if env.TenantID != "" {
			return fmt.Errorf("%w: global reply carried tenant_id %q", ErrUntrustedReply, env.TenantID)
		}
	} else if env.TenantID != reply.TenantID {
		return fmt.Errorf("%w: envelope tenant %q != reply tenant %q", ErrUntrustedReply, env.TenantID, reply.TenantID)
	}

	txDB, err := o.txMgr.TxDB(txCtx)
	if err != nil {
		return err
	}

	instRow, err := lockInstanceByID(txDB, reply.SagaID)
	if err != nil {
		if errors.Is(err, ErrSagaNotFound) {
			return fmt.Errorf("%w: unknown saga_id %s", ErrUntrustedReply, reply.SagaID)
		}
		return err
	}
	if instRow.OperationID != reply.OperationID ||
		instRow.WorkflowName != reply.WorkflowName ||
		instRow.WorkflowVersion != reply.WorkflowVersion ||
		instRow.GlobalScope != reply.GlobalScope ||
		instRow.TenantID != reply.TenantID {
		return fmt.Errorf("%w: reply identity or tenant mismatch for saga %s", ErrUntrustedReply, reply.SagaID)
	}

	cw, err := o.lookupWorkflow(instRow.WorkflowName, instRow.WorkflowVersion)
	if err != nil {
		return err
	}

	steps, err := loadStepsInDB(txDB, instRow.ID)
	if err != nil {
		return err
	}
	if err := verifyStepsMatchWorkflow(steps, cw); err != nil {
		return err
	}

	targetIdx := -1
	for i := range steps {
		if steps[i].StepName == reply.StepName {
			targetIdx = i
			break
		}
	}
	if targetIdx < 0 {
		return fmt.Errorf("%w: step %q not found in saga %s", ErrUntrustedReply, reply.StepName, reply.SagaID)
	}

	target := &steps[targetIdx]
	if target.StepKind != StepKindRemote {
		return fmt.Errorf("%w: reply received for non-remote step %q", ErrUntrustedReply, target.StepName)
	}
	if target.Transport != TransportMessage {
		return fmt.Errorf("%w: message reply received for non-MESSAGE step %q (transport=%q)", ErrUntrustedReply, target.StepName, target.Transport)
	}
	if target.StepID != reply.StepID || target.Participant != reply.Participant {
		return fmt.Errorf("%w: step_id or participant mismatch for step %q", ErrUntrustedReply, target.StepName)
	}
	if target.ReplyEventType != env.EventType {
		return fmt.Errorf("%w: reply event_type %q != expected %q", ErrUntrustedReply, env.EventType, target.ReplyEventType)
	}
	if target.ExpectedSourceApp != "" && env.SourceAppID != target.ExpectedSourceApp {
		return fmt.Errorf("%w: reply source_app_id %q != expected %q", ErrUntrustedReply, env.SourceAppID, target.ExpectedSourceApp)
	}
	if target.RequestDigest == "" || target.RequestDigest != reply.RequestDigest {
		return fmt.Errorf("%w: reply request_digest mismatch for step %q", ErrUntrustedReply, target.StepName)
	}

	inst := instRow.toModel(steps)
	// 已终结事务（SUCCEEDED / COMPENSATED / MANUAL_REQUIRED）绝不因过期或重投结果重新前进或回退。
	if inst.Status.IsTerminal() {
		return nil
	}

	now := o.now().UTC()
	changed, err := o.applyVerifiedReplyInTx(txCtx, txDB, cw, &inst, steps, target, reply, now)
	if err != nil {
		return err
	}
	if !changed {
		return nil
	}

	inst.NextWakeAt = o.computeNextWakeAt(inst.Status, steps, now)
	// 递增 state_version 与 claim_token（使任何陈旧恢复租约失效）并释放租约。
	if err := txDB.Exec(`
		UPDATE sys_saga_instance
		SET status = ?,
		    state_version = state_version + 1,
		    claim_token = claim_token + 1,
		    locked_until = NULL,
		    next_wake_at = ?,
		    failure_step = ?,
		    failure_code = ?,
		    last_error = ?,
		    updated_at = ?,
		    completed_at = ?
		WHERE id = ?`,
		string(inst.Status),
		inst.NextWakeAt,
		inst.FailureStep,
		inst.FailureCode,
		inst.LastError,
		now,
		inst.CompletedAt,
		inst.ID,
	).Error; err != nil {
		return fmt.Errorf("saga: update instance on reply: %w", err)
	}

	sagaID := inst.ID
	return o.txMgr.RegisterAfterCommit(txCtx, func(context.Context) {
		o.notifyWaiters(sagaID)
		o.signalWakeup()
	})
}

func (o *Orchestrator) applyVerifiedReplyInTx(
	txCtx context.Context,
	txDB *gorm.DB,
	cw *compiledWorkflow,
	inst *Instance,
	steps []StepState,
	target *StepState,
	reply ReplyMessage,
	now time.Time,
) (bool, error) {
	if inst.Status.IsTerminal() {
		return false, nil
	}
	stepSpec := cw.byName[target.StepName]
	changed := false

	switch inst.Status {
	case StatusRunning:
		if target.Status == StepDispatched || target.Status == StepUnknown {
			switch reply.Outcome {
			case OutcomeSucceeded:
				target.Status = StepApplied
				target.Ownership = reply.Ownership
				target.ResourceVersion = reply.ResourceVersion
				target.ResultPayload = append([]byte(nil), reply.ResultPayload...)
				target.ErrorCode = ""
				target.LastError = ""
				target.NextActionAt = nil
				target.TimeoutAt = nil
				if err := updateStepInTx(txDB, *target, now); err != nil {
					return false, err
				}
				changed = true
				if err := o.progressForwardInTx(txCtx, txDB, cw, inst, steps, now, false); err != nil {
					return false, err
				}
			case OutcomeRejected:
				target.Status = StepRejected
				target.ErrorCode = reply.ErrorCode
				target.LastError = reply.ErrorMessage
				target.NextActionAt = nil
				target.TimeoutAt = nil
				if err := updateStepInTx(txDB, *target, now); err != nil {
					return false, err
				}
				inst.FailureStep = target.StepName
				inst.FailureCode = reply.ErrorCode
				inst.LastError = reply.ErrorMessage
				changed = true
				if err := o.enterCompensationInTx(txCtx, txDB, cw, inst, steps, now); err != nil {
					return false, err
				}
			case OutcomeUnknown:
				target.Status = StepUnknown
				target.ErrorCode = reply.ErrorCode
				target.LastError = reply.ErrorMessage
				changed = true
				if stepSpec.UnknownPolicy == UnknownPolicyManual {
					target.NextActionAt = nil
					target.TimeoutAt = nil
					if err := updateStepInTx(txDB, *target, now); err != nil {
						return false, err
					}
					inst.Status = StatusManualRequired
					inst.FailureStep = target.StepName
					inst.FailureCode = firstNonEmpty(reply.ErrorCode, "STEP_OUTCOME_UNKNOWN")
					inst.LastError = firstNonEmpty(reply.ErrorMessage, "participant reported unknown outcome")
				} else {
					next := now.Add(o.cfg.RetryBackoff)
					target.NextActionAt = &next
					target.TimeoutAt = &next
					if err := updateStepInTx(txDB, *target, now); err != nil {
						return false, err
					}
				}
			case OutcomeCancelled, OutcomeCompensated:
				if reply.Outcome == OutcomeCancelled {
					target.Status = StepCancelled
				} else {
					target.Status = StepCompensated
				}
				target.ErrorCode = reply.ErrorCode
				target.LastError = reply.ErrorMessage
				target.NextActionAt = nil
				target.TimeoutAt = nil
				if err := updateStepInTx(txDB, *target, now); err != nil {
					return false, err
				}
				inst.FailureStep = target.StepName
				inst.FailureCode = firstNonEmpty(reply.ErrorCode, string(reply.Outcome))
				inst.LastError = firstNonEmpty(reply.ErrorMessage, "step cancelled on participant")
				changed = true
				if err := o.enterCompensationInTx(txCtx, txDB, cw, inst, steps, now); err != nil {
					return false, err
				}
			case OutcomeCompensationFailed:
				target.Status = StepCompensationFailed
				target.ErrorCode = reply.ErrorCode
				target.LastError = reply.ErrorMessage
				target.NextActionAt = nil
				target.TimeoutAt = nil
				if err := updateStepInTx(txDB, *target, now); err != nil {
					return false, err
				}
				inst.Status = StatusManualRequired
				inst.FailureStep = target.StepName
				inst.FailureCode = firstNonEmpty(reply.ErrorCode, "COMPENSATION_FAILED")
				inst.LastError = reply.ErrorMessage
				changed = true
			}
		}

	case StatusCompensating:
		if target.Status == StepCompensating || target.Status == StepDispatched || target.Status == StepUnknown {
			switch reply.Outcome {
			case OutcomeCompensated:
				target.Status = StepCompensated
				target.ErrorCode = ""
				target.LastError = ""
				target.NextActionAt = nil
				target.TimeoutAt = nil
				if err := updateStepInTx(txDB, *target, now); err != nil {
					return false, err
				}
				changed = true
				if err := o.advanceCompensationInTx(txCtx, txDB, cw, inst, steps, now); err != nil {
					return false, err
				}
			case OutcomeCancelled:
				target.Status = StepCancelled
				target.ErrorCode = ""
				target.LastError = ""
				target.NextActionAt = nil
				target.TimeoutAt = nil
				if err := updateStepInTx(txDB, *target, now); err != nil {
					return false, err
				}
				changed = true
				if err := o.advanceCompensationInTx(txCtx, txDB, cw, inst, steps, now); err != nil {
					return false, err
				}
			case OutcomeRejected:
				// 在途正向确定拒绝：参与方已回滚且未留下业务效果，视同本节点收口。
				target.Status = StepRejected
				target.ErrorCode = reply.ErrorCode
				target.LastError = reply.ErrorMessage
				target.NextActionAt = nil
				target.TimeoutAt = nil
				if err := updateStepInTx(txDB, *target, now); err != nil {
					return false, err
				}
				changed = true
				if err := o.advanceCompensationInTx(txCtx, txDB, cw, inst, steps, now); err != nil {
					return false, err
				}
			case OutcomeSucceeded:
				// 补偿阶段收到迟到的正向成功回传：保留其正向结果元数据，绝不回退到 APPLIED 或启动下游，确保继续补偿。
				target.Ownership = reply.Ownership
				target.ResourceVersion = reply.ResourceVersion
				target.ResultPayload = append([]byte(nil), reply.ResultPayload...)
				changed = true
				if target.Status != StepCompensating {
					if err := o.startRemoteCompensationInTx(txCtx, txDB, inst, target, stepSpec, now); err != nil {
						return false, err
					}
				} else if err := updateStepInTx(txDB, *target, now); err != nil {
					return false, err
				}
			case OutcomeCompensationFailed:
				target.Status = StepCompensationFailed
				target.ErrorCode = reply.ErrorCode
				target.LastError = reply.ErrorMessage
				target.NextActionAt = nil
				target.TimeoutAt = nil
				if err := updateStepInTx(txDB, *target, now); err != nil {
					return false, err
				}
				inst.Status = StatusManualRequired
				inst.FailureStep = target.StepName
				inst.FailureCode = firstNonEmpty(reply.ErrorCode, "COMPENSATION_FAILED")
				inst.LastError = firstNonEmpty(reply.ErrorMessage, "participant compensation failed")
				changed = true
			case OutcomeUnknown:
				target.ErrorCode = reply.ErrorCode
				target.LastError = reply.ErrorMessage
				changed = true
				if stepSpec.UnknownPolicy == UnknownPolicyManual || target.CompensateAttempts >= o.maxCompensateAttempts(stepSpec) {
					target.Status = StepCompensationFailed
					target.NextActionAt = nil
					target.TimeoutAt = nil
					if err := updateStepInTx(txDB, *target, now); err != nil {
						return false, err
					}
					inst.Status = StatusManualRequired
					inst.FailureStep = target.StepName
					inst.FailureCode = firstNonEmpty(reply.ErrorCode, "COMPENSATION_UNKNOWN")
					inst.LastError = firstNonEmpty(reply.ErrorMessage, "compensation outcome unknown")
				} else {
					next := now.Add(o.cfg.RetryBackoff)
					target.NextActionAt = &next
					target.TimeoutAt = &next
					if err := updateStepInTx(txDB, *target, now); err != nil {
						return false, err
					}
				}
			}
		}
	}
	return changed, nil
}

// ClaimDue 以短事务 + SKIP LOCKED 抢占一批到期或租约过期的未终结 Saga 实例，颁发递增 claim_token。
func (o *Orchestrator) ClaimDue(ctx context.Context, limit int) ([]ClaimedSaga, error) {
	if o == nil {
		return nil, ErrInvalidConfig
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if limit <= 0 {
		limit = o.cfg.ClaimBatchSize
	}

	var claimed []ClaimedSaga
	err := o.txMgr.InTx(ctx, func(txCtx context.Context) error {
		txDB, err := o.txMgr.TxDB(txCtx)
		if err != nil {
			return err
		}
		now := o.now().UTC()
		leaseUntil := now.Add(o.cfg.LeaseDuration)
		type claimRow struct {
			ID           string    `gorm:"column:id"`
			ClaimToken   int64     `gorm:"column:claim_token"`
			StateVersion int64     `gorm:"column:state_version"`
			LockedUntil  time.Time `gorm:"column:locked_until"`
		}
		var rows []claimRow
		if err := txDB.Raw(`
			WITH due AS (
				SELECT id
				FROM sys_saga_instance
				WHERE status IN ('RUNNING', 'COMPENSATING')
				  AND next_wake_at <= ?
				  AND (locked_until IS NULL OR locked_until <= ?)
				ORDER BY next_wake_at ASC, created_at ASC
				LIMIT ?
				FOR UPDATE SKIP LOCKED
			)
			UPDATE sys_saga_instance i
			SET claim_token = i.claim_token + 1,
			    locked_until = ?,
			    updated_at = ?
			FROM due
			WHERE i.id = due.id
			RETURNING i.id, i.claim_token, i.state_version, i.locked_until`,
			now, now, limit, leaseUntil, now,
		).Scan(&rows).Error; err != nil {
			return fmt.Errorf("saga: claim due instances: %w", err)
		}
		claimed = make([]ClaimedSaga, 0, len(rows))
		for _, r := range rows {
			claimed = append(claimed, ClaimedSaga{
				SagaID:       r.ID,
				ClaimToken:   r.ClaimToken,
				StateVersion: r.StateVersion,
				LockedUntil:  r.LockedUntil.UTC(),
			})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return claimed, nil
}

// AdvanceClaimed 在 claim_token CAS Fencing 保护下推进单个已抢占 Saga 实例：
// 驱动本地步骤执行/补偿、MESSAGE 超时查证与补偿重发、以及 RPC 的「事务 A 准备 → 事务外并发调用 → 事务 B 落盘」。
// 若租约已被新实例接管或已被回传消息更新，立即返回 ErrLeaseLost 且不写入任何状态。
func (o *Orchestrator) AdvanceClaimed(ctx context.Context, claimed ClaimedSaga) error {
	return o.advanceClaimed(ctx, claimed, 0)
}

// recoveryTransactionContext 只在 Worker 指定预算时增加数据库期限；
// 公开手工推进入口沿用调用方 Context 的期限，保持消息路径的既有语义。
func recoveryTransactionContext(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if timeout > 0 {
		return context.WithTimeout(ctx, timeout)
	}
	return context.WithCancel(ctx)
}

// advanceClaimed 对短数据库操作分别限时，远端调用继承服务级 Context，
// 避免扫描或前一笔实例的预算截断仍在自身步骤期限内的 RPC。
func (o *Orchestrator) advanceClaimed(ctx context.Context, claimed ClaimedSaga, transactionTimeout time.Duration) error {
	if o == nil {
		return ErrInvalidConfig
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if claimed.SagaID == "" || claimed.ClaimToken <= 0 {
		return ErrLeaseLost
	}

	prepareCtx, cancelPrepare := recoveryTransactionContext(ctx, transactionTimeout)
	batch, err := o.PrepareClaimedRPC(prepareCtx, claimed)
	cancelPrepare()
	if err != nil {
		return err
	}
	if len(batch.Calls) == 0 {
		return nil
	}
	outcomes := o.InvokePreparedRPC(ctx, batch)
	// 调用取消或超时只说明结果待查证，仍须以独立、有界的短事务保存 UNKNOWN。
	// 保留 Context 值用于归因；不启动新的远端调用，结果保存最多占用此事务预算。
	if transactionTimeout <= 0 {
		transactionTimeout = defaultRecoveryStepTimeout
	}
	resultCtx, cancelResult := context.WithTimeout(context.WithoutCancel(ctx), transactionTimeout)
	defer cancelResult()
	return errors.Join(o.ApplyRPCResults(resultCtx, claimed, outcomes), ctx.Err())
}

// ProcessDueOnce 抢占并推进一批到期未终结 Saga 实例，返回本轮处理的实例数。
func (o *Orchestrator) ProcessDueOnce(ctx context.Context) (int, error) {
	return o.processDueOnce(ctx, 0)
}

func (o *Orchestrator) processDueOnce(ctx context.Context, transactionTimeout time.Duration) (int, error) {
	if o == nil {
		return 0, ErrInvalidConfig
	}
	if ctx == nil {
		ctx = context.Background()
	}
	claimCtx, cancelClaim := recoveryTransactionContext(ctx, transactionTimeout)
	claimed, err := o.ClaimDue(claimCtx, o.cfg.ClaimBatchSize)
	cancelClaim()
	if err != nil {
		return 0, err
	}
	var errs error
	processed := 0
	for _, item := range claimed {
		if ctx != nil && ctx.Err() != nil {
			break
		}
		if err := o.advanceClaimed(ctx, item, transactionTimeout); err != nil {
			if errors.Is(err, ErrLeaseLost) {
				continue
			}
			errs = errors.Join(errs, err)
			continue
		}
		processed++
	}
	return processed, errs
}

func (o *Orchestrator) saveClaimedInstanceCAS(txDB *gorm.DB, inst Instance, expectedClaimToken int64, now time.Time) error {
	res := txDB.Exec(`
		UPDATE sys_saga_instance
		SET status = ?,
		    state_version = state_version + 1,
		    locked_until = NULL,
		    next_wake_at = ?,
		    failure_step = ?,
		    failure_code = ?,
		    last_error = ?,
		    updated_at = ?,
		    completed_at = ?
		WHERE id = ? AND claim_token = ?`,
		string(inst.Status),
		inst.NextWakeAt,
		inst.FailureStep,
		inst.FailureCode,
		inst.LastError,
		now,
		inst.CompletedAt,
		inst.ID,
		expectedClaimToken,
	)
	if res.Error != nil {
		return fmt.Errorf("saga: CAS update instance %s: %w", inst.ID, res.Error)
	}
	if res.RowsAffected != 1 {
		return ErrLeaseLost
	}
	return nil
}

func (o *Orchestrator) progressForwardInTx(
	txCtx context.Context,
	txDB *gorm.DB,
	cw *compiledWorkflow,
	inst *Instance,
	steps []StepState,
	now time.Time,
	inlineLocal bool,
) error {
	byName := stepMapByName(steps)

	for {
		advanced := false
		for i := range steps {
			st := &steps[i]
			if st.Status != StepPending {
				continue
			}
			if !allDepsApplied(st.DependsOn, byName) {
				continue
			}
			spec := cw.byName[st.StepName]
			if st.StepKind == StepKindLocal {
				if !inlineLocal {
					if st.NextActionAt != nil {
						continue
					}
					// 留给后台 RecoveryWorker 在独立租约事务内执行非首步本地动作。
					t := now
					st.NextActionAt = &t
					if err := updateStepInTx(txDB, *st, now); err != nil {
						return err
					}
					continue
				}
				inputBytes, digest, err := buildStepInput(inst, spec, byName)
				if err != nil {
					return err
				}
				out, err := spec.LocalExecute(txCtx, LocalStepRequest{
					SagaID:          inst.ID,
					OperationID:     inst.OperationID,
					WorkflowName:    inst.WorkflowName,
					WorkflowVersion: inst.WorkflowVersion,
					StepName:        st.StepName,
					StepID:          st.StepID,
					Scope:           inst.Scope(),
					RequestDigest:   digest,
					Payload:         bytes.Clone(inputBytes),
					CompletedSteps:  cloneCompletedSteps(byName),
				})
				if err != nil {
					return err
				}
				if out.Rejected {
					return Reject(out.RejectCode, out.RejectMessage)
				}
				if err := out.Ownership.Validate(); err != nil {
					return err
				}
				st.Status = StepApplied
				st.InputPayload = inputBytes
				st.RequestDigest = digest
				st.Ownership = out.Ownership
				st.ResourceVersion = out.ResourceVersion
				st.ResultPayload = bytes.Clone(out.Payload)
				st.ForwardAttempts++
				st.NextActionAt = nil
				st.TimeoutAt = nil
				if err := updateStepInTx(txDB, *st, now); err != nil {
					return err
				}
				byName[st.StepName] = *st
				advanced = true
				continue
			}

			// 远端步骤：确定性构造输入并按传输类型准备派发（MESSAGE 同事务写 Outbox；RPC 固化待调用意图，在事务外调用）。
			inputBytes, digest, err := buildStepInput(inst, spec, byName)
			if err != nil {
				return err
			}
			st.InputPayload = inputBytes
			st.RequestDigest = digest
			if st.Transport == TransportRPC {
				t := now
				st.Status = StepDispatched
				st.NextActionAt = &t
				st.TimeoutAt = nil
				if err := updateStepInTx(txDB, *st, now); err != nil {
					return err
				}
			} else {
				if err := o.dispatchRemoteForwardInTx(txCtx, txDB, inst, st, spec, PhaseForward, now); err != nil {
					return err
				}
			}
			byName[st.StepName] = *st
			advanced = true
		}
		if !advanced {
			break
		}
	}

	allApplied := true
	for _, st := range steps {
		if st.Status != StepApplied {
			allApplied = false
			break
		}
	}
	if allApplied {
		inst.Status = StatusSucceeded
		doneAt := now
		inst.CompletedAt = &doneAt
	}
	return nil
}

func (o *Orchestrator) executeReadyLocalStepsInTx(
	txCtx context.Context,
	txDB *gorm.DB,
	cw *compiledWorkflow,
	inst *Instance,
	steps []StepState,
	now time.Time,
) error {
	byName := stepMapByName(steps)
	for i := range steps {
		if inst.Status != StatusRunning {
			return nil
		}
		st := &steps[i]
		if st.StepKind != StepKindLocal || st.Status != StepPending {
			continue
		}
		if !allDepsApplied(st.DependsOn, byName) {
			continue
		}
		if st.NextActionAt != nil && st.NextActionAt.After(now) {
			continue
		}
		spec := cw.byName[st.StepName]
		inputBytes, digest, err := buildStepInput(inst, spec, byName)
		if err != nil {
			return err
		}
		st.InputPayload = inputBytes
		st.RequestDigest = digest

		var out StepOutput
		execErr := o.txMgr.InSavepoint(txCtx, func(scopeCtx context.Context) error {
			var execErr error
			out, execErr = spec.LocalExecute(scopeCtx, LocalStepRequest{
				SagaID:          inst.ID,
				OperationID:     inst.OperationID,
				WorkflowName:    inst.WorkflowName,
				WorkflowVersion: inst.WorkflowVersion,
				StepName:        st.StepName,
				StepID:          st.StepID,
				Scope:           inst.Scope(),
				RequestDigest:   digest,
				Payload:         bytes.Clone(inputBytes),
				CompletedSteps:  cloneCompletedSteps(byName),
			})
			return validateStepOutput(out, execErr)
		})

		if execErr == nil {
			st.Status = StepApplied
			st.Ownership = out.Ownership
			st.ResourceVersion = out.ResourceVersion
			st.ResultPayload = bytes.Clone(out.Payload)
			st.ForwardAttempts++
			st.ErrorCode = ""
			st.LastError = ""
			st.NextActionAt = nil
			st.TimeoutAt = nil
			if err := updateStepInTx(txDB, *st, now); err != nil {
				return err
			}
			byName[st.StepName] = *st
			continue
		}

		if rej, ok := AsBusinessRejection(execErr); ok {
			st.Status = StepRejected
			st.ForwardAttempts++
			st.ErrorCode = rej.Code
			st.LastError = rej.Message
			st.NextActionAt = nil
			st.TimeoutAt = nil
			if err := updateStepInTx(txDB, *st, now); err != nil {
				return err
			}
			inst.FailureStep = st.StepName
			inst.FailureCode = rej.Code
			inst.LastError = rej.Message
			return o.enterCompensationInTx(txCtx, txDB, cw, inst, steps, now)
		}

		if unk, ok := AsUnknownOutcome(execErr); ok {
			st.Status = StepUnknown
			st.ForwardAttempts++
			st.ErrorCode = unk.Code
			st.LastError = unk.Message
			st.NextActionAt = nil
			st.TimeoutAt = nil
			if err := updateStepInTx(txDB, *st, now); err != nil {
				return err
			}
			inst.Status = StatusManualRequired
			inst.FailureStep = st.StepName
			inst.FailureCode = unk.Code
			inst.LastError = unk.Message
			return nil
		}

		st.ForwardAttempts++
		st.LastError = execErr.Error()
		if st.ForwardAttempts >= o.maxForwardAttempts(spec) {
			st.Status = StepRejected
			st.ErrorCode = "LOCAL_FORWARD_EXHAUSTED"
			st.NextActionAt = nil
			st.TimeoutAt = nil
			if err := updateStepInTx(txDB, *st, now); err != nil {
				return err
			}
			inst.FailureStep = st.StepName
			inst.FailureCode = st.ErrorCode
			inst.LastError = st.LastError
			return o.enterCompensationInTx(txCtx, txDB, cw, inst, steps, now)
		}
		next := now.Add(o.cfg.RetryBackoff)
		st.NextActionAt = &next
		if err := updateStepInTx(txDB, *st, now); err != nil {
			return err
		}
	}
	return nil
}

func (o *Orchestrator) handleDueForwardStepsInTx(
	txCtx context.Context,
	txDB *gorm.DB,
	cw *compiledWorkflow,
	inst *Instance,
	steps []StepState,
	now time.Time,
) error {
	for i := range steps {
		if inst.Status != StatusRunning {
			return nil
		}
		st := &steps[i]
		if st.StepKind != StepKindRemote || st.Transport != TransportMessage {
			continue
		}
		if st.Status != StepDispatched && st.Status != StepUnknown {
			continue
		}
		due := (st.TimeoutAt != nil && !st.TimeoutAt.After(now)) || (st.NextActionAt != nil && !st.NextActionAt.After(now))
		if !due {
			continue
		}

		spec := cw.byName[st.StepName]
		// 超时或结果丢失不能推定未执行，先显式进入 UNKNOWN 状态。
		st.Status = StepUnknown
		totalAttempts := st.ForwardAttempts + st.ProbeAttempts
		if totalAttempts >= o.maxForwardAttempts(spec) {
			st.ErrorCode = firstNonEmpty(st.ErrorCode, "STEP_TIMEOUT_UNKNOWN")
			st.LastError = firstNonEmpty(st.LastError, "step timed out with unknown outcome")
			st.NextActionAt = nil
			st.TimeoutAt = nil
			if err := updateStepInTx(txDB, *st, now); err != nil {
				return err
			}
			inst.FailureStep = st.StepName
			inst.FailureCode = st.ErrorCode
			inst.LastError = st.LastError
			if spec.UnknownPolicy == UnknownPolicyManual {
				inst.Status = StatusManualRequired
				return nil
			}
			return o.enterCompensationInTx(txCtx, txDB, cw, inst, steps, now)
		}

		phase := PhaseForward
		if spec.ProbeOnlyOnTimeout {
			phase = PhaseProbe
		}
		if err := o.dispatchRemoteForwardInTx(txCtx, txDB, inst, st, spec, phase, now); err != nil {
			return err
		}
	}
	return nil
}

func (o *Orchestrator) enterCompensationInTx(
	txCtx context.Context,
	txDB *gorm.DB,
	cw *compiledWorkflow,
	inst *Instance,
	steps []StepState,
	now time.Time,
) error {
	inst.Status = StatusCompensating
	// 1. 立即阻止所有尚未派发的后续节点（如并行分支失败后的汇合节点 D）。
	for i := range steps {
		if steps[i].Status == StepPending {
			steps[i].Status = StepSkipped
			steps[i].NextActionAt = nil
			steps[i].TimeoutAt = nil
			if err := updateStepInTx(txDB, steps[i], now); err != nil {
				return err
			}
		}
	}
	// 2. 立即对所有在途或未知节点（DISPATCHED / UNKNOWN）发起 COMPENSATE/取消仲裁，绝不漏掉它们便宣告已回滚。
	for i := range steps {
		st := &steps[i]
		if st.Status != StepDispatched && st.Status != StepUnknown {
			continue
		}
		spec := cw.byName[st.StepName]
		if st.StepKind == StepKindRemote {
			if err := o.startRemoteCompensationInTx(txCtx, txDB, inst, st, spec, now); err != nil {
				return err
			}
		} else {
			t := now
			st.Status = StepCompensating
			st.NextActionAt = &t
			st.TimeoutAt = nil
			if err := updateStepInTx(txDB, *st, now); err != nil {
				return err
			}
		}
	}
	// 3. 按反向依赖触发已提交节点的补偿。
	return o.advanceCompensationInTx(txCtx, txDB, cw, inst, steps, now)
}

func (o *Orchestrator) advanceCompensationInTx(
	txCtx context.Context,
	txDB *gorm.DB,
	cw *compiledWorkflow,
	inst *Instance,
	steps []StepState,
	now time.Time,
) error {
	byName := stepMapByName(steps)

	// 反向遍历拓扑序：凡全部下游依赖均已收口（REJECTED/SKIPPED/COMPENSATED/CANCELLED）的 APPLIED 节点即可开始补偿；
	// 独立并行分支的下游均已收口时，将在同一事务中并行派发 COMPENSATE。
	for i := len(steps) - 1; i >= 0; i-- {
		st := &steps[i]
		if st.Status != StepApplied {
			continue
		}
		if !allDependentsSettled(cw.dependents[st.StepName], byName) {
			continue
		}
		spec := cw.byName[st.StepName]
		if st.StepKind == StepKindRemote {
			if err := o.startRemoteCompensationInTx(txCtx, txDB, inst, st, spec, now); err != nil {
				return err
			}
		} else {
			t := now
			st.Status = StepCompensating
			st.NextActionAt = &t
			st.TimeoutAt = nil
			if err := updateStepInTx(txDB, *st, now); err != nil {
				return err
			}
		}
		byName[st.StepName] = *st
	}

	allSettled := true
	hasCompFailure := false
	for _, st := range steps {
		if st.Status == StepCompensationFailed {
			hasCompFailure = true
		}
		if !st.Status.IsCompensationSettled() {
			allSettled = false
		}
	}
	if hasCompFailure {
		inst.Status = StatusManualRequired
		return nil
	}
	if allSettled {
		inst.Status = StatusCompensated
		doneAt := now
		inst.CompletedAt = &doneAt
	}
	return nil
}

func (o *Orchestrator) handleDueCompensationStepsInTx(
	txCtx context.Context,
	txDB *gorm.DB,
	cw *compiledWorkflow,
	inst *Instance,
	steps []StepState,
	now time.Time,
) error {
	for i := range steps {
		if inst.Status != StatusCompensating {
			return nil
		}
		st := &steps[i]
		if st.Status != StepCompensating {
			continue
		}
		if st.NextActionAt != nil && st.NextActionAt.After(now) {
			continue
		}
		spec := cw.byName[st.StepName]
		maxAttempts := o.maxCompensateAttempts(spec)

		if st.StepKind == StepKindLocal {
			compErr := o.txMgr.InSavepoint(txCtx, func(scopeCtx context.Context) error {
				return spec.LocalCompensate(scopeCtx, LocalCompensateRequest{
					SagaID:          inst.ID,
					OperationID:     inst.OperationID,
					WorkflowName:    inst.WorkflowName,
					WorkflowVersion: inst.WorkflowVersion,
					StepName:        st.StepName,
					StepID:          st.StepID,
					Scope:           inst.Scope(),
					RequestDigest:   st.RequestDigest,
					OriginalPayload: bytes.Clone(st.InputPayload),
					Ownership:       st.Ownership,
					ResourceVersion: st.ResourceVersion,
					ForwardResult:   bytes.Clone(st.ResultPayload),
					Attempt:         st.CompensateAttempts + 1,
				})
			})
			if compErr == nil {
				st.Status = StepCompensated
				st.CompensateAttempts++
				st.ErrorCode = ""
				st.LastError = ""
				st.NextActionAt = nil
				st.TimeoutAt = nil
				if err := updateStepInTx(txDB, *st, now); err != nil {
					return err
				}
				continue
			}

			st.CompensateAttempts++
			st.LastError = compErr.Error()
			if cf, ok := AsCompensationFailure(compErr); ok {
				st.Status = StepCompensationFailed
				st.ErrorCode = cf.Code
				st.LastError = cf.Message
				st.NextActionAt = nil
				st.TimeoutAt = nil
				if err := updateStepInTx(txDB, *st, now); err != nil {
					return err
				}
				inst.Status = StatusManualRequired
				inst.FailureStep = st.StepName
				inst.FailureCode = cf.Code
				inst.LastError = cf.Message
				return nil
			}
			if st.CompensateAttempts >= maxAttempts {
				st.Status = StepCompensationFailed
				st.ErrorCode = "COMPENSATION_RETRY_EXHAUSTED"
				st.NextActionAt = nil
				st.TimeoutAt = nil
				if err := updateStepInTx(txDB, *st, now); err != nil {
					return err
				}
				inst.Status = StatusManualRequired
				inst.FailureStep = st.StepName
				inst.FailureCode = st.ErrorCode
				inst.LastError = st.LastError
				return nil
			}
			next := now.Add(o.cfg.RetryBackoff)
			st.NextActionAt = &next
			if err := updateStepInTx(txDB, *st, now); err != nil {
				return err
			}
			continue
		}

		// 远端补偿到期重发（仅 MESSAGE；RPC 在 PrepareClaimedRPC 中准备并事务外调用）或超限转 MANUAL_REQUIRED。
		if st.Transport != TransportMessage {
			continue
		}
		if st.CompensateAttempts >= maxAttempts {
			st.Status = StepCompensationFailed
			st.ErrorCode = "COMPENSATION_RETRY_EXHAUSTED"
			st.LastError = firstNonEmpty(st.LastError, "remote compensation attempts exhausted")
			st.NextActionAt = nil
			st.TimeoutAt = nil
			if err := updateStepInTx(txDB, *st, now); err != nil {
				return err
			}
			inst.Status = StatusManualRequired
			inst.FailureStep = st.StepName
			inst.FailureCode = st.ErrorCode
			inst.LastError = st.LastError
			return nil
		}
		if err := o.dispatchRemoteCompensateInTx(txCtx, txDB, inst, st, spec, now); err != nil {
			return err
		}
	}
	return nil
}

func (o *Orchestrator) startRemoteCompensationInTx(
	txCtx context.Context,
	txDB *gorm.DB,
	inst *Instance,
	st *StepState,
	spec StepSpec,
	now time.Time,
) error {
	if st.Transport == TransportRPC {
		t := now
		st.Status = StepCompensating
		st.NextActionAt = &t
		st.TimeoutAt = nil
		return updateStepInTx(txDB, *st, now)
	}
	return o.dispatchRemoteCompensateInTx(txCtx, txDB, inst, st, spec, now)
}

func (o *Orchestrator) dispatchRemoteForwardInTx(
	txCtx context.Context,
	txDB *gorm.DB,
	inst *Instance,
	st *StepState,
	spec StepSpec,
	phase ActionPhase,
	now time.Time,
) error {
	if phase == PhaseProbe {
		st.ProbeAttempts++
	} else {
		st.ForwardAttempts++
		if st.Status == StepPending {
			st.Status = StepDispatched
		}
	}
	attempt := st.ForwardAttempts + st.ProbeAttempts
	timeout := o.stepTimeout(spec)
	deadline := now.Add(timeout)
	st.TimeoutAt = &deadline
	st.NextActionAt = &deadline

	cmd := CommandMessage{
		ProtocolVersion:   ProtocolVersionV1,
		SagaID:            inst.ID,
		OperationID:       inst.OperationID,
		WorkflowName:      inst.WorkflowName,
		WorkflowVersion:   inst.WorkflowVersion,
		StepName:          st.StepName,
		StepID:            st.StepID,
		Participant:       st.Participant,
		OrchestratorAppID: inst.OrchestratorAppID,
		TenantID:          inst.TenantID,
		GlobalScope:       inst.GlobalScope,
		Phase:             phase,
		Attempt:           attempt,
		RequestDigest:     st.RequestDigest,
		Payload:           toRawJSON(st.InputPayload),
		ReplyEventType:    st.ReplyEventType,
	}
	payload, err := MarshalCommand(cmd)
	if err != nil {
		return err
	}
	if err := updateStepInTx(txDB, *st, now); err != nil {
		return err
	}
	return o.outbox.Append(txCtx, st.CommandEventType, payload,
		outbox.WithScope(inst.Scope()),
		outbox.WithAggregate(StepAggregateType, inst.ID+":"+st.StepName, uint64(attempt)),
		outbox.WithCorrelationID(inst.OperationID),
	)
}

func (o *Orchestrator) dispatchRemoteCompensateInTx(
	txCtx context.Context,
	txDB *gorm.DB,
	inst *Instance,
	st *StepState,
	spec StepSpec,
	now time.Time,
) error {
	st.Status = StepCompensating
	st.CompensateAttempts++
	timeout := o.stepTimeout(spec)
	nextRetry := now.Add(o.cfg.RetryBackoff)
	deadline := now.Add(timeout)
	if nextRetry.After(deadline) {
		nextRetry = deadline
	}
	st.NextActionAt = &nextRetry
	st.TimeoutAt = &deadline

	cmd := CommandMessage{
		ProtocolVersion:   ProtocolVersionV1,
		SagaID:            inst.ID,
		OperationID:       inst.OperationID,
		WorkflowName:      inst.WorkflowName,
		WorkflowVersion:   inst.WorkflowVersion,
		StepName:          st.StepName,
		StepID:            st.StepID,
		Participant:       st.Participant,
		OrchestratorAppID: inst.OrchestratorAppID,
		TenantID:          inst.TenantID,
		GlobalScope:       inst.GlobalScope,
		Phase:             PhaseCompensate,
		Attempt:           st.CompensateAttempts,
		RequestDigest:     st.RequestDigest,
		Payload:           toRawJSON(st.InputPayload),
		ForwardResult:     toRawJSON(st.ResultPayload),
		ReplyEventType:    st.ReplyEventType,
	}
	payload, err := MarshalCommand(cmd)
	if err != nil {
		return err
	}
	if err := updateStepInTx(txDB, *st, now); err != nil {
		return err
	}
	return o.outbox.Append(txCtx, st.CommandEventType, payload,
		outbox.WithScope(inst.Scope()),
		outbox.WithAggregate(StepAggregateType, inst.ID+":"+st.StepName, uint64(st.CompensateAttempts)),
		outbox.WithCorrelationID(inst.OperationID),
	)
}

func (o *Orchestrator) computeNextWakeAt(status InstanceStatus, steps []StepState, now time.Time) time.Time {
	if status.IsTerminal() {
		return now.Add(24 * time.Hour)
	}
	var earliest *time.Time
	consider := func(t *time.Time) {
		if t == nil {
			return
		}
		cp := t.UTC()
		if earliest == nil || cp.Before(*earliest) {
			earliest = &cp
		}
	}
	for _, st := range steps {
		switch st.Status {
		case StepPending:
			if st.StepKind == StepKindLocal && st.NextActionAt != nil {
				consider(st.NextActionAt)
			}
		case StepDispatched, StepUnknown, StepCompensating:
			consider(st.NextActionAt)
			consider(st.TimeoutAt)
		}
	}
	if earliest == nil {
		return now.Add(o.cfg.RetryBackoff)
	}
	return *earliest
}

func (o *Orchestrator) stepTimeout(spec StepSpec) time.Duration {
	if spec.Timeout > 0 {
		return spec.Timeout
	}
	return o.cfg.DefaultStepTimeout
}

func (o *Orchestrator) maxForwardAttempts(spec StepSpec) int {
	if spec.MaxForwardAttempts > 0 {
		return spec.MaxForwardAttempts
	}
	return o.cfg.DefaultMaxForwardAttempts
}

func (o *Orchestrator) maxCompensateAttempts(spec StepSpec) int {
	if spec.MaxCompensateAttempts > 0 {
		return spec.MaxCompensateAttempts
	}
	return o.cfg.DefaultMaxCompensateAttempts
}

func buildStepInput(inst *Instance, spec StepSpec, byName map[string]StepState) ([]byte, string, error) {
	var payload []byte
	var err error
	if spec.BuildInput != nil {
		payload, err = spec.BuildInput(InputBuildContext{
			SagaID:          inst.ID,
			OperationID:     inst.OperationID,
			WorkflowName:    inst.WorkflowName,
			WorkflowVersion: inst.WorkflowVersion,
			StepName:        spec.Name,
			StepID:          spec.StepID,
			Scope:           inst.Scope(),
			SagaInput:       bytes.Clone(inst.InputPayload),
			CompletedSteps:  cloneCompletedSteps(byName),
		})
		if err != nil {
			return nil, "", fmt.Errorf("saga: build input for step %s: %w", spec.Name, err)
		}
	} else {
		payload = bytes.Clone(inst.InputPayload)
	}
	payload = normalizeJSONBytes(payload)
	digest := ComputeStepDigest(inst.WorkflowName, inst.WorkflowVersion, spec.StepID, inst.Scope(), payload)
	return payload, digest, nil
}

func stepMapByName(steps []StepState) map[string]StepState {
	m := make(map[string]StepState, len(steps))
	for _, st := range steps {
		m[st.StepName] = st
	}
	return m
}

func cloneCompletedSteps(byName map[string]StepState) map[string]StepState {
	out := make(map[string]StepState)
	for k, v := range byName {
		if v.Status == StepApplied {
			cp := v
			cp.InputPayload = bytes.Clone(v.InputPayload)
			cp.ResultPayload = bytes.Clone(v.ResultPayload)
			cp.DependsOn = append([]string(nil), v.DependsOn...)
			out[k] = cp
		}
	}
	return out
}

func allDepsApplied(deps []string, byName map[string]StepState) bool {
	for _, dep := range deps {
		st, ok := byName[dep]
		if !ok || st.Status != StepApplied {
			return false
		}
	}
	return true
}

func allDependentsSettled(dependents []string, byName map[string]StepState) bool {
	for _, dep := range dependents {
		st, ok := byName[dep]
		if !ok || !st.Status.IsCompensationSettled() {
			return false
		}
	}
	return true
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}
