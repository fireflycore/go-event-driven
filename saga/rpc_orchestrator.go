package saga

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/fireflycore/go-event-driven/inbox"
	"gorm.io/gorm"
)

// PreparedRPCCall 描述在事务 A 中已完成持久化准备、等待在数据库事务外执行的单条 RPC 调用。
type PreparedRPCCall struct {
	StepName      string
	StepID        string
	Phase         ActionPhase
	DispatchToken int64
	Timeout       time.Duration
	Invocation    Invocation
}

// PreparedRPCBatch 表示事务 A 为单个已抢占 Saga 实例准备的一批可并发执行的 RPC 调用。
type PreparedRPCBatch struct {
	Claimed    ClaimedSaga
	LeaseUntil time.Time
	Calls      []PreparedRPCCall
}

// RPCCallOutcome 表示单条事务外 RPC 调用的原始返回或传输错误，交由事务 B 核验与落盘。
type RPCCallOutcome struct {
	StepName      string
	StepID        string
	Phase         ActionPhase
	DispatchToken int64
	Result        InvocationResult
	Err           error
}

// RenewLease 在独立短事务内续期当前持有者的租约；若租约已被其他实例接管则返回 ErrLeaseLost。
func (o *Orchestrator) RenewLease(ctx context.Context, claimed ClaimedSaga, activeStepNames ...string) (time.Time, error) {
	if o == nil {
		return time.Time{}, ErrInvalidConfig
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if claimed.SagaID == "" || claimed.ClaimToken <= 0 {
		return time.Time{}, ErrLeaseLost
	}
	var nextLease time.Time
	err := o.txMgr.InTx(ctx, func(txCtx context.Context) error {
		txDB, err := o.txMgr.TxDB(txCtx)
		if err != nil {
			return err
		}
		now := o.now().UTC()
		nextLease = now.Add(o.cfg.LeaseDuration)
		res := txDB.Exec(`
			UPDATE sys_saga_instance
			SET locked_until = ?,
			    next_wake_at = CASE WHEN next_wake_at < ? THEN ? ELSE next_wake_at END,
			    updated_at = ?
			WHERE id = ?
			  AND claim_token = ?
			  AND status IN ('RUNNING', 'COMPENSATING')`,
			nextLease, nextLease, nextLease, now, claimed.SagaID, claimed.ClaimToken,
		)
		if res.Error != nil {
			return fmt.Errorf("saga: renew lease for %s: %w", claimed.SagaID, res.Error)
		}
		if res.RowsAffected != 1 {
			return ErrLeaseLost
		}
		if len(activeStepNames) > 0 {
			if err := txDB.Exec(`
				UPDATE sys_saga_step
				SET next_action_at = CASE
				        WHEN timeout_at IS NOT NULL AND timeout_at < ? THEN timeout_at
				        ELSE ?
				    END,
				    updated_at = ?
				WHERE saga_id = ?
				  AND step_name IN ?
				  AND status IN ('DISPATCHED', 'UNKNOWN', 'COMPENSATING')`,
				nextLease, nextLease, now, claimed.SagaID, activeStepNames,
			).Error; err != nil {
				return fmt.Errorf("saga: extend active rpc step wake time: %w", err)
			}
		}
		return nil
	})
	if err != nil {
		return time.Time{}, err
	}
	return nextLease, nil
}

// PrepareClaimedRPC 执行 RPC 推进的「事务 A：准备」阶段：
// 在 claim_token CAS 保护下校验流程传输一致性、推进本地/消息节点，并为所有到期的 RPC 节点递增 dispatch_token 与尝试次数后提交。
// 若无到期 RPC 调用则释放租约；若有到期 RPC 调用则持有租约提交并立即释放数据库锁，供事务外调用。
func (o *Orchestrator) PrepareClaimedRPC(ctx context.Context, claimed ClaimedSaga) (PreparedRPCBatch, error) {
	if o == nil {
		return PreparedRPCBatch{}, ErrInvalidConfig
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if claimed.SagaID == "" || claimed.ClaimToken <= 0 {
		return PreparedRPCBatch{}, ErrLeaseLost
	}

	batch := PreparedRPCBatch{
		Claimed: claimed,
	}

	err := o.txMgr.InTx(ctx, func(txCtx context.Context) error {
		txDB, err := o.txMgr.TxDB(txCtx)
		if err != nil {
			return err
		}
		instRow, err := lockInstanceByClaim(txDB, claimed.SagaID, claimed.ClaimToken)
		if err != nil {
			return err
		}
		now := o.now().UTC()
		steps, err := loadStepsInDB(txDB, instRow.ID)
		if err != nil {
			return err
		}
		inst := instRow.toModel(steps)

		if inst.Status.IsTerminal() {
			return o.saveClaimedInstanceCAS(txDB, inst, claimed.ClaimToken, now)
		}

		cw, err := o.lookupWorkflow(inst.WorkflowName, inst.WorkflowVersion)
		if err != nil {
			return err
		}
		if err := verifyStepsMatchWorkflow(steps, cw); err != nil {
			return err
		}

		switch inst.Status {
		case StatusRunning:
			// 1. 执行已就绪的本地步骤（如位于远端节点之后的本地节点）。
			if err := o.executeReadyLocalStepsInTx(txCtx, txDB, cw, &inst, steps, now); err != nil {
				return err
			}
			// 2. 处理超时或到期需查证/重传的 MESSAGE 步骤。
			if inst.Status == StatusRunning {
				if err := o.handleDueForwardStepsInTx(txCtx, txDB, cw, &inst, steps, now); err != nil {
					return err
				}
			}
			// 3. 推进后续已就绪节点（MESSAGE 写 Outbox，RPC 标 DISPATCHED 待本轮准备）或收敛为 SUCCEEDED。
			if inst.Status == StatusRunning {
				if err := o.progressForwardInTx(txCtx, txDB, cw, &inst, steps, now, false); err != nil {
					return err
				}
			}
		case StatusCompensating:
			// 1. 先检查并派发所有反向依赖已满足的待补偿节点。
			if err := o.advanceCompensationInTx(txCtx, txDB, cw, &inst, steps, now); err != nil {
				return err
			}
			// 2. 执行到期本地补偿与重发到期 MESSAGE 补偿命令。
			if inst.Status == StatusCompensating {
				if err := o.handleDueCompensationStepsInTx(txCtx, txDB, cw, &inst, steps, now); err != nil {
					return err
				}
			}
			// 3. 再次收敛反向依赖与全局 COMPENSATED 终态。
			if inst.Status == StatusCompensating {
				if err := o.advanceCompensationInTx(txCtx, txDB, cw, &inst, steps, now); err != nil {
					return err
				}
			}
		}

		// 4. 收集所有到期的 RPC 正向/查证/补偿调用，固化 dispatch_token 并准备在事务外执行。
		calls, leaseUntil, err := o.prepareDueRPCStepsInTx(txCtx, txDB, cw, &inst, steps, now)
		if err != nil {
			return err
		}

		batch.Calls = calls
		batch.LeaseUntil = leaseUntil

		if len(calls) > 0 {
			inst.NextWakeAt = o.computeNextWakeAt(inst.Status, steps, now)
			if leaseUntil.Before(inst.NextWakeAt) {
				inst.NextWakeAt = leaseUntil
			}
			return o.saveClaimedInstanceWithLeaseCAS(txDB, inst, claimed.ClaimToken, leaseUntil, now)
		}

		inst.NextWakeAt = o.computeNextWakeAt(inst.Status, steps, now)
		if err := o.saveClaimedInstanceCAS(txDB, inst, claimed.ClaimToken, now); err != nil {
			return err
		}

		sagaID := inst.ID
		wakeImmediately := !inst.Status.IsTerminal() && !inst.NextWakeAt.After(now)
		return o.txMgr.RegisterAfterCommit(txCtx, func(context.Context) {
			o.notifyWaiters(sagaID)
			if wakeImmediately {
				o.signalWakeup()
			}
		})
	})
	if err != nil {
		return PreparedRPCBatch{}, err
	}
	return batch, nil
}

// InvokePreparedRPC 在数据库事务外以有界并发执行已准备好的 RPC 批次。
// 调用前强制核验 ctx 不携带活跃数据库事务；整个批次排队及调用期间以独立短事务续租，失去租约立即取消在途调用。
func (o *Orchestrator) InvokePreparedRPC(ctx context.Context, batch PreparedRPCBatch) []RPCCallOutcome {
	if len(batch.Calls) == 0 {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	outcomes := make([]RPCCallOutcome, len(batch.Calls))
	if err := inbox.RequireNoTransaction(ctx, o.txMgr); err != nil {
		for i, call := range batch.Calls {
			outcomes[i] = RPCCallOutcome{
				StepName:      call.StepName,
				StepID:        call.StepID,
				Phase:         call.Phase,
				DispatchToken: call.DispatchToken,
				Err:           err,
			}
		}
		return outcomes
	}

	batchCtx, cancelBatch := context.WithCancel(ctx)
	defer cancelBatch()

	// 即使每条 RPC 都很短，信号量队列的累计等待也可能超过租约。
	// 续租覆盖整个批次，不能只比较单条调用的 Timeout。
	stepNames := make([]string, 0, len(batch.Calls))
	for _, call := range batch.Calls {
		stepNames = append(stepNames, call.StepName)
	}

	var renewDone chan struct{}
	if batch.Claimed.SagaID != "" && batch.Claimed.ClaimToken > 0 {
		renewInterval := o.cfg.LeaseDuration / 3
		if renewInterval < 20*time.Millisecond {
			renewInterval = 20 * time.Millisecond
		}
		renewDone = make(chan struct{})
		go func() {
			defer close(renewDone)
			ticker := time.NewTicker(renewInterval)
			defer ticker.Stop()
			for {
				select {
				case <-batchCtx.Done():
					return
				case <-ticker.C:
					renewCtx, renewCancel := context.WithTimeout(batchCtx, renewInterval)
					_, renewErr := o.RenewLease(renewCtx, batch.Claimed, stepNames...)
					renewCancel()
					if errors.Is(renewErr, ErrLeaseLost) {
						cancelBatch()
						return
					}
				}
			}
		}()
	}

	limit := o.cfg.MaxRPCConcurrency
	if limit <= 0 {
		limit = defaultMaxRPCConcurrency
	}
	sem := make(chan struct{}, limit)
	var wg sync.WaitGroup

	for i, call := range batch.Calls {
		wg.Add(1)
		go func(idx int, c PreparedRPCCall) {
			defer wg.Done()
			outcomes[idx] = RPCCallOutcome{
				StepName:      c.StepName,
				StepID:        c.StepID,
				Phase:         c.Phase,
				DispatchToken: c.DispatchToken,
			}
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-batchCtx.Done():
				outcomes[idx].Err = batchCtx.Err()
				return
			}
			// 槽位释放与取消可能同时就绪；取得槽位后再次检查，停止时不再派新调用。
			if err := batchCtx.Err(); err != nil {
				outcomes[idx].Err = err
				return
			}

			invoker, ok := o.lookupRPCInvoker(c.Invocation.RPCBinding)
			if !ok || invoker == nil {
				outcomes[idx] = RPCCallOutcome{
					StepName:      c.StepName,
					StepID:        c.StepID,
					Phase:         c.Phase,
					DispatchToken: c.DispatchToken,
					Err:           fmt.Errorf("%w: %q", ErrMissingRPCBinding, c.Invocation.RPCBinding),
				}
				return
			}

			callCtx, callCancel := context.WithTimeout(batchCtx, c.Timeout)
			res, err := invoker.Invoke(callCtx, c.Invocation)
			callCancel()

			outcomes[idx] = RPCCallOutcome{
				StepName:      c.StepName,
				StepID:        c.StepID,
				Phase:         c.Phase,
				DispatchToken: c.DispatchToken,
				Result:        res,
				Err:           err,
			}
		}(i, call)
	}

	wg.Wait()
	cancelBatch()
	if renewDone != nil {
		<-renewDone
	}
	return outcomes
}

// ApplyRPCResults 执行 RPC 推进的「事务 B：接收」阶段：
// 在 claim_token + dispatch_token 双重 Fencing 下核验对端认证身份、租户、步骤、摘要并原子推进 DAG 状态，
// 随后释放租约并按需唤醒下一轮恢复或通知前台等待者。
func (o *Orchestrator) ApplyRPCResults(ctx context.Context, claimed ClaimedSaga, outcomes []RPCCallOutcome) error {
	if o == nil {
		return ErrInvalidConfig
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if claimed.SagaID == "" || claimed.ClaimToken <= 0 {
		return ErrLeaseLost
	}

	var verificationErr error

	err := o.txMgr.InTx(ctx, func(txCtx context.Context) error {
		txDB, err := o.txMgr.TxDB(txCtx)
		if err != nil {
			return err
		}
		instRow, err := lockInstanceByClaim(txDB, claimed.SagaID, claimed.ClaimToken)
		if err != nil {
			return err
		}
		now := o.now().UTC()
		steps, err := loadStepsInDB(txDB, instRow.ID)
		if err != nil {
			return err
		}
		inst := instRow.toModel(steps)

		if inst.Status.IsTerminal() {
			return o.saveClaimedInstanceCAS(txDB, inst, claimed.ClaimToken, now)
		}

		cw, err := o.lookupWorkflow(inst.WorkflowName, inst.WorkflowVersion)
		if err != nil {
			return err
		}
		if err := verifyStepsMatchWorkflow(steps, cw); err != nil {
			return err
		}

		for _, out := range outcomes {
			if inst.Status.IsTerminal() {
				break
			}
			targetIdx := -1
			for i := range steps {
				if steps[i].StepName == out.StepName {
					targetIdx = i
					break
				}
			}
			if targetIdx < 0 {
				continue
			}
			target := &steps[targetIdx]
			// 校验 dispatch_token：拦截来自过期重试或已被替换阶段的陈旧响应。
			if target.DispatchToken != out.DispatchToken {
				continue
			}
			spec := cw.byName[target.StepName]

			if out.Err != nil {
				if err := o.handleRPCTransportErrorInTx(txCtx, txDB, cw, &inst, steps, target, spec, out, now); err != nil {
					return err
				}
				continue
			}

			if err := o.verifyRPCInvocationResult(&inst, target, out.Result); err != nil {
				// 身份、租户、步骤或摘要不匹配：拒绝推进业务状态，落盘可诊断信息。
				verificationErr = errors.Join(verificationErr, err)
				target.ErrorCode = "UNTRUSTED_REPLY"
				target.LastError = err.Error()
				next := now.Add(o.cfg.RetryBackoff)
				target.NextActionAt = &next
				target.TimeoutAt = &next
				if inst.Status == StatusRunning && (target.Status == StepDispatched || target.Status == StepUnknown) {
					target.Status = StepUnknown
				}
				if uErr := updateStepInTx(txDB, *target, now); uErr != nil {
					return uErr
				}
				continue
			}

			if _, err := o.applyVerifiedReplyInTx(txCtx, txDB, cw, &inst, steps, target, out.Result.Reply, now); err != nil {
				return err
			}
		}

		inst.NextWakeAt = o.computeNextWakeAt(inst.Status, steps, now)
		if err := o.saveClaimedInstanceCAS(txDB, inst, claimed.ClaimToken, now); err != nil {
			return err
		}

		sagaID := inst.ID
		wakeImmediately := !inst.Status.IsTerminal() && !inst.NextWakeAt.After(now)
		return o.txMgr.RegisterAfterCommit(txCtx, func(context.Context) {
			o.notifyWaiters(sagaID)
			if wakeImmediately {
				o.signalWakeup()
			}
		})
	})
	if err != nil {
		return err
	}
	return verificationErr
}

func (o *Orchestrator) prepareDueRPCStepsInTx(
	txCtx context.Context,
	txDB *gorm.DB,
	cw *compiledWorkflow,
	inst *Instance,
	steps []StepState,
	now time.Time,
) ([]PreparedRPCCall, time.Time, error) {
	leaseUntil := now.Add(o.cfg.LeaseDuration)
	var calls []PreparedRPCCall

	if inst.Status == StatusRunning {
		for i := range steps {
			if inst.Status != StatusRunning {
				break
			}
			st := &steps[i]
			if st.StepKind != StepKindRemote || st.Transport != TransportRPC {
				continue
			}
			if st.Status != StepDispatched && st.Status != StepUnknown {
				continue
			}
			due := (st.NextActionAt == nil || !st.NextActionAt.After(now)) ||
				(st.TimeoutAt != nil && !st.TimeoutAt.After(now))
			if !due {
				continue
			}
			spec := cw.byName[st.StepName]
			if st.ForwardAttempts > 0 {
				// 此前已派发但超时/崩溃未落盘结果，不得推定未执行，显式标 UNKNOWN。
				st.Status = StepUnknown
			}
			totalAttempts := st.ForwardAttempts + st.ProbeAttempts
			if totalAttempts >= o.maxForwardAttempts(spec) {
				st.ErrorCode = firstNonEmpty(st.ErrorCode, "STEP_TIMEOUT_UNKNOWN")
				st.LastError = firstNonEmpty(st.LastError, "RPC step timed out with unknown outcome")
				st.NextActionAt = nil
				st.TimeoutAt = nil
				if err := updateStepInTx(txDB, *st, now); err != nil {
					return nil, time.Time{}, err
				}
				inst.FailureStep = st.StepName
				inst.FailureCode = st.ErrorCode
				inst.LastError = st.LastError
				if spec.UnknownPolicy == UnknownPolicyManual {
					inst.Status = StatusManualRequired
					return nil, time.Time{}, nil
				}
				if err := o.enterCompensationInTx(txCtx, txDB, cw, inst, steps, now); err != nil {
					return nil, time.Time{}, err
				}
				// 已切入补偿态：丢弃本轮尚未发出的正向调用，转而准备补偿调用。
				calls = nil
				break
			}

			phase := PhaseForward
			if st.ForwardAttempts == 0 {
				st.ForwardAttempts = 1
				st.Status = StepDispatched
			} else if spec.ProbeOnlyOnTimeout {
				phase = PhaseProbe
				st.ProbeAttempts++
			} else {
				st.ForwardAttempts++
			}
			attempt := st.ForwardAttempts + st.ProbeAttempts
			st.DispatchToken++
			callTimeout := o.stepTimeout(spec)
			deadline := now.Add(callTimeout)
			wakeAt := deadline
			if leaseUntil.Before(wakeAt) {
				wakeAt = leaseUntil
			}
			st.TimeoutAt = &deadline
			st.NextActionAt = &wakeAt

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
			}
			if err := ValidateRPCCommand(cmd); err != nil {
				return nil, time.Time{}, err
			}
			if err := updateStepInTx(txDB, *st, now); err != nil {
				return nil, time.Time{}, err
			}
			calls = append(calls, PreparedRPCCall{
				StepName:      st.StepName,
				StepID:        st.StepID,
				Phase:         phase,
				DispatchToken: st.DispatchToken,
				Timeout:       callTimeout,
				Invocation: Invocation{
					RPCBinding: st.RPCBinding,
					Command:    cmd,
				},
			})
		}
	}

	if inst.Status == StatusCompensating {
		if err := o.advanceCompensationInTx(txCtx, txDB, cw, inst, steps, now); err != nil {
			return nil, time.Time{}, err
		}
		for i := range steps {
			if inst.Status != StatusCompensating {
				break
			}
			st := &steps[i]
			if st.StepKind != StepKindRemote || st.Transport != TransportRPC {
				continue
			}
			if st.Status != StepCompensating {
				continue
			}
			if st.NextActionAt != nil && st.NextActionAt.After(now) {
				continue
			}
			spec := cw.byName[st.StepName]
			if st.CompensateAttempts >= o.maxCompensateAttempts(spec) {
				st.Status = StepCompensationFailed
				st.ErrorCode = "COMPENSATION_RETRY_EXHAUSTED"
				st.LastError = firstNonEmpty(st.LastError, "RPC compensation attempts exhausted")
				st.NextActionAt = nil
				st.TimeoutAt = nil
				if err := updateStepInTx(txDB, *st, now); err != nil {
					return nil, time.Time{}, err
				}
				inst.Status = StatusManualRequired
				inst.FailureStep = st.StepName
				inst.FailureCode = st.ErrorCode
				inst.LastError = st.LastError
				return nil, time.Time{}, nil
			}

			st.CompensateAttempts++
			st.DispatchToken++
			callTimeout := o.stepTimeout(spec)
			deadline := now.Add(callTimeout)
			wakeAt := deadline
			if leaseUntil.Before(wakeAt) {
				wakeAt = leaseUntil
			}
			st.TimeoutAt = &deadline
			st.NextActionAt = &wakeAt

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
			}
			if err := ValidateRPCCommand(cmd); err != nil {
				return nil, time.Time{}, err
			}
			if err := updateStepInTx(txDB, *st, now); err != nil {
				return nil, time.Time{}, err
			}
			calls = append(calls, PreparedRPCCall{
				StepName:      st.StepName,
				StepID:        st.StepID,
				Phase:         PhaseCompensate,
				DispatchToken: st.DispatchToken,
				Timeout:       callTimeout,
				Invocation: Invocation{
					RPCBinding: st.RPCBinding,
					Command:    cmd,
				},
			})
		}
	}

	return calls, leaseUntil, nil
}

func (o *Orchestrator) handleRPCTransportErrorInTx(
	txCtx context.Context,
	txDB *gorm.DB,
	cw *compiledWorkflow,
	inst *Instance,
	steps []StepState,
	target *StepState,
	spec StepSpec,
	out RPCCallOutcome,
	now time.Time,
) error {
	switch inst.Status {
	case StatusRunning:
		if target.Status != StepDispatched && target.Status != StepUnknown {
			return nil
		}
		// 超时、断连或响应丢失绝不能认定远端未提交，显式记为 UNKNOWN 后走查证/幂等重试。
		target.Status = StepUnknown
		target.LastError = out.Err.Error()
		totalAttempts := target.ForwardAttempts + target.ProbeAttempts
		if totalAttempts >= o.maxForwardAttempts(spec) {
			target.ErrorCode = firstNonEmpty(target.ErrorCode, "STEP_TIMEOUT_UNKNOWN")
			target.NextActionAt = nil
			target.TimeoutAt = nil
			if err := updateStepInTx(txDB, *target, now); err != nil {
				return err
			}
			inst.FailureStep = target.StepName
			inst.FailureCode = target.ErrorCode
			inst.LastError = target.LastError
			if spec.UnknownPolicy == UnknownPolicyManual {
				inst.Status = StatusManualRequired
				return nil
			}
			return o.enterCompensationInTx(txCtx, txDB, cw, inst, steps, now)
		}
		next := now.Add(o.cfg.RetryBackoff)
		target.NextActionAt = &next
		target.TimeoutAt = &next
		return updateStepInTx(txDB, *target, now)

	case StatusCompensating:
		if target.Status != StepCompensating {
			return nil
		}
		target.LastError = out.Err.Error()
		if out.Phase != PhaseCompensate {
			// 并行另一分支刚刚失败使本节点转入 COMPENSATING，本节点的正向传输失败不消耗补偿预算，立即派发 COMPENSATE。
			t := now
			target.NextActionAt = &t
			target.TimeoutAt = nil
			return updateStepInTx(txDB, *target, now)
		}
		if target.CompensateAttempts >= o.maxCompensateAttempts(spec) {
			target.Status = StepCompensationFailed
			target.ErrorCode = "COMPENSATION_RETRY_EXHAUSTED"
			target.NextActionAt = nil
			target.TimeoutAt = nil
			if err := updateStepInTx(txDB, *target, now); err != nil {
				return err
			}
			inst.Status = StatusManualRequired
			inst.FailureStep = target.StepName
			inst.FailureCode = target.ErrorCode
			inst.LastError = target.LastError
			return nil
		}
		next := now.Add(o.cfg.RetryBackoff)
		target.NextActionAt = &next
		target.TimeoutAt = &next
		return updateStepInTx(txDB, *target, now)
	}
	return nil
}

func (o *Orchestrator) verifyRPCInvocationResult(inst *Instance, target *StepState, res InvocationResult) error {
	reply := res.Reply
	if err := ValidateReplyMessage(reply); err != nil {
		return fmt.Errorf("%w: %v", ErrUntrustedReply, err)
	}
	if reply.OrchestratorAppID != o.cfg.OrchestratorAppID {
		return fmt.Errorf("%w: reply orchestrator_app_id %q != %q", ErrUntrustedReply, reply.OrchestratorAppID, o.cfg.OrchestratorAppID)
	}
	if reply.SagaID != inst.ID ||
		reply.OperationID != inst.OperationID ||
		reply.WorkflowName != inst.WorkflowName ||
		reply.WorkflowVersion != inst.WorkflowVersion {
		return fmt.Errorf("%w: reply saga identity mismatch for %s", ErrUntrustedReply, inst.ID)
	}
	if reply.GlobalScope != inst.GlobalScope || reply.TenantID != inst.TenantID {
		return fmt.Errorf("%w: reply scope/tenant mismatch for %s", ErrUntrustedReply, inst.ID)
	}
	if reply.StepName != target.StepName || reply.StepID != target.StepID || reply.Participant != target.Participant {
		return fmt.Errorf("%w: reply step or participant mismatch for %q", ErrUntrustedReply, target.StepName)
	}
	if target.RequestDigest == "" || reply.RequestDigest != target.RequestDigest {
		return fmt.Errorf("%w: reply request_digest mismatch for step %q", ErrUntrustedReply, target.StepName)
	}
	peer := strings.TrimSpace(res.VerifiedPeerAppID)
	if target.ExpectedSourceApp == "" || peer == "" || peer != target.ExpectedSourceApp {
		return fmt.Errorf("%w: verified RPC peer %q != required expected identity %q for step %q",
			ErrUntrustedReply, peer, target.ExpectedSourceApp, target.StepName)
	}
	return nil
}

func (o *Orchestrator) saveClaimedInstanceWithLeaseCAS(
	txDB *gorm.DB,
	inst Instance,
	expectedClaimToken int64,
	leaseUntil time.Time,
	now time.Time,
) error {
	res := txDB.Exec(`
		UPDATE sys_saga_instance
		SET status = ?,
		    state_version = state_version + 1,
		    locked_until = ?,
		    next_wake_at = ?,
		    failure_step = ?,
		    failure_code = ?,
		    last_error = ?,
		    updated_at = ?,
		    completed_at = ?
		WHERE id = ? AND claim_token = ?`,
		string(inst.Status),
		leaseUntil.UTC(),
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
		return fmt.Errorf("saga: CAS update leased instance %s: %w", inst.ID, res.Error)
	}
	if res.RowsAffected != 1 {
		return ErrLeaseLost
	}
	return nil
}

func verifyStepsMatchWorkflow(steps []StepState, cw *compiledWorkflow) error {
	if len(steps) != len(cw.spec.Steps) {
		return fmt.Errorf("%w: persisted step count %d != registered %d for %s v%d",
			ErrWorkflowTransportMismatch, len(steps), len(cw.spec.Steps), cw.spec.Name, cw.spec.Version)
	}
	for _, st := range steps {
		spec, ok := cw.byName[st.StepName]
		if !ok {
			return fmt.Errorf("%w: persisted step %q missing in %s v%d",
				ErrWorkflowTransportMismatch, st.StepName, cw.spec.Name, cw.spec.Version)
		}
		if st.StepKind != spec.Kind || st.StepID != spec.StepID {
			return fmt.Errorf("%w: step %q kind/id changed in %s v%d",
				ErrWorkflowTransportMismatch, st.StepName, cw.spec.Name, cw.spec.Version)
		}
		if st.StepKind == StepKindRemote {
			persistedTransport := st.Transport
			if persistedTransport == "" {
				persistedTransport = TransportMessage
			}
			if persistedTransport != spec.Transport ||
				st.RPCBinding != spec.RPCBinding ||
				st.Participant != spec.Participant ||
				st.ExpectedSourceApp != spec.ExpectedSourceAppID {
				return fmt.Errorf("%w: step %q persisted (transport=%q binding=%q participant=%q source=%q) != registered (transport=%q binding=%q participant=%q source=%q)",
					ErrWorkflowTransportMismatch, st.StepName,
					persistedTransport, st.RPCBinding, st.Participant, st.ExpectedSourceApp,
					spec.Transport, spec.RPCBinding, spec.Participant, spec.ExpectedSourceAppID)
			}
			if persistedTransport == TransportMessage &&
				(st.CommandEventType != spec.CommandEventType || st.ReplyEventType != spec.ReplyEventType) {
				return fmt.Errorf("%w: step %q message event types changed in %s v%d",
					ErrWorkflowTransportMismatch, st.StepName, cw.spec.Name, cw.spec.Version)
			}
		}
	}
	return nil
}
