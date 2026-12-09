//go:build integration

package saga_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/internal/testutil/eventtest"
	"github.com/fireflycore/go-event-driven/saga"
	"github.com/fireflycore/gormx/tx"
	"github.com/google/uuid"
	"gorm.io/gorm"
)

// 两端使用不同远程数据库，复用真实 TCP/mTLS 夹具，不通过函数调用替代 RPC。
type rpcRegressionFixture struct {
	dbB        *gorm.DB
	sqlA       *sql.DB
	mgrA       *tx.Manager
	part       *saga.Participant
	pki        *ephemeralPKI
	server     *mTLSParticipantServer
	invoker    saga.RPCInvoker
	wf         saga.Workflow
	executions atomic.Int32
}

func newRPCRegressionFixture(t *testing.T, prefix string, branches int, delay time.Duration) *rpcRegressionFixture {
	t.Helper()
	pgA, pgB := eventtest.LoadPostgresPair(t)
	_, sqlA, mgrA := openIsolatedSchema(t, pgA, prefix+"_a")
	dbB, _, mgrB := openIsolatedSchema(t, pgB, prefix+"_b")
	f := &rpcRegressionFixture{dbB: dbB, sqlA: sqlA, mgrA: mgrA, pki: newEphemeralPKI(t),
		part: newTestRPCParticipant(t, mgrB, "rpc.regression"), wf: saga.Workflow{Name: "rpc.regression", Version: 1}}
	for i := 0; i < branches; i++ {
		name := fmt.Sprintf("b%d", i)
		if err := f.part.RegisterRPCStep(saga.RPCParticipantStep{
			WorkflowName: f.wf.Name, WorkflowVersion: 1, StepName: name, Participant: rpcAppB, AllowedCallers: []string{rpcAppOrch},
			Execute: func(ctx context.Context, req saga.ExecuteRequest) (saga.StepOutput, error) {
				f.executions.Add(1)
				if delay > 0 {
					timer := time.NewTimer(delay)
					defer timer.Stop()
					select {
					case <-ctx.Done():
						return saga.StepOutput{}, ctx.Err()
					case <-timer.C:
					}
				}
				db, err := mgrB.TxDB(ctx)
				if err != nil {
					return saga.StepOutput{}, err
				}
				if err := db.Exec(`INSERT INTO demo_resource VALUES (?, ?, 1, 'ACTIVE')`, req.OperationID+":"+req.StepID, req.OperationID).Error; err != nil {
					return saga.StepOutput{}, err
				}
				return saga.StepOutput{Ownership: saga.OwnershipCreated, ResourceVersion: 1}, nil
			},
			Compensate: func(ctx context.Context, req saga.CompensateRequest) error {
				db, err := mgrB.TxDB(ctx)
				if err != nil {
					return err
				}
				return db.Exec(`DELETE FROM demo_resource WHERE resource_id = ? AND owner_op = ?`, req.OperationID+":"+req.StepID, req.OperationID).Error
			},
		}); err != nil {
			t.Fatal(err)
		}
		f.wf.Steps = append(f.wf.Steps, saga.StepSpec{Name: name, Transport: saga.TransportRPC,
			Participant: rpcAppB, ExpectedSourceAppID: rpcAppB, RPCBinding: "regression.v1"})
	}
	f.server = startMTLSParticipantServer(t, f.pki, rpcAppB, f.part)
	f.invoker = newMTLSInvoker(t, f.pki, rpcAppOrch, f.server.url)
	return f
}

func (f *rpcRegressionFixture) orchestrator(t *testing.T, cfg saga.OrchestratorConfig, invoker saga.RPCInvoker) *saga.Orchestrator {
	t.Helper()
	orch := newTestRPCOrchestrator(t, f.mgrA, cfg, saga.WithRPCInvoker("regression.v1", invoker))
	if err := orch.RegisterWorkflow(f.wf); err != nil {
		t.Fatal(err)
	}
	return orch
}

func (f *rpcRegressionFixture) start(t *testing.T, ctx context.Context, orch *saga.Orchestrator) *saga.Instance {
	t.Helper()
	inst, err := orch.Start(ctx, saga.StartRequest{WorkflowName: f.wf.Name, WorkflowVersion: 1,
		IdempotencyKey: uuid.NewString(), OperationID: uuid.NewString(), Scope: event.TenantScope(rpcTenantID), Input: []byte(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	return inst
}

func TestRPCDefaultWorkerAllowsConfiguredStepDeadline(t *testing.T) {
	f := newRPCRegressionFixture(t, "rpc_default", 1, 16*time.Second)
	orch := f.orchestrator(t, saga.DefaultOrchestratorConfig(rpcAppOrch), f.invoker)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	inst := f.start(t, ctx, orch)
	w, err := saga.NewRecoveryWorker(orch, saga.DefaultRecoveryWorkerConfig())
	if err != nil {
		t.Fatal(err)
	}
	n, err := w.ProcessOnce(ctx)
	if err != nil || n != 1 {
		t.Fatalf("16s action within default 30s RPC deadline: processed=%d err=%v", n, err)
	}
	got, err := orch.Get(ctx, inst.ID)
	if err != nil || got.Status != saga.StatusSucceeded {
		t.Fatalf("expected SUCCEEDED: %v %v", got, err)
	}
	if got.Steps[0].ForwardAttempts != 1 || f.executions.Load() != 1 || mustCountResource(t, f.dbB, inst.OperationID+":b0") != 1 {
		t.Fatalf("slow valid action must commit once: step=%+v executions=%d", got.Steps[0], f.executions.Load())
	}
}

func TestRPCRecoveryBudgetsApplyPerDatabaseOperation(t *testing.T) {
	f := newRPCRegressionFixture(t, "rpc_budget", 1, 600*time.Millisecond)
	cfg := saga.DefaultOrchestratorConfig(rpcAppOrch)
	cfg.DefaultStepTimeout = 2 * time.Second
	orch := f.orchestrator(t, cfg, f.invoker)
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	instances := []*saga.Instance{f.start(t, ctx, orch), f.start(t, ctx, orch)}
	w, err := saga.NewRecoveryWorker(orch, saga.RecoveryWorkerConfig{StepTimeout: 350 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	n, err := w.ProcessOnce(ctx)
	if err != nil || n != len(instances) {
		t.Fatalf("per-operation budget must allow both RPCs: processed=%d err=%v", n, err)
	}
	for _, inst := range instances {
		got, err := orch.Get(ctx, inst.ID)
		if err != nil || got.Status != saga.StatusSucceeded {
			t.Fatalf("instance %s did not finish: %v %v", inst.ID, got, err)
		}
	}
}

func TestRPCDeadlinePersistsUnknownAndProbesCommittedResult(t *testing.T) {
	f := newRPCRegressionFixture(t, "rpc_unknown", 1, 0)
	f.wf.Steps[0].ProbeOnlyOnTimeout = true
	f.server.SetHook(func(ctx context.Context, cmd saga.CommandMessage, _ http.ResponseWriter, _ *http.Request, next func() (saga.ReplyMessage, error)) bool {
		if _, err := next(); err != nil {
			t.Errorf("participant commit: %v", err)
		}
		<-ctx.Done() // 丢弃已提交结果，直到客户端真正的 RPC deadline 到期。
		return true
	})
	cfg := saga.DefaultOrchestratorConfig(rpcAppOrch)
	cfg.DefaultStepTimeout = 400 * time.Millisecond
	cfg.RetryBackoff = 50 * time.Millisecond
	orch := f.orchestrator(t, cfg, f.invoker)
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	inst := f.start(t, ctx, orch)
	w, err := saga.NewRecoveryWorker(orch, saga.RecoveryWorkerConfig{StepTimeout: 250 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	if n, err := w.ProcessOnce(ctx); err != nil || n != 1 {
		t.Fatalf("save timeout outcome: n=%d err=%v", n, err)
	}
	got, err := orch.Get(ctx, inst.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != saga.StatusRunning || got.Steps[0].Status != saga.StepUnknown || got.Steps[0].NextActionAt == nil {
		t.Fatalf("deadline must durably schedule UNKNOWN: %+v", got)
	}
	record, err := f.part.GetStepRecord(ctx, inst.OperationID, "b0")
	if err != nil || record.Status != saga.ParticipantApplied {
		t.Fatalf("participant already committed: %v %v", record, err)
	}
	f.server.SetHook(nil)
	stop := startRPCRecoveryWorker(t, orch, 20*time.Millisecond)
	defer stop()
	got, err = orch.Wait(ctx, inst.ID)
	if err != nil || got.Status != saga.StatusSucceeded {
		t.Fatalf("probe recovery: %v %v", got, err)
	}
	if got.Steps[0].ProbeAttempts != 1 || f.executions.Load() != 1 || mustCountResource(t, f.dbB, inst.OperationID+":b0") != 1 {
		t.Fatalf("PROBE must recover saved result without redoing business: %+v executions=%d", got.Steps[0], f.executions.Load())
	}
}

func TestRPCQueuedBranchesRetainLease(t *testing.T) {
	f := newRPCRegressionFixture(t, "rpc_queue", 7, 120*time.Millisecond)
	cfg := saga.DefaultOrchestratorConfig(rpcAppOrch)
	cfg.DefaultStepTimeout = 250 * time.Millisecond
	cfg.LeaseDuration = 600 * time.Millisecond
	cfg.MaxRPCConcurrency = 1
	orch1 := f.orchestrator(t, cfg, f.invoker)
	orch2 := f.orchestrator(t, cfg, f.invoker)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	inst := f.start(t, ctx, orch1)
	claims, err := orch1.ClaimDue(ctx, 1)
	if err != nil || len(claims) != 1 {
		t.Fatalf("initial claim: %v %v", claims, err)
	}
	batch, err := orch1.PrepareClaimedRPC(ctx, claims[0])
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan []saga.RPCCallOutcome, 1)
	go func() { done <- orch1.InvokePreparedRPC(ctx, batch) }()
	timer := time.NewTimer(time.Until(batch.LeaseUntil) + 50*time.Millisecond)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-done:
		t.Fatal("batch must still be executing after its initial lease duration")
	}
	taken, claimErr := orch2.ClaimDue(ctx, 1)
	outcomes := <-done
	if claimErr != nil || len(taken) != 0 {
		t.Fatalf("healthy queued batch was taken over: %v %v", taken, claimErr)
	}
	for _, out := range outcomes {
		if out.Err != nil || out.Result.Reply.Outcome != saga.OutcomeSucceeded {
			t.Fatalf("each call must finish inside its own deadline: %+v", out)
		}
	}
	if err := orch1.ApplyRPCResults(ctx, claims[0], outcomes); err != nil {
		t.Fatal(err)
	}
	got, err := orch1.Get(ctx, inst.ID)
	if err != nil || got.Status != saga.StatusSucceeded || f.executions.Load() != 7 {
		t.Fatalf("complete all branches once: %v %v executions=%d", got, err, f.executions.Load())
	}
	for _, step := range got.Steps {
		if step.ForwardAttempts != 1 {
			t.Fatalf("healthy queue must not consume retry budget: %+v", step)
		}
	}
}

func TestRPCServiceStopSavesUnknownAndStopsQueuedCalls(t *testing.T) {
	f := newRPCRegressionFixture(t, "rpc_stop", 3, 0)
	entered := make(chan struct{}, 1)
	f.server.SetHook(func(ctx context.Context, _ saga.CommandMessage, _ http.ResponseWriter, _ *http.Request, _ func() (saga.ReplyMessage, error)) bool {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return true
	})
	var invocations atomic.Int32
	countedInvoker := saga.RPCInvokerFunc(func(ctx context.Context, req saga.Invocation) (saga.InvocationResult, error) {
		invocations.Add(1)
		return f.invoker.Invoke(ctx, req)
	})
	cfg := saga.DefaultOrchestratorConfig(rpcAppOrch)
	cfg.DefaultStepTimeout = 3 * time.Second
	cfg.RetryBackoff = 50 * time.Millisecond
	cfg.MaxRPCConcurrency = 1
	orch := f.orchestrator(t, cfg, countedInvoker)
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	inst := f.start(t, ctx, orch)
	w, err := saga.NewRecoveryWorker(orch, saga.RecoveryWorkerConfig{StepTimeout: 350 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	serviceCtx, stopService := context.WithCancel(ctx)
	defer stopService()
	done := make(chan error, 1)
	go func() { done <- w.Run(serviceCtx) }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("RPC did not start")
	}
	stopService()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("service stop did not cancel in-flight RPC and finish bounded result save")
	}
	if invocations.Load() != 1 {
		t.Fatalf("queued RPCs started during stop: %d", invocations.Load())
	}
	got, err := orch.Get(ctx, inst.ID)
	if err != nil {
		t.Fatal(err)
	}
	for _, step := range got.Steps {
		if step.Status != saga.StepUnknown {
			t.Fatalf("cancelled batch must persist UNKNOWN: %+v", step)
		}
	}
	f.server.SetHook(nil)
	restarted := f.orchestrator(t, cfg, f.invoker)
	stop := startRPCRecoveryWorker(t, restarted, 20*time.Millisecond)
	defer stop()
	got, err = restarted.Wait(ctx, inst.ID)
	if err != nil || got.Status != saga.StatusSucceeded || f.executions.Load() != 3 {
		t.Fatalf("restart must resume all stable operations once: %v %v executions=%d", got, err, f.executions.Load())
	}
}

func TestRPCServiceStopBoundsBlockedResultSave(t *testing.T) {
	f := newRPCRegressionFixture(t, "rpc_stop_lock", 1, 0)
	entered := make(chan struct{}, 1)
	f.server.SetHook(func(ctx context.Context, _ saga.CommandMessage, _ http.ResponseWriter, _ *http.Request, _ func() (saga.ReplyMessage, error)) bool {
		entered <- struct{}{}
		<-ctx.Done()
		return true
	})
	cfg := saga.DefaultOrchestratorConfig(rpcAppOrch)
	cfg.LeaseDuration = 600 * time.Millisecond
	cfg.DefaultStepTimeout = 3 * time.Second
	orch := f.orchestrator(t, cfg, f.invoker)
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	inst := f.start(t, ctx, orch)
	w, err := saga.NewRecoveryWorker(orch, saga.RecoveryWorkerConfig{StepTimeout: 250 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	serviceCtx, stopService := context.WithCancel(ctx)
	defer stopService()
	done := make(chan error, 1)
	go func() { done <- w.Run(serviceCtx) }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("RPC did not start")
	}
	lock, err := f.sqlA.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback()
	if _, err := lock.ExecContext(ctx, `LOCK TABLE sys_saga_instance IN ACCESS EXCLUSIVE MODE`); err != nil {
		t.Fatal(err)
	}
	stopService()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("result save outlived its database budget while table lock remained held")
	}
	if err := lock.Rollback(); err != nil {
		t.Fatal(err)
	}
	got, err := orch.Get(ctx, inst.ID)
	if err != nil || got.Steps[0].Status != saga.StepDispatched {
		t.Fatalf("failed result transaction must retain durable dispatch intent: %v %v", got, err)
	}
	f.server.SetHook(nil)
	restarted := f.orchestrator(t, cfg, f.invoker)
	stop := startRPCRecoveryWorker(t, restarted, 20*time.Millisecond)
	defer stop()
	got, err = restarted.Wait(ctx, inst.ID)
	if err != nil || got.Status != saga.StatusSucceeded {
		t.Fatalf("restart after blocked result save: %v %v", got, err)
	}
}

func TestRPCRequiresVerifiedExpectedPeerBeforeAdvancing(t *testing.T) {
	for _, tc := range []struct {
		name     string
		peer     string
		omitPeer bool
		trusted  bool
	}{
		{"wrong_mtls_peer", rpcAppRogue, false, false},
		{"missing_verified_peer", rpcAppB, true, false},
		{"correct_mtls_peer", rpcAppB, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newRPCRegressionFixture(t, "rpc_peer", 1, 0)
			invoker := f.invoker
			if tc.peer != rpcAppB {
				rogue := startMTLSParticipantServer(t, f.pki, tc.peer, f.part)
				invoker = newMTLSInvoker(t, f.pki, rpcAppOrch, rogue.url)
			}
			if tc.omitPeer {
				invoker = saga.RPCInvokerFunc(func(ctx context.Context, req saga.Invocation) (saga.InvocationResult, error) {
					res, err := f.invoker.Invoke(ctx, req)
					res.VerifiedPeerAppID = ""
					return res, err
				})
			}
			var downstream atomic.Int32
			wf := f.wf
			wf.Steps = append(append([]saga.StepSpec(nil), f.wf.Steps...), saga.StepSpec{Name: "after_b", DependsOn: []string{"b0"},
				LocalExecute: func(context.Context, saga.LocalStepRequest) (saga.StepOutput, error) {
					downstream.Add(1)
					return saga.StepOutput{}, nil
				},
				LocalCompensate: func(context.Context, saga.LocalCompensateRequest) error { return nil }})
			orch := newTestRPCOrchestrator(t, f.mgrA, saga.DefaultOrchestratorConfig(rpcAppOrch), saga.WithRPCInvoker("regression.v1", invoker))
			if err := orch.RegisterWorkflow(wf); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			inst := f.start(t, ctx, orch)
			_, advanceErr := orch.ProcessDueOnce(ctx)
			got, err := orch.Get(ctx, inst.ID)
			if err != nil {
				t.Fatal(err)
			}
			if !tc.trusted {
				if !errors.Is(advanceErr, saga.ErrUntrustedReply) || got.Status != saga.StatusRunning || got.Steps[0].Status != saga.StepUnknown || downstream.Load() != 0 {
					t.Fatalf("untrusted reply must not advance downstream: err=%v state=%+v downstream=%d", advanceErr, got, downstream.Load())
				}
				return
			}
			if advanceErr != nil {
				t.Fatal(advanceErr)
			}
			if _, err := orch.ProcessDueOnce(ctx); err != nil {
				t.Fatal(err)
			}
			got, err = orch.Get(ctx, inst.ID)
			if err != nil || got.Status != saga.StatusSucceeded || downstream.Load() != 1 {
				t.Fatalf("trusted peer must advance once: %v %v downstream=%d", got, err, downstream.Load())
			}
		})
	}
}
