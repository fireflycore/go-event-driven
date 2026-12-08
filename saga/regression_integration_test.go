//go:build integration

package saga_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/internal/testutil/eventtest"
	"github.com/fireflycore/go-event-driven/saga"
	"github.com/fireflycore/gormx/tx"
)

func regressionEnvelope(t *testing.T, cmd saga.CommandMessage) *event.Envelope {
	t.Helper()
	payload, err := saga.MarshalCommand(cmd)
	if err != nil {
		t.Fatal(err)
	}
	return &event.Envelope{EventID: cmd.SagaID, EventType: cmdEventB, SourceAppID: testAppID, TenantID: cmd.TenantID, Payload: payload}
}

func insertRegressionResource(ctx context.Context, mgr *tx.Manager, id string) error {
	db, err := mgr.TxDB(ctx)
	if err != nil {
		return err
	}
	return db.Exec(`INSERT INTO demo_resource VALUES (?, 'regression', 1, 'active')`, id).Error
}

func requireResourceCount(t *testing.T, db *sql.DB, want int) {
	t.Helper()
	var count int
	if err := db.QueryRow(`SELECT count(*) FROM demo_resource`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != want {
		t.Fatalf("resource count=%d, want %d", count, want)
	}
}

// S01：数据库回滚和提交回调必须具有相同的子作用域；外层及成功步骤不受影响。
func TestParticipantRollbackDiscardsScopedAfterCommit(t *testing.T) {
	for _, outcome := range []string{"rejected", "unknown"} {
		t.Run(outcome, func(t *testing.T) {
			_, sqlDB, mgr := openIsolatedSchema(t, eventtest.LoadPostgres(t), "scoped_hooks")
			box, _ := newTestOutbox(t, mgr, testAppID, sagaTestDescriptors()...)
			part, err := saga.NewParticipant(mgr, box, "regression.hooks")
			if err != nil {
				t.Fatal(err)
			}
			var outerHooks, successfulHooks, rejectedHooks int
			if err := part.RegisterStep(saga.ParticipantStep{
				StepName: "B", Participant: "svc_b", CommandEventType: cmdEventB, ReplyEventType: replyEventB,
				Execute: func(ctx context.Context, req saga.ExecuteRequest) (saga.StepOutput, error) {
					if err := insertRegressionResource(ctx, mgr, req.OperationID); err != nil {
						return saga.StepOutput{}, err
					}
					if req.OperationID == "successful-op" {
						mgr.AfterCommit(ctx, func(context.Context) { successfulHooks++ })
						return saga.StepOutput{Ownership: saga.OwnershipCreated}, nil
					}
					mgr.AfterCommit(ctx, func(context.Context) { rejectedHooks++ })
					if outcome == "unknown" {
						return saga.StepOutput{}, saga.Unknown("UNKNOWN", "verify externally")
					}
					return saga.Rejected("DENIED", "rejected"), nil
				}, Compensate: func(context.Context, saga.CompensateRequest) error { return nil },
			}); err != nil {
				t.Fatal(err)
			}
			ok := digestTestCommand(t, []byte(`{"value":1}`))
			ok.OperationID = "successful-op"
			failed := digestTestCommand(t, []byte(`{"value":2}`))
			if err := mgr.InTx(context.Background(), func(ctx context.Context) error {
				mgr.AfterCommit(ctx, func(context.Context) { outerHooks++ })
				if err := part.HandleCommand(ctx, regressionEnvelope(t, ok)); err != nil {
					return err
				}
				return part.HandleCommand(ctx, regressionEnvelope(t, failed))
			}); err != nil {
				t.Fatal(err)
			}
			if outerHooks != 1 || successfulHooks != 1 || rejectedHooks != 0 {
				t.Fatalf("hooks outer=%d successful=%d rolled-back=%d", outerHooks, successfulHooks, rejectedHooks)
			}
			requireResourceCount(t, sqlDB, 1)
			record, err := part.GetStepRecord(context.Background(), failed.OperationID, failed.StepID)
			want := saga.ParticipantRejected
			if outcome == "unknown" {
				want = saga.ParticipantUnknown
			}
			if err != nil || record.Status != want {
				t.Fatalf("failure not durably recorded: record=%+v err=%v", record, err)
			}
		})
	}
}

func TestParticipantFailedCompensationDiscardsScopedAfterCommit(t *testing.T) {
	_, sqlDB, mgr := openIsolatedSchema(t, eventtest.LoadPostgres(t), "comp_hooks")
	box, _ := newTestOutbox(t, mgr, testAppID, sagaTestDescriptors()...)
	part, err := saga.NewParticipant(mgr, box, "regression.comp_hooks")
	if err != nil {
		t.Fatal(err)
	}
	var compensationHooks, outerHooks int
	if err := part.RegisterStep(saga.ParticipantStep{
		StepName: "B", Participant: "svc_b", CommandEventType: cmdEventB, ReplyEventType: replyEventB,
		Execute: func(ctx context.Context, req saga.ExecuteRequest) (saga.StepOutput, error) {
			return saga.StepOutput{Ownership: saga.OwnershipCreated}, insertRegressionResource(ctx, mgr, req.OperationID)
		},
		Compensate: func(ctx context.Context, req saga.CompensateRequest) error {
			// 同时覆盖嵌套业务方法返回确定补偿失败。
			return mgr.InTx(ctx, func(inner context.Context) error {
				db, err := mgr.TxDB(inner)
				if err != nil {
					return err
				}
				if err := db.Exec(`DELETE FROM demo_resource WHERE resource_id = ?`, req.OperationID).Error; err != nil {
					return err
				}
				mgr.AfterCommit(inner, func(context.Context) { compensationHooks++ })
				return saga.FailCompensation("CONFLICT", "manual decision required")
			})
		},
	}); err != nil {
		t.Fatal(err)
	}
	cmd := digestTestCommand(t, []byte(`{"value":1}`))
	if err := mgr.InTx(context.Background(), func(ctx context.Context) error {
		return part.HandleCommand(ctx, regressionEnvelope(t, cmd))
	}); err != nil {
		t.Fatal(err)
	}
	cmd.Phase = saga.PhaseCompensate
	if err := mgr.InTx(context.Background(), func(ctx context.Context) error {
		mgr.AfterCommit(ctx, func(context.Context) { outerHooks++ })
		return part.HandleCommand(ctx, regressionEnvelope(t, cmd))
	}); err != nil {
		t.Fatal(err)
	}
	requireResourceCount(t, sqlDB, 1)
	record, err := part.GetStepRecord(context.Background(), cmd.OperationID, cmd.StepID)
	if err != nil || record.Status != saga.ParticipantCompensationFailed || compensationHooks != 0 || outerHooks != 1 {
		t.Fatalf("compensation leaked: record=%+v err=%v hooks=%d outer=%d", record, err, compensationHooks, outerHooks)
	}
}

// S02：复用既有 InTx 业务方法，即使发生 PostgreSQL 语句错误，仍能可靠回传确定拒绝。
func TestParticipantNestedRejectionPersistsResult(t *testing.T) {
	_, sqlDB, mgr := openIsolatedSchema(t, eventtest.LoadPostgres(t), "nested_reject")
	box, _ := newTestOutbox(t, mgr, testAppID, sagaTestDescriptors()...)
	part, err := saga.NewParticipant(mgr, box, "regression.nested")
	if err != nil {
		t.Fatal(err)
	}
	var executions, businessHooks int
	if err := part.RegisterStep(saga.ParticipantStep{
		StepName: "B", Participant: "svc_b", CommandEventType: cmdEventB, ReplyEventType: replyEventB,
		Execute: func(ctx context.Context, req saga.ExecuteRequest) (saga.StepOutput, error) {
			executions++
			err := mgr.InTx(ctx, func(inner context.Context) error {
				mgr.AfterCommit(inner, func(context.Context) { businessHooks++ })
				if err := insertRegressionResource(inner, mgr, req.OperationID); err != nil {
					return err
				}
				return insertRegressionResource(inner, mgr, req.OperationID) // unique violation，子事务进入 aborted 状态。
			})
			if err == nil {
				t.Error("expected existing business usecase to reject")
			}
			return saga.Rejected("DENIED", "existing usecase rejected"), nil
		}, Compensate: func(context.Context, saga.CompensateRequest) error { return nil },
	}); err != nil {
		t.Fatal(err)
	}
	cmd := digestTestCommand(t, []byte(`{"value":1}`))
	for i := 0; i < 2; i++ {
		if err := mgr.InTx(context.Background(), func(ctx context.Context) error {
			return part.HandleCommand(ctx, regressionEnvelope(t, cmd))
		}); err != nil {
			t.Fatalf("rejection must commit a result: %v", err)
		}
	}
	requireResourceCount(t, sqlDB, 0)
	record, err := part.GetStepRecord(context.Background(), cmd.OperationID, cmd.StepID)
	if err != nil || record.Status != saga.ParticipantRejected || executions != 1 || businessHooks != 0 {
		t.Fatalf("unreliable rejection: record=%+v err=%v executions=%d hooks=%d", record, err, executions, businessHooks)
	}
	replies := drainOutbox(t, context.Background(), sqlDB)
	if len(replies) != 2 {
		t.Fatalf("expected original and duplicate rejection reply Outbox, got %d", len(replies))
	}
	for _, message := range replies {
		env, err := event.UnmarshalEnvelope(message.data)
		if err != nil {
			t.Fatal(err)
		}
		reply, err := saga.UnmarshalReply(env.Payload)
		if err != nil || reply.Outcome != saga.OutcomeRejected {
			t.Fatalf("invalid rejection reply: %+v %v", reply, err)
		}
	}
}

// S03：首次不匹配、同键异输入和取消/查证都在业务执行及仲裁之前验证输入摘要。
func TestParticipantCommandPayloadBoundToDigest(t *testing.T) {
	_, sqlDB, mgr := openIsolatedSchema(t, eventtest.LoadPostgres(t), "digest")
	box, _ := newTestOutbox(t, mgr, testAppID, sagaTestDescriptors()...)
	part, err := saga.NewParticipant(mgr, box, "regression.digest")
	if err != nil {
		t.Fatal(err)
	}
	var executions int
	if err := part.RegisterStep(saga.ParticipantStep{
		StepName: "B", Participant: "svc_b", CommandEventType: cmdEventB, ReplyEventType: replyEventB,
		Execute: func(context.Context, saga.ExecuteRequest) (saga.StepOutput, error) {
			executions++
			return saga.StepOutput{}, nil
		}, Compensate: func(context.Context, saga.CompensateRequest) error { return nil },
	}); err != nil {
		t.Fatal(err)
	}
	cmd := digestTestCommand(t, []byte(`{"amount":1}`))
	for _, phase := range []saga.ActionPhase{saga.PhaseForward, saga.PhaseProbe, saga.PhaseCompensate} {
		changed := cmd
		changed.Phase, changed.Payload = phase, []byte(`{"amount":999}`)
		raw, err := json.Marshal(changed) // 绕过发送侧校验，验证参与方入口。
		if err != nil {
			t.Fatal(err)
		}
		env := regressionEnvelope(t, cmd)
		env.Payload = raw
		if err := mgr.InTx(context.Background(), func(ctx context.Context) error {
			return part.HandleCommand(ctx, env)
		}); !errors.Is(err, saga.ErrRequestDigestMismatch) {
			t.Fatalf("phase %s accepted changed payload: %v", phase, err)
		}
	}
	if _, err := part.GetStepRecord(context.Background(), cmd.OperationID, cmd.StepID); !errors.Is(err, saga.ErrSagaNotFound) || executions != 0 {
		t.Fatalf("invalid command changed arbitration: %v executions=%d", err, executions)
	}
	if replies := drainOutbox(t, context.Background(), sqlDB); len(replies) != 0 {
		t.Fatal("invalid command generated a reply")
	}
	if err := mgr.InTx(context.Background(), func(ctx context.Context) error {
		return part.HandleCommand(ctx, regressionEnvelope(t, cmd))
	}); err != nil {
		t.Fatal(err)
	}
	changed := cmd
	changed.Payload = []byte(`{"amount":999}`)
	changed.RequestDigest = saga.ComputeStepDigest(cmd.WorkflowName, cmd.WorkflowVersion, cmd.StepID, cmd.Scope(), changed.Payload)
	if err := mgr.InTx(context.Background(), func(ctx context.Context) error {
		return part.HandleCommand(ctx, regressionEnvelope(t, changed))
	}); !errors.Is(err, saga.ErrRequestDigestMismatch) || executions != 1 {
		t.Fatalf("same key changed input executed again: %v executions=%d", err, executions)
	}
}

func TestSagaInputEncodingMatchesLocalAndRemote(t *testing.T) {
	_, sqlDB, mgr := openIsolatedSchema(t, eventtest.LoadPostgres(t), "input_encoding")
	box, _ := newTestOutbox(t, mgr, testAppID, sagaTestDescriptors()...)
	orch, err := saga.NewOrchestrator(mgr, box, saga.DefaultOrchestratorConfig(testAppID))
	if err != nil {
		t.Fatal(err)
	}
	input := []byte("opaque bytes")
	wire, err := json.Marshal(input)
	if err != nil {
		t.Fatal(err)
	}
	var executions int
	remote := regressionRemoteStep()
	remote.DependsOn = []string{"L"}
	wf := saga.Workflow{Name: "regression.input_encoding", Version: 1, Steps: []saga.StepSpec{
		{Name: "L", LocalExecute: func(_ context.Context, req saga.LocalStepRequest) (saga.StepOutput, error) {
			executions++
			if !bytes.Equal(req.Payload, wire) {
				t.Errorf("local input differs from wire input: %q / %q", req.Payload, wire)
			}
			return saga.StepOutput{}, nil
		}, LocalCompensate: noopLocalComp}, remote,
	}}
	if err := orch.RegisterWorkflow(wf); err != nil {
		t.Fatal(err)
	}
	req := saga.StartRequest{WorkflowName: wf.Name, WorkflowVersion: 1, IdempotencyKey: "encoding", Scope: event.TenantScope("t1"), Input: input}
	inst, err := orch.Start(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	messages := drainOutbox(t, context.Background(), sqlDB)
	if len(messages) != 1 {
		t.Fatalf("expected one remote command, got %d", len(messages))
	}
	env, err := event.UnmarshalEnvelope(messages[0].data)
	if err != nil {
		t.Fatal(err)
	}
	cmd, err := saga.UnmarshalCommand(env.Payload)
	if err != nil || !bytes.Equal(cmd.Payload, wire) {
		t.Fatalf("remote input differs from local input: %+v %v", cmd, err)
	}
	// 两种入口形式被规范为同一实际输入，幂等重试不再执行不同的本地输入。
	req.Input = wire
	duplicate, err := orch.Start(context.Background(), req)
	if err != nil || duplicate.ID != inst.ID || executions != 1 {
		t.Fatalf("normalized input idempotency failed: %+v %v executions=%d", duplicate, err, executions)
	}
}

func regressionRemoteStep() saga.StepSpec {
	return saga.StepSpec{Name: "A", Participant: "svc_b", ExpectedSourceAppID: testAppID, CommandEventType: cmdEventB, ReplyEventType: replyEventB}
}

func acceptRegressionRemoteReply(t *testing.T, mgr *tx.Manager, orch *saga.Orchestrator, inst *saga.Instance, outcome saga.ReplyOutcome) {
	t.Helper()
	step, ok := inst.StepByName("A")
	if !ok {
		t.Fatal("missing A")
	}
	payload, err := saga.MarshalReply(saga.ReplyMessage{
		ProtocolVersion: saga.ProtocolVersionV1, SagaID: inst.ID, OperationID: inst.OperationID,
		WorkflowName: inst.WorkflowName, WorkflowVersion: inst.WorkflowVersion, StepName: "A", StepID: step.StepID,
		Participant: "svc_b", OrchestratorAppID: testAppID, TenantID: inst.TenantID,
		Phase: saga.PhaseForward, Outcome: outcome, RequestDigest: step.RequestDigest, ReplyAttempt: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := mgr.InTx(context.Background(), func(ctx context.Context) error {
		return orch.HandleReply(ctx, &event.Envelope{EventType: replyEventB, SourceAppID: testAppID, TenantID: inst.TenantID, Payload: payload})
	}); err != nil {
		t.Fatal(err)
	}
}

// S04：固定时钟验证首次立即执行、退避前不重试、到期后只重试一次。
func TestLocalRetryBackoffIsPreserved(t *testing.T) {
	_, _, mgr := openIsolatedSchema(t, eventtest.LoadPostgres(t), "local_backoff")
	box, _ := newTestOutbox(t, mgr, testAppID, sagaTestDescriptors()...)
	cfg := saga.DefaultOrchestratorConfig(testAppID)
	cfg.RetryBackoff = time.Hour
	now := time.Now().UTC().Truncate(time.Microsecond)
	orch, err := saga.NewOrchestrator(mgr, box, cfg, saga.WithOrchestratorClock(func() time.Time { return now }))
	if err != nil {
		t.Fatal(err)
	}
	var executions, failedHooks int
	wf := saga.Workflow{Name: "regression.local_backoff", Version: 1, Steps: []saga.StepSpec{
		regressionRemoteStep(),
		{Name: "B", DependsOn: []string{"A"}, LocalExecute: func(ctx context.Context, _ saga.LocalStepRequest) (saga.StepOutput, error) {
			executions++
			mgr.AfterCommit(ctx, func(context.Context) { failedHooks++ })
			return saga.StepOutput{}, errors.New("temporary error")
		}, LocalCompensate: noopLocalComp},
	}}
	if err := orch.RegisterWorkflow(wf); err != nil {
		t.Fatal(err)
	}
	inst, err := orch.Start(context.Background(), saga.StartRequest{WorkflowName: wf.Name, WorkflowVersion: 1, IdempotencyKey: "retry", Scope: event.TenantScope("t1"), Input: []byte(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	acceptRegressionRemoteReply(t, mgr, orch, inst, saga.OutcomeSucceeded)
	for i := 0; i < 2; i++ {
		if _, err := orch.ProcessDueOnce(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	snapshot, err := orch.Get(context.Background(), inst.ID)
	if err != nil {
		t.Fatal(err)
	}
	st, _ := snapshot.StepByName("B")
	if executions != 1 || failedHooks != 0 || st.NextActionAt == nil || !st.NextActionAt.Equal(now.Add(time.Hour)) {
		t.Fatalf("retry backoff overwritten: executions=%d hooks=%d step=%+v", executions, failedHooks, st)
	}
	now = now.Add(time.Hour - time.Microsecond)
	if _, err := orch.ProcessDueOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if executions != 1 {
		t.Fatal("local step retried before due time")
	}
	now = now.Add(time.Microsecond)
	for i := 0; i < 2; i++ {
		if _, err := orch.ProcessDueOnce(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if executions != 2 || failedHooks != 0 {
		t.Fatalf("expected exactly one due retry: executions=%d hooks=%d", executions, failedHooks)
	}
}

func TestLaterLocalRejectionAndUnknownDiscardScopedEffects(t *testing.T) {
	for _, outcome := range []string{"rejected", "unknown"} {
		t.Run(outcome, func(t *testing.T) {
			_, sqlDB, mgr := openIsolatedSchema(t, eventtest.LoadPostgres(t), "local_reject")
			box, _ := newTestOutbox(t, mgr, testAppID, sagaTestDescriptors()...)
			orch, err := saga.NewOrchestrator(mgr, box, saga.DefaultOrchestratorConfig(testAppID))
			if err != nil {
				t.Fatal(err)
			}
			var hooks int
			wf := saga.Workflow{Name: "regression.local_reject", Version: 1, Steps: []saga.StepSpec{
				regressionRemoteStep(),
				{Name: "B", DependsOn: []string{"A"}, LocalExecute: func(ctx context.Context, req saga.LocalStepRequest) (saga.StepOutput, error) {
					err := mgr.InTx(ctx, func(inner context.Context) error {
						mgr.AfterCommit(inner, func(context.Context) { hooks++ })
						if err := insertRegressionResource(inner, mgr, req.OperationID); err != nil {
							return err
						}
						return errors.New("existing nested business failure")
					})
					if outcome == "unknown" {
						return saga.StepOutput{}, saga.Unknown("UNKNOWN", err.Error())
					}
					return saga.Rejected("DENIED", err.Error()), nil
				}, LocalCompensate: noopLocalComp},
			}}
			if err := orch.RegisterWorkflow(wf); err != nil {
				t.Fatal(err)
			}
			inst, err := orch.Start(context.Background(), saga.StartRequest{WorkflowName: wf.Name, WorkflowVersion: 1, IdempotencyKey: outcome, Scope: event.TenantScope("t1")})
			if err != nil {
				t.Fatal(err)
			}
			acceptRegressionRemoteReply(t, mgr, orch, inst, saga.OutcomeSucceeded)
			if _, err := orch.ProcessDueOnce(context.Background()); err != nil {
				t.Fatal(err)
			}
			snapshot, err := orch.Get(context.Background(), inst.ID)
			if err != nil {
				t.Fatal(err)
			}
			st, _ := snapshot.StepByName("B")
			want := saga.StepRejected
			if outcome == "unknown" {
				want = saga.StepUnknown
			}
			if st.Status != want || hooks != 0 {
				t.Fatalf("local failure was not isolated: step=%+v hooks=%d", st, hooks)
			}
			requireResourceCount(t, sqlDB, 0)
		})
	}
}

func TestLocalFailedCompensationDiscardsScopedEffects(t *testing.T) {
	_, sqlDB, mgr := openIsolatedSchema(t, eventtest.LoadPostgres(t), "local_comp")
	box, _ := newTestOutbox(t, mgr, testAppID, sagaTestDescriptors()...)
	orch, err := saga.NewOrchestrator(mgr, box, saga.DefaultOrchestratorConfig(testAppID))
	if err != nil {
		t.Fatal(err)
	}
	var executeHooks, compensationHooks int
	remote := regressionRemoteStep()
	remote.DependsOn = []string{"L"}
	wf := saga.Workflow{Name: "regression.local_comp", Version: 1, Steps: []saga.StepSpec{
		{Name: "L", LocalExecute: func(ctx context.Context, req saga.LocalStepRequest) (saga.StepOutput, error) {
			mgr.AfterCommit(ctx, func(context.Context) { executeHooks++ })
			return saga.StepOutput{Ownership: saga.OwnershipCreated}, insertRegressionResource(ctx, mgr, req.OperationID)
		}, LocalCompensate: func(ctx context.Context, _ saga.LocalCompensateRequest) error {
			return mgr.InTx(ctx, func(inner context.Context) error {
				db, err := mgr.TxDB(inner)
				if err != nil {
					return err
				}
				if err := db.Exec(`DELETE FROM demo_resource`).Error; err != nil {
					return err
				}
				mgr.AfterCommit(inner, func(context.Context) { compensationHooks++ })
				return saga.FailCompensation("CONFLICT", "manual decision required")
			})
		}}, remote,
	}}
	if err := orch.RegisterWorkflow(wf); err != nil {
		t.Fatal(err)
	}
	inst, err := orch.Start(context.Background(), saga.StartRequest{WorkflowName: wf.Name, WorkflowVersion: 1, IdempotencyKey: "comp", Scope: event.TenantScope("t1")})
	if err != nil {
		t.Fatal(err)
	}
	acceptRegressionRemoteReply(t, mgr, orch, inst, saga.OutcomeRejected)
	if _, err := orch.ProcessDueOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	snapshot, err := orch.Get(context.Background(), inst.ID)
	if err != nil {
		t.Fatal(err)
	}
	st, _ := snapshot.StepByName("L")
	if snapshot.Status != saga.StatusManualRequired || st.Status != saga.StepCompensationFailed || executeHooks != 1 || compensationHooks != 0 {
		t.Fatalf("local compensation not isolated: instance=%s step=%+v hooks=%d/%d", snapshot.Status, st, executeHooks, compensationHooks)
	}
	requireResourceCount(t, sqlDB, 1)
}

// S05：表锁保持到 Wait 已经返回，避免“先释放锁再断言超时”的假通过。
func TestWaitHonorsCancellationDuringDBLock(t *testing.T) {
	_, sqlDB, mgr := openIsolatedSchema(t, eventtest.LoadPostgres(t), "wait_lock")
	box, _ := newTestOutbox(t, mgr, testAppID, sagaTestDescriptors()...)
	orch, err := saga.NewOrchestrator(mgr, box, saga.DefaultOrchestratorConfig(testAppID))
	if err != nil {
		t.Fatal(err)
	}
	wf := saga.Workflow{Name: "regression.wait", Version: 1, Steps: []saga.StepSpec{regressionRemoteStep()}}
	if err := orch.RegisterWorkflow(wf); err != nil {
		t.Fatal(err)
	}
	inst, err := orch.Start(context.Background(), saga.StartRequest{WorkflowName: wf.Name, WorkflowVersion: 1, IdempotencyKey: "wait", Scope: event.TenantScope("t1")})
	if err != nil {
		t.Fatal(err)
	}
	lock, err := sqlDB.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback()
	if _, err := lock.Exec(`LOCK TABLE sys_saga_instance IN ACCESS EXCLUSIVE MODE`); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	type waitResult struct {
		snapshot *saga.Instance
		err      error
	}
	result := make(chan waitResult, 1)
	go func() { snapshot, err := orch.Wait(ctx, inst.ID); result <- waitResult{snapshot, err} }()
	select {
	case got := <-result:
		if !errors.Is(got.err, context.DeadlineExceeded) {
			t.Fatalf("expected deadline error, got %v", got.err)
		}
	case <-time.After(300 * time.Millisecond):
		_ = lock.Rollback() // 先释放，避免失败路径遗留等待协程。
		select {
		case <-result:
		case <-time.After(5 * time.Second):
		}
		t.Fatal("Wait remained blocked after caller deadline while table lock was held")
	}
	if err := lock.Rollback(); err != nil {
		t.Fatal(err)
	}
	// 取消等待没有取消后台事务；独立结果仍能推进到成功。
	acceptRegressionRemoteReply(t, mgr, orch, inst, saga.OutcomeSucceeded)
	snapshot, err := orch.Wait(context.Background(), inst.ID)
	if err != nil || snapshot.Status != saga.StatusSucceeded {
		t.Fatalf("background progress was cancelled: %+v %v", snapshot, err)
	}
}

func TestStartAndWaitPreservesStartedSnapshotAfterCancellation(t *testing.T) {
	_, _, mgr := openIsolatedSchema(t, eventtest.LoadPostgres(t), "start_wait_cancel")
	box, _ := newTestOutbox(t, mgr, testAppID, sagaTestDescriptors()...)
	orch, err := saga.NewOrchestrator(mgr, box, saga.DefaultOrchestratorConfig(testAppID))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	remote := regressionRemoteStep()
	remote.DependsOn = []string{"L"}
	wf := saga.Workflow{Name: "regression.start_wait_cancel", Version: 1, Steps: []saga.StepSpec{
		{Name: "L", LocalExecute: func(txCtx context.Context, _ saga.LocalStepRequest) (saga.StepOutput, error) {
			// 发起物理提交成功后取消，Wait 尚未来得及读取任何快照。
			mgr.AfterCommit(txCtx, func(context.Context) { cancel() })
			return saga.StepOutput{}, nil
		}, LocalCompensate: noopLocalComp}, remote,
	}}
	if err := orch.RegisterWorkflow(wf); err != nil {
		t.Fatal(err)
	}
	inst, err := orch.StartAndWait(ctx, saga.StartRequest{WorkflowName: wf.Name, WorkflowVersion: 1, IdempotencyKey: "cancel", Scope: event.TenantScope("t1")})
	if !errors.Is(err, context.Canceled) || inst == nil || inst.OperationID == "" || inst.Status != saga.StatusRunning {
		t.Fatalf("started operation snapshot lost: %+v %v", inst, err)
	}
	acceptRegressionRemoteReply(t, mgr, orch, inst, saga.OutcomeSucceeded)
	completed, err := orch.Get(context.Background(), inst.ID)
	if err != nil || completed.Status != saga.StatusSucceeded {
		t.Fatalf("request cancellation stopped persisted workflow: %+v %v", completed, err)
	}
}
