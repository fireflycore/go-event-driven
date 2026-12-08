//go:build integration

package adapter_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fireflycore/go-event-driven/adapter"
	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/internal/testutil/eventtest"
	"github.com/fireflycore/go-event-driven/migrations"
	"github.com/fireflycore/go-event-driven/outbox"
	"github.com/fireflycore/go-event-driven/saga"
	"github.com/fireflycore/go-micro/app"
	"github.com/fireflycore/gormx/tx"
	"github.com/google/uuid"
)

// TestApplicationUnifiedEventsAndSagaPostgresAndNATS 验证普通事件与消息驱动 Saga 共用同一 Application/Catalog、
// 同一 NATS 连接、Outbox/Relay、Consumer、Metrics 与生命周期；且普通非参与订阅者离线不影响已成功事务。
func TestApplicationUnifiedEventsAndSagaPostgresAndNATS(t *testing.T) {
	pg := eventtest.LoadPostgres(t)
	natsCfg := eventtest.LoadNATS(t, "publisher", "consumer")
	certDir := os.Getenv("FIREFLY_IT_NATS_CERT_DIR")
	if certDir == "" {
		t.Fatal("FIREFLY_IT_NATS_CERT_DIR is required for application configuration")
	}

	db, sqlDB, _ := openBridgeTestSchema(t, pg)
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	if _, err := migrations.Apply(ctx, sqlDB); err != nil {
		t.Fatal(err)
	}
	if _, err := sqlDB.ExecContext(ctx, `
		CREATE TABLE unified_demo_state (
			id TEXT PRIMARY KEY,
			kind TEXT NOT NULL
		)`); err != nil {
		t.Fatal(err)
	}
	manager, err := tx.NewManager(db)
	if err != nil {
		t.Fatal(err)
	}

	ordinaryDesc := event.EventDescriptor{
		EventType:     "example.saga.audit_note.v1",
		MajorVersion:  1,
		Domain:        "saga",
		EventName:     "audit_note",
		Semantics:     event.SemanticsSnapshot,
		ScopePolicy:   event.ScopePolicyTenantOnly,
		AggregateType: "audit_note",
	}
	offlineOnlyDesc := event.EventDescriptor{
		EventType:     "example.saga.offline_view.v1",
		MajorVersion:  1,
		Domain:        "saga",
		EventName:     "offline_view",
		Semantics:     event.SemanticsSnapshot,
		ScopePolicy:   event.ScopePolicyTenantOnly,
		AggregateType: "offline_view",
	}
	cmdDesc := event.EventDescriptor{
		EventType:     "example.saga.app_step_b_cmd.v1",
		MajorVersion:  1,
		Domain:        "saga",
		EventName:     "app_step_b_cmd",
		Semantics:     event.SemanticsCommand,
		ScopePolicy:   event.ScopePolicyTenantOnly,
		AggregateType: saga.StepAggregateType,
	}
	replyDesc := event.EventDescriptor{
		EventType:     "example.saga.app_step_b_reply.v1",
		MajorVersion:  1,
		Domain:        "saga",
		EventName:     "app_step_b_reply",
		Semantics:     event.SemanticsReply,
		ScopePolicy:   event.ScopePolicyTenantOnly,
		AggregateType: saga.StepAggregateType,
	}

	var ordinaryHandled atomic.Int32
	wf := saga.Workflow{
		Name:    "example.unified_two_node",
		Version: 1,
		Steps: []saga.StepSpec{
			{
				Name: "A",
				Kind: saga.StepKindLocal,
				LocalExecute: func(txCtx context.Context, req saga.LocalStepRequest) (saga.StepOutput, error) {
					txDB, err := manager.TxDB(txCtx)
					if err != nil {
						return saga.StepOutput{}, err
					}
					if err := txDB.Exec(`INSERT INTO unified_demo_state (id, kind) VALUES (?, 'A')`, "A:"+req.OperationID).Error; err != nil {
						return saga.StepOutput{}, err
					}
					return saga.StepOutput{Ownership: saga.OwnershipCreated, ResourceVersion: 1}, nil
				},
				LocalCompensate: func(txCtx context.Context, req saga.LocalCompensateRequest) error {
					txDB, err := manager.TxDB(txCtx)
					if err != nil {
						return err
					}
					return txDB.Exec(`DELETE FROM unified_demo_state WHERE id = ?`, "A:"+req.OperationID).Error
				},
			},
			{
				Name:                "B",
				DependsOn:           []string{"A"},
				Participant:         "svc_b",
				ExpectedSourceAppID: natsCfg.ProviderAppID,
				CommandEventType:    cmdDesc.EventType,
				ReplyEventType:      replyDesc.EventType,
			},
		},
	}

	partB := saga.ParticipantStep{
		WorkflowName:     wf.Name,
		WorkflowVersion:  wf.Version,
		StepName:         "B",
		Participant:      "svc_b",
		CommandEventType: cmdDesc.EventType,
		ReplyEventType:   replyDesc.EventType,
		Execute: func(txCtx context.Context, req saga.ExecuteRequest) (saga.StepOutput, error) {
			txDB, err := manager.TxDB(txCtx)
			if err != nil {
				return saga.StepOutput{}, err
			}
			if err := txDB.Exec(`INSERT INTO unified_demo_state (id, kind) VALUES (?, 'B')`, "B:"+req.OperationID).Error; err != nil {
				return saga.StepOutput{}, err
			}
			return saga.StepOutput{Ownership: saga.OwnershipCreated, ResourceVersion: 1, Payload: []byte(`{"b":"ok"}`)}, nil
		},
		Compensate: func(txCtx context.Context, req saga.CompensateRequest) error {
			txDB, err := manager.TxDB(txCtx)
			if err != nil {
				return err
			}
			return txDB.Exec(`DELETE FROM unified_demo_state WHERE id = ?`, "B:"+req.OperationID).Error
		},
	}

	catalog, err := adapter.NewCatalog(
		adapter.Publish(ordinaryDesc),
		adapter.Publish(offlineOnlyDesc),
		adapter.Subscribe("unified", "app.ordinary_audit", ordinaryDesc, func(txCtx context.Context, env *event.Envelope) error {
			txDB, err := manager.TxDB(txCtx)
			if err != nil {
				return err
			}
			if err := txDB.Exec(`INSERT INTO unified_demo_state (id, kind) VALUES (?, 'ORDINARY')`, env.AggregateID).Error; err != nil {
				return err
			}
			ordinaryHandled.Add(1)
			return nil
		}),
		adapter.RegisterSagaWorkflow("unified", "app.saga_orchestrator", wf, cmdDesc, replyDesc),
		adapter.RegisterSagaParticipant("unified", "app.saga_participant_b", partB, cmdDesc, replyDesc),
	)
	if err != nil {
		t.Fatal(err)
	}

	application, err := adapter.NewApplication(adapter.ApplicationConfig{
		Enabled: true,
		URL:     natsCfg.Publisher.URL,
		CertDir: certDir,
		Publisher: &adapter.PublishConfig{
			Stream: natsCfg.Stream,
		},
		Subscriptions: map[string]adapter.SubscriptionConfig{
			"unified": {
				Stream:   natsCfg.Stream,
				Consumer: natsCfg.Consumer,
				Sources: map[string][]string{
					ordinaryDesc.EventType: {natsCfg.ProviderAppID},
					cmdDesc.EventType:      {natsCfg.ProviderAppID},
					replyDesc.EventType:    {natsCfg.ProviderAppID},
				},
			},
		},
		Saga: &adapter.SagaConfig{
			WaitPollInterval:     20 * time.Millisecond,
			RecoveryPollInterval: 50 * time.Millisecond,
		},
	}, &app.Config{
		Id:  natsCfg.ProviderAppID,
		Env: natsCfg.Env,
	}, manager, catalog, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := application.Stop(context.Background()); err != nil {
			t.Error(err)
		}
	})

	runCtx, stopApp := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- application.Run(runCtx) }()

	for !application.Ready() {
		select {
		case err := <-done:
			t.Fatalf("application exited before ready: %v", err)
		case <-ctx.Done():
			t.Fatal("timed out waiting for unified application ready")
		case <-time.After(20 * time.Millisecond):
		}
	}

	// 1. 通过同一 Application 发起两节点 Saga 并等待全局成功。
	inputBytes, _ := json.Marshal(map[string]string{"tag": "unified"})
	inst, err := application.Saga().StartAndWait(ctx, saga.StartRequest{
		WorkflowName:    wf.Name,
		WorkflowVersion: wf.Version,
		IdempotencyKey:  fmt.Sprintf("unified-saga-%d", time.Now().UnixNano()),
		Scope:           event.TenantScope("tenant_it"),
		Input:           inputBytes,
	})
	if err != nil {
		t.Fatalf("unified application saga failed: %v", err)
	}
	if inst.Status != saga.StatusSucceeded {
		t.Fatalf("expected SUCCEEDED, got %s", inst.Status)
	}

	// 2. 通过同一 Application 发布普通事件（一个在线订阅、一个模拟离线非参与订阅者）——非参与订阅者离线绝不影响已成功 Saga。
	noteID := uuid.NewString()
	if err := manager.InTx(ctx, func(txCtx context.Context) error {
		if err := application.Append(txCtx, ordinaryDesc.EventType, []byte(`{"note":"ok"}`),
			outbox.WithTenant("tenant_it"), outbox.WithAggregate("audit_note", noteID, 1)); err != nil {
			return err
		}
		return application.Append(txCtx, offlineOnlyDesc.EventType, []byte(`{"view":"offline"}`),
			outbox.WithTenant("tenant_it"), outbox.WithAggregate("offline_view", uuid.NewString(), 1))
	}); err != nil {
		t.Fatal(err)
	}

	for ordinaryHandled.Load() < 1 {
		select {
		case <-ctx.Done():
			t.Fatal("timed out waiting for ordinary event on unified application")
		case <-time.After(20 * time.Millisecond):
		}
	}

	recheck, err := application.Saga().Get(ctx, inst.ID)
	if err != nil || recheck.Status != saga.StatusSucceeded {
		t.Fatalf("offline non-participant subscriber affected succeeded saga: %+v err=%v", recheck, err)
	}
	if application.Status().Metrics.SagaManualRequired != 0 {
		t.Fatalf("expected 0 manual_required sagas, got %d", application.Status().Metrics.SagaManualRequired)
	}

	stopApp()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("application did not stop cleanly")
	}
}
