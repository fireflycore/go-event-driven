package saga_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/fireflycore/go-event-driven/saga"
)

// 在数据库边界记录公开入口交付的期限，不依赖真实查询或计时等待。
type contextProbeTxManager struct {
	saga.TxManager
	deadline    time.Time
	hasDeadline bool
	err         error
}

func (m *contextProbeTxManager) InTx(ctx context.Context, _ func(context.Context) error) error {
	m.deadline, m.hasDeadline = ctx.Deadline()
	return m.err
}

func TestManualSagaAdvancementPreservesCallerDeadline(t *testing.T) {
	for name, advance := range map[string]func(context.Context, *saga.Orchestrator) error{
		"advance claimed": func(ctx context.Context, o *saga.Orchestrator) error {
			return o.AdvanceClaimed(ctx, saga.ClaimedSaga{SagaID: "manual-saga", ClaimToken: 1})
		},
		"process due": func(ctx context.Context, o *saga.Orchestrator) error {
			_, err := o.ProcessDueOnce(ctx)
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			probeErr := errors.New("stop at database boundary")
			mgr := &contextProbeTxManager{err: probeErr}
			o, err := saga.NewStepOrchestrator(mgr, saga.DefaultOrchestratorConfig("app"))
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			deadline, _ := ctx.Deadline()
			if err := advance(ctx, o); !errors.Is(err, probeErr) {
				t.Fatal(err)
			}
			if !mgr.hasDeadline || !mgr.deadline.Equal(deadline) {
				t.Fatalf("manual API shortened caller deadline: got %v want %v", mgr.deadline, deadline)
			}
			if err := advance(context.Background(), o); !errors.Is(err, probeErr) {
				t.Fatal(err)
			}
			if mgr.hasDeadline {
				t.Fatalf("manual API introduced an implicit deadline: %v", mgr.deadline)
			}
		})
	}
}

func TestRecoveryWorkerBoundsDatabaseClaim(t *testing.T) {
	probeErr := errors.New("stop at database boundary")
	mgr := &contextProbeTxManager{err: probeErr}
	o, err := saga.NewStepOrchestrator(mgr, saga.DefaultOrchestratorConfig("app"))
	if err != nil {
		t.Fatal(err)
	}
	w, err := saga.NewRecoveryWorker(o, saga.RecoveryWorkerConfig{StepTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.ProcessOnce(context.Background()); !errors.Is(err, probeErr) {
		t.Fatal(err)
	}
	remaining := time.Until(mgr.deadline)
	if !mgr.hasDeadline || remaining <= 0 || remaining > time.Second {
		t.Fatalf("worker did not bound the database claim: has_deadline=%v remaining=%v", mgr.hasDeadline, remaining)
	}
}
