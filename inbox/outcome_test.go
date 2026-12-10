package inbox_test

import (
	"context"
	"errors"
	"testing"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/inbox"
)

func TestNonterminalOutcomeRollsBackBusinessAndHooks(t *testing.T) {
	for _, test := range []struct {
		outcome event.ExecutionOutcome
		want    error
	}{
		{event.OutcomeRetryableError, event.ErrRetryableOutcome},
		{event.OutcomeUncertain, event.ErrUncertainOutcome},
		{event.OutcomeQuarantined, event.ErrInvalidOutcome},
		{"not-an-outcome", event.ErrInvalidOutcome},
	} {
		t.Run(string(test.outcome), func(t *testing.T) {
			manager, state := newTestMgr(t)
			processor, err := inbox.NewTransactionalProcessor(manager, "review.process")
			if err != nil {
				t.Fatal(err)
			}
			hookRan := false
			_, err = processor.ProcessWithResult(context.Background(), sampleEnvelope(t), func(ctx context.Context, _ *event.Envelope) (event.HandlerResult, error) {
				db, err := manager.TxDB(ctx)
				if err != nil {
					return event.HandlerResult{}, err
				}
				if err := db.Exec("INSERT INTO business_ledger VALUES ('tentative')").Error; err != nil {
					return event.HandlerResult{}, err
				}
				manager.AfterCommit(ctx, func(context.Context) { hookRan = true })
				return event.HandlerResult{Outcome: test.outcome}, nil
			})
			if !errors.Is(err, test.want) || hookRan || state.rollbacks != 1 {
				t.Fatalf("outcome %s: err=%v hook=%v commits=%d rollbacks=%d", test.outcome, err, hookRan, state.commits, state.rollbacks)
			}
			if state.commits != 2 {
				t.Fatalf("only claim and independent failure record may commit, got %d", state.commits)
			}
		})
	}
}
