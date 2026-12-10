//go:build integration

package inbox_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/inbox"
	"github.com/fireflycore/go-event-driven/internal/testutil/eventtest"
	"github.com/fireflycore/go-event-driven/migrations"
	"github.com/fireflycore/go-event-driven/quarantine"
	"github.com/fireflycore/go-event-driven/receipt"
	"github.com/fireflycore/gormx/tx"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

func executionDatabase(t *testing.T) (*sql.DB, *tx.Manager) {
	t.Helper()
	cfg := eventtest.LoadPostgres(t)
	admin := eventtest.OpenPostgres(t, cfg, "")
	schema := fmt.Sprintf("it_execution_repair_%d", time.Now().UnixNano())
	if _, err := admin.Exec(`CREATE SCHEMA ` + schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := admin.Exec(`DROP SCHEMA ` + schema + ` CASCADE`); err != nil {
			t.Error(err)
		}
	})
	db := eventtest.OpenPostgres(t, cfg, schema)
	if _, err := migrations.Apply(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	orm, err := gorm.Open(postgres.New(postgres.Config{Conn: db}), &gorm.Config{Logger: gormlogger.Discard})
	if err != nil {
		t.Fatal(err)
	}
	manager, err := tx.NewManager(orm)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE it_execution_ledger (id TEXT PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	return db, manager
}

func executionProcessor(t *testing.T, manager inbox.TxExecutor, scope, instance string) *inbox.TransactionalProcessor {
	t.Helper()
	p, err := inbox.NewTransactionalProcessor(manager, scope, inbox.WithReceiptOptions(inbox.ReceiptOptions{
		Enabled:          true,
		Env:              "dev",
		ExecutorService:  "billing",
		ExecutorInstance: instance,
		ExecutorRegion:   "home",
	}))
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func tableCount(t *testing.T, db *sql.DB, table string) int {
	t.Helper()
	var count int
	if err := db.QueryRow("SELECT count(*) FROM " + table).Scan(&count); err != nil {
		t.Fatal(err)
	}
	return count
}

func TestExecutionAttemptsRollbackResultsAndDuplicatesPostgres(t *testing.T) {
	db, manager := executionDatabase(t)
	p := executionProcessor(t, manager, "billing.charge", "instance-a")
	env := sampleEnvelope(t)
	ctx := context.Background()
	hooks := 0
	for _, outcome := range []event.ExecutionOutcome{event.OutcomeRetryableError, event.OutcomeUncertain} {
		_, err := p.ProcessWithResult(ctx, env, func(txCtx context.Context, _ *event.Envelope) (event.HandlerResult, error) {
			orm, e := manager.TxDB(txCtx)
			if e != nil {
				return event.HandlerResult{}, e
			}
			if e = orm.Exec(`INSERT INTO it_execution_ledger VALUES ('charge')`).Error; e != nil {
				return event.HandlerResult{}, e
			}
			manager.AfterCommit(txCtx, func(context.Context) { hooks++ })
			return event.HandlerResult{Outcome: outcome}, nil
		})
		if err == nil {
			t.Fatal("nonterminal outcome committed")
		}
	}
	if tableCount(t, db, "it_execution_ledger") != 0 || hooks != 0 || tableCount(t, db, receipt.OutboxTableName) != 0 {
		t.Fatal("failed business or hooks committed")
	}
	res, err := p.ProcessWithResult(ctx, env, func(txCtx context.Context, _ *event.Envelope) (event.HandlerResult, error) {
		orm, e := manager.TxDB(txCtx)
		if e != nil {
			return event.HandlerResult{}, e
		}
		return event.SucceededResult("CHARGED", "charged", "charge"), orm.Exec(`INSERT INTO it_execution_ledger VALUES ('charge')`).Error
	})
	if err != nil || res.ResultRevision != 1 {
		t.Fatalf("retry success: %+v %v", res, err)
	}
	duplicate, err := p.Process(ctx, env, func(context.Context, *event.Envelope) error { t.Fatal("duplicate reran business"); return nil })
	if err != nil || !duplicate.Duplicate || duplicate.ResultRevision != 1 {
		t.Fatalf("duplicate: %+v %v", duplicate, err)
	}
	attempts, err := inbox.ListAttempts(ctx, db, "billing.charge", env.EventID)
	if err != nil || len(attempts) != 4 {
		t.Fatalf("attempts=%+v err=%v", attempts, err)
	}
	found := map[inbox.AttemptStatus]int{}
	for _, a := range attempts {
		found[a.Status]++
		if a.ExecutorInstance != "instance-a" || a.FinishedAt == nil {
			t.Fatalf("missing attribution: %+v", a)
		}
	}
	for _, status := range []inbox.AttemptStatus{inbox.AttemptStatusFailed, inbox.AttemptStatusUncertain, inbox.AttemptStatusSucceeded, inbox.AttemptStatusDuplicate} {
		if found[status] != 1 {
			t.Fatalf("attempts=%+v", attempts)
		}
	}
	if tableCount(t, db, "it_execution_ledger") != 1 || tableCount(t, db, receipt.OutboxTableName) != 1 {
		t.Fatal("duplicate business or receipt")
	}
}

func TestQuarantineReceiptAtomicityAndRedriveRevisionPostgres(t *testing.T) {
	db, manager := executionDatabase(t)
	p := executionProcessor(t, manager, "billing.charge", "instance-a")
	q, err := quarantine.NewPGStore(db, quarantine.WithTransactionManager(manager))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	env := sampleEnvelope(t)
	raw, err := event.MarshalEnvelope(env)
	if err != nil {
		t.Fatal(err)
	}
	input := quarantine.FailureInput{
		ConsumerScope: "billing.charge",
		EventID:       env.EventID,
		OriginRef:     "test:events:1",
		Subject:       "evt.dev.orders.order.created.v1._global",
		RawPayload:    raw,
		ReasonCode:    "EXHAUSTED",
		LastError:     "failed",
	}
	interrupted := errors.New("stop after pending receipt insert")
	input.OnQuarantined = func(txCtx context.Context) error {
		if e := p.RecordQuarantinedInTx(txCtx, env, "EXHAUSTED", errors.New("failed")); e != nil {
			return e
		}
		return interrupted
	}
	if _, err = q.QuarantineImmediately(ctx, input); !errors.Is(err, interrupted) {
		t.Fatal(err)
	}
	for _, table := range []string{quarantine.TableName, inbox.TableName, receipt.OutboxTableName} {
		if tableCount(t, db, table) != 0 {
			t.Fatalf("partial quarantine commit in %s", table)
		}
	}
	input.OnQuarantined = func(txCtx context.Context) error {
		return p.RecordQuarantinedInTx(txCtx, env, "EXHAUSTED", errors.New("failed"))
	}
	decision, err := q.QuarantineImmediately(ctx, input)
	if err != nil || !decision.ShouldTermAck {
		t.Fatalf("quarantine: %+v %v", decision, err)
	}
	if tableCount(t, db, receipt.OutboxTableName) != 1 {
		t.Fatal("quarantine can terminate without durable receipt")
	}
	res, err := p.ProcessRedriveWithResult(ctx, env, func(txCtx context.Context, _ *event.Envelope) (event.HandlerResult, error) {
		orm, e := manager.TxDB(txCtx)
		if e != nil {
			return event.HandlerResult{}, e
		}
		return event.SucceededResult("RECOVERED", "recovered", "charge"), orm.Exec(`INSERT INTO it_execution_ledger VALUES ('charge')`).Error
	})
	if err != nil || res.ResultRevision != 2 {
		t.Fatalf("redrive: %+v %v", res, err)
	}
	rows, err := db.Query(`SELECT payload_bytes FROM sys_event_receipt_outbox ORDER BY result_revision DESC`)
	if err != nil {
		t.Fatal(err)
	}
	var receipts []*receipt.Envelope
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			t.Fatal(err)
		}
		e, err := receipt.UnmarshalEnvelope(raw)
		if err != nil {
			t.Fatal(err)
		}
		receipts = append(receipts, e)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	rows.Close()
	if len(receipts) != 2 || receipts[0].ResultRevision != 2 || receipts[1].Outcome != event.OutcomeQuarantined {
		t.Fatalf("receipts=%+v", receipts)
	}
	receiver, err := receipt.NewPGReceiverStore(db)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range receipts {
		if _, err := receiver.SaveReceived(ctx, r, time.Now()); err != nil {
			t.Fatal(err)
		}
	}
	received, err := receiver.ListByEventID(ctx, env.EventID)
	if err != nil || len(received) != 1 || received[0].ResultRevision != 2 || received[0].Outcome != event.OutcomeSucceeded {
		t.Fatalf("late old receipt replaced recovery: %+v %v", received, err)
	}
}

type pausedRootManager struct {
	tx.SavePointManage
	calls   atomic.Int32
	entered chan struct{}
	release chan struct{}
}

func (m *pausedRootManager) InRootTx(ctx context.Context, fn func(context.Context) error) error {
	if m.calls.Add(1) == 2 {
		close(m.entered)
		select {
		case <-m.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return m.SavePointManage.InRootTx(ctx, fn)
}

func TestExecutionExpiredOwnerCannotCommitAfterTakeoverPostgres(t *testing.T) {
	db, manager := executionDatabase(t)
	paused := &pausedRootManager{
		SavePointManage: manager,
		entered:         make(chan struct{}),
		release:         make(chan struct{}),
	}
	old := executionProcessor(t, paused, "billing.charge", "old-instance")
	next := executionProcessor(t, manager, "billing.charge", "new-instance")
	env := sampleEnvelope(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	oldDone := make(chan error, 1)
	go func() {
		_, err := old.Process(ctx, env, func(context.Context, *event.Envelope) error { return errors.New("stale handler must not execute") })
		oldDone <- err
	}()
	select {
	case <-paused.entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if _, err := db.ExecContext(ctx, `UPDATE sys_inbox SET locked_until=now()-interval '1 second' WHERE event_id=$1`, env.EventID); err != nil {
		t.Fatal(err)
	}
	if _, err := next.Process(ctx, env, func(txCtx context.Context, _ *event.Envelope) error {
		orm, e := manager.TxDB(txCtx)
		if e != nil {
			return e
		}
		return orm.Exec(`INSERT INTO it_execution_ledger VALUES ('charge')`).Error
	}); err != nil {
		t.Fatal(err)
	}
	close(paused.release)
	select {
	case err := <-oldDone:
		if !errors.Is(err, inbox.ErrStaleClaim) {
			t.Fatalf("old owner: %v", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	records, err := inbox.QueryExecutions(ctx, db, inbox.ExecutionFilter{SubscriptionID: "billing.charge"})
	if err != nil || len(records) != 1 || records[0].Status != inbox.StatusSucceeded || records[0].OwnerInstance != "new-instance" {
		t.Fatalf("stale owner overwrote result: %+v %v", records, err)
	}
	if tableCount(t, db, "it_execution_ledger") != 1 {
		t.Fatal("business committed more than once")
	}
}

func TestExecutionInterruptedHandlersLeaveDurableAttemptsPostgres(t *testing.T) {
	db, manager := executionDatabase(t)
	p := executionProcessor(t, manager, "billing.charge", "instance-interrupted")
	for _, mode := range []string{"panic", "cancel", "goexit", "rejection"} {
		t.Run(mode, func(t *testing.T) {
			env := sampleEnvelope(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			hooks := 0
			done := make(chan struct{})
			var processErr error
			var panicked bool
			go func() {
				defer close(done)
				defer func() { panicked = recover() != nil }()
				_, processErr = p.Process(ctx, env, func(txCtx context.Context, _ *event.Envelope) error {
					orm, err := manager.TxDB(txCtx)
					if err != nil {
						return err
					}
					if err := orm.Exec(`INSERT INTO it_execution_ledger VALUES (?)`, env.EventID).Error; err != nil {
						return err
					}
					manager.AfterCommit(txCtx, func(context.Context) { hooks++ })
					switch mode {
					case "panic":
						panic("business panic")
					case "cancel":
						cancel()
						return ctx.Err()
					case "goexit":
						runtime.Goexit()
					case "rejection":
						return event.NewRejection("DECLINED", "declined", "")
					}
					return nil
				})
			}()
			select {
			case <-done:
			case <-time.After(10 * time.Second):
				t.Fatal("interrupted handler did not finish cleanup")
			}
			if panicked != (mode == "panic") || mode == "cancel" && !errors.Is(processErr, context.Canceled) {
				t.Fatalf("unexpected interruption result: panic=%v err=%v", panicked, processErr)
			}
			attempts, err := inbox.ListAttempts(context.Background(), db, "billing.charge", env.EventID)
			want := inbox.AttemptStatusFailed
			if mode == "goexit" {
				want = inbox.AttemptStatusUncertain
			}
			if mode == "rejection" {
				want = inbox.AttemptStatusRejected
				if processErr != nil {
					t.Fatal(processErr)
				}
			}
			if err != nil || len(attempts) != 1 || attempts[0].Status != want || attempts[0].FinishedAt == nil {
				t.Fatalf("lost attempt: %+v %v", attempts, err)
			}
			if hooks != 0 || tableCount(t, db, "it_execution_ledger") != 0 {
				t.Fatal("interrupted or rejected business committed effects/hooks")
			}
		})
	}
}

// confirmedCommitLostReply 模拟数据库实际提交后，调用方只观察到提交结果未明。
type confirmedCommitLostReply struct {
	tx.SavePointManage
	roots atomic.Int32
}

func (m *confirmedCommitLostReply) InRootTx(ctx context.Context, fn func(context.Context) error) error {
	n := m.roots.Add(1)
	err := m.SavePointManage.InRootTx(ctx, fn)
	if n == 2 && err == nil {
		return fmt.Errorf("simulated lost commit response: %w", tx.ErrCommitUncertain)
	}
	return err
}

func TestExecutionCommitUncertainPreservesCommittedSuccessPostgres(t *testing.T) {
	db, manager := executionDatabase(t)
	observed := &confirmedCommitLostReply{SavePointManage: manager}
	p := executionProcessor(t, observed, "billing.charge", "instance-a")
	env := sampleEnvelope(t)
	_, err := p.Process(context.Background(), env, func(txCtx context.Context, _ *event.Envelope) error {
		orm, err := manager.TxDB(txCtx)
		if err != nil {
			return err
		}
		return orm.Exec(`INSERT INTO it_execution_ledger VALUES ('charge')`).Error
	})
	if !tx.IsCommitUncertain(err) {
		t.Fatalf("expected uncertain observation: %v", err)
	}
	attempts, err := inbox.ListAttempts(context.Background(), db, "billing.charge", env.EventID)
	if err != nil || len(attempts) != 1 || attempts[0].Status != inbox.AttemptStatusSucceeded {
		t.Fatalf("uncertain observer overwrote committed attempt: %+v %v", attempts, err)
	}
	retried, err := p.Process(context.Background(), env, func(context.Context, *event.Envelope) error {
		t.Error("lost commit response reran business")
		return nil
	})
	if err != nil || !retried.Duplicate || retried.Outcome != event.OutcomeSucceeded || retried.ResultRevision != 1 {
		t.Fatalf("retry did not recover committed result: %+v %v", retried, err)
	}
	if tableCount(t, db, "it_execution_ledger") != 1 || tableCount(t, db, receipt.OutboxTableName) != 1 {
		t.Fatal("lost commit response duplicated business or receipt")
	}
}
