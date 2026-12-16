package inbox_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/inbox"
	"github.com/fireflycore/go-event-driven/reconcile"
	"github.com/fireflycore/gormx/tx"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

type stubState struct {
	mu           sync.Mutex
	queries      []string
	commits      int
	rollbacks    int
	commitErr    error
	eventType    string
	scope        string
	eventId      string
	token        int64
	failCommitAt int
	commitCalls  int
}

type stubConnector struct{ state *stubState }

func (c *stubConnector) Connect(context.Context) (driver.Conn, error) {
	return &stubConn{state: c.state}, nil
}
func (c *stubConnector) Driver() driver.Driver { return stubDriver{} }

type stubDriver struct{}

func (stubDriver) Open(string) (driver.Conn, error) { return nil, errors.New("unused") }

type stubConn struct{ state *stubState }

func (c *stubConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("unused") }
func (c *stubConn) Close() error                        { return nil }
func (c *stubConn) Begin() (driver.Tx, error)           { return &stubTx{state: c.state}, nil }
func (c *stubConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	return &stubTx{state: c.state}, nil
}
func (c *stubConn) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	c.state.mu.Lock()
	c.state.queries = append(c.state.queries, query)
	if strings.Contains(query, `SET "claim_token"`) {
		c.state.token = 1
	}
	c.state.mu.Unlock()
	return driver.RowsAffected(1), nil
}
func (c *stubConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	c.state.mu.Lock()
	c.state.queries = append(c.state.queries, query)
	defer c.state.mu.Unlock()
	if strings.Contains(query, `INSERT INTO "sys_inbox"`) && len(args) >= 3 {
		c.state.scope, _ = args[0].Value.(string)
		c.state.eventId, _ = args[1].Value.(string)
		c.state.eventType, _ = args[2].Value.(string)
		c.state.token = 0
		return &emptyRows{}, nil
	}
	if strings.Contains(query, "FROM sys_event_execution_attempt") {
		return &testRows{
			columns: []string{"seq"},
			values:  []driver.Value{int64(1)},
		}, nil
	}
	if strings.Contains(query, "sys_inbox") {
		return &testRows{
			columns: []string{"consumer_scope", "event_id", "event_type", "handler_mode", "status", "claim_token", "result_revision"},
			values: []driver.Value{
				c.state.scope, c.state.eventId, c.state.eventType, "TRANSACTIONAL", "PROCESSING", c.state.token, int64(0)},
		}, nil
	}
	return &emptyRows{}, nil
}

type stubTx struct{ state *stubState }

func (t *stubTx) Commit() error {
	t.state.mu.Lock()
	defer t.state.mu.Unlock()
	t.state.commitCalls++
	if t.state.commitErr != nil && (t.state.failCommitAt == 0 || t.state.commitCalls == t.state.failCommitAt) {
		return t.state.commitErr
	}
	t.state.commits++
	return nil
}
func (t *stubTx) Rollback() error {
	t.state.mu.Lock()
	defer t.state.mu.Unlock()
	t.state.rollbacks++
	return nil
}

type emptyRows struct{}

func (emptyRows) Columns() []string         { return []string{"ok"} }
func (emptyRows) Close() error              { return nil }
func (emptyRows) Next([]driver.Value) error { return io.EOF }

type testRows struct {
	columns []string
	values  []driver.Value
	done    bool
}

func (r *testRows) Columns() []string { return r.columns }
func (r *testRows) Close() error      { return nil }
func (r *testRows) Next(dst []driver.Value) error {
	if r.done {
		return io.EOF
	}
	r.done = true
	copy(dst, r.values)
	return nil
}

func newTestMgr(t *testing.T) (*tx.Manager, *stubState) {
	t.Helper()
	st := &stubState{}
	sqlDB := sql.OpenDB(&stubConnector{state: st})
	t.Cleanup(func() { _ = sqlDB.Close() })
	db, err := gorm.Open(postgres.New(postgres.Config{Conn: sqlDB}), &gorm.Config{
		DisableAutomaticPing: true,
		Logger:               gormlogger.Discard,
	})
	if err != nil {
		t.Fatal(err)
	}
	mgr, err := tx.NewManager(db)
	if err != nil {
		t.Fatal(err)
	}
	return mgr, st
}

func sampleEnvelope(t *testing.T) *event.Envelope {
	t.Helper()
	id, err := event.NewEventId()
	if err != nil {
		t.Fatal(err)
	}
	return &event.Envelope{
		EventId:          id,
		EventType:        "demo.order.created.v1",
		PayloadVersion:   "v1",
		SpecVersion:      event.SpecVersionV1,
		SourceAppId:      "order_svc",
		AggregateType:    "order",
		AggregateId:      "ord-1",
		AggregateVersion: 1,
		OccurredAtMs:     time.Now().UTC().UnixMilli(),
		Payload:          []byte(`{"id":"ord-1"}`),
	}
}

func TestSavePointRejectionRollsBackChildHooksAndCommitsReceiptInSameRootTx(t *testing.T) {
	mgr, st := newTestMgr(t)
	notified := false
	proc, err := inbox.NewTransactionalProcessor(mgr, "billing.charge",
		inbox.WithReceiptOptions(inbox.ReceiptOptions{
			Enabled:          true,
			Env:              "dev",
			ExecutorService:  "billing_svc",
			ExecutorInstance: "billing-1",
			ExecutorRegion:   "cn-east-1",
			NotifyRelay:      func() { notified = true },
		}),
	)
	if err != nil {
		t.Fatal(err)
	}

	childHookRan := false
	res, err := proc.ProcessWithResult(context.Background(), sampleEnvelope(t), func(txCtx context.Context, _ *event.Envelope) (event.HandlerResult, error) {
		db, err := mgr.TxDB(txCtx)
		if err != nil {
			return event.HandlerResult{}, err
		}
		if err := db.Exec("INSERT INTO business_ledger VALUES ('tentative')").Error; err != nil {
			return event.HandlerResult{}, err
		}
		mgr.AfterCommit(txCtx, func(context.Context) { childHookRan = true })
		return event.HandlerResult{}, event.NewRejection("INSUFFICIENT_FUNDS", "balance too low", "acct:1")
	})
	if err != nil {
		t.Fatalf("deterministic rejection must commit rejection record cleanly: %v", err)
	}
	if res.Outcome != event.OutcomeRejected || res.ResultCode != "INSUFFICIENT_FUNDS" || res.ResultRevision != 1 {
		t.Fatalf("unexpected rejection process result: %+v", res)
	}
	if childHookRan {
		t.Fatal("child AfterCommit hook registered before rejection must be rolled back")
	}
	if !notified {
		t.Fatal("receipt relay wakeup must fire after parent root tx commits rejection receipt")
	}
	if st.commits != 2 || st.rollbacks != 0 {
		t.Fatalf("expected claim commit plus result root commit with savepoint rollback, commits=%d rollbacks=%d", st.commits, st.rollbacks)
	}

	joined := strings.Join(st.queries, "\n")
	for _, want := range []string{"SAVEPOINT ", "ROLLBACK TO SAVEPOINT ", `UPDATE "sys_inbox"`, "sys_event_receipt_outbox"} {
		if !strings.Contains(joined, want) {
			t.Fatalf("expected SQL trace to contain %q, got:\n%s", want, joined)
		}
	}
}

func TestCommitUncertainPropagatesWithoutFiringReceiptWakeup(t *testing.T) {
	mgr, st := newTestMgr(t)
	st.failCommitAt = 2
	st.commitErr = errors.New("tcp reset during commit")
	notified := false
	proc, err := inbox.NewTransactionalProcessor(mgr, "billing.charge",
		inbox.WithReceiptOptions(inbox.ReceiptOptions{
			Enabled:         true,
			Env:             "dev",
			ExecutorService: "billing_svc",
			NotifyRelay:     func() { notified = true },
		}),
	)
	if err != nil {
		t.Fatal(err)
	}

	_, err = proc.Process(context.Background(), sampleEnvelope(t), func(context.Context, *event.Envelope) error {
		return nil
	})
	if !tx.IsCommitUncertain(err) {
		t.Fatalf("expected tx.IsCommitUncertain(err)=true, got %v", err)
	}
	if notified {
		t.Fatal("receipt relay wakeup must not fire when root commit outcome is uncertain")
	}
}

func TestReconcileSharesInboxTransaction(t *testing.T) {
	for _, mode := range []string{"success", "verification failure", "commit uncertain"} {
		t.Run(mode, func(t *testing.T) {
			mgr, st := newTestMgr(t)
			if mode == "commit uncertain" {
				st.failCommitAt = 2
				st.commitErr = errors.New("lost commit reply")
			}
			notified := false
			proc, err := inbox.NewTransactionalProcessor(mgr, "orders.projection",
				inbox.WithReceiptOptions(inbox.ReceiptOptions{
					Enabled:         true,
					Env:             "dev",
					ExecutorService: "projection_svc",
					NotifyRelay:     func() { notified = true },
				}),
			)
			if err != nil {
				t.Fatal(err)
			}
			published := false
			result, err := proc.ProcessWithResult(t.Context(), sampleEnvelope(t), func(scope context.Context, env *event.Envelope) (event.HandlerResult, error) {
				want := reconcile.Snapshot{
					Key:     env.AggregateId,
					Version: env.AggregateVersion,
					Digest:  "created",
				}
				local := reconcile.State{
					Applied:      reconcile.Snapshot{Key: want.Key},
					ActualDigest: "empty",
				}
				status, err := reconcile.Sync(scope, mgr, want, func(ctx context.Context) (reconcile.State, error) {
					if !mgr.IsActiveTx(ctx) {
						t.Fatal("read outside transaction")
					}
					return local, nil
				}, func(ctx context.Context) error {
					local.Applied = want
					if mode != "verification failure" {
						local.ActualDigest = want.Digest
					}
					return mgr.RegisterAfterCommit(ctx, func(context.Context) { published = true })
				})
				if published || notified {
					t.Fatal("ran hook before root commit")
				}
				if err != nil {
					return event.HandlerResult{}, err
				}
				return event.SucceededResult(string(status), "", want.Key), nil
			})
			receiptWritten := strings.Contains(strings.Join(st.queries, "\n"), "sys_event_receipt_outbox")
			switch mode {
			case "success":
				if err != nil || result.Outcome != event.OutcomeSucceeded || result.ResultCode != "APPLIED" ||
					!published || !notified || !receiptWritten || st.commits != 2 || st.rollbacks != 0 {
					t.Fatalf("expected only claim and root commits: result=%+v err=%v state=%+v", result, err, st)
				}
			case "verification failure":
				if !errors.Is(err, reconcile.ErrVerificationFailed) || published || notified || receiptWritten || st.rollbacks != 1 {
					t.Fatalf("expected rollback without a receipt: err=%v state=%+v", err, st)
				}
			case "commit uncertain":
				if !tx.IsCommitUncertain(err) || published || notified || !receiptWritten || result.Outcome != "" {
					t.Fatalf("unexpected confirmation: result=%+v err=%v state=%+v", result, err, st)
				}
			}
		})
	}
}

func TestInboxStoreRequiresDatabase(t *testing.T) {
	if _, err := inbox.NewStore(nil); !errors.Is(err, inbox.ErrNilSQLDB) {
		t.Fatalf("nil db: %v", err)
	}
}
