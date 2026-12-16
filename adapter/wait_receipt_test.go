package adapter

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/inbox"
	"github.com/fireflycore/go-event-driven/receipt"
	"github.com/fireflycore/gormx/tx"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

const (
	waitEventId = "019adead-2026-7f00-8000-000000000001"
	waitScope   = "projection.users"
)

// 只替换数据库连接，保留实际的 gormx 事务检查、SQL 参数绑定和回执扫描。
type receiptQuery func(context.Context, string, []driver.NamedValue) (driver.Rows, error)

func (q receiptQuery) Connect(context.Context) (driver.Conn, error) { return q, nil }
func (q receiptQuery) Driver() driver.Driver                        { return q }
func (q receiptQuery) Open(string) (driver.Conn, error)             { return q, nil }
func (q receiptQuery) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("unexpected statement")
}
func (q receiptQuery) Close() error              { return nil }
func (q receiptQuery) Begin() (driver.Tx, error) { return receiptTx{}, nil }
func (q receiptQuery) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	return q(ctx, query, args)
}

type receiptTx struct{}

func (receiptTx) Commit() error   { return nil }
func (receiptTx) Rollback() error { return nil }

type receiptRows struct{ values []driver.Value }

func (*receiptRows) Columns() []string {
	return strings.Fields("receipt_id event_id event_type consumer_scope result_revision outcome result_code result_summary result_ref executor_service executor_instance executor_region occurred_at received_at updated_at")
}
func (*receiptRows) Close() error { return nil }
func (r *receiptRows) Next(dst []driver.Value) error {
	if r.values == nil {
		return io.EOF
	}
	copy(dst, r.values)
	r.values = nil
	return nil
}

func receiptApplication(t *testing.T, query receiptQuery) *Application {
	t.Helper()
	db := sql.OpenDB(query)
	t.Cleanup(func() { _ = db.Close() })
	orm, err := gorm.Open(postgres.New(postgres.Config{Conn: db}), &gorm.Config{DisableAutomaticPing: true})
	if err != nil {
		t.Fatal(err)
	}
	mgr, err := tx.NewManager(orm)
	if err != nil {
		t.Fatal(err)
	}
	store, err := receipt.NewPGReceiverStore(db)
	if err != nil {
		t.Fatal(err)
	}
	return &Application{
		sqlDB:        db,
		txManager:    mgr,
		receiptStore: store,
	}
}

func TestWaitReceiptReadsOnlyTarget(t *testing.T) {
	for _, outcome := range []event.ExecutionOutcome{event.OutcomeSucceeded, event.OutcomeRejected, event.OutcomeQuarantined} {
		t.Run(string(outcome), func(t *testing.T) {
			now := time.Now().UTC()
			want := receipt.ReceivedRecord{
				ReceiptId:        "019adead-2026-7f00-8000-000000000002",
				EventId:          waitEventId,
				EventType:        "example.user.updated.v1",
				SubscriptionId:   waitScope,
				ResultRevision:   3,
				Outcome:          outcome,
				ResultCode:       "RESULT",
				ResultSummary:    "summary",
				ResultRef:        "user-1",
				ExecutorService:  "projection",
				ExecutorInstance: "worker-b",
				ExecutorRegion:   "test",
				OccurredAt:       now,
				ReceivedAt:       now.Add(time.Second),
				UpdatedAt:        now.Add(2 * time.Second),
			}
			calls := 0
			app := receiptApplication(t, func(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
				calls++
				if !strings.Contains(query, "FROM sys_event_receipt_received") ||
					!strings.Contains(query, "WHERE event_id = $1 AND consumer_scope = $2") ||
					len(args) != 2 || args[0].Value != waitEventId || args[1].Value != waitScope {
					return nil, fmt.Errorf("unexpected lookup %s %v", query, args)
				}
				return &receiptRows{values: []driver.Value{
					want.ReceiptId, want.EventId, want.EventType, want.SubscriptionId, want.ResultRevision,
					string(outcome), want.ResultCode, want.ResultSummary, want.ResultRef,
					want.ExecutorService, want.ExecutorInstance, want.ExecutorRegion,
					want.OccurredAt, want.ReceivedAt, want.UpdatedAt,
				}}, nil
			})
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			got, err := app.WaitReceipt(ctx, waitEventId, waitScope)
			if err != nil || got != want || calls != 1 {
				t.Fatalf("got=%+v err=%v calls=%d", got, err, calls)
			}
		})
	}
}

func TestWaitReceiptSharedStorage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// 模拟另一实例归集了回执，本实例始终没有收到观察回调。
		start := time.Now()
		var lookups []time.Duration
		app := receiptApplication(t, func(_ context.Context, _ string, _ []driver.NamedValue) (driver.Rows, error) {
			elapsed := time.Since(start)
			lookups = append(lookups, elapsed)
			if elapsed < 600*time.Millisecond {
				return &receiptRows{}, nil
			}
			return &receiptRows{values: []driver.Value{
				"019adead-2026-7f00-8000-000000000002", waitEventId, "example.user.updated.v1", waitScope, int64(2),
				"SUCCEEDED", "APPLIED", "", "", "projection", "other-instance", "test", start, start, start,
			}}, nil
		})
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		got, err := app.WaitReceipt(ctx, waitEventId, waitScope)
		if err != nil || got.ResultCode != "APPLIED" || got.ResultRevision != 2 {
			t.Fatalf("got=%+v err=%v", got, err)
		}
		if len(lookups) < 3 || lookups[0] != 0 || lookups[2]-lookups[1] <= lookups[1] {
			t.Fatalf("expected immediate lookup and backoff: %v", lookups)
		}
		for i := 1; i < len(lookups); i++ {
			if delay := lookups[i] - lookups[i-1]; delay <= 0 || delay > 200*time.Millisecond {
				t.Fatalf("unbounded backoff: %v", lookups)
			}
		}
	})
}

func TestWaitReceiptAfterTimeoutUsesOnlyLocalDatabase(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// 首次等待超时后，迟到的回执只归集到发布库。使用原事件标识即可再次查询。
		received := false
		publisher := receiptApplication(t, func(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
			if !received {
				return &receiptRows{}, nil
			}
			now := time.Now()
			return &receiptRows{values: []driver.Value{
				"019adead-2026-7f00-8000-000000000002", waitEventId, "example.user.updated.v1", waitScope, int64(1),
				"SUCCEEDED", "APPLIED", "", "", "projection", "worker-b", "test", now, now, now,
			}}, nil
		})
		executor := receiptApplication(t, func(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
			return &receiptRows{}, nil
		})
		wait := func(app *Application) (receipt.ReceivedRecord, error) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Millisecond)
			defer cancel()
			return app.WaitReceipt(ctx, waitEventId, waitScope)
		}
		if _, err := wait(publisher); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected timeout before receipt, got %v", err)
		}
		received = true
		if got, err := wait(publisher); err != nil || got.EventId != waitEventId || got.ResultCode != "APPLIED" {
			t.Fatalf("late receipt: %+v err=%v", got, err)
		}
		if got, err := wait(executor); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("unexpected receipt in executor database: %+v err=%v", got, err)
		}
	})
}

func TestWaitReceiptStopsWaiting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		app := receiptApplication(t, func(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
			calls++
			return &receiptRows{}, nil
		})
		for _, want := range []error{context.Canceled, context.DeadlineExceeded} {
			calls = 0
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Millisecond)
			if want == context.Canceled {
				time.AfterFunc(12*time.Millisecond, cancel)
			}
			got, err := app.WaitReceipt(ctx, waitEventId, waitScope)
			cancel()
			if !errors.Is(err, want) || got != (receipt.ReceivedRecord{}) || calls != 2 {
				t.Fatalf("want=%v got=%+v err=%v calls=%d", want, got, err, calls)
			}
		}
	})
}

func TestWaitReceiptQueryFailure(t *testing.T) {
	fault := errors.New("query failed")
	calls := 0
	app := receiptApplication(t, func(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
		calls++
		return nil, fault
	})
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if _, err := app.WaitReceipt(ctx, waitEventId, waitScope); !errors.Is(err, fault) || calls != 1 {
		t.Fatalf("err=%v calls=%d", err, calls)
	}
}

func TestWaitReceiptDeadlineDuringQuery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		app := receiptApplication(t, func(ctx context.Context, _ string, _ []driver.NamedValue) (driver.Rows, error) {
			<-ctx.Done()
			return nil, errors.New("driver: query interrupted")
		})
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if _, err := app.WaitReceipt(ctx, waitEventId, waitScope); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected context deadline, got %v", err)
		}
	})
}

func TestWaitReceiptRejectsInvalidContextOrKey(t *testing.T) {
	unexpected := func(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
		t.Fatal("unexpected receipt query")
		return nil, nil
	}
	app := receiptApplication(t, unexpected)
	other := receiptApplication(t, unexpected)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	check := func(a *Application, c context.Context, id, scope string, want error) {
		t.Helper()
		if _, err := a.WaitReceipt(c, id, scope); !errors.Is(err, want) {
			t.Fatalf("got %v, want %v", err, want)
		}
	}
	check(nil, ctx, waitEventId, waitScope, ErrInvalidConfig)
	check(&Application{}, ctx, waitEventId, waitScope, ErrInvalidConfig)
	check(app, nil, waitEventId, waitScope, ErrInvalidConfig)
	check(app, context.Background(), waitEventId, waitScope, ErrInvalidConfig)
	check(app, ctx, "bad", waitScope, event.ErrInvalidEventId)
	check(app, ctx, waitEventId, "", ErrInvalidConsumerScope)
	check(app, ctx, waitEventId, "wrong scope", ErrInvalidConsumerScope)
	var expired context.Context
	err := app.txManager.InRootTx(ctx, func(txCtx context.Context) error {
		expired = txCtx
		check(app, txCtx, waitEventId, waitScope, inbox.ErrActiveTransaction)
		check(other, txCtx, waitEventId, waitScope, tx.ErrDBMismatch)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	check(app, expired, waitEventId, waitScope, tx.ErrTxExpired)
	cancel()
	check(app, ctx, waitEventId, waitScope, context.Canceled)
}
