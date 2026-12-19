package adapter

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"testing"
	"time"

	"github.com/fireflycore/go-event-driven/entity"
	"github.com/fireflycore/go-event-driven/inbox"
	"github.com/fireflycore/go-event-driven/outbox"
	"github.com/fireflycore/go-event-driven/quarantine"
	"github.com/fireflycore/go-event-driven/receipt"
	"github.com/fireflycore/gormx/logger"
	"github.com/fireflycore/gormx/tx"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

// 走实际的 GORM 调用栈，确保移动文件后轮询仍被过滤，普通回执查询和轮询错误仍可见。
func TestEventPollLoggerIgnoreFiles(t *testing.T) {
	var queries, logs int
	var queryErr error
	db := sql.OpenDB(receiptQuery(func(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
		queries++
		if queryErr != nil {
			return nil, queryErr
		}
		return &receiptRows{}, nil
	}))
	t.Cleanup(func() { _ = db.Close() })
	sqlLogger := logger.NewLogger(logger.Config{
		Config:      gormlogger.Config{LogLevel: gormlogger.Info},
		IgnoreFiles: entity.LoggerIgnoreFiles(),
		SQLSpan:     true,
	}, func(context.Context) logger.LogIdentity {
		logs++
		return logger.LogIdentity{}
	})
	orm, err := gorm.Open(postgres.New(postgres.Config{Conn: db}), &gorm.Config{Logger: sqlLogger, DisableAutomaticPing: true})
	if err != nil {
		t.Fatal(err)
	}
	manager, err := tx.NewManager(orm)
	if err != nil {
		t.Fatal(err)
	}
	events, err := outbox.NewQueue(manager)
	if err != nil {
		t.Fatal(err)
	}
	receipts, err := receipt.NewOutboxQueue(orm)
	if err != nil {
		t.Fatal(err)
	}
	recovery, err := quarantine.NewStore(manager)
	if err != nil {
		t.Fatal(err)
	}
	incoming, err := inbox.NewStore(orm)
	if err != nil {
		t.Fatal(err)
	}

	recorder := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	defer tp.Shutdown(context.Background())
	ctx, parent := tp.Tracer("test").Start(t.Context(), "event")
	defer parent.End()
	if _, err := events.ClaimBatch(ctx, 64, time.Minute); err != nil {
		t.Fatal(err)
	}
	if _, err := receipts.ClaimBatch(ctx, 32, time.Minute, time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := recovery.ClaimRetryingBatch(ctx, 10, time.Minute); err != nil {
		t.Fatal(err)
	}
	if _, err := events.CountByStatus(ctx, outbox.StatusPending); err != nil {
		t.Fatal(err)
	}
	if _, err := incoming.CountByStatus(ctx, inbox.StatusUnknown); err != nil {
		t.Fatal(err)
	}
	if _, err := recovery.CountOpen(ctx); err != nil {
		t.Fatal(err)
	}
	if queries != 6 || logs != 0 || len(recorder.Started()) != 1 {
		t.Fatalf("polling: queries=%d logs=%d child spans=%d, want 6, 0, 0", queries, logs, len(recorder.Started())-1)
	}

	store, err := receipt.NewReceiverStore(orm)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.ListByEventId(ctx, waitEventId); err != nil || logs != 1 {
		t.Fatalf("receipt lookup: err=%v, logs=%d, want 1 log", err, logs)
	}
	queryErr = errors.New("poll failed")
	if _, err := receipts.ClaimBatch(ctx, 32, time.Minute, time.Now()); !errors.Is(err, queryErr) || logs != 2 {
		t.Fatalf("failed poll: err=%v, logs=%d, want 2 logs", err, logs)
	}
	spans := recorder.Ended()
	if len(spans) != 2 || spans[0].Status().Code == codes.Error || spans[1].Status().Code != codes.Error {
		t.Fatal("expected one successful receipt lookup span and one failed poll span")
	}
}
