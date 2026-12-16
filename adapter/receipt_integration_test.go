//go:build integration

package adapter

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/inbox"
	"github.com/fireflycore/go-event-driven/internal/testutil/eventtest"
	"github.com/fireflycore/go-event-driven/natsx"
	"github.com/fireflycore/go-event-driven/outbox"
	"github.com/fireflycore/go-event-driven/receipt"
	"github.com/fireflycore/go-micro/app"
	"github.com/fireflycore/go-micro/logger"
	"github.com/fireflycore/gormx/tx"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
	"gorm.io/gorm"
)

// TestRemoteApplicationEventExecutionReceiptRoundTrip 覆盖生产装配入口的发布、执行和回执归集。
// 需要独立预建的回执控制 Stream/Consumer 及对应运行凭证；不自行修改共享 Broker。
func TestRemoteApplicationEventExecutionReceiptRoundTrip(t *testing.T) {
	f := newReceiptFixture(t, eventtest.LoadPostgres(t))
	// 在装配前注册，确保后台任务和查询保留应用配置的 GORM 回调。
	db, err := f.manager.DB(f.ctx)
	if err != nil {
		t.Fatal(err)
	}
	var queried sync.Map
	err = db.Callback().Query().After("gorm:query").Register("test:application_queries", func(db *gorm.DB) {
		queried.Store(db.Statement.Table, true)
	})
	if err != nil {
		t.Fatal(err)
	}
	natsConfig := f.nats
	descriptor := f.descriptor
	const scope = "it.receipt.execution"
	catalog, err := RegisterEvents(
		DeclarePublish(descriptor),
		SubscribeResult("probe", scope, descriptor, f.apply),
	)
	if err != nil {
		t.Fatal(err)
	}
	application := f.application(t, "receipt-probe", catalog, ApplicationConfig{
		Publisher: &PublishConfig{Stream: natsConfig.Stream},
		Subscriptions: map[string]SubscriptionConfig{
			"probe": {Stream: natsConfig.Stream, Consumer: natsConfig.Consumer},
		},
		Receipt: &ReceiptConfig{
			PublishStream: natsConfig.ReceiptStream, PublishRole: natsConfig.ReceiptPublishRole,
			ReceiveStream: natsConfig.ReceiptStream, ReceiveConsumer: natsConfig.ReceiptConsumer,
			ReceiveRole: natsConfig.ReceiptReceiveRole,
		},
	})
	f.start(t, application)
	eventId := f.publish(t, application)
	r := f.waitReceipt(t, application, scope, eventId)
	f.checkExecution(t, application, r)
	for _, table := range []string{outbox.TableName, receipt.ReceivedTableName, inbox.AttemptTableName} {
		if _, ok := queried.Load(table); !ok {
			t.Errorf("query on %s bypassed the application's GORM callback", table)
		}
	}
}

// 两个服务使用各自的 PostgreSQL 数据库，只有事件和回执经过 JetStream。
func TestRemoteApplicationReceiptAcrossDatabases(t *testing.T) {
	primary, secondary := eventtest.LoadPostgresPair(t)
	source := newReceiptFixture(t, primary)
	target := newReceiptFixture(t, secondary)
	target.serviceAppId = "it_receipt_executor"
	if target.serviceAppId == source.serviceAppId {
		target.serviceAppId = "it_receipt_executor_b"
	}
	const scope = "it.receipt.separate"
	pubCatalog, err := RegisterEvents(DeclarePublish(source.descriptor))
	if err != nil {
		t.Fatal(err)
	}
	subCatalog, err := RegisterEvents(SubscribeResult("probe", scope, target.descriptor, target.apply))
	if err != nil {
		t.Fatal(err)
	}
	publisher := source.application(t, "source-1", pubCatalog, ApplicationConfig{
		Publisher: &PublishConfig{Stream: source.nats.Stream},
		Receipt: &ReceiptConfig{
			ReceiveStream:   source.nats.ReceiptStream,
			ReceiveConsumer: source.nats.ReceiptConsumer,
			ReceiveRole:     source.nats.ReceiptReceiveRole,
			FetchBatch:      1,
		},
	})
	executor := target.application(t, "executor-1", subCatalog, ApplicationConfig{
		Subscriptions: map[string]SubscriptionConfig{
			"probe": {
				Stream:     target.nats.Stream,
				Consumer:   target.nats.Consumer,
				FetchBatch: 1,
			},
		},
		Receipt: &ReceiptConfig{
			PublishStream: target.nats.ReceiptStream,
			PublishRole:   target.nats.ReceiptPublishRole,
		},
	})
	target.start(t, executor)
	source.start(t, publisher)
	eventId := source.publish(t, publisher)
	r := source.waitReceipt(t, publisher, scope, eventId)
	if r.ExecutorInstance != "executor-1" {
		t.Fatalf("unexpected executor instance: %q", r.ExecutorInstance)
	}
	target.checkExecution(t, executor, r)

	// 只检查本次事件，避免其他测试留下的消息影响判断。
	var misplaced bool
	err = source.db.QueryRowContext(source.ctx, `SELECT
		EXISTS (SELECT FROM it_receipt_effect WHERE event_id = $1) OR
		EXISTS (SELECT FROM sys_inbox WHERE event_id = $1) OR
		EXISTS (SELECT FROM sys_event_execution_attempt WHERE event_id = $1) OR
		EXISTS (SELECT FROM sys_event_receipt_outbox WHERE event_id = $1)`, eventId).Scan(&misplaced)
	if err != nil || misplaced {
		t.Fatalf("execution data in publisher database: found=%t err=%v", misplaced, err)
	}
	err = target.db.QueryRowContext(target.ctx, `SELECT
		EXISTS (SELECT FROM sys_outbox WHERE id = $1) OR
		EXISTS (SELECT FROM sys_event_receipt_received WHERE event_id = $1)`, eventId).Scan(&misplaced)
	if err != nil || misplaced {
		t.Fatalf("publication data in executor database: found=%t err=%v", misplaced, err)
	}
}

// Two active instances share the same durable consumer and database arbitration.
// A failed handler write must roll back; a transport duplicate must not reapply it.
func TestRemoteApplicationReceiptRetryAndDuplicateAcrossInstances(t *testing.T) {
	f := newReceiptFixture(t, eventtest.LoadPostgres(t))
	const scope = "it.receipt.retry"
	core, logs := observer.New(zap.InfoLevel)
	f.log = logger.NewServerLogger(zap.New(logger.NewContextOmittingCore(core)))
	exporter := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	previous := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)
	t.Cleanup(func() {
		otel.SetTracerProvider(previous)
		_ = provider.Shutdown(context.Background())
	})
	var calls atomic.Int32
	catalog, err := RegisterEvents(
		DeclarePublish(f.descriptor),
		SubscribeResult("probe", scope, f.descriptor, func(ctx context.Context, env *event.Envelope) (event.HandlerResult, error) {
			result, err := f.apply(ctx, env)
			if err != nil {
				return event.HandlerResult{}, err
			}
			if calls.Add(1) == 1 {
				f.log.WithContextInfo(ctx, "business write before rollback")
				return event.HandlerResult{}, errors.New("temporary failure after business write")
			}
			return result, nil
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	cfg := ApplicationConfig{
		Publisher: &PublishConfig{Stream: f.nats.Stream},
		Subscriptions: map[string]SubscriptionConfig{
			"probe": {Stream: f.nats.Stream, Consumer: f.nats.Consumer},
		},
		Receipt: &ReceiptConfig{
			PublishStream: f.nats.ReceiptStream, PublishRole: f.nats.ReceiptPublishRole,
			ReceiveStream: f.nats.ReceiptStream, ReceiveConsumer: f.nats.ReceiptConsumer,
			ReceiveRole: f.nats.ReceiptReceiveRole,
		},
	}
	first := f.application(t, "receipt-a", catalog, cfg)
	second := f.application(t, "receipt-b", catalog, cfg)
	f.start(t, first, second)
	eventId := f.publish(t, first)
	r := f.waitReceipt(t, first, scope, eventId)
	f.checkExecution(t, first, r)
	// 失败日志在回滚后产生，仍须与业务日志指向同一次消费，且只上报一次。
	business := logs.FilterMessage("business write before rollback").All()
	failedLogs := logs.FilterMessage("consumer processing failure").FilterField(zap.String("event_id", eventId)).All()
	if len(business) != 1 || len(failedLogs) != 1 {
		t.Fatalf("business logs=%d consumer failures=%d", len(business), len(failedLogs))
	}
	biz, failedLog := business[0].ContextMap(), failedLogs[0].ContextMap()
	if failedLog["trace_id"] == nil || failedLog["trace_id"] != biz["trace_id"] ||
		failedLog["span_id"] == nil || failedLog["span_id"] != biz["span_id"] ||
		failedLog["consumer_scope"] != scope || failedLog["stage"] != "process_tx" {
		t.Fatalf("business=%v consumer=%v", biz, failedLog)
	}
	var producer, linked trace.SpanContext
	for _, span := range exporter.GetSpans() {
		if span.SpanKind == trace.SpanKindProducer {
			for _, attr := range span.Attributes {
				if attr.Key == "messaging.message.id" && attr.Value.AsString() == eventId {
					producer = span.SpanContext
				}
			}
		}
		if span.SpanContext.SpanID().String() == biz["span_id"] && span.Status.Code == codes.Error && len(span.Links) == 1 {
			linked = span.Links[0].SpanContext
		}
	}
	if !producer.IsValid() || linked.TraceID() != producer.TraceID() || linked.SpanID() != producer.SpanID() ||
		producer.TraceID().String() == biz["trace_id"] {
		t.Fatal("failed consumer span lost its producer link")
	}
	// 两个实例共享归集表，无论由哪个实例接收，另一个实例都能查到同一订阅的结果。
	if other, err := second.WaitReceipt(f.ctx, eventId, scope); err != nil || other.ReceiptId != r.ReceiptId {
		t.Fatalf("receipt on second instance: %+v err=%v", other, err)
	}
	// 停掉第一个实例。第二个实例和测试端仍能用共享连接投递、消费和确认。
	f.stop(t, first)
	sequence := f.duplicate(t, second, eventId)
	// A resolved retry record can suppress a duplicate before Inbox arbitration.
	// Wait for the Broker acknowledgement rather than requiring another execution.
	f.waitTransportAck(t, sequence)
	var effects, receipts int
	if err := f.db.QueryRowContext(f.ctx, `SELECT count(*) FROM it_receipt_effect WHERE event_id=$1`, eventId).Scan(&effects); err != nil {
		t.Fatal(err)
	}
	if err := f.db.QueryRowContext(f.ctx, `SELECT count(*) FROM sys_event_receipt_outbox WHERE event_id=$1`, eventId).Scan(&receipts); err != nil {
		t.Fatal(err)
	}
	attempts, err := second.QueryExecutionAttempts(f.ctx, scope, eventId)
	failed, succeeded := 0, 0
	for _, attempt := range attempts {
		if attempt.ExecutorInstance != "receipt-a" && attempt.ExecutorInstance != "receipt-b" {
			t.Fatalf("unknown executor: %+v", attempt)
		}
		switch attempt.Status {
		case inbox.AttemptStatusFailed:
			failed++
		case inbox.AttemptStatusSucceeded:
			succeeded++
		}
	}
	if err != nil || calls.Load() != 2 || effects != 1 || receipts != 1 || failed != 1 || succeeded != 1 {
		t.Fatalf("retry/duplicate invariant: calls=%d effects=%d receipts=%d attempts=%+v err=%v", calls.Load(), effects, receipts, attempts, err)
	}
}

// Leave an event in the database before startup, then leave its receipt unread
// in JetStream. Recreating both runtimes must recover each boundary durably.
func TestRemoteApplicationReceiptRecoveryAfterRestart(t *testing.T) {
	f := newReceiptFixture(t, eventtest.LoadPostgres(t))
	const scope = "it.receipt.restart"
	publisherCatalog, err := RegisterEvents(DeclarePublish(f.descriptor))
	if err != nil {
		t.Fatal(err)
	}
	consumerCatalog, err := RegisterEvents(SubscribeResult("probe", scope, f.descriptor, f.apply))
	if err != nil {
		t.Fatal(err)
	}
	publisherConfig := ApplicationConfig{Publisher: &PublishConfig{Stream: f.nats.Stream}}
	before := f.application(t, "publisher-before", publisherCatalog, publisherConfig)
	eventId := f.publish(t, before)
	f.stop(t, before)
	consumerConfig := ApplicationConfig{
		Subscriptions: map[string]SubscriptionConfig{"probe": {Stream: f.nats.Stream, Consumer: f.nats.Consumer}},
		Receipt:       &ReceiptConfig{PublishStream: f.nats.ReceiptStream, PublishRole: f.nats.ReceiptPublishRole},
	}
	publisher := f.application(t, "publisher-after", publisherCatalog, publisherConfig)
	executor := f.application(t, "executor-before", consumerCatalog, consumerConfig)
	f.start(t, publisher, executor)
	f.wait(t, func() bool {
		var sent int
		if err := f.db.QueryRowContext(f.ctx, `SELECT count(*) FROM sys_event_receipt_outbox WHERE event_id=$1 AND status='SENT'`, eventId).Scan(&sent); err != nil {
			t.Fatal(err)
		}
		return sent == 1
	})
	view, err := publisher.QueryPublication(f.ctx, eventId)
	if err != nil || len(view.Receipts) != 0 || view.Publication.SourceInstance != "publisher-before" {
		t.Fatalf("receipt should remain unread across restart: view=%+v err=%v", view, err)
	}
	f.stop(t, publisher, executor)
	publisherConfig.Receipt = &ReceiptConfig{
		ReceiveStream: f.nats.ReceiptStream, ReceiveConsumer: f.nats.ReceiptConsumer, ReceiveRole: f.nats.ReceiptReceiveRole,
	}
	restarted := f.application(t, "publisher-restarted", publisherCatalog, publisherConfig)
	restartedExecutor := f.application(t, "executor-after", consumerCatalog, consumerConfig)
	f.start(t, restarted, restartedExecutor)
	r := f.waitReceipt(t, restarted, scope, eventId)
	f.checkExecution(t, restartedExecutor, r)
	f.duplicate(t, restarted, eventId)
	f.waitDuplicate(t, restarted, scope, eventId)
	var effects int
	if err := f.db.QueryRowContext(f.ctx, `SELECT count(*) FROM it_receipt_effect WHERE event_id=$1`, eventId).Scan(&effects); err != nil || effects != 1 {
		t.Fatalf("restart reapplied business effect: count=%d err=%v", effects, err)
	}
}

type receiptFixture struct {
	ctx          context.Context
	db           *sql.DB
	manager      *tx.Manager
	log          *logger.ServerLogger
	nats         eventtest.NATSConfig
	clients      natsx.Clients
	serviceAppId string
	descriptor   event.EventDescriptor
}

func newReceiptFixture(t *testing.T, dbConfig eventtest.PostgresConfig) *receiptFixture {
	t.Helper()
	natsConfig := eventtest.LoadNATS(t)
	receiptStream, receiptConsumer := natsConfig.ReceiptStream, natsConfig.ReceiptConsumer
	if receiptStream == "" || receiptConsumer == "" {
		t.Skip("receipt test requires nats.receipt_stream and nats.receipt_consumer; see test.md")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	admin := eventtest.OpenPostgres(t, dbConfig, "")
	schema := fmt.Sprintf("it_application_receipt_%d", time.Now().UnixNano())
	if _, err := admin.ExecContext(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := admin.Exec("DROP SCHEMA " + schema + " CASCADE"); err != nil {
			t.Error(err)
		}
	})
	db := eventtest.OpenPostgres(t, dbConfig, schema)
	orm := eventtest.InitializeSchema(t, db)
	if _, err := db.ExecContext(ctx, `CREATE TABLE it_receipt_effect (event_id UUID PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	manager, err := tx.NewManager(orm)
	if err != nil {
		t.Fatal(err)
	}
	roles := []string{"publisher", "consumer"}
	if natsConfig.ReceiptPublishRole != "" {
		roles = append(roles, natsConfig.ReceiptPublishRole)
	}
	if natsConfig.ReceiptReceiveRole != "" {
		roles = append(roles, natsConfig.ReceiptReceiveRole)
	}
	return &receiptFixture{
		clients:      natsConfig.Clients(t, roles...),
		ctx:          ctx,
		db:           db,
		manager:      manager,
		nats:         natsConfig,
		serviceAppId: natsConfig.ProviderAppId,
		descriptor: event.EventDescriptor{
			EventType:     "it.receipt.executed.v1",
			MajorVersion:  1,
			Domain:        "receipt",
			EventName:     "executed",
			Semantics:     event.SemanticsSnapshot,
			ScopePolicy:   event.ScopePolicyTenantOnly,
			AggregateType: "receipt_probe",
		},
	}
}

func (f *receiptFixture) application(t *testing.T, instance string, catalog *Catalog, cfg ApplicationConfig) *Application {
	t.Helper()
	cfg.HomeRegion, cfg.InstanceId = "test", instance
	application, err := NewApplication(cfg, &app.Config{
		Id:  f.serviceAppId,
		Env: f.nats.Env,
	}, f.manager, f.clients, catalog, f.log)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := application.Stop(context.Background()); err != nil {
			t.Error(err)
		}
	})
	return application
}

func (f *receiptFixture) start(t *testing.T, applications ...*Application) {
	t.Helper()
	for _, application := range applications {
		if err := application.runtime.Start(f.ctx); err != nil {
			t.Fatal(err)
		}
	}
}

func (f *receiptFixture) stop(t *testing.T, applications ...*Application) {
	t.Helper()
	for _, application := range applications {
		if err := application.Stop(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
}

func (f *receiptFixture) publish(t *testing.T, application *Application) string {
	t.Helper()
	var eventId string
	if err := f.manager.InRootTx(f.ctx, func(txCtx context.Context) error {
		var err error
		eventId, err = application.Publish(txCtx, f.descriptor.EventType, []byte(`{"probe":true}`),
			outbox.WithTenant("it_tenant"), outbox.WithAggregate("receipt_probe", "probe", 1))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return eventId
}

func (f *receiptFixture) apply(ctx context.Context, env *event.Envelope) (event.HandlerResult, error) {
	db, err := f.manager.TxDB(ctx)
	if err != nil {
		return event.HandlerResult{}, err
	}
	if err := db.Exec(`INSERT INTO it_receipt_effect VALUES (?)`, env.EventId).Error; err != nil {
		return event.HandlerResult{}, err
	}
	return event.SucceededResult("APPLIED", "applied", env.AggregateId), nil
}

func (f *receiptFixture) waitReceipt(t *testing.T, application *Application, scope, eventId string) receipt.ReceivedRecord {
	t.Helper()
	r, err := application.WaitReceipt(f.ctx, eventId, scope)
	if err != nil || r.EventId != eventId || r.SubscriptionId != scope || r.ResultRevision != 1 ||
		r.Outcome != event.OutcomeSucceeded || r.ResultCode != "APPLIED" {
		t.Fatalf("unexpected received receipt: %+v err=%v", r, err)
	}
	view, err := application.QueryPublication(f.ctx, eventId)
	if err != nil || view.Publication.Id != eventId || view.Publication.SourceService != f.serviceAppId ||
		len(view.Receipts) != 1 || view.Receipts[0].ReceiptId != r.ReceiptId {
		t.Fatalf("publication disagrees with receipt: %+v err=%v", view, err)
	}
	return r
}

func (f *receiptFixture) checkExecution(t *testing.T, application *Application, r receipt.ReceivedRecord) {
	t.Helper()
	if r.ExecutorService != f.serviceAppId {
		t.Fatalf("expected executor %q, got %q", f.serviceAppId, r.ExecutorService)
	}
	scope, eventId := r.SubscriptionId, r.EventId
	var effects int
	err := f.db.QueryRowContext(f.ctx, `
		SELECT count(*) FROM it_receipt_effect JOIN sys_inbox USING (event_id)
		WHERE event_id = $1 AND consumer_scope = $2 AND status = 'SUCCEEDED'
		  AND result_revision = $3 AND result_code = $4`,
		eventId, scope, r.ResultRevision, r.ResultCode).Scan(&effects)
	if err != nil {
		t.Fatal(err)
	}
	attempts, err := application.QueryExecutionAttempts(f.ctx, scope, eventId)
	succeeded := 0
	for _, attempt := range attempts {
		if attempt.Status == inbox.AttemptStatusSucceeded {
			if attempt.ExecutorInstance != r.ExecutorInstance {
				t.Fatalf("attempt disagrees with receipt: %+v receipt=%+v", attempt, r)
			}
			succeeded++
		}
	}
	if err != nil || effects != 1 || succeeded != 1 {
		t.Fatalf("incomplete durable round trip: effects=%d attempts=%+v err=%v", effects, attempts, err)
	}
	// 接收端可能比中继 MarkSent 更快，单独等待发送端落盘。
	f.wait(t, func() bool {
		var sent int
		if err := f.db.QueryRowContext(f.ctx, `SELECT count(*) FROM sys_event_receipt_outbox WHERE event_id=$1 AND receipt_id=$2 AND status='SENT'`, eventId, r.ReceiptId).Scan(&sent); err != nil {
			t.Fatal(err)
		}
		return sent == 1
	})
}

func (f *receiptFixture) duplicate(t *testing.T, application *Application, eventId string) uint64 {
	t.Helper()
	view, err := application.QueryPublication(f.ctx, eventId)
	if err != nil {
		t.Fatal(err)
	}
	js := f.clients["publisher"]
	// A different transport Id bypasses Broker deduplication, exercising the Inbox.
	ack, err := js.Publish(f.ctx, view.Publication.Subject, view.Publication.EnvelopeBytes,
		jetstream.WithMsgID("duplicate-"+eventId), jetstream.WithExpectStream(f.nats.Stream))
	if err != nil {
		t.Fatal(err)
	}
	return ack.Sequence
}

func (f *receiptFixture) waitTransportAck(t *testing.T, sequence uint64) {
	t.Helper()
	js := f.clients["consumer"]
	consumer, err := js.Consumer(f.ctx, f.nats.Stream, f.nats.Consumer)
	if err != nil {
		t.Fatal(err)
	}
	f.wait(t, func() bool {
		info, err := consumer.Info(f.ctx)
		if err != nil {
			t.Fatal(err)
		}
		return info.NumAckPending == 0 && info.AckFloor.Stream >= sequence
	})
}

func (f *receiptFixture) waitDuplicate(t *testing.T, application *Application, scope, eventId string) {
	t.Helper()
	f.wait(t, func() bool {
		attempts, err := application.QueryExecutionAttempts(f.ctx, scope, eventId)
		if err != nil {
			t.Fatal(err)
		}
		for _, attempt := range attempts {
			if attempt.Status == inbox.AttemptStatusDuplicate {
				return true
			}
		}
		return false
	})
}

func (f *receiptFixture) wait(t *testing.T, condition func() bool) {
	t.Helper()
	for !condition() {
		select {
		case <-f.ctx.Done():
			t.Fatal("durable event/receipt condition timed out: ", f.ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
}
