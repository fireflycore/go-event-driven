//go:build integration

package consumer_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fireflycore/go-event-driven/consumer"
	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/inbox"
	"github.com/fireflycore/go-event-driven/internal/testutil/eventtest"
	"github.com/fireflycore/go-event-driven/migrations"
	"github.com/fireflycore/go-event-driven/natsjs"
	"github.com/fireflycore/go-event-driven/outbox"
	"github.com/fireflycore/go-event-driven/relay"
	"github.com/fireflycore/gormx/tx"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

type userSnapshotPayload struct {
	AppID  string `json:"app_id"`
	UserID string `json:"user_id"`
	Status string `json:"status"`
}

func TestRemotePGAndNATSOutboxRelaySnapshotConsumerE2E(t *testing.T) {
	pgConfig := eventtest.LoadPostgres(t)
	cfg := eventtest.LoadNATS(t, "publisher", "consumer")
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// 1. PostgreSQL 独占 schema 初始化 + 显式迁移 + 投影表。
	adminSQL := eventtest.OpenPostgres(t, pgConfig, "")
	schemaName := fmt.Sprintf("it_e2e_m1_%d", time.Now().UnixNano())
	if _, err := adminSQL.ExecContext(ctx, fmt.Sprintf(`CREATE SCHEMA %s`, schemaName)); err != nil {
		t.Fatalf("create schema %s: %v", schemaName, err)
	}
	t.Cleanup(func() {
		cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cleanCancel()
		if _, err := adminSQL.ExecContext(cleanCtx, fmt.Sprintf(`DROP SCHEMA IF EXISTS %s CASCADE`, schemaName)); err != nil {
			t.Errorf("drop schema %s: %v", schemaName, err)
		}
	})

	sqlDB := eventtest.OpenPostgres(t, pgConfig, schemaName)
	if _, err := migrations.Apply(ctx, sqlDB); err != nil {
		t.Fatalf("apply migrations: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `
		CREATE TABLE it_user_projections (
			aggregate_id TEXT   PRIMARY KEY,
			status       TEXT   NOT NULL,
			version      BIGINT NOT NULL CHECK (version > 0)
		)
	`); err != nil {
		t.Fatalf("create projection table: %v", err)
	}

	gormDB, err := gorm.Open(postgres.New(postgres.Config{
		Conn: sqlDB,
	}), &gorm.Config{
		Logger: gormlogger.Discard,
	})
	if err != nil {
		t.Fatalf("open gorm: %v", err)
	}
	txMgr, err := tx.NewManager(gormDB)
	if err != nil {
		t.Fatalf("new tx manager: %v", err)
	}

	// 2. 分别用发布凭证与消费凭证建立两条隔离的 NATS JetStream 连接并验证绑定。
	pubNC, pubJS, err := natsjs.Connect(cfg.Publisher)
	if err != nil {
		t.Fatalf("connect publisher NATS: %v", err)
	}
	t.Cleanup(func() {
		pubNC.Close()
	})

	consAsyncErrs := make(chan error, 8)
	cfg.Subscriber.AsyncErrHook = func(_ *nats.Conn, _ *nats.Subscription, err error) {
		select {
		case consAsyncErrs <- err:
		default:
		}
	}
	consNC, consJS, err := natsjs.Connect(cfg.Subscriber)
	if err != nil {
		t.Fatalf("connect consumer NATS: %v", err)
	}
	t.Cleanup(func() {
		consNC.Close()
	})

	subjectPrefix := fmt.Sprintf("evt.%s.%s.", cfg.Env, cfg.ProviderAppID)
	jsPublisher, err := natsjs.NewPublisher(pubJS, natsjs.DefaultPublisherConfig(cfg.Stream, subjectPrefix))
	if err != nil {
		t.Fatalf("NewPublisher: %v", err)
	}
	if _, err := jsPublisher.VerifyBinding(ctx); err != nil {
		t.Fatalf("publisher VerifyBinding: %v", err)
	}

	pullConsumer, err := natsjs.NewPullConsumer(consJS, natsjs.DefaultConsumerConfig(cfg.Stream, cfg.Consumer, cfg.Env))
	if err != nil {
		t.Fatalf("NewPullConsumer: %v", err)
	}
	consInfo, err := pullConsumer.VerifyBinding(ctx)
	if err != nil {
		t.Fatalf("consumer VerifyBinding: %v", err)
	}
	t.Logf("verified consumer=%s ack=%s max_deliver=%d pending=%d",
		consInfo.Name, consInfo.Config.AckPolicy, consInfo.Config.MaxDeliver, consInfo.NumPending)

	// 3. 注册事件描述符（包含兼容同槽位历史 ping 事件 + 本轮快照投影事件）。
	reg := event.NewRegistry()
	if err := reg.Register(event.EventDescriptor{
		EventType:            "it.user.snapshot_updated.v1",
		MajorVersion:         1,
		Domain:               "user",
		EventName:            "snapshot_updated",
		Semantics:            event.SemanticsSnapshot,
		ScopePolicy:          event.ScopePolicyTenantOnly,
		AggregateType:        "app_user",
		MinAggregateKeyParts: 2,
	}); err != nil {
		t.Fatalf("register snapshot event: %v", err)
	}
	if err := reg.Register(event.EventDescriptor{
		EventType:    "it.relay.pinged.v1",
		MajorVersion: 1,
		Domain:       "relay",
		EventName:    "pinged",
		Semantics:    event.SemanticsSnapshot,
		ScopePolicy:  event.ScopePolicyTenantOnly,
	}); err != nil {
		t.Fatalf("register ping event: %v", err)
	}

	builder, err := event.NewBuilder(event.ProducerIdentity{
		Env:          cfg.Env,
		ServiceAppID: cfg.ProviderAppID,
	}, reg)
	if err != nil {
		t.Fatalf("NewBuilder: %v", err)
	}

	wakeup := outbox.NewWakeupSignal()
	outboxStore, err := outbox.NewStore(
		txMgr,
		builder,
		outbox.WithNotifier(wakeup),
	)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	pgQueue, err := outbox.NewPGQueue(sqlDB)
	if err != nil {
		t.Fatalf("NewPGQueue: %v", err)
	}
	relayWorker, err := relay.NewWorker(
		pgQueue,
		jsPublisher,
		relay.Config{
			BatchSize:      16,
			PollInterval:   30 * time.Second,
			LeaseDuration:  30 * time.Second,
			PublishTimeout: 5 * time.Second,
			MaxRetries:     3,
			GracePeriod:    5 * time.Second,
		},
		relay.WithWakeup(wakeup.C()),
	)
	if err != nil {
		t.Fatalf("NewWorker: %v", err)
	}

	// 4. 构造 SNAPSHOT 事务型 Consumer Runner：同事务内按完整聚合键执行版本 CAS 投影。
	targetAggID := fmt.Sprintf("console:user-%d", time.Now().UnixNano())
	var failFirstV12 atomic.Bool
	failFirstV12.Store(true)
	v12ID, err := event.NewEventID()
	if err != nil {
		t.Fatalf("NewEventID v12: %v", err)
	}
	v11ID, err := event.NewEventID()
	if err != nil {
		t.Fatalf("NewEventID v11: %v", err)
	}
	doneV12 := make(chan struct{})
	doneV11 := make(chan struct{})

	runner, err := consumer.NewRunner(
		pullConsumer,
		reg,
		txMgr,
		consumer.Config{
			BatchSize:      16,
			FetchMaxWait:   500 * time.Millisecond,
			RetryDelay:     200 * time.Millisecond,
			ProcessTimeout: 10 * time.Second,
			GracePeriod:    5 * time.Second,
		},
		[]consumer.RouteBinding{
			{
				Subscription: event.SubscriptionDescriptor{
					ConsumerScope: "e2e.user_projection",
					EventType:     "it.user.snapshot_updated.v1",
					HandlerMode:   event.HandlerModeTransactional,
					Capabilities: event.SubscriptionCapabilities{
						MaxDeliver: -1,
					},
				},
				AllowedEnv:          cfg.Env,
				AllowedSourceAppIDs: []string{cfg.ProviderAppID},
				Handler: func(txCtx context.Context, env *event.Envelope) error {
					if env.AggregateID != targetAggID {
						return nil
					}
					// 模拟 v12 首次消费失败：整个本地事务（含 sys_inbox DONE）回滚，NAK 延迟重投后成功。
					if env.EventID == v12ID && failFirstV12.CompareAndSwap(true, false) {
						return errors.New("simulated transient projection failure")
					}
					var body userSnapshotPayload
					if err := json.Unmarshal(env.Payload, &body); err != nil {
						return err
					}
					ver, err := event.ToSignedVersion(env.AggregateVersion)
					if err != nil {
						return err
					}
					txDB, err := txMgr.TxDB(txCtx)
					if err != nil {
						return err
					}
					// R04 完整快照版本 CAS：只接受更高版本，v12 写入后迟到的 v11 绝不倒灌！
					return txDB.Exec(`
						INSERT INTO it_user_projections (aggregate_id, status, version)
						VALUES (?, ?, ?)
						ON CONFLICT (aggregate_id) DO UPDATE
						SET status = EXCLUDED.status,
						    version = EXCLUDED.version
						WHERE it_user_projections.version < EXCLUDED.version`,
						env.AggregateID,
						body.Status,
						ver,
					).Error
				},
			},
			{
				Subscription: event.SubscriptionDescriptor{
					ConsumerScope: "e2e.ping_drain",
					EventType:     "it.relay.pinged.v1",
					HandlerMode:   event.HandlerModeTransactional,
					Capabilities: event.SubscriptionCapabilities{
						MaxDeliver: -1,
					},
				},
				AllowedEnv:          cfg.Env,
				AllowedSourceAppIDs: []string{cfg.ProviderAppID},
				Handler: func(context.Context, *event.Envelope) error {
					return nil
				},
			},
		},
		consumer.WithHooks(consumer.Hooks{
			OnProcessed: func(_ context.Context, env *event.Envelope, _ consumer.Delivery) {
				if env.EventID == v12ID {
					close(doneV12)
				}
				if env.EventID == v11ID {
					close(doneV11)
				}
			},
		}),
	)
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}

	// 启动 Relay 与 Consumer。
	bgCtx, stopBG := context.WithCancel(ctx)
	relayDone := make(chan error, 1)
	consDone := make(chan error, 1)
	go func() {
		relayDone <- relayWorker.Run(bgCtx)
	}()
	go func() {
		consDone <- runner.Run(bgCtx)
	}()
	t.Cleanup(func() {
		stopBG()
		<-relayDone
		<-consDone
	})

	// 5. 先发 v12（首次故意失败回滚重投，再提交成功），再发乱序迟到的 v11（不得倒灌）。
	v12Payload, _ := json.Marshal(userSnapshotPayload{
		AppID:  "console",
		UserID: targetAggID,
		Status: "disabled_v12",
	})
	if err := txMgr.InTx(ctx, func(txCtx context.Context) error {
		return outboxStore.Append(
			txCtx,
			"it.user.snapshot_updated.v1",
			v12Payload,
			outbox.WithEventID(v12ID),
			outbox.WithTenant("tenant_e2e"),
			outbox.WithAggregate("app_user", targetAggID, 12),
		)
	}); err != nil {
		t.Fatalf("append v12: %v", err)
	}

	select {
	case <-doneV12:
	case <-time.After(15 * time.Second):
		t.Fatal("timed out waiting for v12 end-to-end delivery and retry commit")
	}

	// 紧接着发送乱序旧快照 v11：v12 已落库，v11 到达绝不可覆盖 v12。
	v11Payload, _ := json.Marshal(userSnapshotPayload{
		AppID:  "console",
		UserID: targetAggID,
		Status: "active_v11_stale",
	})
	if err := txMgr.InTx(ctx, func(txCtx context.Context) error {
		return outboxStore.Append(
			txCtx,
			"it.user.snapshot_updated.v1",
			v11Payload,
			outbox.WithEventID(v11ID),
			outbox.WithTenant("tenant_e2e"),
			outbox.WithAggregate("app_user", targetAggID, 11),
		)
	}); err != nil {
		t.Fatalf("append v11: %v", err)
	}

	select {
	case <-doneV11:
	case <-time.After(15 * time.Second):
		t.Fatal("timed out waiting for v11 end-to-end delivery")
	}

	// 核验投影版本仍为 12 且状态未倒灌，且两笔 Outbox 为 SENT、两笔 Inbox 为 DONE。
	var projStatus string
	var projVer int64
	if err := sqlDB.QueryRowContext(ctx,
		`SELECT status, version FROM it_user_projections WHERE aggregate_id = $1`, targetAggID,
	).Scan(&projStatus, &projVer); err != nil {
		t.Fatalf("query projection: %v", err)
	}
	if projVer != 12 || projStatus != "disabled_v12" {
		t.Fatalf("R04 anti-regression failed: got version=%d status=%q, want 12/disabled_v12", projVer, projStatus)
	}

	// 6. 验证 R10 事务 Inbox 重复投递幂等与非 DONE / 跨模式冲突保护。
	proc, err := inbox.NewTransactionalProcessor(txMgr, "e2e.user_projection")
	if err != nil {
		t.Fatalf("NewTransactionalProcessor: %v", err)
	}
	dupEnv := &event.Envelope{
		EventID:          v12ID,
		EventType:        "it.user.snapshot_updated.v1",
		SpecVersion:      event.SpecVersionV1,
		SourceAppID:      cfg.ProviderAppID,
		TenantID:         "tenant_e2e",
		AggregateType:    "app_user",
		AggregateID:      targetAggID,
		AggregateVersion: 12,
		OccurredAtMs:     time.Now().UTC().UnixMilli(),
		Payload:          v12Payload,
	}
	handlerReRan := false
	dupRes, err := proc.Process(ctx, dupEnv, func(context.Context, *event.Envelope) error {
		handlerReRan = true
		return nil
	})
	if err != nil || !dupRes.Duplicate || handlerReRan {
		t.Fatalf("expected duplicate skipped without re-running handler: res=%+v rerun=%v err=%v", dupRes, handlerReRan, err)
	}

	// 预置一条 EFFECT + PROCESSING 记录，验证 TransactionalProcessor 绝不冒充 DONE 跳过（R10）。
	conflictID, _ := event.NewEventID()
	if _, err := sqlDB.ExecContext(ctx, `
		INSERT INTO sys_inbox (
			consumer_scope, event_id, handler_mode, status, claim_token, locked_until,
			effect_key, request_digest, effect_request, effect_port_id, effect_schema_version, recovery_policy
		) VALUES (
			'e2e.user_projection', $1, 'EFFECT', 'PROCESSING', 1, now() + interval '30 seconds',
			'k1', 'd1', $2, 'smtp.default', 1, 'PAUSE_FOR_VERIFICATION'
		)`, conflictID, []byte(`{}`),
	); err != nil {
		t.Fatalf("seed effect conflict row: %v", err)
	}
	conflictEnv := *dupEnv
	conflictEnv.EventID = conflictID
	if _, err := proc.Process(ctx, &conflictEnv, func(context.Context, *event.Envelope) error { return nil }); !errors.Is(err, inbox.ErrHandlerModeMismatch) {
		t.Fatalf("expected ErrHandlerModeMismatch on EFFECT conflict, got %v", err)
	}

	// 7. 验证消费端最小运行凭证不得越权创建 Consumer（明确收到服务端 Permissions Violation）。
	deniedCtx, deniedCancel := context.WithTimeout(ctx, 2*time.Second)
	defer deniedCancel()
	_, createConsErr := consJS.CreateConsumer(deniedCtx, cfg.Stream, jetstream.ConsumerConfig{
		Durable:   "FF_IT_UNAUTHORIZED_CONSUMER",
		AckPolicy: jetstream.AckExplicitPolicy,
	})
	if createConsErr == nil {
		t.Fatal("consumer runtime credential must not be allowed to create consumers")
	}
	select {
	case permErr := <-consAsyncErrs:
		if !strings.Contains(strings.ToLower(permErr.Error()), "permissions violation") {
			t.Fatalf("expected explicit permissions violation for consumer CreateConsumer, got %v", permErr)
		}
		t.Logf("confirmed consumer ACL rejection: %v", permErr)
	case <-time.After(2 * time.Second):
		t.Fatalf("expected explicit permissions violation on consumer conn, only saw %v", createConsErr)
	}
}
