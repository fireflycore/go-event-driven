//go:build integration

package saga_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fireflycore/go-event-driven/consumer"
	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/internal/testutil/eventtest"
	"github.com/fireflycore/go-event-driven/migrations"
	"github.com/fireflycore/go-event-driven/natsjs"
	"github.com/fireflycore/go-event-driven/outbox"
	"github.com/fireflycore/go-event-driven/relay"
	"github.com/fireflycore/go-event-driven/saga"
	"github.com/fireflycore/gormx/tx"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

const (
	testEnv       = "it_m1"
	testAppID     = "firefly_it"
	cmdEventB     = "demo.saga.step_b_cmd.v1"
	replyEventB   = "demo.saga.step_b_reply.v1"
	cmdEventC     = "demo.saga.step_c_cmd.v1"
	replyEventC   = "demo.saga.step_c_reply.v1"
	cmdEventD     = "demo.saga.step_d_cmd.v1"
	replyEventD   = "demo.saga.step_d_reply.v1"
	ordinaryEvent = "demo.saga.ordinary_note.v1"
)

func sagaTestDescriptors() []event.EventDescriptor {
	mk := func(evType, name string, sem event.ConsumptionSemantics) event.EventDescriptor {
		return event.EventDescriptor{
			EventType:     evType,
			MajorVersion:  1,
			Domain:        "saga",
			EventName:     name,
			Semantics:     sem,
			ScopePolicy:   event.ScopePolicyTenantOnly,
			AggregateType: saga.StepAggregateType,
		}
	}
	return []event.EventDescriptor{
		mk(cmdEventB, "step_b_cmd", event.SemanticsCommand),
		mk(replyEventB, "step_b_reply", event.SemanticsReply),
		mk(cmdEventC, "step_c_cmd", event.SemanticsCommand),
		mk(replyEventC, "step_c_reply", event.SemanticsReply),
		mk(cmdEventD, "step_d_cmd", event.SemanticsCommand),
		mk(replyEventD, "step_d_reply", event.SemanticsReply),
	}
}

func openIsolatedSchema(t *testing.T, cfg eventtest.PostgresConfig, prefix string) (*gorm.DB, *sql.DB, *tx.Manager) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	adminDB := eventtest.OpenPostgres(t, cfg, "")
	schema := fmt.Sprintf("it_saga_%s_%d", prefix, time.Now().UnixNano())
	if _, err := adminDB.ExecContext(ctx, fmt.Sprintf(`CREATE SCHEMA %s`, schema)); err != nil {
		t.Fatalf("create schema %s: %v", schema, err)
	}
	t.Cleanup(func() {
		cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cleanCancel()
		if _, err := adminDB.ExecContext(cleanCtx, fmt.Sprintf(`DROP SCHEMA IF EXISTS %s CASCADE`, schema)); err != nil {
			t.Errorf("drop schema %s: %v", schema, err)
		}
	})

	sqlDB := eventtest.OpenPostgres(t, cfg, schema)
	if _, err := migrations.Apply(ctx, sqlDB); err != nil {
		t.Fatalf("apply migrations on %s: %v", schema, err)
	}
	if _, err := sqlDB.ExecContext(ctx, `
		CREATE TABLE demo_resource (
			resource_id TEXT PRIMARY KEY,
			owner_op    TEXT NOT NULL,
			version     BIGINT NOT NULL,
			state       TEXT NOT NULL
		)`); err != nil {
		t.Fatalf("create demo_resource on %s: %v", schema, err)
	}

	gormDB, err := gorm.Open(postgres.New(postgres.Config{Conn: sqlDB}), &gorm.Config{
		Logger: gormlogger.Discard,
	})
	if err != nil {
		t.Fatalf("open gorm on %s: %v", schema, err)
	}
	mgr, err := tx.NewManager(gormDB)
	if err != nil {
		t.Fatalf("new tx manager on %s: %v", schema, err)
	}
	return gormDB, sqlDB, mgr
}

func newTestOutbox(t *testing.T, mgr *tx.Manager, appID string, descs ...event.EventDescriptor) (*outbox.Store, *event.Registry) {
	t.Helper()
	reg := event.NewRegistry()
	for _, d := range descs {
		if err := reg.Register(d); err != nil {
			t.Fatalf("register %s: %v", d.EventType, err)
		}
	}
	builder, err := event.NewBuilder(event.ProducerIdentity{
		Env:          testEnv,
		ServiceAppID: appID,
	}, reg)
	if err != nil {
		t.Fatalf("new builder: %v", err)
	}
	store, err := outbox.NewStore(mgr, builder)
	if err != nil {
		t.Fatalf("new outbox store: %v", err)
	}
	return store, reg
}

// controlledDelivery 实现 consumer.Delivery，便于在真实 PostgreSQL Outbox/Inbox 之上确定性注入丢包、乱序与重复。
type controlledDelivery struct {
	subject    string
	data       []byte
	originRef  string
	deliveries uint64
	acked      atomic.Bool
	naked      atomic.Bool
}

func (d *controlledDelivery) Subject() string                  { return d.subject }
func (d *controlledDelivery) Data() []byte                     { return d.data }
func (d *controlledDelivery) OriginRef() string                { return d.originRef }
func (d *controlledDelivery) DeliveryCount() uint64            { return d.deliveries }
func (d *controlledDelivery) Ack(context.Context) error        { d.acked.Store(true); return nil }
func (d *controlledDelivery) Term(context.Context) error       { d.acked.Store(true); return nil }
func (d *controlledDelivery) InProgress(context.Context) error { return nil }
func (d *controlledDelivery) NakWithDelay(context.Context, time.Duration) error {
	d.naked.Store(true)
	return nil
}

type noopSource struct{}

func (noopSource) Fetch(context.Context, int, time.Duration) ([]consumer.Delivery, error) {
	return nil, nil
}

type queuedMessage struct {
	id        string
	subject   string
	eventType string
	data      []byte
}

// drainOutbox 从真实 PostgreSQL sys_outbox 抢占并标 SENT，返回待投递消息供确定性路由或故障注入。
func drainOutbox(t *testing.T, ctx context.Context, sqlDB *sql.DB) []queuedMessage {
	t.Helper()
	q, err := outbox.NewPGQueue(sqlDB)
	if err != nil {
		t.Fatalf("new pg queue: %v", err)
	}
	recs, err := q.ClaimBatch(ctx, 32, 30*time.Second)
	if err != nil {
		t.Fatalf("claim outbox batch: %v", err)
	}
	msgs := make([]queuedMessage, 0, len(recs))
	for _, r := range recs {
		ok, err := q.MarkSent(ctx, r.ID, r.ClaimToken, time.Now().UTC())
		if err != nil || !ok {
			t.Fatalf("mark outbox sent %s: ok=%v err=%v", r.ID, ok, err)
		}
		msgs = append(msgs, queuedMessage{
			id:        r.ID,
			subject:   r.Subject,
			eventType: r.EventType,
			data:      r.EnvelopeBytes,
		})
	}
	return msgs
}

func countResourceRows(t *testing.T, db *gorm.DB, id string) int64 {
	t.Helper()
	var cnt int64
	if err := db.Raw(`SELECT COUNT(*) FROM demo_resource WHERE resource_id = ?`, id).Scan(&cnt).Error; err != nil {
		t.Fatalf("count demo_resource %s: %v", id, err)
	}
	return cnt
}

func newStepRunner(t *testing.T, reg *event.Registry, mgr *tx.Manager, bindings []consumer.RouteBinding) *consumer.Runner {
	t.Helper()
	r, err := consumer.NewRunner(noopSource{}, reg, mgr, consumer.DefaultConfig(), bindings)
	if err != nil {
		t.Fatalf("new consumer runner: %v", err)
	}
	return r
}

func deliverToRunner(t *testing.T, ctx context.Context, r *consumer.Runner, msg queuedMessage, seq uint64) (*controlledDelivery, error) {
	t.Helper()
	d := &controlledDelivery{
		subject:    msg.subject,
		data:       msg.data,
		originRef:  fmt.Sprintf("it_m1:FF_IT_M1_EVENTS:1:%d", seq),
		deliveries: 1,
	}
	err := r.ProcessDelivery(ctx, d)
	return d, err
}

// TestSagaEndToEndRemotePostgresAndNATS 验证 A -> B 成功与确定业务拒绝通过真实远程 PostgreSQL + NATS JetStream 全链路收口。
func TestSagaEndToEndRemotePostgresAndNATS(t *testing.T) {
	pgPrimary, pgSecondary := eventtest.LoadPostgresPair(t)
	natsCfg := eventtest.LoadNATS(t, "publisher", "consumer")
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	// 发起方（主库独占 schema）与参与方（第二库独占 schema）物理库隔离。
	initDB, initSQL, initMgr := openIsolatedSchema(t, pgPrimary, "init_nats")
	partDB, partSQL, partMgr := openIsolatedSchema(t, pgSecondary, "part_nats")

	descs := sagaTestDescriptors()
	initOutbox, initReg := newTestOutbox(t, initMgr, natsCfg.ProviderAppID, descs...)
	partOutbox, partReg := newTestOutbox(t, partMgr, natsCfg.ProviderAppID, descs...)

	pubConn, pubJS, err := natsjs.Connect(natsCfg.Publisher)
	if err != nil {
		t.Fatalf("connect nats publisher: %v", err)
	}
	defer pubConn.Close()
	subConn, subJS, err := natsjs.Connect(natsCfg.Subscriber)
	if err != nil {
		t.Fatalf("connect nats consumer: %v", err)
	}
	defer subConn.Close()

	publisher, err := natsjs.NewPublisher(pubJS, natsjs.DefaultPublisherConfig(natsCfg.Stream, "evt."+natsCfg.Env+"."+natsCfg.ProviderAppID+"."))
	if err != nil {
		t.Fatalf("new nats publisher: %v", err)
	}
	if _, err := publisher.VerifyBinding(ctx); err != nil {
		t.Fatalf("verify publisher binding: %v", err)
	}
	pullConsumer, err := natsjs.NewPullConsumer(subJS, natsjs.DefaultConsumerConfig(natsCfg.Stream, natsCfg.Consumer, natsCfg.Env))
	if err != nil {
		t.Fatalf("new nats pull consumer: %v", err)
	}
	if _, err := pullConsumer.VerifyBinding(ctx); err != nil {
		t.Fatalf("verify consumer binding: %v", err)
	}

	type inputPayload struct {
		ResourceID string `json:"resource_id"`
		ShouldFail bool   `json:"should_fail"`
	}

	var aCompensated atomic.Int32
	orchCfg := saga.DefaultOrchestratorConfig(natsCfg.ProviderAppID)
	orchCfg.WaitPollInterval = 20 * time.Millisecond
	orchCfg.RetryBackoff = 150 * time.Millisecond
	orch, err := saga.NewOrchestrator(initMgr, initOutbox, orchCfg)
	if err != nil {
		t.Fatalf("new orchestrator: %v", err)
	}

	wf := saga.Workflow{
		Name:               "it.two_node",
		Version:            1,
		StateSchemaVersion: 1,
		ScopePolicy:        event.ScopePolicyTenantOnly,
		Steps: []saga.StepSpec{
			{
				Name: "A",
				Kind: saga.StepKindLocal,
				LocalExecute: func(txCtx context.Context, req saga.LocalStepRequest) (saga.StepOutput, error) {
					var in inputPayload
					if err := json.Unmarshal(req.Payload, &in); err != nil {
						return saga.StepOutput{}, err
					}
					txDB, err := initMgr.TxDB(txCtx)
					if err != nil {
						return saga.StepOutput{}, err
					}
					if err := txDB.Exec(`INSERT INTO demo_resource (resource_id, owner_op, version, state) VALUES (?, ?, 1, 'ACTIVE')`,
						in.ResourceID, req.OperationID).Error; err != nil {
						return saga.StepOutput{}, err
					}
					return saga.StepOutput{
						Ownership:       saga.OwnershipCreated,
						ResourceVersion: 1,
						Payload:         []byte(`{"step":"A"}`),
					}, nil
				},
				LocalCompensate: func(txCtx context.Context, req saga.LocalCompensateRequest) error {
					var in inputPayload
					if err := json.Unmarshal(req.OriginalPayload, &in); err != nil {
						return err
					}
					txDB, err := initMgr.TxDB(txCtx)
					if err != nil {
						return err
					}
					if err := txDB.Exec(`DELETE FROM demo_resource WHERE resource_id = ? AND owner_op = ? AND version = ?`,
						in.ResourceID, req.OperationID, req.ResourceVersion).Error; err != nil {
						return err
					}
					aCompensated.Add(1)
					return nil
				},
			},
			{
				Name:                "B",
				DependsOn:           []string{"A"},
				Participant:         "svc_b",
				ExpectedSourceAppID: natsCfg.ProviderAppID,
				CommandEventType:    cmdEventB,
				ReplyEventType:      replyEventB,
			},
		},
	}
	if err := orch.RegisterWorkflow(wf); err != nil {
		t.Fatalf("register workflow: %v", err)
	}

	partB, err := saga.NewParticipant(partMgr, partOutbox, "it.participant.b")
	if err != nil {
		t.Fatalf("new participant B: %v", err)
	}
	if err := partB.RegisterStep(saga.ParticipantStep{
		WorkflowName:     wf.Name,
		WorkflowVersion:  wf.Version,
		StepName:         "B",
		Participant:      "svc_b",
		CommandEventType: cmdEventB,
		ReplyEventType:   replyEventB,
		Execute: func(txCtx context.Context, req saga.ExecuteRequest) (saga.StepOutput, error) {
			var in inputPayload
			if err := json.Unmarshal(req.Payload, &in); err != nil {
				return saga.StepOutput{}, err
			}
			txDB, err := partMgr.TxDB(txCtx)
			if err != nil {
				return saga.StepOutput{}, err
			}
			// 即使在确定拒绝路径下也先执行 SQL 写入，验证 SAVEPOINT 回滚不会泄露局部写。
			if err := txDB.Exec(`INSERT INTO demo_resource (resource_id, owner_op, version, state) VALUES (?, ?, 1, 'ACTIVE')`,
				in.ResourceID, req.OperationID).Error; err != nil {
				return saga.StepOutput{}, err
			}
			if in.ShouldFail {
				return saga.StepOutput{}, saga.Reject("QUOTA_DENIED", "business rule rejected")
			}
			return saga.StepOutput{
				Ownership:       saga.OwnershipCreated,
				ResourceVersion: 1,
				Payload:         []byte(`{"step":"B"}`),
			}, nil
		},
		Compensate: func(txCtx context.Context, req saga.CompensateRequest) error {
			var in inputPayload
			if err := json.Unmarshal(req.OriginalPayload, &in); err != nil {
				return err
			}
			txDB, err := partMgr.TxDB(txCtx)
			if err != nil {
				return err
			}
			return txDB.Exec(`DELETE FROM demo_resource WHERE resource_id = ? AND owner_op = ? AND version = ?`,
				in.ResourceID, req.OperationID, req.ResourceVersion).Error
		},
	}); err != nil {
		t.Fatalf("register step B: %v", err)
	}

	// 启动两个物理库的 Relay + 共享测试 durable 的单 Consumer（按 event_type 路由 COMMAND 到参与方库、REPLY 到发起方库）。
	initQueue, err := outbox.NewPGQueue(initSQL)
	if err != nil {
		t.Fatal(err)
	}
	partQueue, err := outbox.NewPGQueue(partSQL)
	if err != nil {
		t.Fatal(err)
	}
	relayCfg := relay.DefaultConfig()
	relayCfg.PollInterval = 40 * time.Millisecond
	initRelay, err := relay.NewWorker(initQueue, publisher, relayCfg)
	if err != nil {
		t.Fatal(err)
	}
	partRelay, err := relay.NewWorker(partQueue, publisher, relayCfg)
	if err != nil {
		t.Fatal(err)
	}
	recCfg := saga.DefaultRecoveryWorkerConfig()
	recCfg.PollInterval = 50 * time.Millisecond
	recWorker, err := saga.NewRecoveryWorker(orch, recCfg)
	if err != nil {
		t.Fatal(err)
	}

	// 为共享测试 durable 装配单 Consumer：按 event_type 转发到各自物理库的 Runner，避免多个 Consumer 争抢同一 durable。
	initRunner := newStepRunner(t, initReg, initMgr, []consumer.RouteBinding{
		{
			Subscription: event.SubscriptionDescriptor{
				ConsumerScope: "it.saga.orchestrator",
				EventType:     replyEventB,
				HandlerMode:   event.HandlerModeTransactional,
				Capabilities:  event.SubscriptionCapabilities{HasSagaOrchestrator: true, MaxDeliver: -1},
			},
			AllowedEnv:          natsCfg.Env,
			AllowedSourceAppIDs: []string{natsCfg.ProviderAppID},
			Handler:             orch.HandleReply,
		},
	})
	partRunner := newStepRunner(t, partReg, partMgr, []consumer.RouteBinding{
		{
			Subscription: event.SubscriptionDescriptor{
				ConsumerScope: "it.participant.b",
				EventType:     cmdEventB,
				HandlerMode:   event.HandlerModeTransactional,
				Capabilities:  event.SubscriptionCapabilities{HasSagaArbitration: true, MaxDeliver: -1},
			},
			AllowedEnv:          natsCfg.Env,
			AllowedSourceAppIDs: []string{natsCfg.ProviderAppID},
			Handler:             partB.HandleCommand,
		},
	})

	runCtx, stopWorkers := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Add(4)
	go func() { defer wg.Done(); _ = initRelay.Run(runCtx) }()
	go func() { defer wg.Done(); _ = partRelay.Run(runCtx) }()
	go func() { defer wg.Done(); _ = recWorker.Run(runCtx) }()
	go func() {
		defer wg.Done()
		for runCtx.Err() == nil {
			batch, err := pullConsumer.Fetch(runCtx, 8, 250*time.Millisecond)
			if err != nil {
				continue
			}
			for _, d := range batch {
				env, err := event.UnmarshalEnvelope(d.Data())
				if err != nil {
					_ = d.Ack(runCtx)
					continue
				}
				switch env.EventType {
				case cmdEventB:
					_ = partRunner.ProcessDelivery(runCtx, d)
				case replyEventB:
					_ = initRunner.ProcessDelivery(runCtx, d)
				default:
					// 忽略同流中残留的历史测试消息，不破坏共享 durable。
					_ = d.Ack(runCtx)
				}
			}
		}
	}()
	defer func() {
		stopWorkers()
		wg.Wait()
	}()

	// 1. A -> B 成功路径。
	okRes := fmt.Sprintf("res-ok-%d", time.Now().UnixNano())
	okInput, _ := json.Marshal(inputPayload{ResourceID: okRes, ShouldFail: false})
	okInst, err := orch.StartAndWait(ctx, saga.StartRequest{
		WorkflowName:    wf.Name,
		WorkflowVersion: wf.Version,
		IdempotencyKey:  "idem-" + okRes,
		Scope:           event.TenantScope("tenant_it"),
		Input:           okInput,
	})
	if err != nil {
		t.Fatalf("A->B happy path failed: %v", err)
	}
	if okInst.Status != saga.StatusSucceeded {
		t.Fatalf("expected SUCCEEDED, got %s (err=%s)", okInst.Status, okInst.LastError)
	}
	if countResourceRows(t, initDB, okRes) != 1 || countResourceRows(t, partDB, okRes) != 1 {
		t.Fatalf("expected resource committed on both initiator and participant DBs")
	}

	// 2. 相同 idempotency_key + 相同输入幂等返回原实例；同键异输入报 ErrIdempotencyConflict。
	dupInst, err := orch.Start(ctx, saga.StartRequest{
		WorkflowName:    wf.Name,
		WorkflowVersion: wf.Version,
		IdempotencyKey:  "idem-" + okRes,
		Scope:           event.TenantScope("tenant_it"),
		Input:           okInput,
	})
	if err != nil || dupInst.ID != okInst.ID {
		t.Fatalf("idempotent start failed: dup=%+v err=%v", dupInst, err)
	}
	conflictInput, _ := json.Marshal(inputPayload{ResourceID: okRes + "-other"})
	if _, err := orch.Start(ctx, saga.StartRequest{
		WorkflowName:    wf.Name,
		WorkflowVersion: wf.Version,
		IdempotencyKey:  "idem-" + okRes,
		Scope:           event.TenantScope("tenant_it"),
		Input:           conflictInput,
	}); !errors.Is(err, saga.ErrIdempotencyConflict) {
		t.Fatalf("expected ErrIdempotencyConflict, got %v", err)
	}

	// 3. A -> B 中 B 确定业务拒绝：B 本地局部写经 SAVEPOINT 回滚，失败可靠回传，A 本次效果得到补偿。
	failRes := fmt.Sprintf("res-fail-%d", time.Now().UnixNano())
	failInput, _ := json.Marshal(inputPayload{ResourceID: failRes, ShouldFail: true})
	failInst, err := orch.StartAndWait(ctx, saga.StartRequest{
		WorkflowName:    wf.Name,
		WorkflowVersion: wf.Version,
		IdempotencyKey:  "idem-" + failRes,
		Scope:           event.TenantScope("tenant_it"),
		Input:           failInput,
	})
	if err != nil {
		t.Fatalf("A->B reject path failed: %v", err)
	}
	if failInst.Status != saga.StatusCompensated {
		t.Fatalf("expected COMPENSATED, got %s (err=%s)", failInst.Status, failInst.LastError)
	}
	if failInst.FailureStep != "B" || failInst.FailureCode != "QUOTA_DENIED" {
		t.Fatalf("unexpected failure diagnostics: step=%q code=%q", failInst.FailureStep, failInst.FailureCode)
	}
	if countResourceRows(t, partDB, failRes) != 0 {
		t.Fatalf("participant B partial write leaked after SAVEPOINT rejection rollback")
	}
	if countResourceRows(t, initDB, failRes) != 0 || aCompensated.Load() != 1 {
		t.Fatalf("initiator A was not compensated cleanly: rows=%d comp=%d", countResourceRows(t, initDB, failRes), aCompensated.Load())
	}
	pRec, err := partB.GetStepRecord(ctx, failInst.OperationID, "B")
	if err != nil || pRec.Status != saga.ParticipantRejected {
		t.Fatalf("expected participant B arbitration record REJECTED, got rec=%+v err=%v", pRec, err)
	}
}

// TestSagaFaultMatrixRemotePostgres 在真实远程 PostgreSQL 双库上覆盖完整故障矩阵：
//   - 四节点 A -> B -> C -> D 末尾失败、反向依赖补偿及重启后不重复补偿已补偿节点；
//   - 并行 A -> (B || C) -> D 正常汇合、分支失败阻止 D 并处理在途/未知同伴、叶节点失败并行补偿 B/C；
//   - 结果丢失重传/查证、重复/乱序、取消先到/迟到正向防复活、同键异摘要拒绝、伪造来源/租户回传拒绝；
//   - 补偿暂时失败保留进度并恢复、补偿确定失败转 MANUAL_REQUIRED、并发修改版本/所有权保护；
//   - 多实例租约接管与陈旧 claim_token CAS Fencing、前台 Wait 超时解耦、中间可见性边界显式断言。
func TestSagaFaultMatrixRemotePostgres(t *testing.T) {
	pgPrimary, pgSecondary := eventtest.LoadPostgresPair(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	t.Run("four_node_reverse_compensation_and_restart_idempotency", func(t *testing.T) {
		initDB, initSQL, initMgr := openIsolatedSchema(t, pgPrimary, "seq4_init")
		partDB, partSQL, partMgr := openIsolatedSchema(t, pgSecondary, "seq4_part")
		descs := sagaTestDescriptors()
		initOutbox, initReg := newTestOutbox(t, initMgr, testAppID, descs...)
		partOutbox, partReg := newTestOutbox(t, partMgr, testAppID, descs...)

		var mu sync.Mutex
		var compOrder []string
		recordComp := func(step string) {
			mu.Lock()
			compOrder = append(compOrder, step)
			mu.Unlock()
		}
		var aCompCount, bCompCount, cCompCount atomic.Int32

		buildWorkflow := func() saga.Workflow {
			return saga.Workflow{
				Name:    "it.four_node",
				Version: 1,
				Steps: []saga.StepSpec{
					{
						Name: "A",
						Kind: saga.StepKindLocal,
						LocalExecute: func(txCtx context.Context, req saga.LocalStepRequest) (saga.StepOutput, error) {
							txDB, err := initMgr.TxDB(txCtx)
							if err != nil {
								return saga.StepOutput{}, err
							}
							if err := txDB.Exec(`INSERT INTO demo_resource VALUES ('A', ?, 1, 'ACTIVE')`, req.OperationID).Error; err != nil {
								return saga.StepOutput{}, err
							}
							return saga.StepOutput{Ownership: saga.OwnershipCreated, ResourceVersion: 1, Payload: []byte(`{"from":"A"}`)}, nil
						},
						LocalCompensate: func(txCtx context.Context, req saga.LocalCompensateRequest) error {
							txDB, err := initMgr.TxDB(txCtx)
							if err != nil {
								return err
							}
							if err := txDB.Exec(`DELETE FROM demo_resource WHERE resource_id = 'A' AND owner_op = ?`, req.OperationID).Error; err != nil {
								return err
							}
							aCompCount.Add(1)
							recordComp("A")
							return nil
						},
					},
					{
						Name:                "B",
						DependsOn:           []string{"A"},
						Participant:         "svc_b",
						ExpectedSourceAppID: testAppID,
						CommandEventType:    cmdEventB,
						ReplyEventType:      replyEventB,
					},
					{
						Name:                "C",
						DependsOn:           []string{"B"},
						Participant:         "svc_c",
						ExpectedSourceAppID: testAppID,
						CommandEventType:    cmdEventC,
						ReplyEventType:      replyEventC,
					},
					{
						Name:                "D",
						DependsOn:           []string{"C"},
						Participant:         "svc_d",
						ExpectedSourceAppID: testAppID,
						CommandEventType:    cmdEventD,
						ReplyEventType:      replyEventD,
					},
				},
			}
		}

		wf := buildWorkflow()
		orch1, err := saga.NewOrchestrator(initMgr, initOutbox, saga.DefaultOrchestratorConfig(testAppID))
		if err != nil {
			t.Fatal(err)
		}
		if err := orch1.RegisterWorkflow(wf); err != nil {
			t.Fatal(err)
		}

		part, err := saga.NewParticipant(partMgr, partOutbox, "it.seq4.participants")
		if err != nil {
			t.Fatal(err)
		}
		registerRemote := func(name, participantID, cmdEv, repEv string, reject bool, compCounter *atomic.Int32) {
			if err := part.RegisterStep(saga.ParticipantStep{
				WorkflowName:     wf.Name,
				WorkflowVersion:  wf.Version,
				StepName:         name,
				Participant:      participantID,
				CommandEventType: cmdEv,
				ReplyEventType:   repEv,
				Execute: func(txCtx context.Context, req saga.ExecuteRequest) (saga.StepOutput, error) {
					if reject {
						return saga.StepOutput{}, saga.Reject("D_REJECTED", "leaf failed")
					}
					txDB, err := partMgr.TxDB(txCtx)
					if err != nil {
						return saga.StepOutput{}, err
					}
					if err := txDB.Exec(`INSERT INTO demo_resource VALUES (?, ?, 1, 'ACTIVE')`, name, req.OperationID).Error; err != nil {
						return saga.StepOutput{}, err
					}
					return saga.StepOutput{Ownership: saga.OwnershipCreated, ResourceVersion: 1, Payload: []byte(`{"ok":true}`)}, nil
				},
				Compensate: func(txCtx context.Context, req saga.CompensateRequest) error {
					txDB, err := partMgr.TxDB(txCtx)
					if err != nil {
						return err
					}
					if err := txDB.Exec(`DELETE FROM demo_resource WHERE resource_id = ? AND owner_op = ?`, name, req.OperationID).Error; err != nil {
						return err
					}
					if compCounter != nil {
						compCounter.Add(1)
					}
					recordComp(name)
					return nil
				},
			}); err != nil {
				t.Fatal(err)
			}
		}
		registerRemote("B", "svc_b", cmdEventB, replyEventB, false, &bCompCount)
		registerRemote("C", "svc_c", cmdEventC, replyEventC, false, &cCompCount)
		registerRemote("D", "svc_d", cmdEventD, replyEventD, true, nil)

		partRunner := newStepRunner(t, partReg, partMgr, []consumer.RouteBinding{
			{Subscription: event.SubscriptionDescriptor{ConsumerScope: "it.seq4.participants", EventType: cmdEventB, HandlerMode: event.HandlerModeTransactional, Capabilities: event.SubscriptionCapabilities{HasSagaArbitration: true, MaxDeliver: -1}}, AllowedEnv: testEnv, AllowedSourceAppIDs: []string{testAppID}, Handler: part.HandleCommand},
			{Subscription: event.SubscriptionDescriptor{ConsumerScope: "it.seq4.participants", EventType: cmdEventC, HandlerMode: event.HandlerModeTransactional, Capabilities: event.SubscriptionCapabilities{HasSagaArbitration: true, MaxDeliver: -1}}, AllowedEnv: testEnv, AllowedSourceAppIDs: []string{testAppID}, Handler: part.HandleCommand},
			{Subscription: event.SubscriptionDescriptor{ConsumerScope: "it.seq4.participants", EventType: cmdEventD, HandlerMode: event.HandlerModeTransactional, Capabilities: event.SubscriptionCapabilities{HasSagaArbitration: true, MaxDeliver: -1}}, AllowedEnv: testEnv, AllowedSourceAppIDs: []string{testAppID}, Handler: part.HandleCommand},
		})
		makeOrchRunner := func(o *saga.Orchestrator) *consumer.Runner {
			return newStepRunner(t, initReg, initMgr, []consumer.RouteBinding{
				{Subscription: event.SubscriptionDescriptor{ConsumerScope: "it.seq4.orch", EventType: replyEventB, HandlerMode: event.HandlerModeTransactional, Capabilities: event.SubscriptionCapabilities{HasSagaOrchestrator: true, MaxDeliver: -1}}, AllowedEnv: testEnv, AllowedSourceAppIDs: []string{testAppID}, Handler: o.HandleReply},
				{Subscription: event.SubscriptionDescriptor{ConsumerScope: "it.seq4.orch", EventType: replyEventC, HandlerMode: event.HandlerModeTransactional, Capabilities: event.SubscriptionCapabilities{HasSagaOrchestrator: true, MaxDeliver: -1}}, AllowedEnv: testEnv, AllowedSourceAppIDs: []string{testAppID}, Handler: o.HandleReply},
				{Subscription: event.SubscriptionDescriptor{ConsumerScope: "it.seq4.orch", EventType: replyEventD, HandlerMode: event.HandlerModeTransactional, Capabilities: event.SubscriptionCapabilities{HasSagaOrchestrator: true, MaxDeliver: -1}}, AllowedEnv: testEnv, AllowedSourceAppIDs: []string{testAppID}, Handler: o.HandleReply},
			})
		}
		orchRunner := makeOrchRunner(orch1)

		inst, err := orch1.Start(ctx, saga.StartRequest{
			WorkflowName:    wf.Name,
			WorkflowVersion: wf.Version,
			IdempotencyKey:  "seq4-op-1",
			Scope:           event.TenantScope("t1"),
			Input:           []byte(`{"x":1}`),
		})
		if err != nil {
			t.Fatal(err)
		}
		// 显式验证 Saga 中间可见性边界：远端尚未完成前，A 的本地提交已在主库可见。
		if countResourceRows(t, initDB, "A") != 1 {
			t.Fatalf("expected intermediate local commit of A to be visible before global completion")
		}

		var seq uint64
		pump := func(or *consumer.Runner, steps int) {
			for i := 0; i < steps; i++ {
				for _, m := range drainOutbox(t, ctx, initSQL) {
					seq++
					if _, err := deliverToRunner(t, ctx, partRunner, m, seq); err != nil {
						t.Fatalf("deliver cmd %s: %v", m.eventType, err)
					}
				}
				for _, m := range drainOutbox(t, ctx, partSQL) {
					seq++
					if _, err := deliverToRunner(t, ctx, or, m, seq); err != nil {
						t.Fatalf("deliver reply %s: %v", m.eventType, err)
					}
				}
			}
		}

		// 正向推进 B -> C -> D(拒绝) -> C 补偿完成。
		pump(orchRunner, 4)
		mid, err := orch1.Get(ctx, inst.ID)
		if err != nil {
			t.Fatal(err)
		}
		cStep, _ := mid.StepByName("C")
		if mid.Status != saga.StatusCompensating || cStep.Status != saga.StepCompensated || cCompCount.Load() != 1 {
			t.Fatalf("expected C compensated mid-flight before simulated restart: status=%s c=%s cComp=%d", mid.Status, cStep.Status, cCompCount.Load())
		}

		// 模拟编排器进程崩溃并用全新 Orchestrator 实例重启接管。
		orch2, err := saga.NewOrchestrator(initMgr, initOutbox, saga.DefaultOrchestratorConfig(testAppID))
		if err != nil {
			t.Fatal(err)
		}
		if err := orch2.RegisterWorkflow(buildWorkflow()); err != nil {
			t.Fatal(err)
		}
		orchRunner2 := makeOrchRunner(orch2)
		pump(orchRunner2, 3)
		if _, err := orch2.ProcessDueOnce(ctx); err != nil {
			t.Fatal(err)
		}

		finalInst, err := orch2.Get(ctx, inst.ID)
		if err != nil {
			t.Fatal(err)
		}
		if finalInst.Status != saga.StatusCompensated {
			t.Fatalf("expected COMPENSATED after restart takeover, got %s", finalInst.Status)
		}
		if cCompCount.Load() != 1 || bCompCount.Load() != 1 || aCompCount.Load() != 1 {
			t.Fatalf("expected each step compensated exactly once: C=%d B=%d A=%d", cCompCount.Load(), bCompCount.Load(), aCompCount.Load())
		}
		if fmt.Sprint(compOrder) != "[C B A]" {
			t.Fatalf("expected reverse dependency compensation order [C B A], got %v", compOrder)
		}
		if countResourceRows(t, initDB, "A") != 0 || countResourceRows(t, partDB, "B") != 0 || countResourceRows(t, partDB, "C") != 0 {
			t.Fatalf("expected all resources compensated across both DBs")
		}
	})

	t.Run("parallel_branch_failure_inflight_and_cancel_before_forward_and_leaf_parallel_comp", func(t *testing.T) {
		initDB, initSQL, initMgr := openIsolatedSchema(t, pgPrimary, "par_init")
		partDB, partSQL, partMgr := openIsolatedSchema(t, pgSecondary, "par_part")
		descs := sagaTestDescriptors()
		initOutbox, initReg := newTestOutbox(t, initMgr, testAppID, descs...)
		partOutbox, partReg := newTestOutbox(t, partMgr, testAppID, descs...)

		var cExecCount, cCompCount, dExecCount, bCompCount atomic.Int32
		var bFail, dFail atomic.Bool

		wf := saga.Workflow{
			Name:    "it.parallel",
			Version: 1,
			Steps: []saga.StepSpec{
				{
					Name: "A",
					Kind: saga.StepKindLocal,
					LocalExecute: func(txCtx context.Context, req saga.LocalStepRequest) (saga.StepOutput, error) {
						txDB, err := initMgr.TxDB(txCtx)
						if err != nil {
							return saga.StepOutput{}, err
						}
						if err := txDB.Exec(`INSERT INTO demo_resource VALUES (?, ?, 1, 'ACTIVE')`, "A:"+req.OperationID, req.OperationID).Error; err != nil {
							return saga.StepOutput{}, err
						}
						return saga.StepOutput{Ownership: saga.OwnershipCreated, ResourceVersion: 1, Payload: []byte(`{"a":1}`)}, nil
					},
					LocalCompensate: func(txCtx context.Context, req saga.LocalCompensateRequest) error {
						txDB, err := initMgr.TxDB(txCtx)
						if err != nil {
							return err
						}
						return txDB.Exec(`DELETE FROM demo_resource WHERE resource_id = ? AND owner_op = ?`, "A:"+req.OperationID, req.OperationID).Error
					},
				},
				{Name: "B", DependsOn: []string{"A"}, Participant: "svc_b", ExpectedSourceAppID: testAppID, CommandEventType: cmdEventB, ReplyEventType: replyEventB},
				{Name: "C", DependsOn: []string{"A"}, Participant: "svc_c", ExpectedSourceAppID: testAppID, CommandEventType: cmdEventC, ReplyEventType: replyEventC},
				{
					Name: "D", DependsOn: []string{"B", "C"}, Participant: "svc_d", ExpectedSourceAppID: testAppID, CommandEventType: cmdEventD, ReplyEventType: replyEventD,
					BuildInput: func(bctx saga.InputBuildContext) ([]byte, error) {
						if _, ok := bctx.CompletedSteps["B"]; !ok {
							return nil, errors.New("B missing before D")
						}
						if _, ok := bctx.CompletedSteps["C"]; !ok {
							return nil, errors.New("C missing before D")
						}
						return []byte(`{"joined":true}`), nil
					},
				},
			},
		}

		orch, err := saga.NewOrchestrator(initMgr, initOutbox, saga.DefaultOrchestratorConfig(testAppID))
		if err != nil {
			t.Fatal(err)
		}
		if err := orch.RegisterWorkflow(wf); err != nil {
			t.Fatal(err)
		}
		part, err := saga.NewParticipant(partMgr, partOutbox, "it.par.participants")
		if err != nil {
			t.Fatal(err)
		}
		for _, spec := range []struct {
			name, pid, cmdEv, repEv string
			failFlag                *atomic.Bool
			execCnt, compCnt        *atomic.Int32
		}{
			{"B", "svc_b", cmdEventB, replyEventB, &bFail, nil, &bCompCount},
			{"C", "svc_c", cmdEventC, replyEventC, nil, &cExecCount, &cCompCount},
			{"D", "svc_d", cmdEventD, replyEventD, &dFail, &dExecCount, nil},
		} {
			s := spec
			if err := part.RegisterStep(saga.ParticipantStep{
				WorkflowName: wf.Name, WorkflowVersion: wf.Version, StepName: s.name, Participant: s.pid,
				CommandEventType: s.cmdEv, ReplyEventType: s.repEv,
				Execute: func(txCtx context.Context, req saga.ExecuteRequest) (saga.StepOutput, error) {
					if s.execCnt != nil {
						s.execCnt.Add(1)
					}
					if s.failFlag != nil && s.failFlag.Load() {
						return saga.StepOutput{}, saga.Reject(s.name+"_DENIED", "branch rejected")
					}
					txDB, err := partMgr.TxDB(txCtx)
					if err != nil {
						return saga.StepOutput{}, err
					}
					if err := txDB.Exec(`INSERT INTO demo_resource VALUES (?, ?, 1, 'ACTIVE')`, s.name+":"+req.OperationID, req.OperationID).Error; err != nil {
						return saga.StepOutput{}, err
					}
					return saga.StepOutput{Ownership: saga.OwnershipCreated, ResourceVersion: 1, Payload: []byte(`{"branch":"` + s.name + `"}`)}, nil
				},
				Compensate: func(txCtx context.Context, req saga.CompensateRequest) error {
					txDB, err := partMgr.TxDB(txCtx)
					if err != nil {
						return err
					}
					if err := txDB.Exec(`DELETE FROM demo_resource WHERE resource_id = ? AND owner_op = ?`, s.name+":"+req.OperationID, req.OperationID).Error; err != nil {
						return err
					}
					if s.compCnt != nil {
						s.compCnt.Add(1)
					}
					return nil
				},
			}); err != nil {
				t.Fatal(err)
			}
		}

		partRunner := newStepRunner(t, partReg, partMgr, []consumer.RouteBinding{
			{Subscription: event.SubscriptionDescriptor{ConsumerScope: "it.par.participants", EventType: cmdEventB, HandlerMode: event.HandlerModeTransactional, Capabilities: event.SubscriptionCapabilities{HasSagaArbitration: true, MaxDeliver: -1}}, AllowedEnv: testEnv, AllowedSourceAppIDs: []string{testAppID}, Handler: part.HandleCommand},
			{Subscription: event.SubscriptionDescriptor{ConsumerScope: "it.par.participants", EventType: cmdEventC, HandlerMode: event.HandlerModeTransactional, Capabilities: event.SubscriptionCapabilities{HasSagaArbitration: true, MaxDeliver: -1}}, AllowedEnv: testEnv, AllowedSourceAppIDs: []string{testAppID}, Handler: part.HandleCommand},
			{Subscription: event.SubscriptionDescriptor{ConsumerScope: "it.par.participants", EventType: cmdEventD, HandlerMode: event.HandlerModeTransactional, Capabilities: event.SubscriptionCapabilities{HasSagaArbitration: true, MaxDeliver: -1}}, AllowedEnv: testEnv, AllowedSourceAppIDs: []string{testAppID}, Handler: part.HandleCommand},
		})
		orchRunner := newStepRunner(t, initReg, initMgr, []consumer.RouteBinding{
			{Subscription: event.SubscriptionDescriptor{ConsumerScope: "it.par.orch", EventType: replyEventB, HandlerMode: event.HandlerModeTransactional, Capabilities: event.SubscriptionCapabilities{HasSagaOrchestrator: true, MaxDeliver: -1}}, AllowedEnv: testEnv, AllowedSourceAppIDs: []string{testAppID}, Handler: orch.HandleReply},
			{Subscription: event.SubscriptionDescriptor{ConsumerScope: "it.par.orch", EventType: replyEventC, HandlerMode: event.HandlerModeTransactional, Capabilities: event.SubscriptionCapabilities{HasSagaOrchestrator: true, MaxDeliver: -1}}, AllowedEnv: testEnv, AllowedSourceAppIDs: []string{testAppID}, Handler: orch.HandleReply},
			{Subscription: event.SubscriptionDescriptor{ConsumerScope: "it.par.orch", EventType: replyEventD, HandlerMode: event.HandlerModeTransactional, Capabilities: event.SubscriptionCapabilities{HasSagaOrchestrator: true, MaxDeliver: -1}}, AllowedEnv: testEnv, AllowedSourceAppIDs: []string{testAppID}, Handler: orch.HandleReply},
		})
		var seq uint64

		// 子场景 A：B 确定失败且 C 正向尚未送达（取消先到 + 迟到正向到达），D 不启动，C 写 CANCELLED tombstone，迟到正向绝不复活。
		bFail.Store(true)
		inst1, err := orch.Start(ctx, saga.StartRequest{
			WorkflowName: wf.Name, WorkflowVersion: wf.Version, IdempotencyKey: "par-cancel-first",
			Scope: event.TenantScope("t1"), Input: []byte(`{"case":1}`),
		})
		if err != nil {
			t.Fatal(err)
		}
		initialCmds := drainOutbox(t, ctx, initSQL)
		if len(initialCmds) != 2 {
			t.Fatalf("expected B and C dispatched in parallel, got %d commands", len(initialCmds))
		}
		var bCmd, cDelayedForward queuedMessage
		for _, m := range initialCmds {
			if m.eventType == cmdEventB {
				bCmd = m
			} else if m.eventType == cmdEventC {
				cDelayedForward = m
			}
		}
		// 先仅投递 B 的 FORWARD -> B 拒绝 -> 编排器将 D 置 SKIPPED 并向在途的 C 发送 COMPENSATE！
		seq++
		if _, err := deliverToRunner(t, ctx, partRunner, bCmd, seq); err != nil {
			t.Fatal(err)
		}
		for _, r := range drainOutbox(t, ctx, partSQL) {
			seq++
			if _, err := deliverToRunner(t, ctx, orchRunner, r, seq); err != nil {
				t.Fatal(err)
			}
		}
		mid1, err := orch.Get(ctx, inst1.ID)
		if err != nil {
			t.Fatal(err)
		}
		dStep1, _ := mid1.StepByName("D")
		cStep1, _ := mid1.StepByName("C")
		if mid1.Status != saga.StatusCompensating || dStep1.Status != saga.StepSkipped || cStep1.Status != saga.StepCompensating {
			t.Fatalf("expected D=SKIPPED C=COMPENSATING, got saga=%s D=%s C=%s", mid1.Status, dStep1.Status, cStep1.Status)
		}
		// 将 C 的 COMPENSATE 先于延迟的 C FORWARD 投递到参与方 C（取消先到）！
		cCompCmds := drainOutbox(t, ctx, initSQL)
		if len(cCompCmds) != 1 || cCompCmds[0].eventType != cmdEventC {
			t.Fatalf("expected 1 COMPENSATE command for C, got %+v", cCompCmds)
		}
		seq++
		if _, err := deliverToRunner(t, ctx, partRunner, cCompCmds[0], seq); err != nil {
			t.Fatal(err)
		}
		// 现在再投递迟到的 C FORWARD：必须被 CANCELLED tombstone 拒绝，不得执行业务！
		seq++
		if _, err := deliverToRunner(t, ctx, partRunner, cDelayedForward, seq); err != nil {
			t.Fatal(err)
		}
		if cExecCount.Load() != 0 || countResourceRows(t, partDB, "C:"+inst1.OperationID) != 0 {
			t.Fatalf("late forward resurrected cancelled step C! exec=%d", cExecCount.Load())
		}
		cRec, err := part.GetStepRecord(ctx, inst1.OperationID, "C")
		if err != nil || cRec.Status != saga.ParticipantCancelled {
			t.Fatalf("expected CANCELLED tombstone on C, got %+v err=%v", cRec, err)
		}
		for _, r := range drainOutbox(t, ctx, partSQL) {
			seq++
			if _, err := deliverToRunner(t, ctx, orchRunner, r, seq); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := orch.ProcessDueOnce(ctx); err != nil {
			t.Fatal(err)
		}
		done1, err := orch.Get(ctx, inst1.ID)
		if err != nil {
			t.Fatal(err)
		}
		if done1.Status != saga.StatusCompensated || dExecCount.Load() != 0 || countResourceRows(t, initDB, "A:"+inst1.OperationID) != 0 {
			t.Fatalf("parallel cancel-first did not settle cleanly: status=%s dExec=%d", done1.Status, dExecCount.Load())
		}

		// 子场景 B：B 失败时 C 已提交但 C 的正向回传丢失 -> 编排器发出 COMPENSATE，C 按已提交结果撤销，绝不漏补偿！
		inst2, err := orch.Start(ctx, saga.StartRequest{
			WorkflowName: wf.Name, WorkflowVersion: wf.Version, IdempotencyKey: "par-c-reply-lost",
			Scope: event.TenantScope("t1"), Input: []byte(`{"case":2}`),
		})
		if err != nil {
			t.Fatal(err)
		}
		cmds2 := drainOutbox(t, ctx, initSQL)
		for _, m := range cmds2 {
			seq++
			if _, err := deliverToRunner(t, ctx, partRunner, m, seq); err != nil {
				t.Fatal(err)
			}
		}
		// 丢弃 C 的正向回传，只把 B 的 REJECTED 回传交给编排器！
		for _, r := range drainOutbox(t, ctx, partSQL) {
			if r.eventType == replyEventC {
				continue // 模拟 C 正向结果丢失！
			}
			seq++
			if _, err := deliverToRunner(t, ctx, orchRunner, r, seq); err != nil {
				t.Fatal(err)
			}
		}
		if countResourceRows(t, partDB, "C:"+inst2.OperationID) != 1 {
			t.Fatalf("expected C committed locally before compensation")
		}
		// 投递编排器发出的 C COMPENSATE 并回传 -> 再跑 A 本地补偿。
		for _, m := range drainOutbox(t, ctx, initSQL) {
			seq++
			if _, err := deliverToRunner(t, ctx, partRunner, m, seq); err != nil {
				t.Fatal(err)
			}
		}
		for _, r := range drainOutbox(t, ctx, partSQL) {
			seq++
			if _, err := deliverToRunner(t, ctx, orchRunner, r, seq); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := orch.ProcessDueOnce(ctx); err != nil {
			t.Fatal(err)
		}
		done2, err := orch.Get(ctx, inst2.ID)
		if err != nil {
			t.Fatal(err)
		}
		if done2.Status != saga.StatusCompensated || countResourceRows(t, partDB, "C:"+inst2.OperationID) != 0 || cCompCount.Load() != 1 {
			t.Fatalf("expected C compensated despite lost forward reply: status=%s cRows=%d cComp=%d",
				done2.Status, countResourceRows(t, partDB, "C:"+inst2.OperationID), cCompCount.Load())
		}

		// 子场景 C：A -> (B || C) -> D 中 D 失败 -> 独立分支 B 与 C 在同一事务内并行派发 COMPENSATE，随后补偿 A。
		bFail.Store(false)
		dFail.Store(true)
		inst3, err := orch.Start(ctx, saga.StartRequest{
			WorkflowName: wf.Name, WorkflowVersion: wf.Version, IdempotencyKey: "par-d-fail",
			Scope: event.TenantScope("t1"), Input: []byte(`{"case":3}`),
		})
		if err != nil {
			t.Fatal(err)
		}
		// B 与 C 成功 -> D 派发并拒绝。
		for i := 0; i < 2; i++ {
			for _, m := range drainOutbox(t, ctx, initSQL) {
				seq++
				if _, err := deliverToRunner(t, ctx, partRunner, m, seq); err != nil {
					t.Fatal(err)
				}
			}
			for _, r := range drainOutbox(t, ctx, partSQL) {
				seq++
				if _, err := deliverToRunner(t, ctx, orchRunner, r, seq); err != nil {
					t.Fatal(err)
				}
			}
		}
		parallelCompCmds := drainOutbox(t, ctx, initSQL)
		if len(parallelCompCmds) != 2 {
			t.Fatalf("expected B and C compensated in parallel after D rejected, got %d cmds", len(parallelCompCmds))
		}
		for _, m := range parallelCompCmds {
			seq++
			if _, err := deliverToRunner(t, ctx, partRunner, m, seq); err != nil {
				t.Fatal(err)
			}
		}
		for _, r := range drainOutbox(t, ctx, partSQL) {
			seq++
			if _, err := deliverToRunner(t, ctx, orchRunner, r, seq); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := orch.ProcessDueOnce(ctx); err != nil {
			t.Fatal(err)
		}
		done3, err := orch.Get(ctx, inst3.ID)
		if err != nil {
			t.Fatal(err)
		}
		if done3.Status != saga.StatusCompensated || bCompCount.Load() != 1 || countResourceRows(t, initDB, "A:"+inst3.OperationID) != 0 {
			t.Fatalf("parallel leaf failure did not compensate cleanly: status=%s bComp=%d", done3.Status, bCompCount.Load())
		}

		// 子场景 D：A -> (B || C) -> D 全部成功路径。
		dFail.Store(false)
		inst4, err := orch.Start(ctx, saga.StartRequest{
			WorkflowName: wf.Name, WorkflowVersion: wf.Version, IdempotencyKey: "par-happy",
			Scope: event.TenantScope("t1"), Input: []byte(`{"case":4}`),
		})
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 2; i++ {
			for _, m := range drainOutbox(t, ctx, initSQL) {
				seq++
				if _, err := deliverToRunner(t, ctx, partRunner, m, seq); err != nil {
					t.Fatal(err)
				}
			}
			for _, r := range drainOutbox(t, ctx, partSQL) {
				seq++
				if _, err := deliverToRunner(t, ctx, orchRunner, r, seq); err != nil {
					t.Fatal(err)
				}
			}
		}
		done4, err := orch.Get(ctx, inst4.ID)
		if err != nil {
			t.Fatal(err)
		}
		if done4.Status != saga.StatusSucceeded || countResourceRows(t, partDB, "D:"+inst4.OperationID) != 1 {
			t.Fatalf("parallel happy path failed: status=%s", done4.Status)
		}
	})

	t.Run("lost_reply_timeout_probe_forged_reply_and_digest_conflict", func(t *testing.T) {
		_, initSQL, initMgr := openIsolatedSchema(t, pgPrimary, "lost_init")
		_, partSQL, partMgr := openIsolatedSchema(t, pgSecondary, "lost_part")
		descs := sagaTestDescriptors()
		initOutbox, initReg := newTestOutbox(t, initMgr, testAppID, descs...)
		partOutbox, partReg := newTestOutbox(t, partMgr, testAppID, descs...)

		now := time.Now().UTC()
		var clockMu sync.Mutex
		clock := func() time.Time {
			clockMu.Lock()
			defer clockMu.Unlock()
			return now
		}
		advance := func(d time.Duration) {
			clockMu.Lock()
			now = now.Add(d)
			clockMu.Unlock()
		}

		orchCfg := saga.DefaultOrchestratorConfig(testAppID)
		orchCfg.DefaultStepTimeout = 2 * time.Second
		orchCfg.RetryBackoff = 1 * time.Second
		orch, err := saga.NewOrchestrator(initMgr, initOutbox, orchCfg, saga.WithOrchestratorClock(clock))
		if err != nil {
			t.Fatal(err)
		}
		wf := saga.Workflow{
			Name:    "it.lost_reply",
			Version: 1,
			Steps: []saga.StepSpec{
				{
					Name:                "B",
					Participant:         "svc_b",
					ExpectedSourceAppID: testAppID,
					CommandEventType:    cmdEventB,
					ReplyEventType:      replyEventB,
					ProbeOnlyOnTimeout:  true,
				},
			},
		}
		if err := orch.RegisterWorkflow(wf); err != nil {
			t.Fatal(err)
		}

		var bExecCount atomic.Int32
		part, err := saga.NewParticipant(partMgr, partOutbox, "it.lost.part", saga.WithParticipantClock(clock))
		if err != nil {
			t.Fatal(err)
		}
		if err := part.RegisterStep(saga.ParticipantStep{
			WorkflowName: wf.Name, WorkflowVersion: wf.Version, StepName: "B", Participant: "svc_b",
			CommandEventType: cmdEventB, ReplyEventType: replyEventB,
			Execute: func(txCtx context.Context, req saga.ExecuteRequest) (saga.StepOutput, error) {
				bExecCount.Add(1)
				return saga.StepOutput{Ownership: saga.OwnershipCreated, ResourceVersion: 1, Payload: []byte(`{"done":1}`)}, nil
			},
			Compensate: func(context.Context, saga.CompensateRequest) error { return nil },
		}); err != nil {
			t.Fatal(err)
		}

		partRunner := newStepRunner(t, partReg, partMgr, []consumer.RouteBinding{
			{Subscription: event.SubscriptionDescriptor{ConsumerScope: "it.lost.part", EventType: cmdEventB, HandlerMode: event.HandlerModeTransactional, Capabilities: event.SubscriptionCapabilities{HasSagaArbitration: true, MaxDeliver: -1}}, AllowedEnv: testEnv, AllowedSourceAppIDs: []string{testAppID}, Handler: part.HandleCommand},
		})
		orchRunner := newStepRunner(t, initReg, initMgr, []consumer.RouteBinding{
			{Subscription: event.SubscriptionDescriptor{ConsumerScope: "it.lost.orch", EventType: replyEventB, HandlerMode: event.HandlerModeTransactional, Capabilities: event.SubscriptionCapabilities{HasSagaOrchestrator: true, MaxDeliver: -1}}, AllowedEnv: testEnv, AllowedSourceAppIDs: []string{testAppID}, Handler: orch.HandleReply},
		})

		inst, err := orch.Start(ctx, saga.StartRequest{
			WorkflowName: wf.Name, WorkflowVersion: wf.Version, IdempotencyKey: "lost-1",
			Scope: event.TenantScope("t1"), Input: []byte(`{"item":"x"}`),
		})
		if err != nil {
			t.Fatal(err)
		}
		// 1. 投递正向命令到参与方 B 并丢弃首条结果消息。
		cmds := drainOutbox(t, ctx, initSQL)
		if _, err := deliverToRunner(t, ctx, partRunner, cmds[0], 1); err != nil {
			t.Fatal(err)
		}
		lostReplies := drainOutbox(t, ctx, partSQL)
		if len(lostReplies) != 1 || bExecCount.Load() != 1 {
			t.Fatalf("expected 1 committed reply to drop, got len=%d exec=%d", len(lostReplies), bExecCount.Load())
		}

		// 2. 验证伪造摘要/来源回传必须被编排器拒绝（不推进状态）。
		forgedPayload, _ := saga.MarshalReply(saga.ReplyMessage{
			ProtocolVersion:   saga.ProtocolVersionV1,
			SagaID:            inst.ID,
			OperationID:       inst.OperationID,
			WorkflowName:      wf.Name,
			WorkflowVersion:   wf.Version,
			StepName:          "B",
			StepID:            "B",
			Participant:       "svc_b",
			OrchestratorAppID: testAppID,
			TenantID:          "t1",
			Phase:             saga.PhaseForward,
			Outcome:           saga.OutcomeSucceeded,
			RequestDigest:     "forged-digest",
			ReplyAttempt:      1,
		})
		if err := initMgr.InTx(ctx, func(txCtx context.Context) error {
			return orch.HandleReply(txCtx, &event.Envelope{
				EventType:   replyEventB,
				SourceAppID: testAppID,
				TenantID:    "t1",
				Payload:     forgedPayload,
			})
		}); !errors.Is(err, saga.ErrUntrustedReply) {
			t.Fatalf("expected ErrUntrustedReply for forged digest, got %v", err)
		}

		// 3. 验证同 (operation_id, step_id) 携带不同摘要的命令必须被参与方拒绝。
		tamperedCmd, err := saga.MarshalCommand(saga.CommandMessage{
			ProtocolVersion:   saga.ProtocolVersionV1,
			SagaID:            inst.ID,
			OperationID:       inst.OperationID,
			WorkflowName:      wf.Name,
			WorkflowVersion:   wf.Version,
			StepName:          "B",
			StepID:            "B",
			Participant:       "svc_b",
			OrchestratorAppID: testAppID,
			TenantID:          "t1",
			Phase:             saga.PhaseForward,
			Attempt:           2,
			RequestDigest:     saga.ComputeStepDigest(wf.Name, wf.Version, "B", event.TenantScope("t1"), []byte(`{"item":"tampered"}`)),
			Payload:           []byte(`{"item":"tampered"}`),
			ReplyEventType:    replyEventB,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := partMgr.InTx(ctx, func(txCtx context.Context) error {
			return part.HandleCommand(txCtx, &event.Envelope{
				EventID:     inst.ID,
				EventType:   cmdEventB,
				SourceAppID: testAppID,
				TenantID:    "t1",
				Payload:     tamperedCmd,
			})
		}); !errors.Is(err, saga.ErrRequestDigestMismatch) {
			t.Fatalf("expected ErrRequestDigestMismatch, got %v", err)
		}

		// 4. 推进时钟触发超时 -> 编排器转 UNKNOWN 并发送 PROBE -> 参与方不重复执行业务，重发已提交结果 -> 最终 SUCCEEDED。
		advance(3 * time.Second)
		if _, err := orch.ProcessDueOnce(ctx); err != nil {
			t.Fatal(err)
		}
		mid, err := orch.Get(ctx, inst.ID)
		if err != nil {
			t.Fatal(err)
		}
		bSt, _ := mid.StepByName("B")
		if bSt.Status != saga.StepUnknown || bSt.ProbeAttempts != 1 {
			t.Fatalf("expected B=UNKNOWN probe_attempts=1 after timeout, got %+v", bSt)
		}
		probeCmds := drainOutbox(t, ctx, initSQL)
		if _, err := deliverToRunner(t, ctx, partRunner, probeCmds[0], 2); err != nil {
			t.Fatal(err)
		}
		if bExecCount.Load() != 1 {
			t.Fatalf("probe must NOT re-execute participant business logic, exec=%d", bExecCount.Load())
		}
		for _, r := range drainOutbox(t, ctx, partSQL) {
			if _, err := deliverToRunner(t, ctx, orchRunner, r, 3); err != nil {
				t.Fatal(err)
			}
		}
		done, err := orch.Get(ctx, inst.ID)
		if err != nil {
			t.Fatal(err)
		}
		if done.Status != saga.StatusSucceeded {
			t.Fatalf("expected SUCCEEDED after lost reply recovery, got %s", done.Status)
		}
		// 5. 过期/重复结果在终态后到达不得使事务退回或前进。
		if _, err := deliverToRunner(t, ctx, orchRunner, lostReplies[0], 4); err != nil {
			t.Fatalf("stale reply after terminal state should be ignored idempotently: %v", err)
		}
		afterStale, _ := orch.Get(ctx, inst.ID)
		if afterStale.Status != saga.StatusSucceeded || afterStale.StateVersion != done.StateVersion {
			t.Fatalf("stale reply mutated terminal saga: before=%+v after=%+v", done, afterStale)
		}
	})

	t.Run("compensation_failure_manual_required_concurrent_protection_and_lease_fencing", func(t *testing.T) {
		initDB, initSQL, initMgr := openIsolatedSchema(t, pgPrimary, "comp_init")
		_, partSQL, partMgr := openIsolatedSchema(t, pgSecondary, "comp_part")
		descs := sagaTestDescriptors()
		initOutbox, initReg := newTestOutbox(t, initMgr, testAppID, descs...)
		partOutbox, partReg := newTestOutbox(t, partMgr, testAppID, descs...)

		now := time.Now().UTC()
		var clockMu sync.Mutex
		clock := func() time.Time {
			clockMu.Lock()
			defer clockMu.Unlock()
			return now
		}
		advance := func(d time.Duration) {
			clockMu.Lock()
			now = now.Add(d)
			clockMu.Unlock()
		}

		orchCfg := saga.DefaultOrchestratorConfig(testAppID)
		orchCfg.RetryBackoff = 1 * time.Second
		orchCfg.LeaseDuration = 2 * time.Second
		orchCfg.DefaultMaxCompensateAttempts = 3
		orchCfg.WaitPollInterval = 15 * time.Millisecond
		orch, err := saga.NewOrchestrator(initMgr, initOutbox, orchCfg, saga.WithOrchestratorClock(clock))
		if err != nil {
			t.Fatal(err)
		}

		var aCompAttempts atomic.Int32
		var transientFailuresLeft atomic.Int32
		var simulateConcurrentWrite atomic.Bool

		wf := saga.Workflow{
			Name:    "it.comp_guard",
			Version: 1,
			Steps: []saga.StepSpec{
				{
					Name: "A",
					Kind: saga.StepKindLocal,
					LocalExecute: func(txCtx context.Context, req saga.LocalStepRequest) (saga.StepOutput, error) {
						var resourceID string
						if err := json.Unmarshal(req.Payload, &resourceID); err != nil {
							return saga.StepOutput{}, err
						}
						txDB, err := initMgr.TxDB(txCtx)
						if err != nil {
							return saga.StepOutput{}, err
						}
						if err := txDB.Exec(`INSERT INTO demo_resource VALUES (?, ?, 1, 'V1_BY_OP1')`, resourceID, req.OperationID).Error; err != nil {
							return saga.StepOutput{}, err
						}
						return saga.StepOutput{Ownership: saga.OwnershipCreated, ResourceVersion: 1}, nil
					},
					LocalCompensate: func(txCtx context.Context, req saga.LocalCompensateRequest) error {
						aCompAttempts.Add(1)
						if transientFailuresLeft.Load() > 0 {
							transientFailuresLeft.Add(-1)
							return errors.New("temporary compensation contention")
						}
						var resourceID string
						if err := json.Unmarshal(req.OriginalPayload, &resourceID); err != nil {
							return err
						}
						txDB, err := initMgr.TxDB(txCtx)
						if err != nil {
							return err
						}
						// 按所有权与版本条件撤销，防止覆盖后续并发修改！
						res := txDB.Exec(`DELETE FROM demo_resource WHERE resource_id = ? AND owner_op = ? AND version = ?`,
							resourceID, req.OperationID, req.ResourceVersion)
						if res.Error != nil {
							return res.Error
						}
						if res.RowsAffected == 0 && simulateConcurrentWrite.Load() {
							return saga.FailCompensation("CONCURRENT_MODIFIED", "newer concurrent operation owns this resource")
						}
						return nil
					},
				},
				{Name: "B", DependsOn: []string{"A"}, Participant: "svc_b", ExpectedSourceAppID: testAppID, CommandEventType: cmdEventB, ReplyEventType: replyEventB},
			},
		}
		if err := orch.RegisterWorkflow(wf); err != nil {
			t.Fatal(err)
		}

		part, err := saga.NewParticipant(partMgr, partOutbox, "it.comp.part")
		if err != nil {
			t.Fatal(err)
		}
		if err := part.RegisterStep(saga.ParticipantStep{
			WorkflowName: wf.Name, WorkflowVersion: wf.Version, StepName: "B", Participant: "svc_b",
			CommandEventType: cmdEventB, ReplyEventType: replyEventB,
			Execute: func(context.Context, saga.ExecuteRequest) (saga.StepOutput, error) {
				return saga.StepOutput{}, saga.Reject("ALWAYS_FAIL", "force compensation")
			},
			Compensate: func(context.Context, saga.CompensateRequest) error { return nil },
		}); err != nil {
			t.Fatal(err)
		}

		partRunner := newStepRunner(t, partReg, partMgr, []consumer.RouteBinding{
			{Subscription: event.SubscriptionDescriptor{ConsumerScope: "it.comp.part", EventType: cmdEventB, HandlerMode: event.HandlerModeTransactional, Capabilities: event.SubscriptionCapabilities{HasSagaArbitration: true, MaxDeliver: -1}}, AllowedEnv: testEnv, AllowedSourceAppIDs: []string{testAppID}, Handler: part.HandleCommand},
		})
		orchRunner := newStepRunner(t, initReg, initMgr, []consumer.RouteBinding{
			{Subscription: event.SubscriptionDescriptor{ConsumerScope: "it.comp.orch", EventType: replyEventB, HandlerMode: event.HandlerModeTransactional, Capabilities: event.SubscriptionCapabilities{HasSagaOrchestrator: true, MaxDeliver: -1}}, AllowedEnv: testEnv, AllowedSourceAppIDs: []string{testAppID}, Handler: orch.HandleReply},
		})

		// 1. 补偿暂时失败 2 次期间保持 COMPENSATING（绝不返回已补偿），第 3 次成功并支持多实例租约接管与陈旧 token 拦截！
		transientFailuresLeft.Store(2)
		inst1, err := orch.Start(ctx, saga.StartRequest{
			WorkflowName: wf.Name, WorkflowVersion: wf.Version, IdempotencyKey: "comp-retry-1",
			Scope: event.TenantScope("t1"), Input: []byte(`"res-comp-1"`),
		})
		if err != nil {
			t.Fatal(err)
		}
		// 验证前台 Wait 超时只结束等待，不终止后台恢复！
		waitCtx, waitCancel := context.WithTimeout(ctx, 30*time.Millisecond)
		snap, waitErr := orch.Wait(waitCtx, inst1.ID)
		waitCancel()
		if !errors.Is(waitErr, context.DeadlineExceeded) || snap == nil || snap.Status != saga.StatusRunning {
			t.Fatalf("expected foreground Wait timeout with RUNNING snapshot, got snap=%+v err=%v", snap, waitErr)
		}

		for _, m := range drainOutbox(t, ctx, initSQL) {
			if _, err := deliverToRunner(t, ctx, partRunner, m, 1); err != nil {
				t.Fatal(err)
			}
		}
		for _, r := range drainOutbox(t, ctx, partSQL) {
			if _, err := deliverToRunner(t, ctx, orchRunner, r, 2); err != nil {
				t.Fatal(err)
			}
		}

		// 第一次补偿失败 -> 仍为 COMPENSATING。
		if _, err := orch.ProcessDueOnce(ctx); err != nil {
			t.Fatal(err)
		}
		s1, _ := orch.Get(ctx, inst1.ID)
		if s1.Status != saga.StatusCompensating {
			t.Fatalf("compensation failure must keep COMPENSATING, got %s", s1.Status)
		}

		// 模拟多实例接管与陈旧执行者 Fencing：实例 1 抢占租约后挂起，租约过期后实例 2 接管推进，陈旧实例 1 写入被 ErrLeaseLost 拦截！
		advance(2 * time.Second)
		staleClaims, err := orch.ClaimDue(ctx, 1)
		if err != nil || len(staleClaims) != 1 {
			t.Fatalf("instance 1 claim failed: %+v err=%v", staleClaims, err)
		}
		advance(3 * time.Second) // 超过 LeaseDuration(2s)，实例 1 租约过期
		freshClaims, err := orch.ClaimDue(ctx, 1)
		if err != nil || len(freshClaims) != 1 || freshClaims[0].ClaimToken <= staleClaims[0].ClaimToken {
			t.Fatalf("instance 2 takeover claim failed: fresh=%+v stale=%+v err=%v", freshClaims, staleClaims, err)
		}
		if err := orch.AdvanceClaimed(ctx, freshClaims[0]); err != nil {
			t.Fatalf("instance 2 advance failed: %v", err)
		}
		if err := orch.AdvanceClaimed(ctx, staleClaims[0]); !errors.Is(err, saga.ErrLeaseLost) {
			t.Fatalf("stale lease holder must be fenced with ErrLeaseLost, got %v", err)
		}

		// 第 3 次补偿成功 -> 最终 COMPENSATED（背景恢复完成后凭 operation_id 可查）。
		advance(2 * time.Second)
		if _, err := orch.ProcessDueOnce(ctx); err != nil {
			t.Fatal(err)
		}
		byOp, err := orch.GetByOperationID(ctx, inst1.OperationID)
		if err != nil || byOp.Status != saga.StatusCompensated || countResourceRows(t, initDB, "res-comp-1") != 0 {
			t.Fatalf("expected COMPENSATED after retry recovery: inst=%+v err=%v", byOp, err)
		}

		// 2. 并发写版本保护：另一笔并发操作已将资源升版为 V2，补偿不得误删/覆盖新数据，并显式转入 MANUAL_REQUIRED。
		simulateConcurrentWrite.Store(true)
		inst2, err := orch.Start(ctx, saga.StartRequest{
			WorkflowName: wf.Name, WorkflowVersion: wf.Version, IdempotencyKey: "comp-concurrent-2",
			Scope: event.TenantScope("t1"), Input: []byte(`"res-comp-2"`),
		})
		if err != nil {
			t.Fatal(err)
		}
		// 并发操作 2 修改同一资源至 version=2、owner_op=concurrent_op_2。
		concurrentWrite := initDB.Exec(`UPDATE demo_resource SET owner_op = 'concurrent_op_2', version = 2, state = 'V2_BY_OP2' WHERE resource_id = 'res-comp-2'`)
		if concurrentWrite.Error != nil || concurrentWrite.RowsAffected != 1 {
			t.Fatalf("concurrent write must modify the resource: rows=%d err=%v", concurrentWrite.RowsAffected, concurrentWrite.Error)
		}
		for _, m := range drainOutbox(t, ctx, initSQL) {
			if _, err := deliverToRunner(t, ctx, partRunner, m, 3); err != nil {
				t.Fatal(err)
			}
		}
		for _, r := range drainOutbox(t, ctx, partSQL) {
			if _, err := deliverToRunner(t, ctx, orchRunner, r, 4); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := orch.ProcessDueOnce(ctx); err != nil {
			t.Fatal(err)
		}
		done2, err := orch.Get(ctx, inst2.ID)
		if err != nil {
			t.Fatal(err)
		}
		if done2.Status != saga.StatusManualRequired {
			t.Fatalf("expected MANUAL_REQUIRED on concurrent ownership conflict, got %s", done2.Status)
		}
		// 核验并发操作 2 的数据完好无损！
		var ownerOp, state string
		var version int64
		if err := initDB.Raw(`SELECT owner_op, version, state FROM demo_resource WHERE resource_id = 'res-comp-2'`).Row().Scan(&ownerOp, &version, &state); err != nil {
			t.Fatalf("concurrent resource was unexpectedly deleted: %v", err)
		}
		if ownerOp != "concurrent_op_2" || version != 2 || state != "V2_BY_OP2" {
			t.Fatalf("concurrent write was clobbered: owner=%s ver=%d state=%s", ownerOp, version, state)
		}
		manualCnt, err := orch.CountManualRequired(ctx)
		if err != nil || manualCnt != 1 {
			t.Fatalf("expected CountManualRequired=1, got %d err=%v", manualCnt, err)
		}
	})
}
