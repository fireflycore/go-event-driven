//go:build integration

package quarantine_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fireflycore/go-event-driven/consumer"
	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/inbox"
	"github.com/fireflycore/go-event-driven/internal/testutil/eventtest"
	"github.com/fireflycore/go-event-driven/quarantine"
	"github.com/fireflycore/gormx/tx"
)

type testDelivery struct {
	subject    string
	data       []byte
	originRef  string
	deliveries uint64
	acked      bool
	naked      bool
	termed     bool
}

func (d *testDelivery) Subject() string                                   { return d.subject }
func (d *testDelivery) Data() []byte                                      { return d.data }
func (d *testDelivery) OriginRef() string                                 { return d.originRef }
func (d *testDelivery) DeliveryCount() uint64                             { return d.deliveries }
func (d *testDelivery) Ack(context.Context) error                         { d.acked = true; return nil }
func (d *testDelivery) NakWithDelay(context.Context, time.Duration) error { d.naked = true; return nil }
func (d *testDelivery) Term(context.Context) error                        { d.termed = true; return nil }
func (d *testDelivery) InProgress(context.Context) error                  { return nil }

type noopSource struct{}

func (noopSource) Fetch(context.Context, int, time.Duration) ([]consumer.Delivery, error) {
	return nil, nil
}

func TestRemotePostgreSQLQuarantineBudgetRedriveAndCrashTakeover(t *testing.T) {
	cfg := eventtest.LoadPostgres(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	adminDB := eventtest.OpenPostgres(t, cfg, "")
	schemaName := fmt.Sprintf("it_quarantine_%d", time.Now().UnixNano())
	if _, err := adminDB.ExecContext(ctx, fmt.Sprintf(`CREATE SCHEMA %s`, schemaName)); err != nil {
		t.Fatalf("create schema %s: %v", schemaName, err)
	}
	t.Cleanup(func() {
		cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cleanCancel()
		if _, err := adminDB.ExecContext(cleanCtx, fmt.Sprintf(`DROP SCHEMA IF EXISTS %s CASCADE`, schemaName)); err != nil {
			t.Errorf("drop schema %s: %v", schemaName, err)
		}
	})

	sqlDB := eventtest.OpenPostgres(t, cfg, schemaName)
	gormDB := eventtest.InitializeSchema(t, sqlDB)
	if _, err := sqlDB.ExecContext(ctx, `
		CREATE TABLE it_q_projections (
			aggregate_id TEXT   PRIMARY KEY,
			applied_cnt  INT    NOT NULL,
			version      BIGINT NOT NULL
		)
	`); err != nil {
		t.Fatalf("create projection table: %v", err)
	}

	tx, err := tx.NewManager(gormDB)
	if err != nil {
		t.Fatalf("new tx manager: %v", err)
	}

	var clockMu sync.Mutex
	curTime := time.Date(2026, 12, 8, 8, 0, 0, 0, time.UTC)
	nowFn := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return curTime
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		defer clockMu.Unlock()
		curTime = curTime.Add(d)
	}

	qStore, err := quarantine.NewStore(
		tx,
		quarantine.WithStoreClock(nowFn),
	)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	reg := event.NewRegistry()
	if err := reg.Register(event.EventDescriptor{
		EventType:    "it.user.disabled.v1",
		MajorVersion: 1,
		Domain:       "user",
		EventName:    "disabled",
		Semantics:    event.SemanticsSnapshot,
		ScopePolicy:  event.ScopePolicyTenantOnly,
	}); err != nil {
		t.Fatalf("register: %v", err)
	}
	builder, err := event.NewBuilder(event.ProducerIdentity{
		Env:          "it_m1",
		ServiceAppId: "firefly_it",
	}, reg)
	if err != nil {
		t.Fatalf("NewBuilder: %v", err)
	}

	var failMode atomic.Int32 // 0=ok, 1=fail, 2=reject
	var applyExecCount atomic.Int32

	runner, err := consumer.NewRunner(
		noopSource{},
		reg,
		tx,
		consumer.Config{
			BatchSize:      4,
			FetchMaxWait:   time.Second,
			RetryDelay:     time.Second,
			ProcessTimeout: 10 * time.Second,
			GracePeriod:    5 * time.Second,
		},
		[]consumer.RouteBinding{
			{
				Subscription: event.SubscriptionDescriptor{
					ConsumerScope: "authz.user_projection",
					EventType:     "it.user.disabled.v1",
					HandlerMode:   event.HandlerModeTransactional,
					Capabilities: event.SubscriptionCapabilities{
						MaxDeliver: -1,
					},
				},
				AllowedEnv: "it_m1",
				Handler: func(txCtx context.Context, env *event.Envelope) error {
					if failMode.Load() == 2 {
						return event.NewRejection("DECLINED", "declined", "")
					}
					if failMode.Load() == 1 {
						return errors.New(strings.Repeat("错", 700))
					}
					applyExecCount.Add(1)
					txDB, err := tx.TxDB(txCtx)
					if err != nil {
						return err
					}
					ver, err := event.ToSignedVersion(env.AggregateVersion)
					if err != nil {
						return err
					}
					return txDB.Exec(`
						INSERT INTO it_q_projections (aggregate_id, applied_cnt, version)
						VALUES (?, 1, ?)
						ON CONFLICT (aggregate_id) DO UPDATE
						SET applied_cnt = it_q_projections.applied_cnt + 1,
						    version = GREATEST(it_q_projections.version, EXCLUDED.version)`,
						env.AggregateId,
						ver,
					).Error
				},
			},
		},
		consumer.WithClock(nowFn),
		consumer.WithReceiptOptions(inbox.ReceiptOptions{
			Enabled:         true,
			Env:             "it_m1",
			ExecutorService: "authz",
		}),
		consumer.WithQuarantine(qStore, consumer.QuarantineConfig{
			DefaultScope:        "authz.consumer",
			MaxBusinessFailures: 2,
			BaseRetryDelay:      time.Second,
			MaxRetryDelay:       10 * time.Second,
			JitterFraction:      0,
		}),
	)
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}

	t.Run("outer rollback cannot acknowledge a delivery", func(t *testing.T) {
		prepared, err := builder.Build("it.user.disabled.v1", []byte(`{"u":"outer-rollback"}`), event.BuildInput{
			Scope: event.TenantScope("t1"),
			Aggregate: event.AggregateRef{
				Type:    "user",
				Id:      "outer-rollback",
				Version: 1,
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		delivery := &testDelivery{
			subject:   prepared.Subject,
			data:      prepared.EnvelopeBytes,
			originRef: "it_m1:FF_IT_M1_EVENTS:1:899",
		}
		rollback := errors.New("outer rollback")
		err = tx.InTx(ctx, func(txCtx context.Context) error {
			db, err := tx.TxDB(txCtx)
			if err != nil {
				return err
			}
			if err := db.Exec(`INSERT INTO it_q_projections (aggregate_id, applied_cnt, version) VALUES ('outer-rollback', 1, 1)`).Error; err != nil {
				return err
			}
			if err := runner.ProcessDelivery(txCtx, delivery); !errors.Is(err, inbox.ErrActiveTransaction) {
				return fmt.Errorf("nested delivery was not rejected: %v", err)
			}
			return rollback
		})
		if !errors.Is(err, rollback) || delivery.acked || delivery.naked || delivery.termed {
			t.Fatalf("outer rollback touched transport: err=%v delivery=%+v", err, delivery)
		}
		var rows int
		if err := sqlDB.QueryRowContext(ctx, `SELECT count(*) FROM it_q_projections WHERE aggregate_id = 'outer-rollback'`).Scan(&rows); err != nil || rows != 0 {
			t.Fatalf("outer business write did not roll back: rows=%d err=%v", rows, err)
		}
		if err := sqlDB.QueryRowContext(ctx, `SELECT count(*) FROM sys_inbox WHERE event_id = $1`, prepared.EventId).Scan(&rows); err != nil || rows != 0 {
			t.Fatalf("rejected delivery wrote inbox: rows=%d err=%v", rows, err)
		}
	})

	// 1. 业务失败 1 次写 RETRY_PENDING，随后重试成功在同事务内把 RETRY_PENDING 核销为 RESOLVED。
	t.Run("business retry success resolves RETRY_PENDING in same tx", func(t *testing.T) {
		prepared, err := builder.Build("it.user.disabled.v1", []byte(`{"u":"retry-ok"}`), event.BuildInput{
			Scope: event.TenantScope("t1"),
			Aggregate: event.AggregateRef{
				Type:    "user",
				Id:      "u-retry-ok",
				Version: 1,
			},
		})
		if err != nil {
			t.Fatalf("Build: %v", err)
		}

		failMode.Store(1)
		d1 := &testDelivery{
			subject:    prepared.Subject,
			data:       prepared.EnvelopeBytes,
			originRef:  "it_m1:FF_IT_M1_EVENTS:1:100",
			deliveries: 1,
		}
		_ = runner.ProcessDelivery(ctx, d1)
		if !d1.naked || d1.termed || d1.acked {
			t.Fatalf("1st failure must NAK: %+v", d1)
		}

		// 2048 字节会切开最后一个汉字，错误记录仍须能写入 PostgreSQL。
		pending, err := qStore.List(ctx, quarantine.ListFilter{
			ConsumerScope: "authz.user_projection",
			Status:        quarantine.StatusRetryPending,
		})
		if err != nil || len(pending) != 1 || pending[0].LastError != strings.Repeat("错", 682) {
			t.Fatalf("retry error text not persisted at UTF-8 boundary: rows=%d err=%v", len(pending), err)
		}

		// 核对 RETRY_PENDING 已持久化且不计入 open quarantine。
		openCnt, err := qStore.CountOpen(ctx)
		if err != nil || openCnt != 0 {
			t.Fatalf("RETRY_PENDING must not count as open quarantine: cnt=%d err=%v", openCnt, err)
		}

		// 修复故障后重投：业务/Inbox 同事务提交并将 RETRY_PENDING CAS 置 RESOLVED。
		failMode.Store(0)
		d2 := &testDelivery{
			subject:    prepared.Subject,
			data:       prepared.EnvelopeBytes,
			originRef:  "it_m1:FF_IT_M1_EVENTS:1:100",
			deliveries: 2,
		}
		if err := runner.ProcessDelivery(ctx, d2); err != nil {
			t.Fatalf("retry delivery failed: %v", err)
		}
		if !d2.acked || d2.naked || d2.termed {
			t.Fatalf("retry success must Ack: %+v", d2)
		}

		list, err := qStore.List(ctx, quarantine.ListFilter{
			ConsumerScope: "authz.user_projection",
			Status:        quarantine.StatusResolved,
		})
		if err != nil || len(list) != 1 || list[0].RecoveryKey != "event:"+prepared.EventId {
			t.Fatalf("expected RETRY_PENDING resolved in tx, got list=%+v err=%v", list, err)
		}
	})

	t.Run("rejection resolves retry after savepoint rollback", func(t *testing.T) {
		prepared, err := builder.Build("it.user.disabled.v1", []byte("decline"), event.BuildInput{
			Scope:     event.TenantScope("t1"),
			Aggregate: event.AggregateRef{Type: "user", Id: "decline", Version: 1},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer failMode.Store(0)
		failMode.Store(1)
		first := &testDelivery{subject: prepared.Subject, data: prepared.EnvelopeBytes, originRef: "it_m1:FF_IT_M1_EVENTS:1:101", deliveries: 1}
		if err := runner.ProcessDelivery(ctx, first); err == nil || !first.naked {
			t.Fatalf("first failure: %v %+v", err, first)
		}
		failMode.Store(2)
		retry := &testDelivery{subject: first.subject, data: first.data, originRef: first.originRef, deliveries: 2}
		if err := runner.ProcessDelivery(ctx, retry); err != nil || !retry.acked {
			t.Fatalf("retry: %v %+v", err, retry)
		}
		var resolved bool
		err = sqlDB.QueryRowContext(ctx, `
			SELECT i.status = 'REJECTED' AND q.status = 'RESOLVED'
				AND q.next_retry_at IS NULL AND q.resolved_at IS NOT NULL
				AND r.outcome = 'REJECTED' AND r.result_code = 'DECLINED'
			FROM sys_inbox i
			JOIN sys_event_quarantine q USING (consumer_scope, event_id)
			JOIN sys_event_receipt_outbox r USING (consumer_scope, event_id, result_revision)
			WHERE i.event_id = $1`, prepared.EventId).Scan(&resolved)
		if err != nil || !resolved {
			t.Fatalf("inconsistent rejection, retry or receipt: %v", err)
		}
	})

	// 2. 毒消息（无合法 event_id）按 origin:<origin_ref> 隔离 + 重投接管 + 同键异摘要拒绝覆盖 + 人工审计终结。
	t.Run("poison origin key takeover digest guard and audit resolve", func(t *testing.T) {
		rawPoison := []byte("{not-valid-envelope-json")
		origin := "it_m1:FF_IT_M1_EVENTS:1:200"
		d1 := &testDelivery{
			subject:    "evt.it_m1.firefly_it.user.disabled.v1.t1",
			data:       rawPoison,
			originRef:  origin,
			deliveries: 1,
		}
		_ = runner.ProcessDelivery(ctx, d1)
		if !d1.termed || d1.acked {
			t.Fatalf("poison message must Term after QUARANTINED commits: %+v", d1)
		}

		// 模拟 Term 丢失重投相同消息：幂等接管直接 Term。
		d2 := &testDelivery{
			subject:    d1.subject,
			data:       rawPoison,
			originRef:  origin,
			deliveries: 2,
		}
		_ = runner.ProcessDelivery(ctx, d2)
		if !d2.termed {
			t.Fatalf("redelivered already-quarantined poison must Term directly: %+v", d2)
		}

		// 同 origin_ref 携带不同载荷摘要必须拒绝覆盖且绝不 Term。
		dTampered := &testDelivery{
			subject:    d1.subject,
			data:       []byte("{different-payload"),
			originRef:  origin,
			deliveries: 3,
		}
		_ = runner.ProcessDelivery(ctx, dTampered)
		if dTampered.termed || dTampered.acked || !dTampered.naked {
			t.Fatalf("different payload digest for same origin key must NOT Term/ACK: %+v", dTampered)
		}

		records, err := qStore.List(ctx, quarantine.ListFilter{
			ConsumerScope: "authz.consumer",
			Status:        quarantine.StatusQuarantined,
		})
		if err != nil || len(records) != 1 || records[0].RecoveryKey != "origin:"+origin {
			t.Fatalf("unexpected poison record list: %+v err=%v", records, err)
		}

		// 人工审计处置 MARK_RESOLVED + 幂等键验证。
		cmd, err := qStore.MarkResolvedByAudit(ctx, quarantine.AuditResolveRequest{
			QuarantineId:          records[0].Id,
			CommandIdempotencyKey: "audit-close-poison-1",
			ExpectedClaimToken:    records[0].ClaimToken,
			ActorUserId:           "ops-reviewer",
			Reason:                "confirmed malformed test message",
		})
		if err != nil || cmd.Action != quarantine.CommandActionMarkResolved || cmd.ExecutionStatus != quarantine.CommandExecutionSucceeded {
			t.Fatalf("MarkResolvedByAudit failed: cmd=%+v err=%v", cmd, err)
		}
		// 相同幂等键与相同参数重试幂等返回原命令。
		cmdDup, err := qStore.MarkResolvedByAudit(ctx, quarantine.AuditResolveRequest{
			QuarantineId:          records[0].Id,
			CommandIdempotencyKey: "audit-close-poison-1",
			ExpectedClaimToken:    records[0].ClaimToken,
			ActorUserId:           "ops-reviewer",
			Reason:                "confirmed malformed test message",
		})
		if err != nil || cmdDup.Id != cmd.Id {
			t.Fatalf("idempotent audit command mismatch: cmd=%+v err=%v", cmdDup, err)
		}
	})

	// 3. 超业务预算转 QUARANTINED -> 受控重驱失败退回 QUARANTINED -> 二次审批重驱崩溃接管 + 原 event_id 去重有效！
	t.Run("exhausted budget quarantine, controlled redrive failure, and crash takeover with event_id dedup", func(t *testing.T) {
		prepared, err := builder.Build("it.user.disabled.v1", []byte(`{"u":"redrive-crash"}`), event.BuildInput{
			Scope: event.TenantScope("t1"),
			Aggregate: event.AggregateRef{
				Type:    "user",
				Id:      "u-redrive-crash",
				Version: 5,
			},
		})
		if err != nil {
			t.Fatalf("Build: %v", err)
		}

		// 连续 2 次业务失败耗尽预算 -> QUARANTINED + Term。
		failMode.Store(1)
		for attempt := uint64(1); attempt <= 2; attempt++ {
			d := &testDelivery{
				subject:    prepared.Subject,
				data:       prepared.EnvelopeBytes,
				originRef:  "it_m1:FF_IT_M1_EVENTS:1:300",
				deliveries: attempt,
			}
			_ = runner.ProcessDelivery(ctx, d)
			if attempt == 1 && (!d.naked || d.termed) {
				t.Fatalf("attempt 1 must NAK, got %+v", d)
			}
			if attempt == 2 && !d.termed {
				t.Fatalf("attempt 2 must quarantine and Term, got %+v", d)
			}
		}

		list, err := qStore.List(ctx, quarantine.ListFilter{
			ConsumerScope: "authz.user_projection",
			Status:        quarantine.StatusQuarantined,
		})
		if err != nil || len(list) != 1 {
			t.Fatalf("expected 1 QUARANTINED record, got %+v err=%v", list, err)
		}
		qRec := list[0]

		// 过期 token 提交重驱必须 CAS 拒绝。
		if _, err := qStore.RequestRedrive(ctx, quarantine.RedriveRequest{
			QuarantineId:          qRec.Id,
			CommandIdempotencyKey: "bad-token-cmd",
			ExpectedClaimToken:    99,
			ActorUserId:           "ops-admin",
			Reason:                "wrong token",
		}); !errors.Is(err, quarantine.ErrCommandCASConflict) {
			t.Fatalf("expected ErrCommandCASConflict, got %v", err)
		}

		// 第一次审批重驱（此时 failMode 仍为 1）：Worker 执行失败后应退回 QUARANTINED 且不循环自动重放。
		cmd1, err := qStore.RequestRedrive(ctx, quarantine.RedriveRequest{
			QuarantineId:          qRec.Id,
			CommandIdempotencyKey: "redrive-cmd-1",
			ExpectedClaimToken:    qRec.ClaimToken,
			ActorUserId:           "ops-admin",
			Reason:                "first redrive attempt",
		})
		if err != nil {
			t.Fatalf("RequestRedrive #1 failed: %v", err)
		}
		// 冲突复用同一 command_idempotency_key 必须拒绝。
		if _, err := qStore.RequestRedrive(ctx, quarantine.RedriveRequest{
			QuarantineId:          qRec.Id,
			CommandIdempotencyKey: "redrive-cmd-1",
			ExpectedClaimToken:    qRec.ClaimToken,
			ActorUserId:           "other-actor",
			Reason:                "tampered reason",
		}); !errors.Is(err, quarantine.ErrCommandConflict) {
			t.Fatalf("expected ErrCommandConflict, got %v", err)
		}

		worker, err := quarantine.NewWorker(
			qStore,
			runner.ReplayQuarantined,
			quarantine.WorkerConfig{
				BatchSize:     10,
				PollInterval:  time.Second,
				LeaseDuration: 10 * time.Second,
				ReplayTimeout: 5 * time.Second,
				GracePeriod:   5 * time.Second,
			},
			quarantine.WithWorkerClock(nowFn),
		)
		if err != nil {
			t.Fatalf("NewWorker: %v", err)
		}
		if n, err := worker.ProcessOnce(ctx); err != nil || n != 1 {
			t.Fatalf("worker ProcessOnce #1 expected 1, got n=%d err=%v", n, err)
		}
		// 失败后已退回 QUARANTINED，再次 ProcessOnce 必须为 0（不循环重放）。
		if n, err := worker.ProcessOnce(ctx); err != nil || n != 0 {
			t.Fatalf("worker must not auto-loop QUARANTINED record, got n=%d err=%v", n, err)
		}

		afterFail1, err := qStore.GetById(ctx, qRec.Id)
		if err != nil || afterFail1.Status != quarantine.StatusQuarantined || afterFail1.ClaimToken != 1 {
			t.Fatalf("expected QUARANTINED with claim_token=1, got %+v err=%v", afterFail1, err)
		}

		// 第二次审批重驱（先修复业务 failMode=0）：模拟 Worker A 抢占并成功执行 ReplayQuarantined（业务与 Inbox 已提交），
		// 但在 MarkRedriveSucceeded 前崩溃！租约过期后 Worker B 接管重跑：原 event_id 命中 Inbox SUCCEEDED 去重，业务仅执行 1 次！
		failMode.Store(0)
		applyExecCount.Store(0)
		cmd2, err := qStore.RequestRedrive(ctx, quarantine.RedriveRequest{
			QuarantineId:          qRec.Id,
			CommandIdempotencyKey: "redrive-cmd-2",
			ExpectedClaimToken:    afterFail1.ClaimToken,
			ActorUserId:           "ops-admin",
			Reason:                "bug fixed, retry",
		})
		if err != nil {
			t.Fatalf("RequestRedrive #2 failed: %v", err)
		}

		// Worker A 抢占（claim_token = 2）并成功重放业务 + Inbox SUCCEEDED，然后模拟崩溃（不调用 MarkRedriveSucceeded）。
		batchA, err := qStore.ClaimRetryingBatch(ctx, 5, 10*time.Second)
		if err != nil || len(batchA) != 1 || batchA[0].ClaimToken != 2 {
			t.Fatalf("worker A claim unexpected: batch=%+v err=%v", batchA, err)
		}
		if err := runner.ReplayQuarantined(ctx, batchA[0]); err != nil {
			t.Fatalf("worker A ReplayQuarantined failed: %v", err)
		}
		if applyExecCount.Load() != 1 {
			t.Fatalf("expected handler executed once by worker A, got %d", applyExecCount.Load())
		}

		// 推进时间超过 A 的 10s 租约，Worker B 通过 worker.ProcessOnce 接管（claim_token = 3）完成重放与 RESOLVED 终结。
		advance(15 * time.Second)
		if n, err := worker.ProcessOnce(ctx); err != nil || n != 1 {
			t.Fatalf("worker B crash takeover ProcessOnce failed: n=%d err=%v", n, err)
		}

		// 关键验证 1：原 event_id 去重有效，业务投影仅执行了 1 次（applied_cnt == 1）！
		if applyExecCount.Load() != 1 {
			t.Fatalf("original event_id dedup failed during crash takeover: handler executed %d times", applyExecCount.Load())
		}
		var appliedCnt int
		var projVer int64
		if err := sqlDB.QueryRowContext(ctx,
			`SELECT applied_cnt, version FROM it_q_projections WHERE aggregate_id = $1`, "u-redrive-crash",
		).Scan(&appliedCnt, &projVer); err != nil {
			t.Fatalf("query projection: %v", err)
		}
		if appliedCnt != 1 || projVer != 5 {
			t.Fatalf("expected projection applied_cnt=1 version=5, got cnt=%d ver=%d", appliedCnt, projVer)
		}

		// 关键验证 2：已终结为 RESOLVED，且停顿的 Worker A 醒来拿旧 claim_token=2 回写失败/成功均被 CAS 拒绝！
		if owned, err := qStore.MarkRedriveFailed(ctx, qRec.Id, batchA[0].ClaimToken, batchA[0].LastCommandId, "stale A"); err != nil || owned {
			t.Fatalf("stale A MarkRedriveFailed must lose CAS: owned=%v err=%v", owned, err)
		}
		finalRec, err := qStore.GetById(ctx, qRec.Id)
		if err != nil || finalRec.Status != quarantine.StatusResolved || finalRec.ClaimToken != 3 {
			t.Fatalf("expected final RESOLVED with claim_token=3, got %+v err=%v", finalRec, err)
		}

		cmds, err := qStore.ListCommands(ctx, qRec.Id)
		if err != nil || len(cmds) != 2 {
			t.Fatalf("expected 2 audit commands, got %+v err=%v", cmds, err)
		}
		cmdById := map[string]quarantine.CommandRecord{}
		for _, c := range cmds {
			cmdById[c.Id] = c
		}
		if cmdById[cmd1.Id].ExecutionStatus != quarantine.CommandExecutionFailed ||
			cmdById[cmd2.Id].ExecutionStatus != quarantine.CommandExecutionSucceeded {
			t.Fatalf("unexpected audit command statuses: cmd1=%+v cmd2=%+v", cmdById[cmd1.Id], cmdById[cmd2.Id])
		}
	})
	t.Run("unbound intake replay has an explicit audited target", func(t *testing.T) {
		if err := reg.Register(event.EventDescriptor{
			EventType:    "it.user.placeholder.v1",
			MajorVersion: 1,
			Domain:       "user",
			EventName:    "placeholder",
			Semantics:    event.SemanticsSnapshot,
			ScopePolicy:  event.ScopePolicyTenantOnly,
		}); err != nil {
			t.Fatal(err)
		}
		legacy, err := consumer.NewRunner(noopSource{}, reg, tx, consumer.DefaultConfig(), []consumer.RouteBinding{
			{
				Subscription: event.SubscriptionDescriptor{
					ConsumerScope: "authz.user_projection",
					EventType:     "it.user.placeholder.v1",
					HandlerMode:   event.HandlerModeTransactional,
				},
				AllowedEnv: "it_m1",
				Handler:    func(context.Context, *event.Envelope) error { return nil },
			},
		}, consumer.WithQuarantine(qStore, consumer.DefaultQuarantineConfig("authz.consumer")))
		if err != nil {
			t.Fatal(err)
		}
		prepared, err := builder.Build("it.user.disabled.v1", []byte(`{"u":"new-handler"}`), event.BuildInput{
			Scope: event.TenantScope("t1"),
			Aggregate: event.AggregateRef{
				Type:    "user",
				Id:      "new-handler",
				Version: 1,
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		delivery := &testDelivery{
			subject:   prepared.Subject,
			data:      prepared.EnvelopeBytes,
			originRef: "it_m1:FF_IT_M1_EVENTS:1:900",
		}
		if err := legacy.ProcessDelivery(ctx, delivery); !errors.Is(err, consumer.ErrUnboundEvent) || !delivery.termed {
			t.Fatalf("legacy route must quarantine unknown event: err=%v term=%v", err, delivery.termed)
		}
		check, err := qStore.CheckTakeover(ctx, "authz.consumer", "event:"+prepared.EventId, quarantine.PayloadDigest(prepared.EnvelopeBytes))
		if err != nil || !check.AlreadyTaken {
			t.Fatalf("intake record missing: %+v %v", check, err)
		}
		var intakeResult inbox.Record
		if err := gormDB.Where("event_id = ?", prepared.EventId).Take(&intakeResult).Error; err != nil {
			t.Fatal(err)
		}
		if intakeResult.ConsumerScope != "authz.consumer" || intakeResult.Status != inbox.StatusQuarantined || intakeResult.ResultCode != "UNBOUND_EVENT" {
			t.Fatalf("unbound event must use intake scope: %+v", intakeResult)
		}
		// 新 Handler 已存在也不能由 Broker 重投绕过持久化隔离。
		redelivery := &testDelivery{
			subject:   prepared.Subject,
			data:      prepared.EnvelopeBytes,
			originRef: delivery.originRef,
		}
		if err := runner.ProcessDelivery(ctx, redelivery); err != nil || !redelivery.termed {
			t.Fatalf("new handler bypassed intake quarantine: err=%v term=%v", err, redelivery.termed)
		}
		req := quarantine.RedriveRequest{
			QuarantineId:          check.RecordId,
			CommandIdempotencyKey: "approved-intake-target",
			ExpectedClaimToken:    0,
			ActorUserId:           "operator",
			Reason:                "handler deployed",
			TargetConsumerScope:   "authz.user_projection",
		}
		type result struct {
			command quarantine.CommandRecord
			err     error
		}
		results := make(chan result, 2)
		for i := 0; i < 2; i++ {
			go func() {
				command, err := qStore.RequestRedrive(ctx, req)
				results <- result{
					command: command,
					err:     err,
				}
			}()
		}
		var commandId string
		for i := 0; i < 2; i++ {
			got := <-results
			if got.err != nil {
				t.Fatal(got.err)
			}
			if got.command.TargetConsumerScope != req.TargetConsumerScope || (commandId != "" && commandId != got.command.Id) {
				t.Fatalf("concurrent commands lost idempotency or audit target: %+v", got.command)
			}
			commandId = got.command.Id
		}
		worker, err := quarantine.NewWorker(qStore, runner.ReplayQuarantined, quarantine.DefaultWorkerConfig())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := worker.ProcessOnce(ctx); err != nil {
			t.Fatal(err)
		}
		resolved, err := qStore.GetById(ctx, check.RecordId)
		if err != nil || resolved.Status != quarantine.StatusResolved || resolved.ConsumerScope != "authz.consumer" || resolved.TargetConsumerScope != req.TargetConsumerScope {
			t.Fatalf("replay did not preserve intake and resolve target: %+v %v", resolved, err)
		}
		commands, err := qStore.ListCommands(ctx, check.RecordId)
		if err != nil || len(commands) != 1 || commands[0].TargetConsumerScope != req.TargetConsumerScope || commands[0].ExecutionStatus != quarantine.CommandExecutionSucceeded {
			t.Fatalf("unexpected target audit: %+v %v", commands, err)
		}
		var targetInboxCount int
		if err := sqlDB.QueryRowContext(ctx, `SELECT count(*) FROM sys_inbox WHERE consumer_scope = $1 AND event_id = $2`, req.TargetConsumerScope, prepared.EventId).Scan(&targetInboxCount); err != nil || targetInboxCount != 1 {
			t.Fatalf("target scope inbox missing: count=%d err=%v", targetInboxCount, err)
		}
		conflict := req
		conflict.TargetConsumerScope = "another.scope"
		if _, err := qStore.RequestRedrive(ctx, conflict); !errors.Is(err, quarantine.ErrCommandConflict) {
			t.Fatalf("target mutation under same command key accepted: %v", err)
		}
	})

	t.Run("immediate quarantine replaces a pending retry only once", func(t *testing.T) {
		input := quarantine.FailureInput{
			ConsumerScope: "authz.consumer",
			OriginRef:     "it_m1:FF_IT_M1_EVENTS:1:950",
			Subject:       "evt.it_m1.firefly_it.user.disabled.v1.t1",
			RawPayload:    []byte("payload"),
			ReasonCode:    "BUSINESS_FAILURE",
		}
		first, err := qStore.RecordBusinessFailure(ctx, input, 3, nowFn().Add(time.Second))
		if err != nil || first.ShouldTermAck || first.Status != quarantine.StatusRetryPending {
			t.Fatalf("first failure: %+v err=%v", first, err)
		}
		advance(time.Second)
		input.ReasonCode = "BINDING_MISMATCH"
		for _, repeated := range []bool{false, true} {
			got, err := qStore.QuarantineImmediately(ctx, input)
			if err != nil || got.AlreadyTaken != repeated || !got.ShouldTermAck ||
				got.RecordId != first.RecordId || got.Status != quarantine.StatusQuarantined || got.FailureCount != 2 {
				t.Fatalf("repeated=%t decision=%+v err=%v", repeated, got, err)
			}
		}
		rec, err := qStore.GetById(ctx, first.RecordId)
		if err != nil || rec.NextRetryAt != nil || rec.ReasonCode != input.ReasonCode || !rec.UpdatedAt.Equal(nowFn()) {
			t.Fatalf("unexpected quarantine state: %+v err=%v", rec, err)
		}
	})
}
