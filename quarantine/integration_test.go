//go:build integration

package quarantine_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fireflycore/go-event-driven/consumer"
	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/inbox"
	"github.com/fireflycore/go-event-driven/migrations"
	"github.com/fireflycore/go-event-driven/quarantine"
	"github.com/fireflycore/gormx/tx"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

type pgCfg struct {
	host       string
	port       uint16
	database   string
	user       string
	password   string
	caCert     string
	clientCert string
	clientKey  string
}

func loadPGCfg(t *testing.T) pgCfg {
	t.Helper()
	var missing []string

	caCert := strings.TrimSpace(os.Getenv("FIREFLY_IT_PG_CA_CERT"))
	clientCert := strings.TrimSpace(os.Getenv("FIREFLY_IT_PG_CLIENT_CERT"))
	clientKey := strings.TrimSpace(os.Getenv("FIREFLY_IT_PG_CLIENT_KEY"))
	if certDir := strings.TrimSpace(os.Getenv("FIREFLY_IT_PG_CERT_DIR")); certDir != "" {
		if caCert == "" {
			caCert = filepath.Join(certDir, "ca.pem")
		}
		if clientCert == "" {
			clientCert = filepath.Join(certDir, "client.pem")
		}
		if clientKey == "" {
			clientKey = filepath.Join(certDir, "client-key.pem")
		}
	}
	checkFile := func(name, path string) {
		if path == "" {
			missing = append(missing, name+" (or FIREFLY_IT_PG_CERT_DIR)")
			return
		}
		info, err := os.Stat(path)
		if err != nil || info.IsDir() {
			missing = append(missing, fmt.Sprintf("%s=%q not readable file", name, path))
		}
	}
	checkFile("FIREFLY_IT_PG_CA_CERT", caCert)
	checkFile("FIREFLY_IT_PG_CLIENT_CERT", clientCert)
	checkFile("FIREFLY_IT_PG_CLIENT_KEY", clientKey)

	cfg := pgCfg{
		caCert:     caCert,
		clientCert: clientCert,
		clientKey:  clientKey,
	}
	if rawDSN := strings.TrimSpace(os.Getenv("FIREFLY_IT_PG_DSN")); rawDSN != "" {
		if err := parsePGDSN(rawDSN, &cfg); err != nil {
			missing = append(missing, "FIREFLY_IT_PG_DSN invalid: "+err.Error())
		}
	} else {
		addr := strings.TrimSpace(os.Getenv("FIREFLY_IT_PG_ADDR"))
		cfg.database = strings.TrimSpace(os.Getenv("FIREFLY_IT_PG_DB"))
		cfg.user = strings.TrimSpace(os.Getenv("FIREFLY_IT_PG_USER"))
		cfg.password = os.Getenv("FIREFLY_IT_PG_PASSWORD")
		if addr == "" {
			missing = append(missing, "FIREFLY_IT_PG_ADDR")
		} else {
			h, p, err := net.SplitHostPort(addr)
			if err != nil {
				cfg.host = addr
				cfg.port = 5432
			} else {
				cfg.host = h
				var parsedPort uint16
				if _, err := fmt.Sscanf(p, "%d", &parsedPort); err != nil || parsedPort == 0 {
					missing = append(missing, "FIREFLY_IT_PG_ADDR invalid port")
				} else {
					cfg.port = parsedPort
				}
			}
		}
		if cfg.database == "" {
			missing = append(missing, "FIREFLY_IT_PG_DB")
		}
		if cfg.user == "" {
			missing = append(missing, "FIREFLY_IT_PG_USER")
		}
		if cfg.password == "" {
			missing = append(missing, "FIREFLY_IT_PG_PASSWORD")
		}
	}
	if len(missing) > 0 {
		t.Fatalf("missing remote PostgreSQL integration test configuration (refusing to fallback or skip): %s", strings.Join(missing, "; "))
	}
	return cfg
}

func parsePGDSN(raw string, cfg *pgCfg) error {
	if strings.HasPrefix(raw, "postgres://") || strings.HasPrefix(raw, "postgresql://") {
		u, err := url.Parse(raw)
		if err != nil {
			return err
		}
		cfg.host = u.Hostname()
		cfg.port = 5432
		if p := u.Port(); p != "" {
			if _, err := fmt.Sscanf(p, "%d", &cfg.port); err != nil || cfg.port == 0 {
				return errors.New("invalid port")
			}
		}
		cfg.database = strings.TrimPrefix(u.Path, "/")
		if u.User != nil {
			cfg.user = u.User.Username()
			cfg.password, _ = u.User.Password()
		}
		return nil
	}
	parsed, err := pgx.ParseConfig(raw)
	if err != nil {
		return err
	}
	cfg.host = parsed.Host
	cfg.port = parsed.Port
	cfg.database = parsed.Database
	cfg.user = parsed.User
	cfg.password = parsed.Password
	return nil
}

func openPG(t *testing.T, cfg pgCfg, searchPath string) *sql.DB {
	t.Helper()
	caPEM, err := os.ReadFile(cfg.caCert)
	if err != nil {
		t.Fatalf("read ca: %v", err)
	}
	caPool := x509.NewCertPool()
	if !caPool.AppendCertsFromPEM(caPEM) {
		t.Fatal("append ca failed")
	}
	clientCert, err := tls.LoadX509KeyPair(cfg.clientCert, cfg.clientKey)
	if err != nil {
		t.Fatalf("load client cert: %v", err)
	}
	connCfg, err := pgx.ParseConfig(fmt.Sprintf("host=%s port=%d dbname=%s user=%s sslmode=require TimeZone=UTC",
		cfg.host, cfg.port, cfg.database, cfg.user))
	if err != nil {
		t.Fatalf("parse pgx config: %v", err)
	}
	connCfg.Password = cfg.password
	connCfg.TLSConfig = &tls.Config{
		RootCAs:      caPool,
		Certificates: []tls.Certificate{clientCert},
		ServerName:   cfg.host,
		MinVersion:   tls.VersionTLS12,
	}
	if searchPath != "" {
		connCfg.RuntimeParams["search_path"] = searchPath
	}
	db := stdlib.OpenDB(*connCfg)
	db.SetMaxOpenConns(6)
	db.SetMaxIdleConns(2)
	t.Cleanup(func() {
		_ = db.Close()
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		t.Fatalf("ping pg: %v", err)
	}
	return db
}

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
	cfg := loadPGCfg(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	adminDB := openPG(t, cfg, "")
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

	sqlDB := openPG(t, cfg, schemaName)
	if _, err := migrations.Apply(ctx, sqlDB); err != nil {
		t.Fatalf("apply migrations: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `
		CREATE TABLE it_q_projections (
			aggregate_id TEXT   PRIMARY KEY,
			applied_cnt  INT    NOT NULL,
			version      BIGINT NOT NULL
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

	qStore, err := quarantine.NewPGStore(
		sqlDB,
		quarantine.WithStoreClock(nowFn),
	)
	if err != nil {
		t.Fatalf("NewPGStore: %v", err)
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
		ServiceAppID: "firefly_it",
	}, reg)
	if err != nil {
		t.Fatalf("NewBuilder: %v", err)
	}

	var failMode atomic.Int32 // 0=ok, 1=fail
	var applyExecCount atomic.Int32

	runner, err := consumer.NewRunner(
		noopSource{},
		reg,
		txMgr,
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
				AllowedEnv:          "it_m1",
				AllowedSourceAppIDs: []string{"firefly_it"},
				Handler: func(txCtx context.Context, env *event.Envelope) error {
					if failMode.Load() == 1 {
						return errors.New("simulated business downstream bug")
					}
					applyExecCount.Add(1)
					txDB, err := txMgr.TxDB(txCtx)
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
						env.AggregateID,
						ver,
					).Error
				},
			},
		},
		consumer.WithClock(nowFn),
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
				ID:      "outer-rollback",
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
		err = txMgr.InTx(ctx, func(txCtx context.Context) error {
			db, err := txMgr.TxDB(txCtx)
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
		if err := sqlDB.QueryRowContext(ctx, `SELECT count(*) FROM sys_inbox WHERE event_id = $1`, prepared.EventID).Scan(&rows); err != nil || rows != 0 {
			t.Fatalf("rejected delivery wrote inbox: rows=%d err=%v", rows, err)
		}
	})

	// 1. 业务失败 1 次写 RETRY_PENDING，随后重试成功在同事务内把 RETRY_PENDING 核销为 RESOLVED。
	t.Run("business retry success resolves RETRY_PENDING in same tx", func(t *testing.T) {
		prepared, err := builder.Build("it.user.disabled.v1", []byte(`{"u":"retry-ok"}`), event.BuildInput{
			Scope: event.TenantScope("t1"),
			Aggregate: event.AggregateRef{
				Type:    "user",
				ID:      "u-retry-ok",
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
		if err != nil || len(list) != 1 || list[0].RecoveryKey != "event:"+prepared.EventID {
			t.Fatalf("expected RETRY_PENDING resolved in tx, got list=%+v err=%v", list, err)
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
			QuarantineID:          records[0].ID,
			CommandIdempotencyKey: "audit-close-poison-1",
			ExpectedClaimToken:    records[0].ClaimToken,
			ActorUserID:           "ops-reviewer",
			Reason:                "confirmed malformed test message",
		})
		if err != nil || cmd.Action != quarantine.CommandActionMarkResolved || cmd.ExecutionStatus != quarantine.CommandExecutionSucceeded {
			t.Fatalf("MarkResolvedByAudit failed: cmd=%+v err=%v", cmd, err)
		}
		// 相同幂等键与相同参数重试幂等返回原命令。
		cmdDup, err := qStore.MarkResolvedByAudit(ctx, quarantine.AuditResolveRequest{
			QuarantineID:          records[0].ID,
			CommandIdempotencyKey: "audit-close-poison-1",
			ExpectedClaimToken:    records[0].ClaimToken,
			ActorUserID:           "ops-reviewer",
			Reason:                "confirmed malformed test message",
		})
		if err != nil || cmdDup.ID != cmd.ID {
			t.Fatalf("idempotent audit command mismatch: cmd=%+v err=%v", cmdDup, err)
		}
	})

	// 3. 超业务预算转 QUARANTINED -> 受控重驱失败退回 QUARANTINED -> 二次审批重驱崩溃接管 + 原 event_id 去重有效！
	t.Run("exhausted budget quarantine, controlled redrive failure, and crash takeover with event_id dedup", func(t *testing.T) {
		prepared, err := builder.Build("it.user.disabled.v1", []byte(`{"u":"redrive-crash"}`), event.BuildInput{
			Scope: event.TenantScope("t1"),
			Aggregate: event.AggregateRef{
				Type:    "user",
				ID:      "u-redrive-crash",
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
			QuarantineID:          qRec.ID,
			CommandIdempotencyKey: "bad-token-cmd",
			ExpectedClaimToken:    99,
			ActorUserID:           "ops-admin",
			Reason:                "wrong token",
		}); !errors.Is(err, quarantine.ErrCommandCASConflict) {
			t.Fatalf("expected ErrCommandCASConflict, got %v", err)
		}

		// 第一次审批重驱（此时 failMode 仍为 1）：Worker 执行失败后应退回 QUARANTINED 且不循环自动重放。
		cmd1, err := qStore.RequestRedrive(ctx, quarantine.RedriveRequest{
			QuarantineID:          qRec.ID,
			CommandIdempotencyKey: "redrive-cmd-1",
			ExpectedClaimToken:    qRec.ClaimToken,
			ActorUserID:           "ops-admin",
			Reason:                "first redrive attempt",
		})
		if err != nil {
			t.Fatalf("RequestRedrive #1 failed: %v", err)
		}
		// 冲突复用同一 command_idempotency_key 必须拒绝。
		if _, err := qStore.RequestRedrive(ctx, quarantine.RedriveRequest{
			QuarantineID:          qRec.ID,
			CommandIdempotencyKey: "redrive-cmd-1",
			ExpectedClaimToken:    qRec.ClaimToken,
			ActorUserID:           "other-actor",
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

		afterFail1, err := qStore.GetByID(ctx, qRec.ID)
		if err != nil || afterFail1.Status != quarantine.StatusQuarantined || afterFail1.ClaimToken != 1 {
			t.Fatalf("expected QUARANTINED with claim_token=1, got %+v err=%v", afterFail1, err)
		}

		// 第二次审批重驱（先修复业务 failMode=0）：模拟 Worker A 抢占并成功执行 ReplayQuarantined（业务与 Inbox 已提交），
		// 但在 MarkRedriveSucceeded 前崩溃！租约过期后 Worker B 接管重跑：原 event_id 命中 Inbox DONE 去重，业务仅执行 1 次！
		failMode.Store(0)
		applyExecCount.Store(0)
		cmd2, err := qStore.RequestRedrive(ctx, quarantine.RedriveRequest{
			QuarantineID:          qRec.ID,
			CommandIdempotencyKey: "redrive-cmd-2",
			ExpectedClaimToken:    afterFail1.ClaimToken,
			ActorUserID:           "ops-admin",
			Reason:                "bug fixed, retry",
		})
		if err != nil {
			t.Fatalf("RequestRedrive #2 failed: %v", err)
		}

		// Worker A 抢占（claim_token = 2）并成功重放业务 + Inbox DONE，然后模拟崩溃（不调用 MarkRedriveSucceeded）。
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
		if owned, err := qStore.MarkRedriveFailed(ctx, qRec.ID, batchA[0].ClaimToken, batchA[0].LastCommandID, "stale A"); err != nil || owned {
			t.Fatalf("stale A MarkRedriveFailed must lose CAS: owned=%v err=%v", owned, err)
		}
		finalRec, err := qStore.GetByID(ctx, qRec.ID)
		if err != nil || finalRec.Status != quarantine.StatusResolved || finalRec.ClaimToken != 3 {
			t.Fatalf("expected final RESOLVED with claim_token=3, got %+v err=%v", finalRec, err)
		}

		cmds, err := qStore.ListCommands(ctx, qRec.ID)
		if err != nil || len(cmds) != 2 {
			t.Fatalf("expected 2 audit commands, got %+v err=%v", cmds, err)
		}
		cmdByID := map[string]quarantine.CommandRecord{}
		for _, c := range cmds {
			cmdByID[c.ID] = c
		}
		if cmdByID[cmd1.ID].ExecutionStatus != quarantine.CommandExecutionFailed ||
			cmdByID[cmd2.ID].ExecutionStatus != quarantine.CommandExecutionSucceeded {
			t.Fatalf("unexpected audit command statuses: cmd1=%+v cmd2=%+v", cmdByID[cmd1.ID], cmdByID[cmd2.ID])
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
		legacy, err := consumer.NewRunner(noopSource{}, reg, txMgr, consumer.DefaultConfig(), []consumer.RouteBinding{
			{
				Subscription: event.SubscriptionDescriptor{
					ConsumerScope: "authz.user_projection",
					EventType:     "it.user.placeholder.v1",
					HandlerMode:   event.HandlerModeTransactional,
				},
				AllowedEnv:          "it_m1",
				AllowedSourceAppIDs: []string{"firefly_it"},
				Handler:             func(context.Context, *event.Envelope) error { return nil },
			},
		}, consumer.WithQuarantine(qStore, consumer.DefaultQuarantineConfig("authz.consumer")))
		if err != nil {
			t.Fatal(err)
		}
		prepared, err := builder.Build("it.user.disabled.v1", []byte(`{"u":"new-handler"}`), event.BuildInput{
			Scope: event.TenantScope("t1"),
			Aggregate: event.AggregateRef{
				Type:    "user",
				ID:      "new-handler",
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
		check, err := qStore.CheckTakeover(ctx, "authz.consumer", "event:"+prepared.EventID, quarantine.PayloadDigest(prepared.EnvelopeBytes))
		if err != nil || !check.AlreadyTaken {
			t.Fatalf("intake record missing: %+v %v", check, err)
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
			QuarantineID:          check.RecordID,
			CommandIdempotencyKey: "approved-intake-target",
			ExpectedClaimToken:    0,
			ActorUserID:           "operator",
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
		var commandID string
		for i := 0; i < 2; i++ {
			got := <-results
			if got.err != nil {
				t.Fatal(got.err)
			}
			if got.command.TargetConsumerScope != req.TargetConsumerScope || (commandID != "" && commandID != got.command.ID) {
				t.Fatalf("concurrent commands lost idempotency or audit target: %+v", got.command)
			}
			commandID = got.command.ID
		}
		worker, err := quarantine.NewWorker(qStore, runner.ReplayQuarantined, quarantine.DefaultWorkerConfig())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := worker.ProcessOnce(ctx); err != nil {
			t.Fatal(err)
		}
		resolved, err := qStore.GetByID(ctx, check.RecordID)
		if err != nil || resolved.Status != quarantine.StatusResolved || resolved.ConsumerScope != "authz.consumer" || resolved.TargetConsumerScope != req.TargetConsumerScope {
			t.Fatalf("replay did not preserve intake and resolve target: %+v %v", resolved, err)
		}
		commands, err := qStore.ListCommands(ctx, check.RecordID)
		if err != nil || len(commands) != 1 || commands[0].TargetConsumerScope != req.TargetConsumerScope || commands[0].ExecutionStatus != quarantine.CommandExecutionSucceeded {
			t.Fatalf("unexpected target audit: %+v %v", commands, err)
		}
		var targetInboxCount int
		if err := sqlDB.QueryRowContext(ctx, `SELECT count(*) FROM sys_inbox WHERE consumer_scope = $1 AND event_id = $2`, req.TargetConsumerScope, prepared.EventID).Scan(&targetInboxCount); err != nil || targetInboxCount != 1 {
			t.Fatalf("target scope inbox missing: count=%d err=%v", targetInboxCount, err)
		}
		conflict := req
		conflict.TargetConsumerScope = "another.scope"
		if _, err := qStore.RequestRedrive(ctx, conflict); !errors.Is(err, quarantine.ErrCommandConflict) {
			t.Fatalf("target mutation under same command key accepted: %v", err)
		}
	})

}
