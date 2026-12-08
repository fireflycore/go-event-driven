//go:build integration

package relay_test

import (
	"bytes"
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
	"testing"
	"time"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/migrations"
	"github.com/fireflycore/go-event-driven/natsjs"
	"github.com/fireflycore/go-event-driven/outbox"
	"github.com/fireflycore/go-event-driven/relay"
	"github.com/fireflycore/gormx/tx"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

type pgEnvConfig struct {
	host       string
	port       uint16
	database   string
	user       string
	password   string
	caCert     string
	clientCert string
	clientKey  string
}

func loadPGEnvConfig(t *testing.T) pgEnvConfig {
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

	cfg := pgEnvConfig{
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
			missing = append(missing, "FIREFLY_IT_PG_ADDR (or FIREFLY_IT_PG_DSN)")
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
			missing = append(missing, "FIREFLY_IT_PG_DB (or FIREFLY_IT_PG_DSN)")
		}
		if cfg.user == "" {
			missing = append(missing, "FIREFLY_IT_PG_USER (or FIREFLY_IT_PG_DSN)")
		}
		if cfg.password == "" {
			missing = append(missing, "FIREFLY_IT_PG_PASSWORD (or FIREFLY_IT_PG_DSN)")
		}
	}

	if len(missing) > 0 {
		t.Fatalf("missing remote PostgreSQL integration test configuration (refusing to fallback or skip): %s", strings.Join(missing, "; "))
	}
	return cfg
}

func parsePGDSN(raw string, cfg *pgEnvConfig) error {
	if strings.HasPrefix(raw, "postgres://") || strings.HasPrefix(raw, "postgresql://") {
		u, err := url.Parse(raw)
		if err != nil {
			return err
		}
		cfg.host = u.Hostname()
		cfg.port = 5432
		if p := u.Port(); p != "" {
			if _, err := fmt.Sscanf(p, "%d", &cfg.port); err != nil || cfg.port == 0 {
				return errors.New("invalid port in DSN")
			}
		}
		cfg.database = strings.TrimPrefix(u.Path, "/")
		if u.User != nil {
			cfg.user = u.User.Username()
			cfg.password, _ = u.User.Password()
		}
		if cfg.host == "" || cfg.database == "" || cfg.user == "" {
			return errors.New("host, database, and user are required")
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
	if cfg.host == "" || cfg.database == "" || cfg.user == "" {
		return errors.New("host, database, and user are required")
	}
	return nil
}

func openPG(t *testing.T, cfg pgEnvConfig, searchPath string) *sql.DB {
	t.Helper()
	caPEM, err := os.ReadFile(cfg.caCert)
	if err != nil {
		t.Fatalf("read ca cert: %v", err)
	}
	caPool := x509.NewCertPool()
	if !caPool.AppendCertsFromPEM(caPEM) {
		t.Fatal("append ca cert failed")
	}
	clientCert, err := tls.LoadX509KeyPair(cfg.clientCert, cfg.clientKey)
	if err != nil {
		t.Fatalf("load client keypair: %v", err)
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
		t.Fatalf("ping remote postgres %s:%d/%s: %v", cfg.host, cfg.port, cfg.database, err)
	}
	return db
}

func TestRemotePostgreSQLOutboxRelayFencingAndCleanup(t *testing.T) {
	cfg := loadPGEnvConfig(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	adminDB := openPG(t, cfg, "")
	schemaName := fmt.Sprintf("it_relay_%d", time.Now().UnixNano())
	if _, err := adminDB.ExecContext(ctx, fmt.Sprintf(`CREATE SCHEMA %s`, schemaName)); err != nil {
		t.Fatalf("create isolated schema %s: %v", schemaName, err)
	}
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cleanupCancel()
		if _, err := adminDB.ExecContext(cleanupCtx, fmt.Sprintf(`DROP SCHEMA IF EXISTS %s CASCADE`, schemaName)); err != nil {
			t.Errorf("cleanup schema %s failed: %v", schemaName, err)
		}
	})

	sqlDB := openPG(t, cfg, schemaName)
	if _, err := migrations.Apply(ctx, sqlDB); err != nil {
		t.Fatalf("apply migrations: %v", err)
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
	reg := event.NewRegistry()
	if err := reg.Register(event.EventDescriptor{
		EventType:    "lhdht.user.disabled.v1",
		MajorVersion: 1,
		Domain:       "user",
		EventName:    "disabled",
		Semantics:    event.SemanticsSnapshot,
		ScopePolicy:  event.ScopePolicyTenantOnly,
	}); err != nil {
		t.Fatalf("register descriptor: %v", err)
	}
	builder, err := event.NewBuilder(event.ProducerIdentity{
		Env:          "it_m1",
		ServiceAppID: "firefly_it",
	}, reg)
	if err != nil {
		t.Fatalf("new builder: %v", err)
	}

	var clockMu sync.Mutex
	curTime := time.Date(2026, 12, 7, 18, 0, 0, 0, time.UTC)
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

	wakeup := outbox.NewWakeupSignal()
	store, err := outbox.NewStore(
		txMgr,
		builder,
		outbox.WithNotifier(wakeup),
		outbox.WithClock(nowFn),
	)
	if err != nil {
		t.Fatalf("new outbox store: %v", err)
	}
	queue, err := outbox.NewPGQueue(
		sqlDB,
		outbox.WithQueueClock(nowFn),
	)
	if err != nil {
		t.Fatalf("new pg queue: %v", err)
	}

	// 1. 事务提交 -> AfterCommit 唤醒 -> Relay 抢占发布 -> CAS 标 SENT。
	t.Run("tx commit wakes relay and persists SENT", func(t *testing.T) {
		deliveredCh := make(chan relay.Message, 1)
		worker, err := relay.NewWorker(
			queue,
			relay.PublisherFunc(func(_ context.Context, msg relay.Message) error {
				deliveredCh <- msg
				return nil
			}),
			relay.Config{
				BatchSize:      16,
				PollInterval:   30 * time.Second,
				LeaseDuration:  30 * time.Second,
				PublishTimeout: 5 * time.Second,
				MaxRetries:     3,
				GracePeriod:    5 * time.Second,
			},
			relay.WithWakeup(wakeup.C()),
			relay.WithClock(nowFn),
		)
		if err != nil {
			t.Fatalf("new worker: %v", err)
		}

		runCtx, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() {
			done <- worker.Run(runCtx)
		}()

		prepared, err := builder.Build("lhdht.user.disabled.v1", []byte(`{"uid":"u-wake"}`), event.BuildInput{
			Scope: event.TenantScope("t1"),
			Aggregate: event.AggregateRef{
				Type:    "user",
				ID:      "u-wake",
				Version: 1,
			},
		})
		if err != nil {
			t.Fatalf("build: %v", err)
		}
		if err := txMgr.InTx(ctx, func(txCtx context.Context) error {
			return store.AppendPrepared(txCtx, prepared)
		}); err != nil {
			t.Fatalf("InTx append: %v", err)
		}

		select {
		case msg := <-deliveredCh:
			if msg.EventID != prepared.EventID || msg.Subject != prepared.Subject || !bytes.Equal(msg.EnvelopeBytes, prepared.EnvelopeBytes) {
				t.Fatalf("delivered message mismatch: got %+v", msg)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for wakeup delivery")
		}
		stop()
		if err := <-done; err != nil {
			t.Fatalf("worker stop error: %v", err)
		}

		// 等待状态落盘后核对 SENT 与 claim_token=1。
		var status string
		var claimToken int64
		var sentAt sql.NullTime
		if err := sqlDB.QueryRowContext(ctx,
			`SELECT status, claim_token, sent_at FROM sys_outbox WHERE id = $1`,
			prepared.EventID,
		).Scan(&status, &claimToken, &sentAt); err != nil {
			t.Fatalf("query sent row: %v", err)
		}
		if status != string(outbox.StatusSent) || claimToken != 1 || !sentAt.Valid {
			t.Fatalf("expected SENT with claim_token=1 and sent_at, got status=%s token=%d sent_at=%v", status, claimToken, sentAt)
		}
	})

	// 2. 并发双 Worker SKIP LOCKED 抢占，零重复领取。
	t.Run("concurrent ClaimBatch skips locked rows without duplicates", func(t *testing.T) {
		for i := 1; i <= 10; i++ {
			if err := txMgr.InTx(ctx, func(txCtx context.Context) error {
				return store.Append(
					txCtx,
					"lhdht.user.disabled.v1",
					[]byte(fmt.Sprintf(`{"n":%d}`, i)),
					outbox.WithTenant("t1"),
					outbox.WithAggregate("user", fmt.Sprintf("u-conc-%d", i), uint64(i)),
				)
			}); err != nil {
				t.Fatalf("append #%d: %v", i, err)
			}
		}

		var wg sync.WaitGroup
		results := make([][]outbox.ClaimedRecord, 2)
		errs := make([]error, 2)
		start := make(chan struct{})
		for idx := 0; idx < 2; idx++ {
			wg.Add(1)
			go func(workerIdx int) {
				defer wg.Done()
				<-start
				results[workerIdx], errs[workerIdx] = queue.ClaimBatch(ctx, 10, 30*time.Second)
			}(idx)
		}
		close(start)
		wg.Wait()

		seen := make(map[string]struct{})
		for idx := 0; idx < 2; idx++ {
			if errs[idx] != nil {
				t.Fatalf("worker %d ClaimBatch failed: %v", idx, errs[idx])
			}
			for _, rec := range results[idx] {
				if _, dup := seen[rec.ID]; dup {
					t.Fatalf("duplicate claim detected for id=%s", rec.ID)
				}
				seen[rec.ID] = struct{}{}
				if ok, err := queue.MarkSent(ctx, rec.ID, rec.ClaimToken, nowFn()); err != nil || !ok {
					t.Fatalf("mark sent for %s failed: ok=%v err=%v", rec.ID, ok, err)
				}
			}
		}
		if len(seen) != 10 {
			t.Fatalf("expected exactly 10 unique claims, got %d", len(seen))
		}
	})

	// 3. CAS Fencing 冲突：旧所有者租约过期被 B 接管并标 SENT，旧所有者回写失败/成功均被拒绝。
	t.Run("stale owner CAS fencing rejected after lease takeover", func(t *testing.T) {
		var targetID string
		if err := txMgr.InTx(ctx, func(txCtx context.Context) error {
			id, err := event.NewEventID()
			if err != nil {
				return err
			}
			targetID = id
			return store.Append(
				txCtx,
				"lhdht.user.disabled.v1",
				[]byte(`{"case":"fencing"}`),
				outbox.WithEventID(id),
				outbox.WithTenant("t1"),
				outbox.WithAggregate("user", "u-fence", 1),
			)
		}); err != nil {
			t.Fatalf("append fencing row: %v", err)
		}

		// Worker A 领取（claim_token = 1, lease = 5s）。
		batchA, err := queue.ClaimBatch(ctx, 5, 5*time.Second)
		if err != nil || len(batchA) != 1 || batchA[0].ID != targetID || batchA[0].ClaimToken != 1 {
			t.Fatalf("worker A claim unexpected: batch=%+v err=%v", batchA, err)
		}

		// 模拟 A 停顿超过 5s 租约，Worker B 接管（claim_token = 2）并成功标 SENT。
		advance(10 * time.Second)
		batchB, err := queue.ClaimBatch(ctx, 5, 30*time.Second)
		if err != nil || len(batchB) != 1 || batchB[0].ID != targetID || batchB[0].ClaimToken != 2 {
			t.Fatalf("worker B takeover unexpected: batch=%+v err=%v", batchB, err)
		}
		if ok, err := queue.MarkSent(ctx, targetID, batchB[0].ClaimToken, nowFn()); err != nil || !ok {
			t.Fatalf("worker B MarkSent failed: ok=%v err=%v", ok, err)
		}

		// 停顿的 A 恢复后拿旧 claim_token=1 回写失败或成功均必须被 CAS 拒绝。
		if _, owned, err := queue.MarkRetryOrDead(ctx, targetID, batchA[0].ClaimToken, nowFn().Add(time.Minute), 5, "stale failure"); err != nil || owned {
			t.Fatalf("stale A MarkRetryOrDead must lose CAS: owned=%v err=%v", owned, err)
		}
		if owned, err := queue.MarkSent(ctx, targetID, batchA[0].ClaimToken, nowFn()); err != nil || owned {
			t.Fatalf("stale A MarkSent must lose CAS: owned=%v err=%v", owned, err)
		}
		if owned, err := queue.RenewLease(ctx, targetID, batchA[0].ClaimToken, 30*time.Second); err != nil || owned {
			t.Fatalf("stale A RenewLease must lose CAS: owned=%v err=%v", owned, err)
		}

		var status string
		var claimToken int64
		if err := sqlDB.QueryRowContext(ctx, `SELECT status, claim_token FROM sys_outbox WHERE id = $1`, targetID).Scan(&status, &claimToken); err != nil {
			t.Fatalf("verify fencing row: %v", err)
		}
		if status != string(outbox.StatusSent) || claimToken != 2 {
			t.Fatalf("fencing invariant broken: status=%s token=%d", status, claimToken)
		}
	})

	// 4. DiscardNew 背压退避重试 -> 超限转 DEAD -> 安全清理仅删超期 SENT。
	t.Run("DiscardNew backoff to DEAD and safe cleanup preserves PENDING SENDING DEAD", func(t *testing.T) {
		var deadID, pendingID, sendingID string
		for _, spec := range []struct {
			dst  *string
			name string
		}{
			{
				dst:  &deadID,
				name: "u-dead",
			},
			{
				dst:  &pendingID,
				name: "u-pending",
			},
			{
				dst:  &sendingID,
				name: "u-sending",
			},
		} {
			if err := txMgr.InTx(ctx, func(txCtx context.Context) error {
				id, err := event.NewEventID()
				if err != nil {
					return err
				}
				*spec.dst = id
				return store.Append(
					txCtx,
					"lhdht.user.disabled.v1",
					[]byte(`{"case":"lifecycle"}`),
					outbox.WithEventID(id),
					outbox.WithTenant("t1"),
					outbox.WithAggregate("user", spec.name, 1),
				)
			}); err != nil {
				t.Fatalf("append %s: %v", spec.name, err)
			}
		}

		// 让 pendingID 推迟到未来避免被下面 Worker 抢占，sendingID 手动抢占保持 SENDING。
		if _, err := sqlDB.ExecContext(ctx, `UPDATE sys_outbox SET next_retry_at = $1 WHERE id = $2`, nowFn().Add(24*time.Hour), pendingID); err != nil {
			t.Fatalf("defer pending row: %v", err)
		}
		if _, err := sqlDB.ExecContext(ctx, `UPDATE sys_outbox SET status = 'SENDING', claim_token = 1, locked_until = $1 WHERE id = $2`, nowFn().Add(24*time.Hour), sendingID); err != nil {
			t.Fatalf("mark sending row: %v", err)
		}

		// 对 deadID 连续 2 次返回 ErrStreamFull（DiscardNew），应从 PENDING 重试一次后转 DEAD。
		worker, err := relay.NewWorker(
			queue,
			relay.PublisherFunc(func(context.Context, relay.Message) error {
				return natsjs.ErrStreamFull
			}),
			relay.Config{
				BatchSize:        10,
				PollInterval:     time.Second,
				LeaseDuration:    30 * time.Second,
				PublishTimeout:   5 * time.Second,
				MaxRetries:       2,
				SentRetention:    time.Hour,
				CleanupBatchSize: 100,
				GracePeriod:      5 * time.Second,
			},
			relay.WithBackoff(relay.ExponentialBackoff{
				BaseDelay:      5 * time.Second,
				MaxDelay:       5 * time.Second,
				JitterFraction: 0,
			}),
			relay.WithClock(nowFn),
		)
		if err != nil {
			t.Fatalf("new worker: %v", err)
		}

		if n, err := worker.ProcessOnce(ctx); err != nil || n != 1 {
			t.Fatalf("attempt #1 expected 1 claimed, got n=%d err=%v", n, err)
		}
		advance(6 * time.Second)
		if n, err := worker.ProcessOnce(ctx); err != nil || n != 1 {
			t.Fatalf("attempt #2 expected 1 claimed, got n=%d err=%v", n, err)
		}
		// 已转 DEAD 后再次抢占必须为 0。
		advance(6 * time.Second)
		if n, err := worker.ProcessOnce(ctx); err != nil || n != 0 {
			t.Fatalf("DEAD record must not be re-claimed, got n=%d err=%v", n, err)
		}

		// 推进时钟 2 小时后执行 PurgeOnce：此前全部 SENT 记录应被清理，PENDING / SENDING / DEAD 全部保留。
		advance(2 * time.Hour)
		deleted, err := worker.PurgeOnce(ctx)
		if err != nil {
			t.Fatalf("PurgeOnce failed: %v", err)
		}
		if deleted < 12 {
			t.Fatalf("expected all prior SENT records (>=12) purged, got %d", deleted)
		}

		counts, err := queue.CountByStatus(ctx)
		if err != nil {
			t.Fatalf("CountByStatus failed: %v", err)
		}
		if counts[outbox.StatusSent] != 0 ||
			counts[outbox.StatusPending] != 1 ||
			counts[outbox.StatusSending] != 1 ||
			counts[outbox.StatusDead] != 1 {
			t.Fatalf("unexpected post-purge status counts: %+v", counts)
		}
	})
}
