//go:build integration

package migrations_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/inbox"
	"github.com/fireflycore/go-event-driven/migrations"
	"github.com/fireflycore/go-event-driven/outbox"
	"github.com/fireflycore/go-event-driven/quarantine"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

type remotePGConfig struct {
	host       string
	port       uint16
	database   string
	user       string
	password   string
	caCert     string
	clientCert string
	clientKey  string
}

func loadRemotePGConfig(t *testing.T) remotePGConfig {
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

	cfg := remotePGConfig{
		caCert:     caCert,
		clientCert: clientCert,
		clientKey:  clientKey,
	}

	if rawDSN := strings.TrimSpace(os.Getenv("FIREFLY_IT_PG_DSN")); rawDSN != "" {
		if err := parseDSNInto(rawDSN, &cfg); err != nil {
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

func parseDSNInto(raw string, cfg *remotePGConfig) error {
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

func openRemotePG(t *testing.T, cfg remotePGConfig, searchPath string) *sql.DB {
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
	db.SetMaxOpenConns(4)
	db.SetMaxIdleConns(2)
	t.Cleanup(func() { _ = db.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		t.Fatalf("ping remote postgres %s:%d/%s: %v", cfg.host, cfg.port, cfg.database, err)
	}
	return db
}

func TestRemotePostgreSQLMigrationsConstraintsAndIndexes(t *testing.T) {
	cfg := loadRemotePGConfig(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// 使用独占测试 schema，绝不触碰 public 或其他共享资源，结束仅清理本轮 schema。
	adminDB := openRemotePG(t, cfg, "")
	var pgVersion string
	if err := adminDB.QueryRowContext(ctx, `SELECT version()`).Scan(&pgVersion); err != nil {
		t.Fatalf("query version failed: %v", err)
	}
	t.Logf("connected database=%s version=%q", cfg.database, pgVersion)

	schemaName := fmt.Sprintf("it_event_m1_%d", time.Now().UnixNano())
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

	db := openRemotePG(t, cfg, schemaName)

	// 1. 未显式迁移前，VerifyApplied 必须报迁移表不存在（确保未偷偷 AutoMigrate）。
	if err := migrations.VerifyApplied(ctx, db); !errors.Is(err, migrations.ErrSchemaMigrationsTableMissing) {
		t.Fatalf("expected ErrSchemaMigrationsTableMissing before Apply, got %v", err)
	}

	// 2. 并发首次迁移由数据库锁仲裁，合计只应用一次；随后幂等重跑。
	type applyResult struct {
		records []migrations.AppliedMigration
		err     error
	}
	results := make(chan applyResult, 2)
	start := make(chan struct{})
	for i := 0; i < 2; i++ {
		go func() {
			<-start
			records, err := migrations.Apply(ctx, db)
			results <- applyResult{
				records: records,
				err:     err,
			}
		}()
	}
	close(start)
	totalApplied := 0
	for i := 0; i < 2; i++ {
		result := <-results
		if result.err != nil {
			t.Fatalf("concurrent Apply failed: %v", result.err)
		}
		totalApplied += len(result.records)
	}
	allMigrations, err := migrations.Migrations()
	if err != nil {
		t.Fatal(err)
	}
	if totalApplied != len(allMigrations) {
		t.Fatalf("concurrent Apply must apply each migration exactly once, got %d", totalApplied)
	}
	applied, err := migrations.Applied(ctx, db)
	if err != nil {
		t.Fatalf("Applied failed: %v", err)
	}
	if len(applied) != len(allMigrations) || applied[0].Version != 1 {
		t.Fatalf("unexpected applied migrations: %+v", applied)
	}
	secondRun, err := migrations.Apply(ctx, db)
	if err != nil {
		t.Fatalf("idempotent second Apply failed: %v", err)
	}
	if len(secondRun) != 0 {
		t.Fatalf("expected 0 newly applied migrations on second run, got %+v", secondRun)
	}
	if err := migrations.VerifyApplied(ctx, db); err != nil {
		t.Fatalf("VerifyApplied after Apply failed: %v", err)
	}

	// 3. 校验和防篡改验证。
	origChecksum := applied[0].Checksum
	if _, err := db.ExecContext(ctx, `UPDATE sys_event_schema_migrations SET checksum = 'tampered' WHERE version = 1`); err != nil {
		t.Fatalf("tamper checksum failed: %v", err)
	}
	if err := migrations.VerifyApplied(ctx, db); !errors.Is(err, migrations.ErrChecksumMismatch) {
		t.Fatalf("expected ErrChecksumMismatch on VerifyApplied, got %v", err)
	}
	if _, err := migrations.Apply(ctx, db); !errors.Is(err, migrations.ErrChecksumMismatch) {
		t.Fatalf("expected ErrChecksumMismatch on Apply, got %v", err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE sys_event_schema_migrations SET checksum = $1 WHERE version = 1`, origChecksum); err != nil {
		t.Fatalf("restore checksum failed: %v", err)
	}

	// 4. 核对全部标准表与索引在独占 schema 下存在。
	expectedTables := []string{
		outbox.TableName,
		inbox.TableName,
		quarantine.TableName,
		quarantine.CommandTableName,
		migrations.SchemaMigrationsTable,
	}
	for _, tbl := range expectedTables {
		var exists bool
		if err := db.QueryRowContext(ctx,
			`SELECT EXISTS (SELECT 1 FROM pg_tables WHERE schemaname = $1 AND tablename = $2)`,
			schemaName, tbl,
		).Scan(&exists); err != nil || !exists {
			t.Fatalf("expected table %s.%s to exist (err=%v)", schemaName, tbl, err)
		}
	}

	expectedIndexes := []string{
		"idx_sys_outbox_dispatch",
		"idx_sys_outbox_sent_cleanup",
		"idx_sys_outbox_aggregate",
		"idx_sys_inbox_recovery",
		"idx_sys_inbox_effect_key",
		"idx_sys_inbox_done_cleanup",
		"idx_sys_event_quarantine_schedule",
		"idx_sys_event_quarantine_event_id",
		"idx_sys_event_quarantine_resolved_cleanup",
		"idx_sys_event_quarantine_cmd_qid",
	}
	for _, idx := range expectedIndexes {
		var exists bool
		if err := db.QueryRowContext(ctx,
			`SELECT EXISTS (SELECT 1 FROM pg_indexes WHERE schemaname = $1 AND indexname = $2)`,
			schemaName, idx,
		).Scan(&exists); err != nil || !exists {
			t.Fatalf("expected index %s.%s to exist (err=%v)", schemaName, idx, err)
		}
	}

	// 5. sys_outbox 写入、Envelope 往返、边界版本与约束核验。
	t.Run("sys_outbox roundtrip and constraints", func(t *testing.T) {
		reg := event.NewRegistry()
		if err := reg.Register(event.EventDescriptor{
			EventType:    "lhdht.user.disabled.v1",
			MajorVersion: 1,
			Domain:       "user",
			EventName:    "disabled",
			Semantics:    event.SemanticsSnapshot,
			ScopePolicy:  event.ScopePolicyTenantOnly,
		}); err != nil {
			t.Fatalf("register failed: %v", err)
		}
		builder, err := event.NewBuilder(event.ProducerIdentity{
			Env:          "it_m1",
			ServiceAppID: "firefly_it",
		}, reg)
		if err != nil {
			t.Fatalf("NewBuilder failed: %v", err)
		}
		prepared, err := builder.Build("lhdht.user.disabled.v1", []byte("pg-roundtrip"), event.BuildInput{
			Scope: event.TenantScope("tenant_it"),
			Aggregate: event.AggregateRef{
				Type:    "app_user",
				ID:      "app1:user1",
				Version: math.MaxInt64,
			},
		})
		if err != nil {
			t.Fatalf("Build failed: %v", err)
		}
		rec, err := outbox.NewRecordFromPrepared(prepared, time.Now().UTC())
		if err != nil {
			t.Fatalf("NewRecordFromPrepared failed: %v", err)
		}

		_, err = db.ExecContext(ctx,
			`INSERT INTO sys_outbox (id, subject, event_type, aggregate_type, aggregate_id, aggregate_version, envelope_bytes, status, claim_token, retry_count, next_retry_at, created_at)
			 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)`,
			rec.ID, rec.Subject, rec.EventType, rec.AggregateType, rec.AggregateID, rec.AggregateVersion,
			rec.EnvelopeBytes, string(rec.Status), rec.ClaimToken, rec.RetryCount, rec.NextRetryAt, rec.CreatedAt,
		)
		if err != nil {
			t.Fatalf("insert valid sys_outbox row failed: %v", err)
		}

		// 读回并还原 Envelope 与版本。
		var gotSubject string
		var gotVer int64
		var gotBytes []byte
		if err := db.QueryRowContext(ctx,
			`SELECT subject, aggregate_version, envelope_bytes FROM sys_outbox WHERE id = $1`, rec.ID,
		).Scan(&gotSubject, &gotVer, &gotBytes); err != nil {
			t.Fatalf("select sys_outbox failed: %v", err)
		}
		uVer, err := event.FromSignedVersion(gotVer)
		if err != nil || uVer != math.MaxInt64 || gotSubject != rec.Subject {
			t.Fatalf("unexpected persisted outbox fields: subject=%q ver=%d err=%v", gotSubject, uVer, err)
		}
		decodedEnv, err := event.UnmarshalEnvelope(gotBytes)
		if err != nil || decodedEnv.EventID != rec.ID {
			t.Fatalf("UnmarshalEnvelope failed: env=%+v err=%v", decodedEnv, err)
		}

		// 重复主键拒绝。
		if _, err := db.ExecContext(ctx,
			`INSERT INTO sys_outbox (id, subject, event_type, aggregate_type, aggregate_id, aggregate_version, envelope_bytes)
			 VALUES ($1,$2,$3,$4,$5,$6,$7)`,
			rec.ID, rec.Subject, rec.EventType, rec.AggregateType, rec.AggregateID, 1, rec.EnvelopeBytes,
		); err == nil {
			t.Fatal("expected duplicate sys_outbox primary key rejected")
		}

		// SENDING 缺少 claim_token/locked_until 必须被 CHECK 拒绝。
		otherID, _ := event.NewEventID()
		if _, err := db.ExecContext(ctx,
			`INSERT INTO sys_outbox (id, subject, event_type, aggregate_type, aggregate_id, aggregate_version, envelope_bytes, status)
			 VALUES ($1,$2,$3,$4,$5,$6,$7,'SENDING')`,
			otherID, rec.Subject, rec.EventType, rec.AggregateType, rec.AggregateID, 1, rec.EnvelopeBytes,
		); err == nil {
			t.Fatal("expected SENDING without lease/claim_token rejected")
		}

		// SENT 缺少 sent_at 必须被 CHECK 拒绝。
		if _, err := db.ExecContext(ctx,
			`INSERT INTO sys_outbox (id, subject, event_type, aggregate_type, aggregate_id, aggregate_version, envelope_bytes, status)
			 VALUES ($1,$2,$3,$4,$5,$6,$7,'SENT')`,
			otherID, rec.Subject, rec.EventType, rec.AggregateType, rec.AggregateID, 1, rec.EnvelopeBytes,
		); err == nil {
			t.Fatal("expected SENT without sent_at rejected")
		}

		// 负版本与非法状态必须被 CHECK 拒绝。
		if _, err := db.ExecContext(ctx,
			`INSERT INTO sys_outbox (id, subject, event_type, aggregate_type, aggregate_id, aggregate_version, envelope_bytes)
			 VALUES ($1,$2,$3,$4,$5,-1,$6)`,
			otherID, rec.Subject, rec.EventType, rec.AggregateType, rec.AggregateID, rec.EnvelopeBytes,
		); err == nil {
			t.Fatal("expected negative aggregate_version rejected")
		}
	})

	// 6. sys_inbox 复合主键去重与 EffectHandler 字段完整性约束核验。
	t.Run("sys_inbox primary key and effect constraints", func(t *testing.T) {
		evtID, _ := event.NewEventID()
		res, err := db.ExecContext(ctx,
			`INSERT INTO sys_inbox (consumer_scope, event_id, handler_mode, status, processed_at)
			 VALUES ('authz.user_projection', $1, 'TRANSACTIONAL', 'DONE', now())
			 ON CONFLICT (consumer_scope, event_id) DO NOTHING`, evtID,
		)
		if err != nil {
			t.Fatalf("insert transactional inbox failed: %v", err)
		}
		if rows, _ := res.RowsAffected(); rows != 1 {
			t.Fatalf("expected 1 row affected, got %d", rows)
		}
		// 重复消费 ON CONFLICT DO NOTHING 返回 0 行且不中止事务。
		res, err = db.ExecContext(ctx,
			`INSERT INTO sys_inbox (consumer_scope, event_id, handler_mode, status, processed_at)
			 VALUES ('authz.user_projection', $1, 'TRANSACTIONAL', 'DONE', now())
			 ON CONFLICT (consumer_scope, event_id) DO NOTHING`, evtID,
		)
		if err != nil {
			t.Fatalf("duplicate inbox ON CONFLICT failed: %v", err)
		}
		if rows, _ := res.RowsAffected(); rows != 0 {
			t.Fatalf("expected 0 rows affected on conflict, got %d", rows)
		}

		// EFFECT 缺少必填恢复字段必须被 CHECK 拒绝。
		effID, _ := event.NewEventID()
		if _, err := db.ExecContext(ctx,
			`INSERT INTO sys_inbox (consumer_scope, event_id, handler_mode, status, claim_token, locked_until)
			 VALUES ('notify.email', $1, 'EFFECT', 'PROCESSING', 1, now() + interval '30 seconds')`, effID,
		); err == nil {
			t.Fatal("expected EFFECT row missing required recovery fields rejected")
		}

		// 完整 EFFECT 落盘通过。
		if _, err := db.ExecContext(ctx,
			`INSERT INTO sys_inbox (
				consumer_scope, event_id, handler_mode, status, claim_token, locked_until,
				effect_key, request_digest, effect_request, effect_port_id, effect_schema_version, recovery_policy
			 ) VALUES (
				'notify.email', $1, 'EFFECT', 'PROCESSING', 1, now() + interval '30 seconds',
				'notify.email:disabled:send:u1', 'sha256:abc', $2, 'smtp.default', 1, 'PAUSE_FOR_VERIFICATION'
			 )`, effID, []byte(`{"to":"u1@example.com"}`),
		); err != nil {
			t.Fatalf("insert valid EFFECT inbox row failed: %v", err)
		}
	})

	// 7. sys_event_quarantine 与重驱命令审计幂等表约束核验。
	t.Run("sys_event_quarantine and command audit constraints", func(t *testing.T) {
		qID, _ := event.NewEventID()
		evtID, _ := event.NewEventID()
		recKey, err := quarantine.EventRecoveryKey(evtID)
		if err != nil {
			t.Fatalf("EventRecoveryKey failed: %v", err)
		}

		// event_id 与 recovery_key 不一致必须被 CHECK 拒绝。
		if _, err := db.ExecContext(ctx,
			`INSERT INTO sys_event_quarantine (
				id, consumer_scope, recovery_key, event_id, origin_ref, subject,
				raw_payload, safe_headers, payload_digest, reason_code, status
			 ) VALUES ($1,'authz.user_projection','origin:wrong',$2,'it_m1:FF_IT_M1_EVENTS:1:1','evt.it_m1.firefly_it.user.disabled.v1.t1',
			 $3,'{}'::jsonb,'sha256:p1','DECODE_ERROR','QUARANTINED')`,
			qID, evtID, []byte("raw"),
		); err == nil {
			t.Fatal("expected mismatched event_id and recovery_key rejected")
		}

		// 合法 QUARANTINED 记录落盘。
		if _, err := db.ExecContext(ctx,
			`INSERT INTO sys_event_quarantine (
				id, consumer_scope, recovery_key, event_id, origin_ref, subject,
				raw_payload, safe_headers, payload_digest, reason_code, status
			 ) VALUES ($1,'authz.user_projection',$2,$3,'it_m1:FF_IT_M1_EVENTS:1:1','evt.it_m1.firefly_it.user.disabled.v1.t1',
			 $4,'{"region":"cn"}'::jsonb,'sha256:p1','BUDGET_EXHAUSTED','QUARANTINED')`,
			qID, recKey, evtID, []byte("raw"),
		); err != nil {
			t.Fatalf("insert valid quarantine row failed: %v", err)
		}

		// (consumer_scope, recovery_key) 唯一约束拒绝重复隔离。
		dupQID, _ := event.NewEventID()
		if _, err := db.ExecContext(ctx,
			`INSERT INTO sys_event_quarantine (
				id, consumer_scope, recovery_key, event_id, origin_ref, subject,
				raw_payload, safe_headers, payload_digest, reason_code, status
			 ) VALUES ($1,'authz.user_projection',$2,$3,'it_m1:FF_IT_M1_EVENTS:1:2','evt.it_m1.firefly_it.user.disabled.v1.t1',
			 $4,'{}'::jsonb,'sha256:p1','BUDGET_EXHAUSTED','QUARANTINED')`,
			dupQID, recKey, evtID, []byte("raw"),
		); err == nil {
			t.Fatal("expected duplicate (consumer_scope, recovery_key) rejected")
		}

		// 写入受控重驱审计命令并将主表置为 RETRYING（待 Worker 领取，locked_until 允许为空）。
		cmdID, _ := event.NewEventID()
		if _, err := db.ExecContext(ctx,
			`INSERT INTO sys_event_quarantine_command (
				id, quarantine_id, command_idempotency_key, action, expected_status, expected_claim_token, actor_user_id, reason
			 ) VALUES ($1,$2,'redrive-op-001','REDRIVE','QUARANTINED',0,'ops-admin','fixed downstream bug')`,
			cmdID, qID,
		); err != nil {
			t.Fatalf("insert quarantine command audit failed: %v", err)
		}
		if _, err := db.ExecContext(ctx,
			`UPDATE sys_event_quarantine SET status = 'RETRYING', last_command_id = $1 WHERE id = $2`,
			cmdID, qID,
		); err != nil {
			t.Fatalf("transition quarantine to RETRYING failed: %v", err)
		}

		// 相同 command_idempotency_key 必须被唯一约束拒绝。
		cmdID2, _ := event.NewEventID()
		if _, err := db.ExecContext(ctx,
			`INSERT INTO sys_event_quarantine_command (
				id, quarantine_id, command_idempotency_key, action, expected_status, expected_claim_token, actor_user_id, reason
			 ) VALUES ($1,$2,'redrive-op-001','REDRIVE','QUARANTINED',0,'ops-admin','duplicate click')`,
			cmdID2, qID,
		); err == nil {
			t.Fatal("expected duplicate command_idempotency_key rejected")
		}

		// 外键 ON DELETE RESTRICT 防止误删仍有审计流水的隔离记录。
		if _, err := db.ExecContext(ctx, `DELETE FROM sys_event_quarantine WHERE id = $1`, qID); err == nil {
			t.Fatal("expected FK ON DELETE RESTRICT to reject deleting quarantine row with command audit")
		}
	})
	t.Run("v1 upgrade preserves existing command retry identity", func(t *testing.T) {
		// 仅在本轮独占 schema 内还原 v1，保留前面验证中已有的隔离与审批记录。
		for _, statement := range []string{
			`ALTER TABLE sys_event_quarantine DROP COLUMN target_consumer_scope`,
			`ALTER TABLE sys_event_quarantine_command DROP COLUMN target_consumer_scope`,
			`DELETE FROM sys_event_schema_migrations WHERE version = 2`,
		} {
			if _, err := db.ExecContext(ctx, statement); err != nil {
				t.Fatal(err)
			}
		}
		applied, err := migrations.Apply(ctx, db)
		if err != nil || len(applied) != 1 || applied[0].Version != 2 {
			t.Fatalf("v1 upgrade failed: applied=%+v err=%v", applied, err)
		}
		var quarantineID, originalID string
		if err := db.QueryRowContext(ctx, `SELECT quarantine_id, id FROM sys_event_quarantine_command WHERE command_idempotency_key = 'redrive-op-001'`).Scan(&quarantineID, &originalID); err != nil {
			t.Fatal(err)
		}
		store, err := quarantine.NewPGStore(db)
		if err != nil {
			t.Fatal(err)
		}
		command, err := store.RequestRedrive(ctx, quarantine.RedriveRequest{
			QuarantineID:          quarantineID,
			CommandIdempotencyKey: "redrive-op-001",
			ExpectedClaimToken:    0,
			ActorUserID:           "ops-admin",
			Reason:                "fixed downstream bug",
		})
		if err != nil || command.ID != originalID || command.TargetConsumerScope != "authz.user_projection" {
			t.Fatalf("historical command lost idempotency after upgrade: command=%+v err=%v", command, err)
		}
		record, err := store.GetByID(ctx, quarantineID)
		if err != nil || record.ConsumerScope != "authz.user_projection" || record.TargetConsumerScope != record.ConsumerScope || string(record.RawPayload) != "raw" {
			t.Fatalf("historical intake or payload changed: record=%+v err=%v", record, err)
		}
		if err := migrations.VerifyApplied(ctx, db); err != nil {
			t.Fatal(err)
		}
	})

}
