//go:build integration

package outbox_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/migrations"
	"github.com/fireflycore/go-event-driven/outbox"
	"github.com/fireflycore/gormx/tx"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

type remotePGNode struct {
	host       string
	port       uint16
	database   string
	user       string
	password   string
	caCert     string
	clientCert string
	clientKey  string
}

type remoteDualPGConfig struct {
	primary   remotePGNode
	secondary remotePGNode
}

type businessOrder struct {
	ID       string `gorm:"column:id;type:text;primaryKey"`
	TenantID string `gorm:"column:tenant_id;type:text;not null"`
	Status   string `gorm:"column:status;type:text;not null"`
	Version  int64  `gorm:"column:version;type:bigint;not null"`
}

func (businessOrder) TableName() string {
	return "it_business_orders"
}

func loadRemoteDualPGConfig(t *testing.T) remoteDualPGConfig {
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

	primary := remotePGNode{
		caCert:     caCert,
		clientCert: clientCert,
		clientKey:  clientKey,
	}
	secondary := remotePGNode{
		caCert:     caCert,
		clientCert: clientCert,
		clientKey:  clientKey,
	}

	primaryDSN := strings.TrimSpace(os.Getenv("FIREFLY_IT_PG_DSN"))
	secondaryDSN := strings.TrimSpace(os.Getenv("FIREFLY_IT_PG_SECONDARY_DSN"))

	if primaryDSN != "" || secondaryDSN != "" {
		if primaryDSN == "" {
			missing = append(missing, "FIREFLY_IT_PG_DSN")
		} else if err := parseDSNInto(primaryDSN, &primary); err != nil {
			missing = append(missing, "FIREFLY_IT_PG_DSN invalid: "+err.Error())
		}
		if secondaryDSN == "" {
			missing = append(missing, "FIREFLY_IT_PG_SECONDARY_DSN")
		} else if err := parseDSNInto(secondaryDSN, &secondary); err != nil {
			missing = append(missing, "FIREFLY_IT_PG_SECONDARY_DSN invalid: "+err.Error())
		}
	} else {
		addr := strings.TrimSpace(os.Getenv("FIREFLY_IT_PG_ADDR"))
		primaryDB := strings.TrimSpace(os.Getenv("FIREFLY_IT_PG_DB"))
		secondaryDB := strings.TrimSpace(os.Getenv("FIREFLY_IT_PG_SECONDARY_DB"))
		user := strings.TrimSpace(os.Getenv("FIREFLY_IT_PG_USER"))
		pass := os.Getenv("FIREFLY_IT_PG_PASSWORD")

		if addr == "" {
			missing = append(missing, "FIREFLY_IT_PG_ADDR (or FIREFLY_IT_PG_DSN)")
		} else {
			host, port, err := splitAddr(addr)
			if err != nil {
				missing = append(missing, "FIREFLY_IT_PG_ADDR invalid: "+err.Error())
			} else {
				primary.host = host
				primary.port = port
				secondary.host = host
				secondary.port = port
			}
		}
		if primaryDB == "" {
			missing = append(missing, "FIREFLY_IT_PG_DB (or FIREFLY_IT_PG_DSN)")
		}
		if secondaryDB == "" {
			missing = append(missing, "FIREFLY_IT_PG_SECONDARY_DB (or FIREFLY_IT_PG_SECONDARY_DSN)")
		}
		if user == "" {
			missing = append(missing, "FIREFLY_IT_PG_USER (or FIREFLY_IT_PG_DSN)")
		}
		if pass == "" {
			missing = append(missing, "FIREFLY_IT_PG_PASSWORD (or FIREFLY_IT_PG_DSN)")
		}
		primary.database = primaryDB
		primary.user = user
		primary.password = pass
		secondary.database = secondaryDB
		secondary.user = user
		secondary.password = pass
	}

	if len(missing) > 0 {
		t.Fatalf("missing remote dual PostgreSQL integration test configuration (refusing to fallback or skip): %s", strings.Join(missing, "; "))
	}
	if primary.host == secondary.host && primary.port == secondary.port && primary.database == secondary.database {
		t.Fatalf("primary and secondary databases must be distinct: %s:%d/%s", primary.host, primary.port, primary.database)
	}

	return remoteDualPGConfig{
		primary:   primary,
		secondary: secondary,
	}
}

func splitAddr(addr string) (string, uint16, error) {
	h, p, err := net.SplitHostPort(addr)
	if err != nil {
		return addr, 5432, nil
	}
	var parsedPort uint16
	if _, err := fmt.Sscanf(p, "%d", &parsedPort); err != nil || parsedPort == 0 {
		return "", 0, errors.New("invalid port")
	}
	return h, parsedPort, nil
}

func parseDSNInto(raw string, node *remotePGNode) error {
	if strings.HasPrefix(raw, "postgres://") || strings.HasPrefix(raw, "postgresql://") {
		u, err := url.Parse(raw)
		if err != nil {
			return err
		}
		node.host = u.Hostname()
		node.port = 5432
		if p := u.Port(); p != "" {
			if _, err := fmt.Sscanf(p, "%d", &node.port); err != nil || node.port == 0 {
				return errors.New("invalid port in DSN")
			}
		}
		node.database = strings.TrimPrefix(u.Path, "/")
		if u.User != nil {
			node.user = u.User.Username()
			node.password, _ = u.User.Password()
		}
		if node.host == "" || node.database == "" || node.user == "" {
			return errors.New("host, database, and user are required")
		}
		return nil
	}

	parsed, err := pgx.ParseConfig(raw)
	if err != nil {
		return err
	}
	node.host = parsed.Host
	node.port = parsed.Port
	node.database = parsed.Database
	node.user = parsed.User
	node.password = parsed.Password
	if node.host == "" || node.database == "" || node.user == "" {
		return errors.New("host, database, and user are required")
	}
	return nil
}

func openRemoteSQLDB(t *testing.T, node remotePGNode, searchPath string) *sql.DB {
	t.Helper()

	caPEM, err := os.ReadFile(node.caCert)
	if err != nil {
		t.Fatalf("read ca cert: %v", err)
	}
	caPool := x509.NewCertPool()
	if !caPool.AppendCertsFromPEM(caPEM) {
		t.Fatal("append ca cert failed")
	}
	clientCert, err := tls.LoadX509KeyPair(node.clientCert, node.clientKey)
	if err != nil {
		t.Fatalf("load client keypair: %v", err)
	}

	connCfg, err := pgx.ParseConfig(fmt.Sprintf("host=%s port=%d dbname=%s user=%s sslmode=require TimeZone=UTC",
		node.host, node.port, node.database, node.user))
	if err != nil {
		t.Fatalf("parse pgx config: %v", err)
	}
	connCfg.Password = node.password
	connCfg.TLSConfig = &tls.Config{
		RootCAs:      caPool,
		Certificates: []tls.Certificate{clientCert},
		ServerName:   node.host,
		MinVersion:   tls.VersionTLS12,
	}
	if searchPath != "" {
		connCfg.RuntimeParams["search_path"] = searchPath
	}

	db := stdlib.OpenDB(*connCfg)
	db.SetMaxOpenConns(4)
	db.SetMaxIdleConns(2)
	t.Cleanup(func() {
		_ = db.Close()
	})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		t.Fatalf("ping remote postgres %s:%d/%s: %v", node.host, node.port, node.database, err)
	}
	return db
}

func openIsolatedSchemaDB(t *testing.T, ctx context.Context, node remotePGNode, schemaPrefix string) (*gorm.DB, *sql.DB, string) {
	t.Helper()

	adminSQL := openRemoteSQLDB(t, node, "")
	schemaName := fmt.Sprintf("%s_%d", schemaPrefix, time.Now().UnixNano())
	if _, err := adminSQL.ExecContext(ctx, fmt.Sprintf(`CREATE SCHEMA %s`, schemaName)); err != nil {
		t.Fatalf("create isolated schema %s on %s: %v", schemaName, node.database, err)
	}
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cleanupCancel()
		if _, err := adminSQL.ExecContext(cleanupCtx, fmt.Sprintf(`DROP SCHEMA IF EXISTS %s CASCADE`, schemaName)); err != nil {
			t.Errorf("cleanup schema %s on %s failed: %v", schemaName, node.database, err)
		}
	})

	sqlDB := openRemoteSQLDB(t, node, schemaName)
	if _, err := migrations.Apply(ctx, sqlDB); err != nil {
		t.Fatalf("apply migrations on %s.%s: %v", node.database, schemaName, err)
	}
	if _, err := sqlDB.ExecContext(ctx, `
		CREATE TABLE it_business_orders (
			id        TEXT   PRIMARY KEY,
			tenant_id TEXT   NOT NULL,
			status    TEXT   NOT NULL,
			version   BIGINT NOT NULL CHECK (version > 0)
		)
	`); err != nil {
		t.Fatalf("create business test table on %s.%s: %v", node.database, schemaName, err)
	}

	gormDB, err := gorm.Open(postgres.New(postgres.Config{
		Conn: sqlDB,
	}), &gorm.Config{
		Logger: gormlogger.Discard,
	})
	if err != nil {
		t.Fatalf("open gorm on %s.%s: %v", node.database, schemaName, err)
	}
	return gormDB, sqlDB, schemaName
}

func countTableRows(t *testing.T, db *gorm.DB, tableName string) int64 {
	t.Helper()
	var n int64
	if err := db.Table(tableName).Count(&n).Error; err != nil {
		t.Fatalf("count %s failed: %v", tableName, err)
	}
	return n
}

func TestRemotePostgreSQLTransactionalOutbox(t *testing.T) {
	cfg := loadRemoteDualPGConfig(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	dbA, sqlA, schemaA := openIsolatedSchemaDB(t, ctx, cfg.primary, "it_outbox_a")
	dbB, _, schemaB := openIsolatedSchemaDB(t, ctx, cfg.secondary, "it_outbox_b")

	var pgVersion string
	if err := sqlA.QueryRowContext(ctx, `SELECT version()`).Scan(&pgVersion); err != nil {
		t.Fatalf("query version failed: %v", err)
	}
	t.Logf("connected primary=%s(%s) secondary=%s(%s) version=%q",
		cfg.primary.database, schemaA, cfg.secondary.database, schemaB, pgVersion)

	mgrA, err := tx.NewManager(dbA)
	if err != nil {
		t.Fatalf("new manager A: %v", err)
	}
	mgrB, err := tx.NewManager(dbB)
	if err != nil {
		t.Fatalf("new manager B: %v", err)
	}

	reg := event.NewRegistry()
	desc := event.EventDescriptor{
		EventType:            "lhdht.order.created.v1",
		MajorVersion:         1,
		Domain:               "order",
		EventName:            "created",
		Semantics:            event.SemanticsSnapshot,
		ScopePolicy:          event.ScopePolicyTenantOnly,
		AggregateType:        "app_order",
		MinAggregateKeyParts: 2,
	}
	if err := reg.Register(desc); err != nil {
		t.Fatalf("register descriptor: %v", err)
	}
	builder, err := event.NewBuilder(event.ProducerIdentity{
		Env:          "it_m1",
		ServiceAppID: "firefly_it",
	}, reg,
		event.WithExtensionWhitelist("region"),
	)
	if err != nil {
		t.Fatalf("new builder: %v", err)
	}

	wakeup := outbox.NewWakeupSignal()
	storeA, err := outbox.NewStore(
		mgrA,
		builder,
		outbox.WithNotifier(wakeup),
	)
	if err != nil {
		t.Fatalf("new store A: %v", err)
	}

	t.Run("business write and outbox commit atomically with roundtrip fidelity", func(t *testing.T) {
		drainSignalCount(wakeup.C())

		payload, err := json.Marshal(struct {
			OrderID string `json:"order_id"`
			Status  string `json:"status"`
		}{
			OrderID: "ord-1001",
			Status:  "created",
		})
		if err != nil {
			t.Fatalf("marshal payload: %v", err)
		}

		prepared, err := builder.Build("lhdht.order.created.v1", payload, event.BuildInput{
			Scope: event.TenantScope("tenant_alpha"),
			Aggregate: event.AggregateRef{
				Type:    "app_order",
				ID:      "console:ord-1001",
				Version: 1,
			},
			Attribution: event.Attribution{
				InvokeAppID: "gateway-web",
				ActorUserID: "actor-7",
				TraceID:     "0123456789abcdef0123456789abcdef",
				SpanID:      "0123456789abcdef",
			},
			Extensions: map[string]string{
				"region": "cn-northwest",
			},
		})
		if err != nil {
			t.Fatalf("builder.Build: %v", err)
		}

		err = mgrA.InTx(ctx, func(txCtx context.Context) error {
			txDB, err := mgrA.TxDB(txCtx)
			if err != nil {
				return err
			}
			order := businessOrder{
				ID:       "ord-1001",
				TenantID: "tenant_alpha",
				Status:   "created",
				Version:  1,
			}
			if err := txDB.Create(&order).Error; err != nil {
				return err
			}
			return storeA.AppendPrepared(txCtx, prepared)
		})
		if err != nil {
			t.Fatalf("commit failed: %v", err)
		}

		if got := drainSignalCount(wakeup.C()); got != 1 {
			t.Fatalf("expected 1 wakeup signal after commit, got %d", got)
		}

		var persistedOrder businessOrder
		if err := dbA.Where("id = ?", "ord-1001").First(&persistedOrder).Error; err != nil {
			t.Fatalf("load persisted order: %v", err)
		}
		if persistedOrder.Version != 1 || persistedOrder.Status != "created" {
			t.Fatalf("unexpected persisted order: %+v", persistedOrder)
		}

		var rec outbox.Record
		if err := dbA.Where("id = ?", prepared.EventID).First(&rec).Error; err != nil {
			t.Fatalf("load persisted outbox record: %v", err)
		}
		if rec.ID != prepared.EventID ||
			rec.Subject != prepared.Subject ||
			rec.EventType != prepared.EventType ||
			rec.AggregateType != prepared.AggregateType ||
			rec.AggregateID != prepared.AggregateID ||
			rec.AggregateVersion != 1 ||
			rec.Status != outbox.StatusPending ||
			rec.ClaimToken != 0 ||
			!bytes.Equal(rec.EnvelopeBytes, prepared.EnvelopeBytes) {
			t.Fatalf("persisted outbox record differs from built event: %+v", rec)
		}

		decodedEnv, err := event.UnmarshalEnvelope(rec.EnvelopeBytes)
		if err != nil {
			t.Fatalf("UnmarshalEnvelope failed: %v", err)
		}
		if err := event.ValidateEnvelopeBinding(decodedEnv, desc, rec.Subject); err != nil {
			t.Fatalf("ValidateEnvelopeBinding failed: %v", err)
		}
		if !bytes.Equal(decodedEnv.Payload, payload) {
			t.Fatalf("roundtrip payload mismatch: got %q want %q", string(decodedEnv.Payload), string(payload))
		}
	})

	t.Run("business error rolls back both business row and outbox row without wakeup", func(t *testing.T) {
		drainSignalCount(wakeup.C())
		ordersBefore := countTableRows(t, dbA, "it_business_orders")
		outboxBefore := countTableRows(t, dbA, outbox.TableName)

		bizErr := errors.New("downstream quota denied")
		err := mgrA.InTx(ctx, func(txCtx context.Context) error {
			txDB, err := mgrA.TxDB(txCtx)
			if err != nil {
				return err
			}
			order := businessOrder{
				ID:       "ord-rollback",
				TenantID: "tenant_alpha",
				Status:   "pending",
				Version:  1,
			}
			if err := txDB.Create(&order).Error; err != nil {
				return err
			}
			if err := storeA.Append(
				txCtx,
				"lhdht.order.created.v1",
				[]byte(`{"order_id":"ord-rollback"}`),
				outbox.WithTenant("tenant_alpha"),
				outbox.WithAggregate("app_order", "console:ord-rollback", 1),
			); err != nil {
				return err
			}
			return bizErr
		})
		if !errors.Is(err, bizErr) {
			t.Fatalf("expected bizErr, got %v", err)
		}
		if got := drainSignalCount(wakeup.C()); got != 0 {
			t.Fatalf("rollback must not wake relay, got %d", got)
		}
		if got := countTableRows(t, dbA, "it_business_orders"); got != ordersBefore {
			t.Fatalf("expected orders rolled back: before=%d after=%d", ordersBefore, got)
		}
		if got := countTableRows(t, dbA, outbox.TableName); got != outboxBefore {
			t.Fatalf("expected outbox rolled back: before=%d after=%d", outboxBefore, got)
		}
	})

	t.Run("swallowed nested tx failure rolls back all writes and skips wakeup", func(t *testing.T) {
		drainSignalCount(wakeup.C())
		ordersBefore := countTableRows(t, dbA, "it_business_orders")
		outboxBefore := countTableRows(t, dbA, outbox.TableName)

		innerErr := errors.New("inner nested step failed")
		err := mgrA.InTx(ctx, func(outerCtx context.Context) error {
			outerDB, err := mgrA.TxDB(outerCtx)
			if err != nil {
				return err
			}
			if err := outerDB.Create(&businessOrder{
				ID:       "ord-outer-1",
				TenantID: "tenant_alpha",
				Status:   "created",
				Version:  1,
			}).Error; err != nil {
				return err
			}
			if err := storeA.Append(
				outerCtx,
				"lhdht.order.created.v1",
				[]byte(`{"order_id":"ord-outer-1"}`),
				outbox.WithTenant("tenant_alpha"),
				outbox.WithAggregate("app_order", "console:ord-outer-1", 1),
			); err != nil {
				return err
			}

			_ = mgrA.InTx(outerCtx, func(innerCtx context.Context) error {
				innerDB, err := mgrA.TxDB(innerCtx)
				if err != nil {
					return err
				}
				if err := innerDB.Create(&businessOrder{
					ID:       "ord-inner-dirty",
					TenantID: "tenant_alpha",
					Status:   "dirty",
					Version:  2,
				}).Error; err != nil {
					return err
				}
				if err := storeA.Append(
					innerCtx,
					"lhdht.order.created.v1",
					[]byte(`{"order_id":"ord-inner-dirty"}`),
					outbox.WithTenant("tenant_alpha"),
					outbox.WithAggregate("app_order", "console:ord-inner-dirty", 2),
				); err != nil {
					return err
				}
				return innerErr
			})

			// 外层吞掉内层错误继续写业务并尝试返回 nil。
			if err := outerDB.Create(&businessOrder{
				ID:       "ord-outer-after-swallow",
				TenantID: "tenant_alpha",
				Status:   "should-rollback",
				Version:  3,
			}).Error; err != nil {
				return err
			}
			return nil
		})

		if !errors.Is(err, tx.ErrRollbackOnly) || !errors.Is(err, innerErr) {
			t.Fatalf("expected ErrRollbackOnly wrapping innerErr, got %v", err)
		}
		if got := drainSignalCount(wakeup.C()); got != 0 {
			t.Fatalf("rollback-only must not wake relay, got %d", got)
		}
		if got := countTableRows(t, dbA, "it_business_orders"); got != ordersBefore {
			t.Fatalf("expected all nested/outer business rows rolled back: before=%d after=%d", ordersBefore, got)
		}
		if got := countTableRows(t, dbA, outbox.TableName); got != outboxBefore {
			t.Fatalf("expected all nested/outer outbox rows rolled back: before=%d after=%d", outboxBefore, got)
		}
	})

	t.Run("no-tx, cross-DB, and expired tx contexts rejected with zero bypass writes", func(t *testing.T) {
		drainSignalCount(wakeup.C())
		outboxABefore := countTableRows(t, dbA, outbox.TableName)
		outboxBBefore := countTableRows(t, dbB, outbox.TableName)

		// 1. 无事务
		if err := storeA.Append(
			ctx,
			"lhdht.order.created.v1",
			[]byte(`{"case":"no-tx"}`),
			outbox.WithTenant("tenant_alpha"),
			outbox.WithAggregate("app_order", "console:ord-notx", 1),
		); !errors.Is(err, tx.ErrNoActiveTx) {
			t.Fatalf("expected ErrNoActiveTx, got %v", err)
		}

		// 2. 跨库：在 firefly_event_it_b 事务中调用绑定 firefly_event_it 的 storeA
		err := mgrB.InTx(ctx, func(txCtxB context.Context) error {
			if err := storeA.Append(
				txCtxB,
				"lhdht.order.created.v1",
				[]byte(`{"case":"cross-db"}`),
				outbox.WithTenant("tenant_alpha"),
				outbox.WithAggregate("app_order", "console:ord-cross", 1),
			); !errors.Is(err, tx.ErrDBMismatch) {
				t.Fatalf("expected ErrDBMismatch, got %v", err)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("mgrB.InTx failed: %v", err)
		}

		// 3. 过期事务：提交后与回滚后
		var committedCtx context.Context
		if err := mgrA.InTx(ctx, func(txCtxA context.Context) error {
			committedCtx = txCtxA
			return nil
		}); err != nil {
			t.Fatalf("empty commit tx failed: %v", err)
		}
		if err := storeA.Append(
			committedCtx,
			"lhdht.order.created.v1",
			[]byte(`{"case":"expired-commit"}`),
			outbox.WithTenant("tenant_alpha"),
			outbox.WithAggregate("app_order", "console:ord-exp1", 1),
		); !errors.Is(err, tx.ErrTxExpired) {
			t.Fatalf("expected ErrTxExpired for committed ctx, got %v", err)
		}

		var rolledBackCtx context.Context
		_ = mgrA.InTx(ctx, func(txCtxA context.Context) error {
			rolledBackCtx = txCtxA
			return errors.New("abort")
		})
		if err := storeA.Append(
			rolledBackCtx,
			"lhdht.order.created.v1",
			[]byte(`{"case":"expired-rollback"}`),
			outbox.WithTenant("tenant_alpha"),
			outbox.WithAggregate("app_order", "console:ord-exp2", 1),
		); !errors.Is(err, tx.ErrTxExpired) {
			t.Fatalf("expected ErrTxExpired for rolled-back ctx, got %v", err)
		}

		if got := drainSignalCount(wakeup.C()); got != 0 {
			t.Fatalf("rejected contexts must not trigger wakeup, got %d", got)
		}
		if got := countTableRows(t, dbA, outbox.TableName); got != outboxABefore {
			t.Fatalf("primary DB had unexpected bypass outbox writes: before=%d after=%d", outboxABefore, got)
		}
		if got := countTableRows(t, dbB, outbox.TableName); got != outboxBBefore {
			t.Fatalf("secondary DB had unexpected bypass outbox writes: before=%d after=%d", outboxBBefore, got)
		}
	})

	t.Run("full wakeup signal never blocks real commits and coalesces notifications", func(t *testing.T) {
		drainSignalCount(wakeup.C())
		// 预先塞满信号通道。
		wakeup.Notify()

		outboxBefore := countTableRows(t, dbA, outbox.TableName)
		done := make(chan error, 1)
		go func() {
			for i := 1; i <= 3; i++ {
				err := mgrA.InTx(ctx, func(txCtx context.Context) error {
					return storeA.Append(
						txCtx,
						"lhdht.order.created.v1",
						[]byte(fmt.Sprintf(`{"seq":%d}`, i)),
						outbox.WithTenant("tenant_alpha"),
						outbox.WithAggregate("app_order", fmt.Sprintf("console:ord-wake-%d", i), uint64(i)),
					)
				})
				if err != nil {
					done <- err
					return
				}
			}
			done <- nil
		}()

		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("commits with full wakeup signal failed: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("real PostgreSQL commit blocked on full wakeup channel")
		}

		if got := drainSignalCount(wakeup.C()); got != 1 {
			t.Fatalf("expected coalesced single signal, got %d", got)
		}
		if got := countTableRows(t, dbA, outbox.TableName); got != outboxBefore+3 {
			t.Fatalf("expected 3 committed outbox rows: before=%d after=%d", outboxBefore, got)
		}
	})
}
