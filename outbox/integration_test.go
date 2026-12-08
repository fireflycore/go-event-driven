//go:build integration

package outbox_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/internal/testutil/eventtest"
	"github.com/fireflycore/go-event-driven/migrations"
	"github.com/fireflycore/go-event-driven/outbox"
	"github.com/fireflycore/gormx/tx"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

type remoteDualPGConfig struct {
	primary   eventtest.PostgresConfig
	secondary eventtest.PostgresConfig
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
	primary, secondary := eventtest.LoadPostgresPair(t)
	return remoteDualPGConfig{
		primary:   primary,
		secondary: secondary,
	}
}

func openIsolatedSchemaDB(t *testing.T, ctx context.Context, node eventtest.PostgresConfig, schemaPrefix string) (*gorm.DB, *sql.DB, string) {
	t.Helper()

	adminSQL := eventtest.OpenPostgres(t, node, "")
	schemaName := fmt.Sprintf("%s_%d", schemaPrefix, time.Now().UnixNano())
	if _, err := adminSQL.ExecContext(ctx, fmt.Sprintf(`CREATE SCHEMA %s`, schemaName)); err != nil {
		t.Fatalf("create isolated schema %s on %s: %v", schemaName, node.Database, err)
	}
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cleanupCancel()
		if _, err := adminSQL.ExecContext(cleanupCtx, fmt.Sprintf(`DROP SCHEMA IF EXISTS %s CASCADE`, schemaName)); err != nil {
			t.Errorf("cleanup schema %s on %s failed: %v", schemaName, node.Database, err)
		}
	})

	sqlDB := eventtest.OpenPostgres(t, node, schemaName)
	if _, err := migrations.Apply(ctx, sqlDB); err != nil {
		t.Fatalf("apply migrations on %s.%s: %v", node.Database, schemaName, err)
	}
	if _, err := sqlDB.ExecContext(ctx, `
		CREATE TABLE it_business_orders (
			id        TEXT   PRIMARY KEY,
			tenant_id TEXT   NOT NULL,
			status    TEXT   NOT NULL,
			version   BIGINT NOT NULL CHECK (version > 0)
		)
	`); err != nil {
		t.Fatalf("create business test table on %s.%s: %v", node.Database, schemaName, err)
	}

	gormDB, err := gorm.Open(postgres.New(postgres.Config{
		Conn: sqlDB,
	}), &gorm.Config{
		Logger: gormlogger.Discard,
	})
	if err != nil {
		t.Fatalf("open gorm on %s.%s: %v", node.Database, schemaName, err)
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
		cfg.primary.Database, schemaA, cfg.secondary.Database, schemaB, pgVersion)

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
