package outbox_test

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/outbox"
	"github.com/fireflycore/gormx/tx"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

type stubDBState struct {
	mu          sync.Mutex
	beginCount  int
	commitCount int
	rollbackCnt int
	execQueries []string
	execArgs    [][]driver.NamedValue
	commitErr   error
}

func (s *stubDBState) snapshot() (begins, commits, rollbacks int, queries []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	copied := make([]string, len(s.execQueries))
	copy(copied, s.execQueries)
	return s.beginCount, s.commitCount, s.rollbackCnt, copied
}

func (s *stubDBState) lastArgs() []driver.NamedValue {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.execArgs) == 0 {
		return nil
	}
	last := s.execArgs[len(s.execArgs)-1]
	copied := make([]driver.NamedValue, len(last))
	copy(copied, last)
	return copied
}

type stubConnector struct {
	state *stubDBState
}

func (c *stubConnector) Connect(context.Context) (driver.Conn, error) {
	return &stubConn{
		state: c.state,
	}, nil
}

func (c *stubConnector) Driver() driver.Driver {
	return stubDriver{}
}

type stubDriver struct{}

func (stubDriver) Open(string) (driver.Conn, error) {
	return nil, errors.New("stub driver requires sql.OpenDB")
}

type stubConn struct {
	state *stubDBState
}

func (c *stubConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("prepare not used in stub")
}

func (c *stubConn) Close() error {
	return nil
}

func (c *stubConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *stubConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	c.state.mu.Lock()
	defer c.state.mu.Unlock()
	c.state.beginCount++
	return &stubTx{
		state: c.state,
	}, nil
}

func (c *stubConn) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	c.state.mu.Lock()
	defer c.state.mu.Unlock()
	c.state.execQueries = append(c.state.execQueries, query)
	copied := make([]driver.NamedValue, len(args))
	copy(copied, args)
	c.state.execArgs = append(c.state.execArgs, copied)
	return driver.RowsAffected(1), nil
}

func (c *stubConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	c.state.mu.Lock()
	defer c.state.mu.Unlock()
	c.state.execQueries = append(c.state.execQueries, query)
	copied := make([]driver.NamedValue, len(args))
	copy(copied, args)
	c.state.execArgs = append(c.state.execArgs, copied)
	// 实体中的数据库时间默认值会使 GORM 使用 INSERT RETURNING。
	if _, returned, ok := strings.Cut(query, " RETURNING "); ok && strings.HasPrefix(query, `INSERT INTO "sys_outbox"`) {
		opening := strings.Index(query, "(")
		closing := strings.Index(query, ")")
		inserted := make(map[string]driver.Value)
		for i, column := range strings.Split(query[opening+1:closing], ",") {
			if i < len(args) {
				inserted[strings.Trim(column, ` "`)] = args[i].Value
			}
		}
		row := &stubReturnedRow{}
		for _, column := range strings.Split(returned, ",") {
			name := strings.Trim(column, ` "`)
			row.columns = append(row.columns, name)
			row.values = append(row.values, inserted[name])
		}
		return row, nil
	}
	return &stubEmptyRows{}, nil
}

type stubReturnedRow struct {
	columns []string
	values  []driver.Value
	done    bool
}

func (r *stubReturnedRow) Columns() []string { return r.columns }
func (r *stubReturnedRow) Close() error      { return nil }
func (r *stubReturnedRow) Next(dest []driver.Value) error {
	if r.done {
		return io.EOF
	}
	r.done = true
	copy(dest, r.values)
	return nil
}

func (c *stubConn) Ping(context.Context) error {
	return nil
}

type stubTx struct {
	state *stubDBState
	done  bool
}

func (t *stubTx) Commit() error {
	t.state.mu.Lock()
	defer t.state.mu.Unlock()
	if t.done {
		return sql.ErrTxDone
	}
	t.done = true
	if t.state.commitErr != nil {
		return t.state.commitErr
	}
	t.state.commitCount++
	return nil
}

func (t *stubTx) Rollback() error {
	t.state.mu.Lock()
	defer t.state.mu.Unlock()
	if t.done {
		return sql.ErrTxDone
	}
	t.done = true
	t.state.rollbackCnt++
	return nil
}

type stubEmptyRows struct{}

func (r *stubEmptyRows) Columns() []string {
	return []string{"id"}
}

func (r *stubEmptyRows) Close() error {
	return nil
}

func (r *stubEmptyRows) Next([]driver.Value) error {
	return io.EOF
}

func openStubGormDB(t testing.TB) (*gorm.DB, *stubDBState) {
	t.Helper()
	state := &stubDBState{}
	sqlDB := sql.OpenDB(&stubConnector{
		state: state,
	})
	t.Cleanup(func() {
		_ = sqlDB.Close()
	})
	db, err := gorm.Open(postgres.New(postgres.Config{
		Conn: sqlDB,
	}), &gorm.Config{
		DisableAutomaticPing: true,
		Logger:               gormlogger.Discard,
	})
	if err != nil {
		t.Fatalf("open stub gorm db: %v", err)
	}
	return db, state
}

func newTestBuilder(t testing.TB) *event.Builder {
	t.Helper()
	reg := event.NewRegistry()
	if err := reg.Register(event.EventDescriptor{
		EventType:            "lhdht.user.disabled.v1",
		MajorVersion:         1,
		Domain:               "user",
		EventName:            "disabled",
		Semantics:            event.SemanticsSnapshot,
		ScopePolicy:          event.ScopePolicyTenantOnly,
		AggregateType:        "app_user",
		MinAggregateKeyParts: 2,
	}); err != nil {
		t.Fatalf("register tenant event: %v", err)
	}
	if err := reg.Register(event.EventDescriptor{
		EventType:    "lhdht.system.config_updated.v1",
		MajorVersion: 1,
		Domain:       "system",
		EventName:    "config_updated",
		Semantics:    event.SemanticsSnapshot,
		ScopePolicy:  event.ScopePolicyGlobalOnly,
	}); err != nil {
		t.Fatalf("register global event: %v", err)
	}
	fixedNow := time.Date(2026, 12, 7, 14, 0, 0, 0, time.UTC)
	builder, err := event.NewBuilder(event.ProducerIdentity{
		Env:          "it_m1",
		ServiceAppId: "firefly_it",
	}, reg,
		event.WithExtensionWhitelist("region"),
		event.WithClock(func() time.Time {
			return fixedNow
		}),
	)
	if err != nil {
		t.Fatalf("new builder: %v", err)
	}
	return builder
}

func drainSignalCount(ch <-chan struct{}) int {
	count := 0
	for {
		select {
		case <-ch:
			count++
		default:
			return count
		}
	}
}

func TestStoreConstructionDoesNotAccessDB(t *testing.T) {
	if _, err := outbox.NewQueue(nil); !errors.Is(err, tx.ErrNilDB) {
		t.Fatalf("missing relay transaction manager: %v", err)
	}
	db, state := openStubGormDB(t)
	mgr, err := tx.NewManager(db)
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	builder := newTestBuilder(t)

	if _, err := outbox.NewStore(nil, builder); !errors.Is(err, outbox.ErrNilTxAccessor) {
		t.Fatalf("expected ErrNilTxAccessor, got %v", err)
	}
	if _, err := outbox.NewStore(mgr, nil); !errors.Is(err, outbox.ErrNilBuilder) {
		t.Fatalf("expected ErrNilBuilder, got %v", err)
	}

	if _, err := outbox.NewStore(mgr, builder); err != nil {
		t.Fatalf("NewStore failed: %v", err)
	}

	// 构造 Store 不得隐式访问数据库或执行 AutoMigrate。
	begins, commits, rollbacks, queries := state.snapshot()
	if begins != 0 || commits != 0 || rollbacks != 0 || len(queries) != 0 {
		t.Fatalf("NewStore must not touch DB: begins=%d commits=%d rollbacks=%d queries=%v", begins, commits, rollbacks, queries)
	}
}

func TestStoreAppendCommitRollbackAndNestedRollbackOnly(t *testing.T) {
	t.Run("commit writes business and outbox in same tx and wakes after outermost commit", func(t *testing.T) {
		db, state := openStubGormDB(t)
		mgr, err := tx.NewManager(db)
		if err != nil {
			t.Fatalf("new manager: %v", err)
		}
		builder := newTestBuilder(t)
		wakeup := outbox.NewWakeupSignal()
		store, err := outbox.NewStore(
			mgr,
			builder,
			outbox.WithNotifier(wakeup),
		)
		if err != nil {
			t.Fatalf("new store: %v", err)
		}

		// 验证业务层仅依赖 outbox.Outbox 小接口即可使用。
		var ob outbox.Outbox = store
		rawPayload := []byte(`{"user_id":"u1","active":false}`)

		err = mgr.InTx(context.Background(), func(txCtx context.Context) error {
			txDB, err := mgr.TxDB(txCtx)
			if err != nil {
				return err
			}
			if err := txDB.Exec("UPDATE app_users SET status = ? WHERE id = ?", "disabled", "u1").Error; err != nil {
				return err
			}
			if err := mgr.InTx(txCtx, func(innerCtx context.Context) error {
				return ob.Append(
					innerCtx,
					"lhdht.user.disabled.v1",
					rawPayload,
					outbox.WithTenant("tenant_1"),
					outbox.WithAggregate("app_user", "console:u1", 12),
					outbox.WithInvokeAppId("web-console"),
					outbox.WithActorUserId("admin-1"),
					outbox.WithExtension("region", "cn-northwest"),
				)
			}); err != nil {
				return err
			}
			// 内层返回时尚未提交，不得提前唤醒。
			if got := drainSignalCount(wakeup.C()); got != 0 {
				t.Fatalf("wakeup must not fire before outermost commit, got %d", got)
			}
			// 修改原 payload 切片不得影响已构建并落盘的事件。
			rawPayload[0] = 'X'
			return nil
		})
		if err != nil {
			t.Fatalf("InTx commit failed: %v", err)
		}

		if got := drainSignalCount(wakeup.C()); got != 1 {
			t.Fatalf("expected 1 wakeup signal after commit, got %d", got)
		}
		begins, commits, rollbacks, queries := state.snapshot()
		if begins != 1 || commits != 1 || rollbacks != 0 {
			t.Fatalf("unexpected tx counts: begins=%d commits=%d rollbacks=%d", begins, commits, rollbacks)
		}
		if len(queries) != 2 || !strings.Contains(queries[1], `"sys_outbox"`) {
			t.Fatalf("expected business SQL + sys_outbox insert in same tx, got %v", queries)
		}

		// 验证传入数据库驱动的 envelope_bytes 保持原始 payload，未受后续 rawPayload 改写影响。
		var persistedBytes []byte
		for _, arg := range state.lastArgs() {
			if b, ok := arg.Value.([]byte); ok && len(b) > 0 {
				persistedBytes = b
				break
			}
		}
		if len(persistedBytes) == 0 {
			t.Fatal("expected non-empty envelope_bytes argument")
		}
		decoded, err := event.UnmarshalEnvelope(persistedBytes)
		if err != nil {
			t.Fatalf("UnmarshalEnvelope failed: %v", err)
		}
		if !bytes.Equal(decoded.Payload, []byte(`{"user_id":"u1","active":false}`)) {
			t.Fatalf("payload mutated after Append: got %q", string(decoded.Payload))
		}
	})

	t.Run("business error rolls back both and does not wake", func(t *testing.T) {
		db, state := openStubGormDB(t)
		mgr, err := tx.NewManager(db)
		if err != nil {
			t.Fatalf("new manager: %v", err)
		}
		wakeup := outbox.NewWakeupSignal()
		store, err := outbox.NewStore(
			mgr,
			newTestBuilder(t),
			outbox.WithNotifier(wakeup),
		)
		if err != nil {
			t.Fatalf("new store: %v", err)
		}

		bizErr := errors.New("business invariant violated")
		err = mgr.InTx(context.Background(), func(txCtx context.Context) error {
			if err := store.Append(
				txCtx,
				"lhdht.user.disabled.v1",
				[]byte("p"),
				outbox.WithTenant("tenant_1"),
				outbox.WithAggregate("app_user", "console:u1", 1),
			); err != nil {
				return err
			}
			return bizErr
		})
		if !errors.Is(err, bizErr) {
			t.Fatalf("expected bizErr, got %v", err)
		}
		if got := drainSignalCount(wakeup.C()); got != 0 {
			t.Fatalf("rollback must not trigger wakeup, got %d", got)
		}
		begins, commits, rollbacks, _ := state.snapshot()
		if begins != 1 || commits != 0 || rollbacks != 1 {
			t.Fatalf("expected single rolled back tx, begins=%d commits=%d rollbacks=%d", begins, commits, rollbacks)
		}
	})

	t.Run("swallowed inner failure forces rollback-only and skips wakeup", func(t *testing.T) {
		db, state := openStubGormDB(t)
		mgr, err := tx.NewManager(db)
		if err != nil {
			t.Fatalf("new manager: %v", err)
		}
		wakeup := outbox.NewWakeupSignal()
		store, err := outbox.NewStore(
			mgr,
			newTestBuilder(t),
			outbox.WithNotifier(wakeup),
		)
		if err != nil {
			t.Fatalf("new store: %v", err)
		}

		innerErr := errors.New("inner repo failure")
		err = mgr.InTx(context.Background(), func(outerCtx context.Context) error {
			if err := store.Append(
				outerCtx,
				"lhdht.user.disabled.v1",
				[]byte("outer"),
				outbox.WithTenant("tenant_1"),
				outbox.WithAggregate("app_user", "console:u1", 1),
			); err != nil {
				return err
			}
			_ = mgr.InTx(outerCtx, func(innerCtx context.Context) error {
				if err := store.Append(
					innerCtx,
					"lhdht.user.disabled.v1",
					[]byte("inner"),
					outbox.WithTenant("tenant_1"),
					outbox.WithAggregate("app_user", "console:u1", 2),
				); err != nil {
					return err
				}
				return innerErr
			})
			// 外层吞错返回 nil，仍必须被 gormx/tx rollback-only 拒绝提交。
			return nil
		})
		if !errors.Is(err, tx.ErrRollbackOnly) || !errors.Is(err, innerErr) {
			t.Fatalf("expected ErrRollbackOnly wrapping innerErr, got %v", err)
		}
		if got := drainSignalCount(wakeup.C()); got != 0 {
			t.Fatalf("rollback-only must not trigger wakeup, got %d", got)
		}
		begins, commits, rollbacks, _ := state.snapshot()
		if begins != 1 || commits != 0 || rollbacks != 1 {
			t.Fatalf("expected rollback only, begins=%d commits=%d rollbacks=%d", begins, commits, rollbacks)
		}
	})
}

func TestStoreRejectsNoTxCrossDBExpiredAndTamperedPrepared(t *testing.T) {
	dbA, stateA := openStubGormDB(t)
	dbB, stateB := openStubGormDB(t)

	mgrA, err := tx.NewManager(dbA)
	if err != nil {
		t.Fatalf("new manager A: %v", err)
	}
	mgrB, err := tx.NewManager(dbB)
	if err != nil {
		t.Fatalf("new manager B: %v", err)
	}

	builder := newTestBuilder(t)
	wakeup := outbox.NewWakeupSignal()
	storeA, err := outbox.NewStore(
		mgrA,
		builder,
		outbox.WithNotifier(wakeup),
	)
	if err != nil {
		t.Fatalf("new store A: %v", err)
	}

	// 1. 无事务上下文必须拒绝，且无任何 SQL 旁路写入。
	err = storeA.Append(
		context.Background(),
		"lhdht.user.disabled.v1",
		[]byte("no-tx"),
		outbox.WithTenant("tenant_1"),
		outbox.WithAggregate("app_user", "console:u1", 1),
	)
	if !errors.Is(err, tx.ErrNoActiveTx) {
		t.Fatalf("expected tx.ErrNoActiveTx, got %v", err)
	}

	// 2. 跨库事务上下文必须拒绝，且 dbA 零写入。
	err = mgrB.InTx(context.Background(), func(txCtxB context.Context) error {
		appendErr := storeA.Append(
			txCtxB,
			"lhdht.user.disabled.v1",
			[]byte("cross-db"),
			outbox.WithTenant("tenant_1"),
			outbox.WithAggregate("app_user", "console:u1", 1),
		)
		if !errors.Is(appendErr, tx.ErrDBMismatch) {
			t.Fatalf("expected tx.ErrDBMismatch, got %v", appendErr)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("mgrB.InTx failed: %v", err)
	}

	// 3. 篡改 PreparedEvent 在活跃事务中也必须拒绝且不落盘。
	prepared, err := builder.Build("lhdht.user.disabled.v1", []byte("orig"), event.BuildInput{
		Scope: event.TenantScope("tenant_1"),
		Aggregate: event.AggregateRef{
			Type:    "app_user",
			Id:      "console:u1",
			Version: 1,
		},
	})
	if err != nil {
		t.Fatalf("builder.Build failed: %v", err)
	}
	prepared.Subject = strings.Replace(prepared.Subject, ".tenant_1", ".tenant_2", 1)

	var expiredCommittedCtx context.Context
	err = mgrA.InTx(context.Background(), func(txCtxA context.Context) error {
		expiredCommittedCtx = txCtxA
		if err := storeA.AppendPrepared(txCtxA, prepared); !errors.Is(err, event.ErrEnvelopeMismatch) {
			t.Fatalf("expected ErrEnvelopeMismatch for tampered PreparedEvent, got %v", err)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("mgrA commit failed: %v", err)
	}

	// 4. 已提交的过期事务上下文必须拒绝。
	err = storeA.Append(
		expiredCommittedCtx,
		"lhdht.user.disabled.v1",
		[]byte("expired-commit"),
		outbox.WithTenant("tenant_1"),
		outbox.WithAggregate("app_user", "console:u1", 2),
	)
	if !errors.Is(err, tx.ErrTxExpired) {
		t.Fatalf("expected tx.ErrTxExpired after commit, got %v", err)
	}

	// 5. 已回滚的过期事务上下文必须拒绝。
	var expiredRolledBackCtx context.Context
	_ = mgrA.InTx(context.Background(), func(txCtxA context.Context) error {
		expiredRolledBackCtx = txCtxA
		return errors.New("abort")
	})
	err = storeA.Append(
		expiredRolledBackCtx,
		"lhdht.user.disabled.v1",
		[]byte("expired-rollback"),
		outbox.WithTenant("tenant_1"),
		outbox.WithAggregate("app_user", "console:u1", 3),
	)
	if !errors.Is(err, tx.ErrTxExpired) {
		t.Fatalf("expected tx.ErrTxExpired after rollback, got %v", err)
	}

	if got := drainSignalCount(wakeup.C()); got != 0 {
		t.Fatalf("rejected appends must never trigger wakeup, got %d", got)
	}
	_, _, _, queriesA := stateA.snapshot()
	_, _, _, queriesB := stateB.snapshot()
	if len(queriesA) != 0 || len(queriesB) != 0 {
		t.Fatalf("expected zero bypass SQL writes, queriesA=%v queriesB=%v", queriesA, queriesB)
	}
}

func TestStoreWakeupCoalescingNonBlockingAndOptionValidation(t *testing.T) {
	db, _ := openStubGormDB(t)
	var panicCaptured any
	mgr, err := tx.NewManager(
		db,
		tx.WithAfterCommitPanicHandler(func(_ context.Context, recovered any, _ []byte) {
			panicCaptured = recovered
		}),
	)
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	builder := newTestBuilder(t)
	wakeup := outbox.NewWakeupSignal()
	store, err := outbox.NewStore(
		mgr,
		builder,
		outbox.WithNotifier(wakeup),
	)
	if err != nil {
		t.Fatalf("new store: %v", err)
	}

	// 预先填满容量为 1 的唤醒通道，连续提交多次事务不得阻塞且最终合并为 1 个信号。
	wakeup.Notify()
	done := make(chan error, 1)
	go func() {
		for i := uint64(1); i <= 5; i++ {
			err := mgr.InTx(context.Background(), func(txCtx context.Context) error {
				return store.Append(
					txCtx,
					"lhdht.system.config_updated.v1",
					[]byte("cfg"),
					outbox.WithGlobalScope(),
					outbox.WithAggregate("system_config", "global", i),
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
	case <-time.After(2 * time.Second):
		t.Fatal("commit blocked on full wakeup signal")
	}
	if got := drainSignalCount(wakeup.C()); got != 1 {
		t.Fatalf("expected coalesced single signal, got %d", got)
	}

	// 选项冲突与非法选项校验。
	err = mgr.InTx(context.Background(), func(txCtx context.Context) error {
		if err := store.Append(
			txCtx,
			"lhdht.user.disabled.v1",
			[]byte("p"),
			outbox.WithTenant("t1"),
			outbox.WithGlobalScope(),
		); !errors.Is(err, outbox.ErrConflictingOption) {
			t.Fatalf("expected ErrConflictingOption, got %v", err)
		}
		if err := store.Append(
			txCtx,
			"lhdht.user.disabled.v1",
			[]byte("p"),
			outbox.WithTenant("t1"),
			outbox.WithAggregate("app_user", "console:u1", 1),
			outbox.WithExtension("", "v"),
		); !errors.Is(err, outbox.ErrInvalidOption) {
			t.Fatalf("expected ErrInvalidOption, got %v", err)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("option validation tx failed: %v", err)
	}

	// 唤醒器自身 panic 必须被 gormx/tx AfterCommit 隔离，绝不让已提交事务表现成失败。
	panicStore, err := outbox.NewStore(
		mgr,
		builder,
		outbox.WithNotifier(outbox.NotifierFunc(func() {
			panic("notifier crashed")
		})),
	)
	if err != nil {
		t.Fatalf("new panic store: %v", err)
	}
	err = mgr.InTx(context.Background(), func(txCtx context.Context) error {
		return panicStore.Append(
			txCtx,
			"lhdht.user.disabled.v1",
			[]byte("p"),
			outbox.WithTenant("t1"),
			outbox.WithAggregate("app_user", "console:u1", 1),
		)
	})
	if err != nil {
		t.Fatalf("committed tx must still return nil when notifier panics, got %v", err)
	}
	if panicCaptured != "notifier crashed" {
		t.Fatalf("expected notifier panic captured by gormx/tx, got %v", panicCaptured)
	}
}

// 通过内存驱动测量构建事件到 Outbox 写入的完整 Go 开销，不计 PostgreSQL 网络耗时。
func BenchmarkAppendWithId(b *testing.B) {
	db, state := openStubGormDB(b)
	manager, err := tx.NewManager(db)
	if err != nil {
		b.Fatal(err)
	}
	store, err := outbox.NewStore(manager, newTestBuilder(b))
	if err != nil {
		b.Fatal(err)
	}
	payload := make([]byte, 64<<10)
	b.ReportAllocs()
	b.SetBytes(int64(len(payload)))
	err = manager.InRootTx(b.Context(), func(ctx context.Context) error {
		for b.Loop() {
			if _, err := store.AppendWithId(ctx, "lhdht.user.disabled.v1", payload,
				outbox.WithTenant("tenant_1"), outbox.WithAggregate("app_user", "tenant_1:user", 1)); err != nil {
				return err
			}
			state.execArgs = state.execArgs[:0]
			state.execQueries = state.execQueries[:0]
		}
		return nil
	})
	if err != nil {
		b.Fatal(err)
	}
}
