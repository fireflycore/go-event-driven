package consumer_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/fireflycore/go-event-driven/consumer"
	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/gormx/tx"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

type stubDelivery struct {
	subject    string
	data       []byte
	originRef  string
	deliveries uint64
	acked      bool
	naked      bool
	nakDelay   time.Duration
	termed     bool
	ackErr     error
	nakErr     error
}

func (d *stubDelivery) Subject() string            { return d.subject }
func (d *stubDelivery) Data() []byte               { return d.data }
func (d *stubDelivery) OriginRef() string          { return d.originRef }
func (d *stubDelivery) DeliveryCount() uint64      { return d.deliveries }
func (d *stubDelivery) Ack(context.Context) error  { d.acked = true; return d.ackErr }
func (d *stubDelivery) Term(context.Context) error { d.termed = true; return nil }
func (d *stubDelivery) InProgress(context.Context) error {
	return nil
}
func (d *stubDelivery) NakWithDelay(_ context.Context, delay time.Duration) error {
	d.naked = true
	d.nakDelay = delay
	return d.nakErr
}

type stubSource struct {
	mu      sync.Mutex
	batches [][]consumer.Delivery
}

func (s *stubSource) Fetch(context.Context, int, time.Duration) ([]consumer.Delivery, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.batches) == 0 {
		return nil, nil
	}
	next := s.batches[0]
	s.batches = s.batches[1:]
	return next, nil
}

// 轻量内存 SQL stub，仅用于离线验证 Runner 路由/身份/门控/ACK 与 NAK 分支。
type stubSQLState struct {
	mu                        sync.Mutex
	scope, eventId, eventType string
	token                     int64
}
type stubSQLConnector struct{ state *stubSQLState }

func (c stubSQLConnector) Connect(context.Context) (driver.Conn, error) {
	return stubSQLConn{state: c.state}, nil
}
func (stubSQLConnector) Driver() driver.Driver { return stubSQLDriver{} }

type stubSQLDriver struct{}

func (stubSQLDriver) Open(string) (driver.Conn, error) { return nil, errors.New("unused") }

type stubSQLConn struct{ state *stubSQLState }

func (stubSQLConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("unused") }
func (stubSQLConn) Close() error                        { return nil }
func (stubSQLConn) Begin() (driver.Tx, error)           { return stubSQLTx{}, nil }
func (stubSQLConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	return stubSQLTx{}, nil
}
func (c stubSQLConn) ExecContext(_ context.Context, q string, args []driver.NamedValue) (driver.Result, error) {
	c.state.mu.Lock()
	defer c.state.mu.Unlock()
	if strings.Contains(q, `SET "claim_token"`) {
		c.state.token = 1
	}
	return driver.RowsAffected(1), nil
}
func (c stubSQLConn) QueryContext(_ context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	c.state.mu.Lock()
	defer c.state.mu.Unlock()
	if strings.Contains(q, `INSERT INTO "sys_inbox"`) && len(args) >= 3 {
		c.state.scope, _ = args[0].Value.(string)
		c.state.eventId, _ = args[1].Value.(string)
		c.state.eventType, _ = args[2].Value.(string)
		c.state.token = 0
		return stubSQLRows{}, nil
	}
	if strings.Contains(q, "FROM sys_event_execution_attempt") {
		return &stubQueryRows{
			cols:   []string{"seq"},
			values: []driver.Value{int64(1)},
		}, nil
	}
	if strings.Contains(q, "sys_inbox") {
		return &stubQueryRows{
			cols:   []string{"consumer_scope", "event_id", "event_type", "handler_mode", "status", "claim_token", "result_revision"},
			values: []driver.Value{c.state.scope, c.state.eventId, c.state.eventType, "TRANSACTIONAL", "PROCESSING", c.state.token, int64(0)},
		}, nil
	}
	return stubSQLRows{}, nil
}

type stubQueryRows struct {
	cols   []string
	values []driver.Value
	done   bool
}

func (r *stubQueryRows) Columns() []string { return r.cols }
func (r *stubQueryRows) Close() error      { return nil }
func (r *stubQueryRows) Next(dst []driver.Value) error {
	if r.done {
		return io.EOF
	}
	r.done = true
	copy(dst, r.values)
	return nil
}

type stubSQLTx struct{}

func (stubSQLTx) Commit() error   { return nil }
func (stubSQLTx) Rollback() error { return nil }

type stubSQLRows struct{}

func (stubSQLRows) Columns() []string         { return []string{"ok"} }
func (stubSQLRows) Close() error              { return nil }
func (stubSQLRows) Next([]driver.Value) error { return io.EOF }

func newStubTxManager(t *testing.T) *tx.Manager {
	t.Helper()
	sqlDB := sql.OpenDB(stubSQLConnector{state: &stubSQLState{}})
	t.Cleanup(func() {
		_ = sqlDB.Close()
	})
	gormDB, err := gorm.Open(postgres.New(postgres.Config{
		Conn: sqlDB,
	}), &gorm.Config{
		DisableAutomaticPing: true,
		Logger:               gormlogger.Discard,
	})
	if err != nil {
		t.Fatalf("open stub gorm: %v", err)
	}
	mgr, err := tx.NewManager(gormDB)
	if err != nil {
		t.Fatalf("new tx manager: %v", err)
	}
	return mgr
}

func TestRunnerStartupCapabilityGates(t *testing.T) {
	reg := event.NewRegistry()
	for _, desc := range []event.EventDescriptor{
		{
			EventType:    "lhdht.user.disabled.v1",
			MajorVersion: 1,
			Domain:       "user",
			EventName:    "disabled",
			Semantics:    event.SemanticsSnapshot,
			ScopePolicy:  event.ScopePolicyTenantOnly,
		},
		{
			EventType:    "lhdht.role.grant_changed.v1",
			MajorVersion: 1,
			Domain:       "role",
			EventName:    "grant_changed",
			Semantics:    event.SemanticsDelta,
			ScopePolicy:  event.ScopePolicyTenantOnly,
		},
		{
			EventType:    "lhdht.policy.invalidated.v1",
			MajorVersion: 1,
			Domain:       "policy",
			EventName:    "invalidated",
			Semantics:    event.SemanticsInvalidation,
			ScopePolicy:  event.ScopePolicyTenantOnly,
		},
	} {
		if err := reg.Register(desc); err != nil {
			t.Fatalf("register %s: %v", desc.EventType, err)
		}
	}

	mgr := newStubTxManager(t)
	src := &stubSource{}
	noopHandler := func(context.Context, *event.Envelope) error { return nil }

	// 1. DELTA 缺少缺口恢复能力时拒绝，声明后允许装配。
	_, err := consumer.NewRunner(src, reg, mgr, consumer.DefaultConfig(), []consumer.RouteBinding{
		{
			Subscription: event.SubscriptionDescriptor{
				ConsumerScope: "authz.delta",
				EventType:     "lhdht.role.grant_changed.v1",
				HandlerMode:   event.HandlerModeTransactional,
				Capabilities: event.SubscriptionCapabilities{
					MaxDeliver: -1,
				},
			},
			AllowedEnv: "it_m1",
			Handler:    noopHandler,
		},
	})
	if !errors.Is(err, event.ErrMissingCapability) {
		t.Fatalf("expected ErrMissingCapability for DELTA without gap recovery, got %v", err)
	}
	if _, err := consumer.NewRunner(src, reg, mgr, consumer.DefaultConfig(), []consumer.RouteBinding{
		{
			Subscription: event.SubscriptionDescriptor{
				ConsumerScope: "authz.delta",
				EventType:     "lhdht.role.grant_changed.v1",
				HandlerMode:   event.HandlerModeTransactional,
				Capabilities: event.SubscriptionCapabilities{
					HasDeltaGapRecovery: true,
					MaxDeliver:          -1,
				},
			},
			AllowedEnv: "it_m1",
			Handler:    noopHandler,
		},
	}); err != nil {
		t.Fatalf("expected DELTA with gap recovery accepted, got %v", err)
	}

	// 2. INVALIDATION 具备水位快照端口能力后允许装配。
	if _, err = consumer.NewRunner(src, reg, mgr, consumer.DefaultConfig(), []consumer.RouteBinding{
		{
			Subscription: event.SubscriptionDescriptor{
				ConsumerScope: "authz.invalidation",
				EventType:     "lhdht.policy.invalidated.v1",
				HandlerMode:   event.HandlerModeTransactional,
				Capabilities: event.SubscriptionCapabilities{
					HasWatermarkedSnapshotPort: true,
					MaxDeliver:                 -1,
				},
			},
			AllowedEnv: "it_m1",
			Handler:    noopHandler,
		},
	}); err != nil {
		t.Fatalf("expected INVALIDATION with snapshot port accepted, got %v", err)
	}

	// 3. EFFECT 即使声明三项能力，当前 Runner 未装配 EffectRecoveryWorker，仍必须拒绝。
	_, err = consumer.NewRunner(src, reg, mgr, consumer.DefaultConfig(), []consumer.RouteBinding{
		{
			Subscription: event.SubscriptionDescriptor{
				ConsumerScope: "notify.email",
				EventType:     "lhdht.user.disabled.v1",
				HandlerMode:   event.HandlerModeEffect,
				Capabilities: event.SubscriptionCapabilities{
					HasEffectResultClassifier: true,
					HasEffectRecoveryPolicy:   true,
					HasEffectRecoveryExecutor: true,
					MaxDeliver:                -1,
				},
			},
			AllowedEnv: "it_m1",
			Handler:    noopHandler,
		},
	})
	if !errors.Is(err, consumer.ErrHandlerModeNotEnabled) {
		t.Fatalf("expected ErrHandlerModeNotEnabled for EFFECT, got %v", err)
	}

	// 4. 有限 MaxDeliver 缺少持久化 advisory 接收与原消息恢复必须拒绝。
	_, err = consumer.NewRunner(src, reg, mgr, consumer.DefaultConfig(), []consumer.RouteBinding{
		{
			Subscription: event.SubscriptionDescriptor{
				ConsumerScope: "authz.user_projection",
				EventType:     "lhdht.user.disabled.v1",
				HandlerMode:   event.HandlerModeTransactional,
				Capabilities: event.SubscriptionCapabilities{
					MaxDeliver: 5,
				},
			},
			AllowedEnv: "it_m1",
			Handler:    noopHandler,
		},
	})
	if !errors.Is(err, event.ErrMissingCapability) {
		t.Fatalf("expected ErrMissingCapability for finite MaxDeliver, got %v", err)
	}

	// 5. APPEND_FACT 无需 SNAPSHOT 跳旧语义即可装配。
	appendDesc := event.EventDescriptor{
		EventType:     "demo.audit.recorded.v1",
		MajorVersion:  1,
		Domain:        "audit",
		EventName:     "recorded",
		Semantics:     event.SemanticsAppendFact,
		ScopePolicy:   event.ScopePolicyAny,
		AggregateType: "audit",
	}
	if err := reg.Register(appendDesc); err != nil {
		t.Fatalf("register append_fact: %v", err)
	}
	if _, err := consumer.NewRunner(src, reg, mgr, consumer.DefaultConfig(), []consumer.RouteBinding{
		{
			Subscription: event.SubscriptionDescriptor{
				ConsumerScope: "audit.writer",
				EventType:     appendDesc.EventType,
				HandlerMode:   event.HandlerModeTransactional,
				Capabilities:  event.SubscriptionCapabilities{MaxDeliver: -1},
			},
			AllowedEnv: "it_m1",
			Handler:    noopHandler,
		},
	}); err != nil {
		t.Fatalf("expected APPEND_FACT accepted, got %v", err)
	}
}

func TestRunnerProcessDeliveryValidationAckNakAndPanic(t *testing.T) {
	reg := event.NewRegistry()
	if err := reg.Register(event.EventDescriptor{
		EventType:    "lhdht.user.disabled.v1",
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
		t.Fatalf("new builder: %v", err)
	}

	mgr := newStubTxManager(t)
	var handlerErr error
	shouldPanic := false
	processed := 0
	var capturedPanic any

	runner, err := consumer.NewRunner(
		&stubSource{},
		reg,
		mgr,
		consumer.Config{
			BatchSize:      4,
			FetchMaxWait:   time.Second,
			RetryDelay:     250 * time.Millisecond,
			ProcessTimeout: 5 * time.Second,
			GracePeriod:    2 * time.Second,
		},
		[]consumer.RouteBinding{
			{
				Subscription: event.SubscriptionDescriptor{
					ConsumerScope: "authz.user_projection",
					EventType:     "lhdht.user.disabled.v1",
					HandlerMode:   event.HandlerModeTransactional,
					Capabilities: event.SubscriptionCapabilities{
						MaxDeliver: -1,
					},
				},
				AllowedEnv: "it_m1",
				Handler: func(context.Context, *event.Envelope) error {
					if shouldPanic {
						panic("handler boom")
					}
					if handlerErr != nil {
						return handlerErr
					}
					processed++
					return nil
				},
			},
		},
		consumer.WithHooks(consumer.Hooks{
			OnPanic: func(_ context.Context, _ consumer.Delivery, recovered any, _ []byte) {
				capturedPanic = recovered
			},
		}),
	)
	if err != nil {
		t.Fatalf("NewRunner failed: %v", err)
	}

	prepared, err := builder.Build("lhdht.user.disabled.v1", []byte(`{"uid":"u1"}`), event.BuildInput{
		Scope: event.TenantScope("t1"),
		Aggregate: event.AggregateRef{
			Type:    "user",
			Id:      "u1",
			Version: 1,
		},
	})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}

	// 1. 正常消息处理成功并 ACK。
	okDelivery := &stubDelivery{
		subject:    prepared.Subject,
		data:       prepared.EnvelopeBytes,
		originRef:  "it_m1:FF_IT_M1_EVENTS:1:1",
		deliveries: 1,
	}
	if err := runner.ProcessDelivery(context.Background(), okDelivery); err != nil {
		t.Fatalf("ProcessDelivery valid failed: %v", err)
	}
	if !okDelivery.acked || okDelivery.naked || processed != 1 {
		t.Fatalf("expected acked and processed=1, got acked=%v naked=%v processed=%d", okDelivery.acked, okDelivery.naked, processed)
	}

	// 2. 不受信任的来源/环境拒绝并 NakWithDelay，绝不 ACK。
	untrustedBuilder, err := event.NewBuilder(event.ProducerIdentity{
		Env:          "prod",
		ServiceAppId: "firefly_it",
	}, reg)
	if err != nil {
		t.Fatalf("untrusted builder: %v", err)
	}
	wrongEnvPrepared, err := untrustedBuilder.Build("lhdht.user.disabled.v1", []byte(`{}`), event.BuildInput{
		Scope: event.TenantScope("t1"),
		Aggregate: event.AggregateRef{
			Type:    "user",
			Id:      "u1",
			Version: 2,
		},
	})
	if err != nil {
		t.Fatalf("Build wrong env: %v", err)
	}
	untrustedDelivery := &stubDelivery{
		subject:   wrongEnvPrepared.Subject,
		data:      wrongEnvPrepared.EnvelopeBytes,
		originRef: "it_m1:FF_IT_M1_EVENTS:1:2",
	}
	if err := runner.ProcessDelivery(context.Background(), untrustedDelivery); !errors.Is(err, consumer.ErrUntrustedOrigin) {
		t.Fatalf("expected ErrUntrustedOrigin, got %v", err)
	}
	if untrustedDelivery.acked || !untrustedDelivery.naked || untrustedDelivery.nakDelay != 250*time.Millisecond {
		t.Fatalf("untrusted delivery must NAK with delay, got ack=%v nak=%v delay=%s",
			untrustedDelivery.acked, untrustedDelivery.naked, untrustedDelivery.nakDelay)
	}

	// 3. Handler 返回错误 -> 不 ACK，执行 NakWithDelay。
	handlerErr = errors.New("temporary db error")
	failDelivery := &stubDelivery{
		subject:   prepared.Subject,
		data:      prepared.EnvelopeBytes,
		originRef: "it_m1:FF_IT_M1_EVENTS:1:3",
	}
	if err := runner.ProcessDelivery(context.Background(), failDelivery); !errors.Is(err, handlerErr) {
		t.Fatalf("expected handlerErr, got %v", err)
	}
	if failDelivery.acked || !failDelivery.naked {
		t.Fatalf("failed handler must NAK, not ACK")
	}
	handlerErr = nil

	// 4. Handler panic -> 捕获隔离并 NakWithDelay，不 ACK。
	shouldPanic = true
	panicDelivery := &stubDelivery{
		subject:   prepared.Subject,
		data:      prepared.EnvelopeBytes,
		originRef: "it_m1:FF_IT_M1_EVENTS:1:4",
	}
	if err := runner.ProcessDelivery(context.Background(), panicDelivery); err == nil {
		t.Fatal("expected error returned on handler panic")
	}
	if panicDelivery.acked || !panicDelivery.naked || capturedPanic != "handler boom" {
		t.Fatalf("handler panic must be recovered and NAKed, ack=%v nak=%v panic=%v",
			panicDelivery.acked, panicDelivery.naked, capturedPanic)
	}
}
