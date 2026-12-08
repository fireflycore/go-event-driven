//go:build integration

package adapter_test

import (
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
	"sync"
	"testing"
	"time"

	"github.com/fireflycore/go-event-driven/adapter"
	"github.com/fireflycore/go-event-driven/consumer"
	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/migrations"
	"github.com/fireflycore/go-event-driven/natsjs"
	"github.com/fireflycore/go-event-driven/outbox"
	"github.com/fireflycore/go-event-driven/quarantine"
	"github.com/fireflycore/go-event-driven/relay"
	"github.com/fireflycore/go-micro/app"
	"github.com/fireflycore/go-micro/logger"
	"github.com/fireflycore/go-micro/service"
	"github.com/fireflycore/gormx/tx"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

type bridgeITConfig struct {
	pgHost       string
	pgPort       uint16
	pgDB         string
	pgUser       string
	pgPassword   string
	pgCACert     string
	pgClientCert string
	pgClientKey  string

	natsURL      string
	natsStream   string
	natsConsumer string
	natsEnv      string
	natsProvider string
	natsPubCfg   natsjs.ClientConfig
	natsConsCfg  natsjs.ClientConfig
}

func loadBridgeITConfig(t *testing.T) bridgeITConfig {
	t.Helper()
	var missing []string

	pgCertDir := strings.TrimSpace(os.Getenv("FIREFLY_IT_PG_CERT_DIR"))
	pgCA := strings.TrimSpace(os.Getenv("FIREFLY_IT_PG_CA_CERT"))
	pgCert := strings.TrimSpace(os.Getenv("FIREFLY_IT_PG_CLIENT_CERT"))
	pgKey := strings.TrimSpace(os.Getenv("FIREFLY_IT_PG_CLIENT_KEY"))
	if pgCertDir != "" {
		if pgCA == "" {
			pgCA = filepath.Join(pgCertDir, "ca.pem")
		}
		if pgCert == "" {
			pgCert = filepath.Join(pgCertDir, "client.pem")
		}
		if pgKey == "" {
			pgKey = filepath.Join(pgCertDir, "client-key.pem")
		}
	}

	natsURL := strings.TrimSpace(os.Getenv("FIREFLY_IT_NATS_URL"))
	natsStream := strings.TrimSpace(os.Getenv("FIREFLY_IT_NATS_STREAM"))
	natsConsumer := strings.TrimSpace(os.Getenv("FIREFLY_IT_NATS_CONSUMER"))
	natsEnv := strings.TrimSpace(os.Getenv("FIREFLY_IT_NATS_ENV"))
	if natsEnv == "" {
		natsEnv = "it_m1"
	}
	natsProvider := strings.TrimSpace(os.Getenv("FIREFLY_IT_NATS_PROVIDER_APP_ID"))
	if natsProvider == "" {
		natsProvider = "firefly_it"
	}
	natsCertDir := strings.TrimSpace(os.Getenv("FIREFLY_IT_NATS_CERT_DIR"))
	natsCA := strings.TrimSpace(os.Getenv("FIREFLY_IT_NATS_CA_CERT"))
	pubCert := strings.TrimSpace(os.Getenv("FIREFLY_IT_NATS_PUBLISHER_CERT"))
	pubKey := strings.TrimSpace(os.Getenv("FIREFLY_IT_NATS_PUBLISHER_KEY"))
	pubCredsPath := strings.TrimSpace(os.Getenv("FIREFLY_IT_NATS_PUBLISHER_CREDS"))
	consCert := strings.TrimSpace(os.Getenv("FIREFLY_IT_NATS_CONSUMER_CERT"))
	consKey := strings.TrimSpace(os.Getenv("FIREFLY_IT_NATS_CONSUMER_KEY"))
	consCredsPath := strings.TrimSpace(os.Getenv("FIREFLY_IT_NATS_CONSUMER_CREDS"))
	if natsCertDir != "" {
		if natsCA == "" {
			natsCA = filepath.Join(natsCertDir, "ca.pem")
		}
		if pubCert == "" {
			pubCert = filepath.Join(natsCertDir, "publisher.pem")
		}
		if pubKey == "" {
			pubKey = filepath.Join(natsCertDir, "publisher-key.pem")
		}
		if pubCredsPath == "" {
			pubCredsPath = filepath.Join(natsCertDir, "publisher.json")
		}
		if consCert == "" {
			consCert = filepath.Join(natsCertDir, "consumer.pem")
		}
		if consKey == "" {
			consKey = filepath.Join(natsCertDir, "consumer-key.pem")
		}
		if consCredsPath == "" {
			consCredsPath = filepath.Join(natsCertDir, "consumer.json")
		}
	}

	req := func(name, val string) string {
		val = strings.TrimSpace(val)
		if val == "" {
			missing = append(missing, name)
		}
		return val
	}

	pgHost := strings.TrimSpace(os.Getenv("FIREFLY_IT_PG_HOST"))
	pgPortRaw := strings.TrimSpace(os.Getenv("FIREFLY_IT_PG_PORT"))
	if addr := strings.TrimSpace(os.Getenv("FIREFLY_IT_PG_ADDR")); addr != "" && (pgHost == "" || pgPortRaw == "") {
		h, p, splitErr := net.SplitHostPort(addr)
		if splitErr != nil {
			t.Fatalf("invalid FIREFLY_IT_PG_ADDR=%q: %v", addr, splitErr)
		}
		if pgHost == "" {
			pgHost = h
		}
		if pgPortRaw == "" {
			pgPortRaw = p
		}
	}
	pgHost = req("FIREFLY_IT_PG_ADDR (or FIREFLY_IT_PG_HOST)", pgHost)
	pgPortRaw = req("FIREFLY_IT_PG_ADDR (or FIREFLY_IT_PG_PORT)", pgPortRaw)
	pgDB := req("FIREFLY_IT_PG_DB", os.Getenv("FIREFLY_IT_PG_DB"))
	pgUser := req("FIREFLY_IT_PG_USER", os.Getenv("FIREFLY_IT_PG_USER"))
	pgPassword := req("FIREFLY_IT_PG_PASSWORD", os.Getenv("FIREFLY_IT_PG_PASSWORD"))
	pgCA = req("FIREFLY_IT_PG_CA_CERT", pgCA)
	pgCert = req("FIREFLY_IT_PG_CLIENT_CERT", pgCert)
	pgKey = req("FIREFLY_IT_PG_CLIENT_KEY", pgKey)

	natsURL = req("FIREFLY_IT_NATS_URL", natsURL)
	natsStream = req("FIREFLY_IT_NATS_STREAM", natsStream)
	natsConsumer = req("FIREFLY_IT_NATS_CONSUMER", natsConsumer)
	natsCA = req("FIREFLY_IT_NATS_CA_CERT", natsCA)
	pubCert = req("FIREFLY_IT_NATS_PUBLISHER_CERT", pubCert)
	pubKey = req("FIREFLY_IT_NATS_PUBLISHER_KEY", pubKey)
	consCert = req("FIREFLY_IT_NATS_CONSUMER_CERT", consCert)
	consKey = req("FIREFLY_IT_NATS_CONSUMER_KEY", consKey)

	var pgPort uint16
	if pgPortRaw != "" {
		var p int
		if _, err := fmt.Sscanf(pgPortRaw, "%d", &p); err != nil || p <= 0 || p > 65535 {
			t.Fatalf("invalid FIREFLY_IT_PG_PORT=%q", pgPortRaw)
		}
		pgPort = uint16(p)
	}

	if len(missing) > 0 {
		t.Fatalf("missing required remote integration test env vars: %s", strings.Join(missing, ", "))
	}

	hostLower := strings.ToLower(pgHost)
	if hostLower == "localhost" || hostLower == "127.0.0.1" || hostLower == "::1" {
		t.Fatalf("remote PG integration test forbids localhost target: %s", pgHost)
	}
	u, err := url.Parse(natsURL)
	if err != nil {
		t.Fatalf("invalid FIREFLY_IT_NATS_URL: %v", err)
	}
	natsHostLower := strings.ToLower(u.Hostname())
	if natsHostLower == "localhost" || natsHostLower == "127.0.0.1" || natsHostLower == "::1" {
		t.Fatalf("remote NATS integration test forbids localhost target: %s", natsURL)
	}

	pubCreds := loadNATSCreds(t, pubCredsPath, "FIREFLY_IT_NATS_PUBLISHER_USER", "FIREFLY_IT_NATS_PUBLISHER_PASSWORD", "FIREFLY_IT_NATS_PUBLISHER_INBOX_PREFIX")
	consCreds := loadNATSCreds(t, consCredsPath, "FIREFLY_IT_NATS_CONSUMER_USER", "FIREFLY_IT_NATS_CONSUMER_PASSWORD", "FIREFLY_IT_NATS_CONSUMER_INBOX_PREFIX")

	return bridgeITConfig{
		pgHost:       pgHost,
		pgPort:       pgPort,
		pgDB:         pgDB,
		pgUser:       pgUser,
		pgPassword:   pgPassword,
		pgCACert:     pgCA,
		pgClientCert: pgCert,
		pgClientKey:  pgKey,
		natsURL:      natsURL,
		natsStream:   natsStream,
		natsConsumer: natsConsumer,
		natsEnv:      natsEnv,
		natsProvider: natsProvider,
		natsPubCfg: natsjs.ClientConfig{
			URL:         natsURL,
			Name:        "firefly-microbridge-it-pub",
			Credentials: pubCreds,
			TLS: natsjs.TLSConfig{
				CACertPath:     natsCA,
				ClientCertPath: pubCert,
				ClientKeyPath:  pubKey,
			},
		},
		natsConsCfg: natsjs.ClientConfig{
			URL:         natsURL,
			Name:        "firefly-microbridge-it-cons",
			Credentials: consCreds,
			TLS: natsjs.TLSConfig{
				CACertPath:     natsCA,
				ClientCertPath: consCert,
				ClientKeyPath:  consKey,
			},
		},
	}
}

func loadNATSCreds(t *testing.T, path, userEnv, passEnv, inboxEnv string) natsjs.Credentials {
	t.Helper()
	var creds natsjs.Credentials
	if path != "" {
		loaded, err := natsjs.LoadCredentialsFile(path)
		if err != nil {
			t.Fatalf("load NATS credentials file %s: %v", path, err)
		}
		creds = loaded
	}
	if v := strings.TrimSpace(os.Getenv(userEnv)); v != "" {
		creds.User = v
	}
	if v := strings.TrimSpace(os.Getenv(passEnv)); v != "" {
		creds.Password = v
	}
	if v := strings.TrimSpace(os.Getenv(inboxEnv)); v != "" {
		creds.InboxPrefix = v
	}
	if err := creds.Validate(); err != nil {
		t.Fatalf("incomplete NATS credentials for %s/%s/%s: %v", userEnv, passEnv, inboxEnv, err)
	}
	return creds
}

func openBridgeTestSchema(t *testing.T, cfg bridgeITConfig) (*gorm.DB, *sql.DB, string) {
	t.Helper()
	caPEM, err := os.ReadFile(cfg.pgCACert)
	if err != nil {
		t.Fatalf("read PG CA cert: %v", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		t.Fatalf("parse PG CA cert failed")
	}
	clientCert, err := tls.LoadX509KeyPair(cfg.pgClientCert, cfg.pgClientKey)
	if err != nil {
		t.Fatalf("load PG client cert/key: %v", err)
	}
	tlsCfg := &tls.Config{
		MinVersion:   tls.VersionTLS12,
		RootCAs:      pool,
		Certificates: []tls.Certificate{clientCert},
		ServerName:   cfg.pgHost,
	}
	if ip := net.ParseIP(cfg.pgHost); ip != nil {
		tlsCfg.ServerName = cfg.pgHost
	}

	openWithSchema := func(schema string) *sql.DB {
		connCfg, err := pgx.ParseConfig("")
		if err != nil {
			t.Fatalf("pgx.ParseConfig: %v", err)
		}
		connCfg.Host = cfg.pgHost
		connCfg.Port = cfg.pgPort
		connCfg.Database = cfg.pgDB
		connCfg.User = cfg.pgUser
		connCfg.Password = cfg.pgPassword
		connCfg.TLSConfig = tlsCfg
		if schema != "" {
			connCfg.RuntimeParams["search_path"] = schema
		}
		db := stdlib.OpenDB(*connCfg)
		db.SetMaxOpenConns(8)
		db.SetMaxIdleConns(4)
		return db
	}

	schema := fmt.Sprintf("microbridge_it_%d", time.Now().UTC().UnixNano())
	adminDB := openWithSchema("")
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, _ = adminDB.ExecContext(ctx, fmt.Sprintf(`DROP SCHEMA IF EXISTS %s CASCADE`, schema))
		_ = adminDB.Close()
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := adminDB.ExecContext(ctx, fmt.Sprintf(`CREATE SCHEMA %s`, schema)); err != nil {
		t.Fatalf("create isolated schema %s: %v", schema, err)
	}

	sqlDB := openWithSchema(schema)
	t.Cleanup(func() { _ = sqlDB.Close() })
	gormDB, err := gorm.Open(
		postgres.New(postgres.Config{
			Conn: sqlDB,
		}),
		&gorm.Config{
			Logger: gormlogger.Default.LogMode(gormlogger.Silent),
		},
	)
	if err != nil {
		t.Fatalf("gorm.Open: %v", err)
	}
	return gormDB, sqlDB, schema
}

type bridgeProjection struct {
	AggregateKey string    `gorm:"column:aggregate_key;primaryKey"`
	Version      int64     `gorm:"column:version;not null"`
	Status       string    `gorm:"column:status;not null"`
	UpdatedAt    time.Time `gorm:"column:updated_at;not null"`
}

func (bridgeProjection) TableName() string {
	return "it_microbridge_user_projection"
}

func TestGoMicroBridgeEndToEndPostgresAndNATS(t *testing.T) {
	cfg := loadBridgeITConfig(t)
	gormDB, sqlDB, _ := openBridgeTestSchema(t, cfg)
	ctx := context.Background()

	// 1. 启动门控校验：迁移未执行前，Runtime.Start 必须拒绝拉起任何后台 Worker。
	precheckFailRT, err := adapter.NewRuntime(
		adapter.RuntimeConfig{
			GracePeriod:     5 * time.Second,
			PrecheckTimeout: 5 * time.Second,
		},
		adapter.WithPrecheck("migrations", adapter.MigrationsPrecheck(sqlDB)),
	)
	if err != nil {
		t.Fatalf("NewRuntime precheck gate: %v", err)
	}
	if err := precheckFailRT.Start(ctx); !errors.Is(err, adapter.ErrPrecheckFailed) || !errors.Is(err, migrations.ErrSchemaMigrationsTableMissing) {
		t.Fatalf("expected ErrPrecheckFailed wrapping ErrSchemaMigrationsTableMissing before Apply, got %v", err)
	}

	// 2. 显式执行版本化迁移并建业务投影表。
	if _, err := migrations.Apply(ctx, sqlDB); err != nil {
		t.Fatalf("migrations.Apply: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `
		CREATE TABLE it_microbridge_user_projection (
			aggregate_key TEXT        PRIMARY KEY,
			version       BIGINT      NOT NULL,
			status        TEXT        NOT NULL,
			updated_at    TIMESTAMPTZ NOT NULL
		)`); err != nil {
		t.Fatalf("create projection table: %v", err)
	}

	// 3. 配置 OTel InMemory Trace Exporter 与 Manual Metric Reader。
	spanExp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(spanExp))
	defer func() { _ = tp.Shutdown(context.Background()) }()

	metricReader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(metricReader))
	defer func() { _ = mp.Shutdown(context.Background()) }()

	srvLog := logger.NewServerLogger(zap.NewNop())

	// 4. 连接真实 NATS JetStream（发布者 + 消费者独立 mTLS/最小 ACL 账号）。
	pubNC, pubJS, err := natsjs.Connect(cfg.natsPubCfg)
	if err != nil {
		t.Fatalf("connect NATS publisher: %v", err)
	}
	consNC, consJS, err := natsjs.Connect(cfg.natsConsCfg)
	if err != nil {
		pubNC.Close()
		t.Fatalf("connect NATS consumer: %v", err)
	}

	subjectPrefix := fmt.Sprintf("evt.%s.%s.", cfg.natsEnv, cfg.natsProvider)
	natsPub, err := natsjs.NewPublisher(pubJS, natsjs.DefaultPublisherConfig(cfg.natsStream, subjectPrefix))
	if err != nil {
		t.Fatalf("NewPublisher: %v", err)
	}
	pullCons, err := natsjs.NewPullConsumer(consJS, natsjs.DefaultConsumerConfig(cfg.natsStream, cfg.natsConsumer, cfg.natsEnv))
	if err != nil {
		t.Fatalf("NewPullConsumer: %v", err)
	}

	// 5. 装配事件契约、adapter.OutboxAdapter、Relay、Consumer（带 Trace Link）、Quarantine 与 Metrics。
	identity, err := adapter.ProducerIdentityFromAppConfig(&app.Config{
		Id:  cfg.natsProvider,
		Env: cfg.natsEnv,
	})
	if err != nil {
		t.Fatalf("ProducerIdentityFromAppConfig: %v", err)
	}

	eventType := "it.microbridge.bridge_test.v1"
	reg := event.NewRegistry()
	if err := reg.Register(event.EventDescriptor{
		EventType:    eventType,
		Domain:       "microbridge",
		EventName:    "bridge_test",
		MajorVersion: 1,
		Semantics:    event.SemanticsSnapshot,
		ScopePolicy:  event.ScopePolicyTenantOnly,
	}); err != nil {
		t.Fatalf("register event descriptor: %v", err)
	}
	builder, err := event.NewBuilder(identity, reg)
	if err != nil {
		t.Fatalf("NewBuilder: %v", err)
	}

	txMgr, err := tx.NewManager(gormDB)
	if err != nil {
		t.Fatalf("tx.NewManager: %v", err)
	}
	wakeup := outbox.NewWakeupSignal()
	rawOutbox, err := outbox.NewStore(txMgr, builder, outbox.WithNotifier(wakeup))
	if err != nil {
		t.Fatalf("outbox.NewStore: %v", err)
	}
	bridgedOutbox, err := adapter.NewOutboxAdapter(
		rawOutbox,
		adapter.WithExpectedServiceAppID(identity.ServiceAppID),
		adapter.WithOutboxTracer(tp.Tracer(adapter.TracerName)),
	)
	if err != nil {
		t.Fatalf("NewOutboxAdapter: %v", err)
	}

	pgQueue, err := outbox.NewPGQueue(sqlDB)
	if err != nil {
		t.Fatalf("outbox.NewPGQueue: %v", err)
	}
	qStore, err := quarantine.NewPGStore(sqlDB)
	if err != nil {
		t.Fatalf("quarantine.NewPGStore: %v", err)
	}
	inboxCounter, err := adapter.NewPGInboxStatusCounter(sqlDB)
	if err != nil {
		t.Fatalf("NewPGInboxStatusCounter: %v", err)
	}

	metrics, err := adapter.NewMetrics(adapter.MetricsConfig{
		Meter:           mp.Meter(adapter.TracerName),
		CollectInterval: 200 * time.Millisecond,
		CollectTimeout:  3 * time.Second,
		Logger:          srvLog,
		OutboxCounter:   pgQueue,
		InboxCounter:    inboxCounter,
		Quarantine:      qStore,
		Consumers: map[string]adapter.ConsumerStatsInspector{
			"snapshot": pullCons,
		},
	})
	if err != nil {
		t.Fatalf("NewMetrics: %v", err)
	}

	relayWorker, err := relay.NewWorker(
		pgQueue,
		natsPub,
		relay.Config{
			BatchSize:      16,
			PollInterval:   150 * time.Millisecond,
			LeaseDuration:  15 * time.Second,
			PublishTimeout: 5 * time.Second,
			MaxRetries:     3,
			GracePeriod:    5 * time.Second,
		},
		relay.WithWakeup(wakeup.C()),
		relay.WithHooks(adapter.NewRelayHooks(srvLog, metrics)),
	)
	if err != nil {
		t.Fatalf("relay.NewWorker: %v", err)
	}

	targetEventID, err := event.NewEventID()
	if err != nil {
		t.Fatalf("NewEventID: %v", err)
	}
	tenantID := fmt.Sprintf("gm_%d", time.Now().UTC().UnixNano())
	aggKey := fmt.Sprintf("%s:user-9001", identity.ServiceAppID)
	consumerScope := "it.microbridge.user.projection"

	var consumedMu sync.Mutex
	var consumedEnv *event.Envelope
	processedCh := make(chan struct{}, 1)

	tracedHandler, err := adapter.WrapTransactionalHandler(
		consumerScope,
		func(txCtx context.Context, env *event.Envelope) error {
			// 验证经过 WrapTransactionalHandler 包装后，gormx/tx 活跃事务句柄仍然完整可用。
			txDB, err := txMgr.TxDB(txCtx)
			if err != nil {
				return fmt.Errorf("txMgr.TxDB failed inside traced handler: %w", err)
			}
			var payload struct {
				Status string `json:"status"`
			}
			if err := json.Unmarshal(env.Payload, &payload); err != nil {
				return err
			}
			if err := txDB.Exec(`
				INSERT INTO it_microbridge_user_projection (aggregate_key, version, status, updated_at)
				VALUES (?, ?, ?, ?)
				ON CONFLICT (aggregate_key) DO UPDATE
				SET version = EXCLUDED.version,
				    status = EXCLUDED.status,
				    updated_at = EXCLUDED.updated_at
				WHERE it_microbridge_user_projection.version < EXCLUDED.version`,
				env.AggregateID,
				int64(env.AggregateVersion),
				payload.Status,
				time.Now().UTC(),
			).Error; err != nil {
				return err
			}
			if env.EventID == targetEventID {
				consumedMu.Lock()
				copyEnv := *env
				consumedEnv = &copyEnv
				consumedMu.Unlock()
			}
			return nil
		},
		adapter.WithConsumerTracer(tp.Tracer(adapter.TracerName)),
	)
	if err != nil {
		t.Fatalf("WrapTransactionalHandler: %v", err)
	}
	consumerHooks := adapter.NewConsumerHooks(srvLog, metrics)
	baseProcessed := consumerHooks.OnProcessed
	consumerHooks.OnProcessed = func(ctx context.Context, env *event.Envelope, delivery consumer.Delivery) {
		if baseProcessed != nil {
			baseProcessed(ctx, env, delivery)
		}
		// 只在业务/Inbox 提交及 ACK 后通知测试，不能用 Handler 返回前的信号推断提交。
		if env.EventID == targetEventID {
			select {
			case processedCh <- struct{}{}:
			default:
			}
		}
	}

	consRunner, err := consumer.NewRunner(
		pullCons,
		reg,
		txMgr,
		consumer.Config{
			BatchSize:      16,
			FetchMaxWait:   500 * time.Millisecond,
			RetryDelay:     500 * time.Millisecond,
			ProcessTimeout: 10 * time.Second,
			GracePeriod:    5 * time.Second,
		},
		[]consumer.RouteBinding{
			{
				Subscription: event.SubscriptionDescriptor{
					ConsumerScope: consumerScope,
					EventType:     eventType,
					HandlerMode:   event.HandlerModeTransactional,
				},
				AllowedEnv:          cfg.natsEnv,
				AllowedSourceAppIDs: []string{cfg.natsProvider},
				Handler:             tracedHandler,
			},
		},
		consumer.WithQuarantine(qStore, consumer.DefaultQuarantineConfig(consumerScope)),
		consumer.WithHooks(consumerHooks),
	)
	if err != nil {
		t.Fatalf("consumer.NewRunner: %v", err)
	}

	qWorker, err := quarantine.NewWorker(
		qStore,
		consRunner.ReplayQuarantined,
		quarantine.WorkerConfig{
			BatchSize:     8,
			PollInterval:  500 * time.Millisecond,
			LeaseDuration: 15 * time.Second,
			ReplayTimeout: 5 * time.Second,
			GracePeriod:   5 * time.Second,
		},
		quarantine.WithWorkerHooks(adapter.NewQuarantineWorkerHooks(srvLog, metrics)),
	)
	if err != nil {
		t.Fatalf("quarantine.NewWorker: %v", err)
	}

	// 6. 注册至 adapter.Runtime 托管生命周期（含三大只读预检与 LIFO 清理）。
	var closedConnOrder []string
	var closeMu sync.Mutex
	rt, err := adapter.NewRuntime(
		adapter.RuntimeConfig{
			GracePeriod:     8 * time.Second,
			PrecheckTimeout: 8 * time.Second,
			Logger:          srvLog,
		},
		adapter.WithPrecheck("migrations", adapter.MigrationsPrecheck(sqlDB)),
		adapter.WithPrecheck("nats_publisher", adapter.PublisherBindingPrecheck(natsPub)),
		adapter.WithPrecheck("nats_consumer", adapter.ConsumerBindingPrecheck(pullCons)),
		adapter.WithWorker("relay", relayWorker),
		adapter.WithWorker("consumer", consRunner),
		adapter.WithWorker("quarantine", qWorker),
		adapter.WithWorker("metrics", metrics),
		adapter.WithCleanup("nats_publisher_conn", func(context.Context) error {
			closeMu.Lock()
			closedConnOrder = append(closedConnOrder, "pub")
			closeMu.Unlock()
			pubNC.Close()
			return nil
		}),
		adapter.WithCleanup("nats_consumer_conn", func(context.Context) error {
			closeMu.Lock()
			closedConnOrder = append(closedConnOrder, "cons")
			closeMu.Unlock()
			consNC.Close()
			return nil
		}),
		adapter.WithCleanup("metrics_reg", func(context.Context) error {
			closeMu.Lock()
			closedConnOrder = append(closedConnOrder, "metrics")
			closeMu.Unlock()
			return metrics.Close()
		}),
	)
	if err != nil {
		t.Fatalf("NewRuntime: %v", err)
	}
	if err := rt.Start(ctx); err != nil {
		t.Fatalf("Runtime.Start failed: %v", err)
	}
	t.Cleanup(func() {
		if err := rt.Stop(context.Background()); err != nil {
			t.Errorf("runtime cleanup: %v", err)
		}
	})
	if rt.Status().State != adapter.StateRunning {
		t.Fatalf("expected Runtime StateRunning, got %+v", rt.Status())
	}

	// 7. 模拟带已验签 service.Context + 上游 RPC Span 的业务事务写入 Outbox。
	rpcCtx, rpcSpan := tp.Tracer("rpc-server").Start(ctx, "UserService.DisableUser")
	rpcCtx = service.WithContext(rpcCtx, &service.Context{
		ServiceAppId: identity.ServiceAppID,
		InvokeAppId:  "lhdht_gateway",
		UserContext: &service.UserContext{
			Session:  "top-secret-session-never-publish",
			UserId:   "operator-9001",
			AppId:    "web_console",
			TenantId: tenantID,
		},
	})

	err = txMgr.InTx(rpcCtx, func(txCtx context.Context) error {
		return bridgedOutbox.Append(
			txCtx,
			eventType,
			[]byte(`{"status":"DISABLED"}`),
			outbox.WithEventID(targetEventID),
			outbox.WithTenant(tenantID),
			outbox.WithAggregate("app_user", aggKey, 1),
			outbox.WithCorrelationID("corr-9001"),
		)
	})
	rpcSpan.End()
	if err != nil {
		t.Fatalf("InTx bridgedOutbox.Append failed: %v", err)
	}

	// 8. 等待真实 Relay -> NATS -> Consumer -> Inbox 全链路处理完成。
	select {
	case <-processedCh:
	case <-time.After(15 * time.Second):
		t.Fatalf("timed out waiting for bridged E2E event %s", targetEventID)
	}

	consumedMu.Lock()
	gotEnv := consumedEnv
	consumedMu.Unlock()
	if gotEnv == nil {
		t.Fatalf("expected consumed envelope")
	}
	if gotEnv.SourceAppID != identity.ServiceAppID || gotEnv.InvokeAppID != "lhdht_gateway" || gotEnv.ActorUserID != "operator-9001" {
		t.Fatalf("unexpected attribution on consumed envelope: %+v", gotEnv)
	}
	if gotEnv.CorrelationID != "corr-9001" {
		t.Fatalf("expected caller CorrelationID preserved, got %q", gotEnv.CorrelationID)
	}
	if gotEnv.TraceID == "" || gotEnv.SpanID == "" {
		t.Fatalf("expected W3C TraceID/SpanID propagated in envelope, got %+v", gotEnv)
	}

	// 核验数据库中原始 envelope_bytes 绝不含 Session。
	var storedBytes []byte
	if err := sqlDB.QueryRowContext(ctx, `SELECT envelope_bytes FROM sys_outbox WHERE id = $1`, targetEventID).Scan(&storedBytes); err != nil {
		t.Fatalf("query stored outbox bytes: %v", err)
	}
	if strings.Contains(string(storedBytes), "top-secret-session-never-publish") {
		t.Fatalf("stored outbox envelope_bytes leaked UserContext.Session")
	}

	// 核验投影表与 Inbox DONE 已落盘。
	var projStatus string
	var projVer int64
	if err := sqlDB.QueryRowContext(ctx, `SELECT status, version FROM it_microbridge_user_projection WHERE aggregate_key = $1`, aggKey).Scan(&projStatus, &projVer); err != nil {
		t.Fatalf("query projection: %v", err)
	}
	if projStatus != "DISABLED" || projVer != 1 {
		t.Fatalf("unexpected projection row: status=%q ver=%d", projStatus, projVer)
	}

	// 9. 核验 OTel Producer Span -> Consumer Span Link 完整衔接。
	spans := spanExp.GetSpans()
	var prodSpan, consSpan *tracetest.SpanStub
	for i := range spans {
		s := &spans[i]
		if s.SpanKind == trace.SpanKindProducer && s.Name == "event.outbox.append "+eventType {
			prodSpan = s
		}
		if s.SpanKind == trace.SpanKindConsumer && s.Name == "event.consume "+eventType {
			for _, attr := range s.Attributes {
				if attr.Key == "messaging.message.id" && attr.Value.AsString() == targetEventID {
					consSpan = s
					break
				}
			}
		}
	}
	if prodSpan == nil || consSpan == nil {
		t.Fatalf("expected both producer and consumer spans for %s; recorded=%d", targetEventID, len(spans))
	}
	if consSpan.Parent.IsValid() {
		t.Fatalf("consumer span must be new root, got parent %+v", consSpan.Parent)
	}
	if len(consSpan.Links) != 1 ||
		consSpan.Links[0].SpanContext.TraceID() != prodSpan.SpanContext.TraceID() ||
		consSpan.Links[0].SpanContext.SpanID() != prodSpan.SpanContext.SpanID() {
		t.Fatalf("consumer span link does not match producer span: links=%+v prod=%+v", consSpan.Links, prodSpan.SpanContext)
	}

	// 10. 额外种入 1 条 UNKNOWN inbox 与 1 条 DEAD outbox，验证 6 项 M1 OTel 指标实测采集。
	unknownEvtID, _ := event.NewEventID()
	deadEvtID, _ := event.NewEventID()
	now := time.Now().UTC()
	if _, err := sqlDB.ExecContext(ctx, `
		INSERT INTO sys_inbox (
			consumer_scope, event_id, handler_mode, status, claim_token, created_at, updated_at,
			effect_key, request_digest, effect_request, effect_port_id, effect_schema_version, recovery_policy
		) VALUES ($1, $2, 'EFFECT', 'UNKNOWN', 1, $3, $3, 'eff-1', 'digest-1', '\x01', 'smtp.v1', 1, 'PAUSE_FOR_VERIFICATION')`,
		consumerScope, unknownEvtID, now,
	); err != nil {
		t.Fatalf("seed UNKNOWN inbox row: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `
		INSERT INTO sys_outbox (
			id, subject, event_type, aggregate_type, aggregate_id, aggregate_version,
			envelope_bytes, status, claim_token, retry_count, next_retry_at, last_error, created_at
		) VALUES ($1, $2, $3, 'app_user', 'dead-key', 1, $4, 'DEAD', 1, 3, $5, 'simulated dead', $5)`,
		deadEvtID, "evt.it_m1.firefly_it.microbridge.bridge_test.v1.global", eventType, storedBytes, now,
	); err != nil {
		t.Fatalf("seed DEAD outbox row: %v", err)
	}

	snap, err := metrics.CollectOnce(ctx)
	if err != nil {
		t.Fatalf("metrics.CollectOnce failed: %v", err)
	}
	if snap.OutboxDead != 1 || snap.InboxUnknown != 1 {
		t.Fatalf("expected OutboxDead=1 and InboxUnknown=1, got %+v", snap)
	}
	if _, hasCons := snap.Consumers["snapshot"]; !hasCons {
		t.Fatalf("expected snapshot consumer stats in metrics snapshot: %+v", snap)
	}

	var rm metricdata.ResourceMetrics
	if err := metricReader.Collect(ctx, &rm); err != nil {
		t.Fatalf("metricReader.Collect failed: %v", err)
	}
	seenMetrics := map[string]bool{}
	for _, sm := range rm.ScopeMetrics {
		for _, met := range sm.Metrics {
			seenMetrics[met.Name] = true
		}
	}
	for _, required := range []string{
		"outbox_pending_count",
		"outbox_dead_count",
		"consumer_lag",
		"consumer_oldest_unacked_age",
		"inbox_unknown_count",
		"quarantine_open_count",
		"event_relay_published_total",
		"event_consumer_processed_total",
	} {
		if !seenMetrics[required] {
			t.Fatalf("expected OTel metric %q to be exported, seen=%v", required, seenMetrics)
		}
	}

	// 11. 优雅停机：所有 Worker 退出后，Cleanup 按 LIFO 逆序关闭指标与 NATS 连接。
	stopCtx, stopCancel := context.WithTimeout(ctx, 10*time.Second)
	defer stopCancel()
	if err := rt.Stop(stopCtx); err != nil {
		t.Fatalf("Runtime.Stop failed: %v", err)
	}
	if rt.Status().State != adapter.StateStopped {
		t.Fatalf("expected StateStopped after Stop, got %+v", rt.Status())
	}
	if !pubNC.IsClosed() || !consNC.IsClosed() {
		t.Fatalf("expected NATS connections closed during LIFO cleanup")
	}
	closeMu.Lock()
	orderStr := strings.Join(closedConnOrder, ",")
	closeMu.Unlock()
	if orderStr != "metrics,cons,pub" {
		t.Fatalf("expected LIFO cleanup order metrics,cons,pub, got %s", orderStr)
	}
}
