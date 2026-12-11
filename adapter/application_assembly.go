package adapter

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/fireflycore/go-event-driven/consumer"
	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/inbox"
	"github.com/fireflycore/go-event-driven/natsjs"
	"github.com/fireflycore/go-event-driven/outbox"
	"github.com/fireflycore/go-event-driven/quarantine"
	"github.com/fireflycore/go-event-driven/receipt"
	"github.com/fireflycore/go-event-driven/relay"
	"github.com/fireflycore/go-micro/logger"
	"github.com/fireflycore/gormx/tx"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// natsConnectFn 默认调用 natsjs.Connect；测试可替换为探针。
var natsConnectFn = func(cfg natsjs.ClientConfig) (*nats.Conn, jetstream.JetStream, error) {
	return natsjs.Connect(cfg)
}

func (a *Application) assemble(config ApplicationConfig, identity event.ProducerIdentity, manager *tx.Manager, catalog *Catalog, log *logger.ServerLogger, extra []RuntimeOption) (retErr error) {
	db, err := manager.DB(context.Background())
	if err != nil {
		return err
	}
	sqlDB, err := db.DB()
	if err != nil {
		return err
	}
	a.sqlDB = sqlDB
	a.receiptStore, err = receipt.NewPGReceiverStore(sqlDB)
	if err != nil {
		return err
	}

	var cleanups []CleanupFunc
	defer func() {
		if retErr != nil {
			for i := len(cleanups) - 1; i >= 0; i-- {
				retErr = errors.Join(retErr, cleanups[i](context.Background()))
			}
		}
	}()
	options := []RuntimeOption{
		WithPrecheck("event_schema", MigrationsPrecheck(sqlDB)),
	}
	clients := make(map[string]jetstream.JetStream)
	connect := func(role string) (jetstream.JetStream, error) {
		if js, exists := clients[role]; exists {
			return js, nil
		}
		clientConfig, err := config.clientConfig(role)
		if err != nil {
			return nil, err
		}
		connection, js, err := natsConnectFn(clientConfig)
		if err != nil {
			return nil, err
		}
		cleanup := func(context.Context) error {
			connection.Close()
			return nil
		}
		clients[role] = js
		cleanups = append(cleanups, cleanup)
		options = append(options, WithCleanup("nats."+role, cleanup))
		return js, nil
	}
	metricsConfig := MetricsConfig{
		Logger:    log,
		Consumers: make(map[string]ConsumerStatsInspector),
	}

	var queue *outbox.PGQueue
	var publisher *natsjs.Publisher
	var wakeup *outbox.WakeupSignal
	if config.Publisher != nil {
		js, err := connect(credentialRole(config.Publisher.Role, "publisher"))
		if err != nil {
			return err
		}
		publisher, err = natsjs.NewPublisher(js, natsjs.DefaultPublisherConfig(config.Publisher.Stream, "evt."+identity.Env+"."+identity.ServiceAppId+"."))
		if err != nil {
			return err
		}
		options = append(options, WithPrecheck("publisher", applicationPublisherPrecheck(publisher, identity, catalog.publications)))
		queue, err = outbox.NewPGQueue(sqlDB)
		if err != nil {
			return err
		}
		metricsConfig.OutboxCounter = queue

		publications := event.NewRegistry()
		a.publications = make(map[string]event.EventDescriptor, len(catalog.publications))
		for eventType, descriptor := range catalog.publications {
			if err := publications.Register(descriptor); err != nil {
				return err
			}
			a.publications[eventType] = descriptor
		}
		builder, err := event.NewBuilder(identity, publications)
		if err != nil {
			return err
		}
		wakeup = outbox.NewWakeupSignal()
		store, err := outbox.NewStore(manager, builder, outbox.WithNotifier(wakeup))
		if err != nil {
			return err
		}
		a.outbox, err = NewOutboxAdapter(store, WithExpectedServiceAppId(identity.ServiceAppId))
		if err != nil {
			return err
		}
	}

	// 可选装配独立控制回执通道（发布方接收 + 消费方待发中继）。
	var receiptWakeup *outbox.WakeupSignal
	receiptOpts := inbox.ReceiptOptions{
		Env:              identity.Env,
		ExecutorService:  identity.ServiceAppId,
		ExecutorInstance: identity.InstanceId,
		ExecutorRegion:   identity.HomeRegion,
	}
	if config.Receipt != nil && config.Receipt.PublishStream != "" {
		js, err := connect(credentialRole(config.Receipt.PublishRole, "publisher"))
		if err != nil {
			return err
		}
		rcptPub, err := natsjs.NewReceiptPublisher(js, natsjs.DefaultPublisherConfig(config.Receipt.PublishStream, receipt.SubjectPrefix+"."+identity.Env+"."))
		if err != nil {
			return err
		}
		options = append(options, WithPrecheck("receipt_publisher", func(ctx context.Context) error {
			_, err := rcptPub.VerifyBinding(ctx)
			return err
		}))
		rcptQueue, err := receipt.NewPGOutboxQueue(sqlDB)
		if err != nil {
			return err
		}
		receiptWakeup = outbox.NewWakeupSignal()
		rcptRelay, err := receipt.NewRelayWorker(rcptQueue, &natsReceiptPublisher{pub: rcptPub}, receipt.DefaultRelayConfig(), receiptWakeup.C())
		if err != nil {
			return err
		}
		options = append(options, WithWorker("receipt_relay", rcptRelay))
		receiptOpts = inbox.ReceiptOptions{
			Enabled:          true,
			Env:              identity.Env,
			ExecutorService:  identity.ServiceAppId,
			ExecutorInstance: identity.InstanceId,
			ExecutorRegion:   identity.HomeRegion,
			NotifyRelay:      receiptWakeup.Notify,
		}

	}
	if config.Receipt != nil && config.Receipt.ReceiveStream != "" && config.Receipt.ReceiveConsumer != "" {
		js, err := connect(credentialRole(config.Receipt.ReceiveRole, "consumer"))
		if err != nil {
			return err
		}
		rcptPull, err := natsjs.NewPullConsumer(js, natsjs.DefaultConsumerConfig(config.Receipt.ReceiveStream, config.Receipt.ReceiveConsumer, identity.Env))
		if err != nil {
			return err
		}
		options = append(options, WithPrecheck("receipt_receiver", func(ctx context.Context) error {
			_, err := rcptPull.VerifyBinding(ctx)
			return err
		}))
		rcptReceiver, err := receipt.NewReceiverWorker(&natsReceiptSource{pull: rcptPull}, a.receiptStore, receipt.ReceiverConfig{
			ExpectedEnv:     identity.Env,
			ExpectedService: identity.ServiceAppId,
		}, catalog.receiptObserver)
		if err != nil {
			return err
		}
		options = append(options, WithWorker("receipt_receiver", rcptReceiver))
	}

	groups := catalog.groupNames()
	pulls := make(map[string]*natsjs.PullConsumer, len(groups))
	var quarantineStore *quarantine.PGStore
	if len(groups) > 0 {
		quarantineStore, err = quarantine.NewPGStore(sqlDB, quarantine.WithTransactionManager(manager))
		if err != nil {
			return err
		}
		metricsConfig.Quarantine = quarantineStore
		metricsConfig.InboxCounter, err = NewPGInboxStatusCounter(sqlDB)
		if err != nil {
			return err
		}
		for _, group := range groups {
			subscription := config.Subscriptions[group]
			js, err := connect(credentialRole(subscription.Role, "consumer"))
			if err != nil {
				return err
			}
			pull, err := natsjs.NewPullConsumer(js, natsjs.DefaultConsumerConfig(subscription.Stream, subscription.Consumer, identity.Env))
			if err != nil {
				return err
			}
			pulls[group] = pull
			metricsConfig.Consumers[group] = pull
		}
	}

	metrics, err := NewMetrics(metricsConfig)
	if err != nil {
		return err
	}
	cleanupMetrics := func(context.Context) error { return metrics.Close() }
	cleanups = append(cleanups, cleanupMetrics)
	options = append(options, WithCleanup("event_metrics", cleanupMetrics))

	if publisher != nil {
		worker, err := relay.NewWorker(queue, publisher, relay.DefaultConfig(), relay.WithWakeup(wakeup.C()), relay.WithHooks(NewRelayHooks(log, metrics)))
		if err != nil {
			return err
		}
		options = append(options, WithWorker("relay", worker))
	}

	replayers := make(map[string]quarantine.Replayer)
	for _, group := range groups {
		subscription := config.Subscriptions[group]
		bindings, err := catalog.bindings(group, identity.Env)
		if err != nil {
			return err
		}
		options = append(options, WithPrecheck("consumer."+group, applicationConsumerPrecheck(pulls[group], catalog.registry, bindings)))
		intakeScope := subscription.intakeScope(identity.ServiceAppId, group)
		runnerOpts := []consumer.RunnerOption{
			consumer.WithQuarantine(quarantineStore, consumer.DefaultQuarantineConfig(intakeScope)),
			consumer.WithHooks(NewConsumerHooks(log, metrics)),
		}
		runnerOpts = append(runnerOpts, consumer.WithReceiptOptions(receiptOpts))
		runner, err := consumer.NewRunner(pulls[group], catalog.registry, manager, consumer.DefaultConfig(), bindings, runnerOpts...)
		if err != nil {
			return err
		}
		for _, binding := range bindings {
			replayers[binding.Subscription.ConsumerScope] = runner.ReplayQuarantined
		}
		options = append(options, WithWorker("consumer."+group, runner))
	}

	if quarantineStore != nil {
		recovery, err := quarantine.NewWorker(quarantineStore, replayByScope(replayers), quarantine.DefaultWorkerConfig(), quarantine.WithWorkerHooks(NewQuarantineWorkerHooks(log, metrics)))
		if err != nil {
			return err
		}
		options = append(options, WithWorker("quarantine", recovery))
	}

	options = append(options, WithWorker("event_metrics", metrics))
	options = append(options, extra...)
	a.runtime, err = NewRuntime(RuntimeConfig{
		Logger: log,
	}, options...)
	if err != nil {
		return err
	}
	a.metrics = metrics
	return nil
}

func replayByScope(replayers map[string]quarantine.Replayer) quarantine.Replayer {
	return func(ctx context.Context, record quarantine.Record) error {
		scope := record.TargetConsumerScope
		if scope == "" {
			scope = record.ConsumerScope
		}
		replay, exists := replayers[scope]
		if !exists {
			return fmt.Errorf("%w: no registered replay handler for %q", ErrInvalidConfig, scope)
		}
		return replay(ctx, record)
	}
}

type natsReceiptPublisher struct {
	// pub 为向独立回执控制 Stream 发送消息的 JetStream 发布器。
	pub *natsjs.Publisher
}

func (p *natsReceiptPublisher) Publish(ctx context.Context, subject, msgId string, data []byte) error {
	return p.pub.Publish(ctx, relay.Message{
		EventId:       msgId,
		Subject:       subject,
		EnvelopeBytes: data,
	})
}

type natsReceiptSource struct {
	// pull 为从发布方回执控制 Consumer 拉取消息的 JetStream 消费者。
	pull *natsjs.PullConsumer
}

func (s *natsReceiptSource) Fetch(ctx context.Context, batch int, maxWait time.Duration) ([]receipt.Delivery, error) {
	items, err := s.pull.Fetch(ctx, batch, maxWait)
	if err != nil {
		return nil, err
	}
	out := make([]receipt.Delivery, 0, len(items))
	for _, item := range items {
		out = append(out, item)
	}
	return out, nil
}
