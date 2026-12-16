package adapter

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/fireflycore/go-event-driven/consumer"
	"github.com/fireflycore/go-event-driven/entity"
	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/inbox"
	"github.com/fireflycore/go-event-driven/natsjs"
	"github.com/fireflycore/go-event-driven/natsx"
	"github.com/fireflycore/go-event-driven/outbox"
	"github.com/fireflycore/go-event-driven/quarantine"
	"github.com/fireflycore/go-event-driven/receipt"
	"github.com/fireflycore/go-event-driven/relay"
	"github.com/fireflycore/go-micro/logger"
)

func (a *Application) assemble(
	config ApplicationConfig,
	identity event.ProducerIdentity,
	clients natsx.Clients,
	catalog *Catalog,
	log *logger.ServerLogger,
	extra []RuntimeOption,
) (retErr error) {
	db, err := a.txManager.DB(context.Background())
	if err != nil {
		return err
	}
	if err := entity.ValidateDialect(db.Dialector.Name()); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidConfig, err)
	}
	for _, role := range config.NATSRoles() {
		if clients[role] == nil {
			return fmt.Errorf("%w: missing NATS client for role %q", ErrInvalidConfig, role)
		}
	}

	a.queue, err = outbox.NewQueue(a.txManager)
	if err != nil {
		return err
	}
	a.inbox, err = inbox.NewStore(db)
	if err != nil {
		return err
	}
	a.receiptStore, err = receipt.NewReceiverStore(db)
	if err != nil {
		return err
	}

	var options []RuntimeOption
	metricsConfig := MetricsConfig{
		Logger:    log,
		Consumers: make(map[string]ConsumerStatsInspector),
	}

	var publisher *natsjs.Publisher
	var wakeup *outbox.WakeupSignal
	if config.Publisher != nil {
		js := clients[cmp.Or(config.Publisher.Role, "publisher")]
		prefix := "evt." + identity.Env + "." + identity.ServiceAppId + "."
		publisher, err = natsjs.NewPublisher(js, natsjs.DefaultPublisherConfig(config.Publisher.Stream, prefix))
		if err != nil {
			return err
		}
		options = append(options, WithPrecheck("publisher", applicationPublisherPrecheck(publisher, identity, catalog.publications)))
		metricsConfig.OutboxCounter = a.queue
		builder, err := event.NewBuilder(identity, catalog.registry)
		if err != nil {
			return err
		}
		wakeup = outbox.NewWakeupSignal()
		store, err := outbox.NewStore(a.txManager, builder, outbox.WithNotifier(wakeup))
		if err != nil {
			return err
		}
		a.outbox, err = NewOutboxAdapter(store, WithExpectedServiceAppId(identity.ServiceAppId))
		if err != nil {
			return err
		}
	}

	// 可选装配独立控制回执通道（发布方接收 + 消费方待发中继）。
	receiptOpts := inbox.ReceiptOptions{
		Env:              identity.Env,
		ExecutorService:  identity.ServiceAppId,
		ExecutorInstance: identity.InstanceId,
		ExecutorRegion:   identity.HomeRegion,
	}
	if config.Receipt != nil && config.Receipt.PublishStream != "" {
		js := clients[cmp.Or(config.Receipt.PublishRole, "publisher")]
		prefix := receipt.SubjectPrefix + "." + identity.Env + "."
		rcptPub, err := natsjs.NewReceiptPublisher(js, natsjs.DefaultPublisherConfig(config.Receipt.PublishStream, prefix))
		if err != nil {
			return err
		}
		options = append(options, WithPrecheck("receipt_publisher", PublisherBindingPrecheck(rcptPub)))
		rcptQueue, err := receipt.NewOutboxQueue(db)
		if err != nil {
			return err
		}
		receiptWakeup := outbox.NewWakeupSignal()
		rcptRelay, err := receipt.NewRelayWorker(rcptQueue, &natsReceiptPublisher{pub: rcptPub}, receipt.DefaultRelayConfig(), receiptWakeup.C())
		if err != nil {
			return err
		}
		rcptRelay.OnError = receiptErrorHandler(log, "receipt_relay")
		options = append(options, WithWorker("receipt_relay", rcptRelay))
		receiptOpts.Enabled = true
		receiptOpts.NotifyRelay = receiptWakeup.Notify
	}
	if config.Receipt != nil && config.Receipt.ReceiveStream != "" {
		js := clients[cmp.Or(config.Receipt.ReceiveRole, "consumer")]
		rcptPull, err := natsjs.NewPullConsumer(js,
			natsjs.DefaultConsumerConfig(config.Receipt.ReceiveStream, config.Receipt.ReceiveConsumer, identity.Env))
		if err != nil {
			return err
		}
		options = append(options, WithPrecheck("receipt_receiver", ConsumerBindingPrecheck(rcptPull)))
		rcptReceiver, err := receipt.NewReceiverWorker(&natsReceiptSource{pull: rcptPull}, a.receiptStore, receipt.ReceiverConfig{
			FetchBatch:      config.Receipt.FetchBatch,
			ExpectedEnv:     identity.Env,
			ExpectedService: identity.ServiceAppId,
		}, catalog.receiptObserver)
		if err != nil {
			return err
		}
		rcptReceiver.OnError = receiptErrorHandler(log, "receipt_receiver")
		options = append(options, WithWorker("receipt_receiver", rcptReceiver))
	}

	groups := catalog.groupNames()
	pulls := make(map[string]*natsjs.PullConsumer, len(groups))
	var quarantineStore *quarantine.Store
	if len(groups) > 0 {
		quarantineStore, err = quarantine.NewStore(a.txManager)
		if err != nil {
			return err
		}
		metricsConfig.Quarantine = quarantineStore
		metricsConfig.InboxCounter = a.inbox
		for _, group := range groups {
			subscription := config.Subscriptions[group]
			js := clients[cmp.Or(subscription.Role, "consumer")]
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
	defer func() {
		if retErr != nil {
			retErr = errors.Join(retErr, metrics.Close())
		}
	}()
	options = append(options, WithCleanup("event_metrics", func(context.Context) error { return metrics.Close() }))

	if publisher != nil {
		worker, err := relay.NewWorker(a.queue, publisher, relay.DefaultConfig(),
			relay.WithWakeup(wakeup.C()), relay.WithHooks(metrics.RelayHooks()))
		if err != nil {
			return err
		}
		options = append(options, WithWorker("relay", worker))
	}

	replayers := make(map[string]quarantine.Replayer)
	for _, group := range groups {
		subscription := config.Subscriptions[group]
		bindings := catalog.bindings(group, identity.Env)
		options = append(options, WithPrecheck("consumer."+group, applicationConsumerPrecheck(pulls[group], catalog.registry, bindings)))
		intakeScope := subscription.intakeScope(identity.ServiceAppId, group)
		hooks := metrics.ConsumerHooks()
		hooks.StartProcessing = startConsumerTrace
		runner, err := consumer.NewRunner(pulls[group], catalog.registry, a.txManager, consumer.Config{BatchSize: subscription.FetchBatch}, bindings,
			consumer.WithQuarantine(quarantineStore, consumer.DefaultQuarantineConfig(intakeScope)),
			consumer.WithHooks(hooks),
			consumer.WithReceiptOptions(receiptOpts),
		)
		if err != nil {
			return err
		}
		for _, binding := range bindings {
			replayers[binding.Subscription.ConsumerScope] = runner.ReplayQuarantined
		}
		options = append(options, WithWorker("consumer."+group, runner))
	}

	if quarantineStore != nil {
		recovery, err := quarantine.NewWorker(quarantineStore, replayByScope(replayers),
			quarantine.DefaultWorkerConfig(), quarantine.WithWorkerHooks(metrics.QuarantineWorkerHooks()))
		if err != nil {
			return err
		}
		options = append(options, WithWorker("quarantine", recovery))
	}

	options = append(options, WithWorker("event_metrics", metrics))
	options = append(options, extra...)
	a.runtime, err = NewRuntime(RuntimeConfig{Logger: log}, options...)
	if err != nil {
		return err
	}
	a.metrics = metrics
	return nil
}

func replayByScope(replayers map[string]quarantine.Replayer) quarantine.Replayer {
	return func(ctx context.Context, record quarantine.Record) error {
		scope := cmp.Or(record.TargetConsumerScope, record.ConsumerScope)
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

// Publish 使用回执编号作为消息去重键，同一事件的不同回执可独立投递。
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

// Fetch 将消息交给回执接收器，保留原投递的确认和重试操作。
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
