package adapter

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/fireflycore/go-event-driven/consumer"
	"github.com/fireflycore/go-event-driven/entity"
	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/inbox"
	"github.com/fireflycore/go-event-driven/natsjs"
	"github.com/fireflycore/go-event-driven/outbox"
	"github.com/fireflycore/go-event-driven/quarantine"
	"github.com/fireflycore/go-event-driven/receipt"
	"github.com/fireflycore/go-event-driven/relay"
	"github.com/fireflycore/go-micro/logger"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func (a *Application) assemble(
	config ApplicationConfig,
	identity event.ProducerIdentity,
	nc *nats.Conn,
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
	// JetStream 仅包装服务连接，发布、订阅和回执收发共享同一个客户端。
	js, err := jetstream.New(nc)
	if err != nil {
		return fmt.Errorf("init JetStream: %w", err)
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
		prefix := event.SubjectPrefix + "." + identity.Env + "."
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
		subject, err := receipt.BuildSubject(identity.Env, identity.ServiceAppId)
		if err != nil {
			return err
		}
		cfg := natsjs.DefaultConsumerConfig(config.Receipt.ReceiveStream, config.Receipt.ReceiveConsumer, identity.Env)
		rcptPull, precheck, err := bindConsumer(js, cfg, "receipts", []string{subject}, config.autoMigrate)
		if err != nil {
			return err
		}
		options = append(options, WithPrecheck("receipt_receiver", precheck))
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

	var pull *natsjs.PullConsumer
	var quarantineStore *quarantine.Store
	if subscription := config.Subscription; subscription != nil {
		quarantineStore, err = quarantine.NewStore(a.txManager)
		if err != nil {
			return err
		}
		metricsConfig.Quarantine = quarantineStore
		metricsConfig.InboxCounter = a.inbox
		filters, err := catalog.filters(identity.Env)
		if err != nil {
			return err
		}
		cfg := natsjs.DefaultConsumerConfig(subscription.Stream, subscription.Consumer, identity.Env)
		var precheck PrecheckFunc
		pull, precheck, err = bindConsumer(js, cfg, "events", filters, config.autoMigrate)
		if err != nil {
			return err
		}
		options = append(options, WithPrecheck("consumer.events", precheck))
		metricsConfig.Consumers[subscription.Consumer] = pull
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

	if subscription := config.Subscription; subscription != nil {
		bindings := catalog.bindings(identity.Env)
		intakeScope := subscription.intakeScope(identity.ServiceAppId)
		hooks := metrics.ConsumerHooks()
		hooks.StartProcessing = startConsumerTrace
		runner, err := consumer.NewRunner(pull, catalog.registry, a.txManager, consumer.Config{BatchSize: subscription.FetchBatch}, bindings,
			consumer.WithQuarantine(quarantineStore, consumer.DefaultQuarantineConfig(intakeScope)),
			consumer.WithHooks(hooks),
			consumer.WithReceiptOptions(receiptOpts),
		)
		if err != nil {
			return err
		}
		options = append(options, WithWorker("consumer.events", runner))
		recovery, err := quarantine.NewWorker(quarantineStore, runner.ReplayQuarantined,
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

// natsReceiptPublisher 将回执投递适配到共用的 JetStream 发布器。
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

// natsReceiptSource 把控制通道的拉取结果交给回执归集任务。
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
