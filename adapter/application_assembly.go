package adapter

import (
	"context"
	"errors"
	"fmt"

	"github.com/fireflycore/go-event-driven/consumer"
	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/natsjs"
	"github.com/fireflycore/go-event-driven/outbox"
	"github.com/fireflycore/go-event-driven/quarantine"
	"github.com/fireflycore/go-event-driven/relay"
	"github.com/fireflycore/go-event-driven/saga"
	"github.com/fireflycore/go-micro/logger"
	"github.com/fireflycore/gormx/tx"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.uber.org/zap"
)

// natsConnectFn 默认调用 natsjs.Connect；仅在测试中可替换为探针，用于证明纯 RPC 模式绝不触发 NATS 连接。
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
		publisher, err = natsjs.NewPublisher(js, natsjs.DefaultPublisherConfig(config.Publisher.Stream, "evt."+identity.Env+"."+identity.ServiceAppID+"."))
		if err != nil {
			return err
		}
		options = append(options, WithPrecheck("publisher", applicationPublisherPrecheck(publisher, identity, catalog.publications)))
		queue, err = outbox.NewPGQueue(sqlDB)
		if err != nil {
			return err
		}
		metricsConfig.OutboxCounter = queue
		// 发布端使用独立注册表，订阅契约不能经发布接口冒充本应用事件。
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
		a.outbox, err = NewOutboxAdapter(store, WithExpectedServiceAppID(identity.ServiceAppID))
		if err != nil {
			return err
		}
	}
	if config.transactionsEnabled() && len(catalog.sagaWorkflows) > 0 {
		orchCfg := saga.DefaultOrchestratorConfig(identity.ServiceAppID)
		if config.Saga != nil {
			if config.Saga.DefaultStepTimeout > 0 {
				orchCfg.DefaultStepTimeout = config.Saga.DefaultStepTimeout
			}
			if config.Saga.RetryBackoff > 0 {
				orchCfg.RetryBackoff = config.Saga.RetryBackoff
			}
			if config.Saga.LeaseDuration > 0 {
				orchCfg.LeaseDuration = config.Saga.LeaseDuration
			}
			if config.Saga.DefaultMaxForwardAttempts > 0 {
				orchCfg.DefaultMaxForwardAttempts = config.Saga.DefaultMaxForwardAttempts
			}
			if config.Saga.DefaultMaxCompensateAttempts > 0 {
				orchCfg.DefaultMaxCompensateAttempts = config.Saga.DefaultMaxCompensateAttempts
			}
			if config.Saga.WaitPollInterval > 0 {
				orchCfg.WaitPollInterval = config.Saga.WaitPollInterval
			}
			if config.Saga.MaxRPCConcurrency > 0 {
				orchCfg.MaxRPCConcurrency = config.Saga.MaxRPCConcurrency
			}
		}
		orchOpts := make([]saga.OrchestratorOption, 0, len(catalog.rpcInvokers)+1)
		if a.outbox != nil {
			orchOpts = append(orchOpts, saga.WithOutbox(a.outbox))
		}
		for binding, invoker := range catalog.rpcInvokers {
			orchOpts = append(orchOpts, saga.WithRPCInvoker(binding, invoker))
		}
		orchestrator, err := saga.NewStepOrchestrator(manager, orchCfg, orchOpts...)
		if err != nil {
			return err
		}
		for _, wf := range catalog.sagaWorkflows {
			if err := orchestrator.RegisterWorkflow(wf); err != nil {
				return err
			}
		}
		a.sagaOrchestrator = orchestrator
		metricsConfig.SagaManualRequired = orchestrator
	}
	if config.transactionsEnabled() && (len(catalog.sagaParticipants) > 0 || len(catalog.sagaRPCParticipants) > 0) {
		a.sagaParticipants = make(map[string]*saga.Participant)
		ensureParticipant := func(scope string, requireOutbox bool) (*saga.Participant, error) {
			if requireOutbox && a.outbox == nil {
				return nil, fmt.Errorf("%w: message saga participant requires publisher configuration to emit replies", ErrInvalidConfig)
			}
			if existing, ok := a.sagaParticipants[scope]; ok {
				return existing, nil
			}
			var pOpts []saga.ParticipantOption
			if a.outbox != nil {
				pOpts = append(pOpts, saga.WithParticipantOutbox(a.outbox))
			}
			p, err := saga.NewStepParticipant(manager, scope, pOpts...)
			if err != nil {
				return nil, err
			}
			a.sagaParticipants[scope] = p
			return p, nil
		}
		for _, decl := range catalog.sagaParticipants {
			participant, err := ensureParticipant(decl.scope, true)
			if err != nil {
				return err
			}
			if err := participant.RegisterStep(decl.step); err != nil {
				return err
			}
		}
		for _, decl := range catalog.sagaRPCParticipants {
			participant, err := ensureParticipant(decl.scope, false)
			if err != nil {
				return err
			}
			if err := participant.RegisterRPCStep(decl.step); err != nil {
				return err
			}
		}
	}
	groups := catalog.groupNames()
	pulls := make(map[string]*natsjs.PullConsumer, len(groups))
	var quarantineStore *quarantine.PGStore
	if len(groups) > 0 {
		quarantineStore, err = quarantine.NewPGStore(sqlDB)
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
		bindings, err := catalog.bindingsWithHandlers(group, identity.Env, subscription, a.sagaOrchestrator, a.sagaParticipants)
		if err != nil {
			return err
		}
		options = append(options, WithPrecheck("consumer."+group, applicationConsumerPrecheck(pulls[group], catalog.registry, bindings)))
		intakeScope := subscription.intakeScope(identity.ServiceAppID, group)
		runner, err := consumer.NewRunner(pulls[group], catalog.registry, manager, consumer.DefaultConfig(), bindings,
			consumer.WithQuarantine(quarantineStore, consumer.DefaultQuarantineConfig(intakeScope)),
			consumer.WithHooks(NewConsumerHooks(log, metrics)),
		)
		if err != nil {
			return err
		}
		for _, binding := range bindings {
			replayers[binding.Subscription.ConsumerScope] = runner.ReplayQuarantined
		}
		options = append(options, WithWorker("consumer."+group, runner))
	}
	if a.sagaOrchestrator != nil {
		recCfg := saga.DefaultRecoveryWorkerConfig()
		if config.Saga != nil {
			if config.Saga.RecoveryPollInterval > 0 {
				recCfg.PollInterval = config.Saga.RecoveryPollInterval
			}
			if config.Saga.RecoveryStepTimeout > 0 {
				recCfg.StepTimeout = config.Saga.RecoveryStepTimeout
			}
		}
		sagaRecovery, err := saga.NewRecoveryWorker(a.sagaOrchestrator, recCfg, saga.WithRecoveryHooks(saga.RecoveryHooks{
			OnError: func(ctx context.Context, err error) {
				if log != nil {
					log.WithContextWarn(ctx, "saga recovery cycle error", zap.Error(err))
				}
			},
		}))
		if err != nil {
			return err
		}
		options = append(options, WithWorker("saga_recovery", sagaRecovery))
	}
	if quarantineStore != nil {
		// 所有组共用一个恢复扫描器，再按已批准的目标职责分发，避免不同组互相领取。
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
