package adapter

import (
	"context"
	"errors"
	"testing"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/outbox"
	"github.com/fireflycore/go-event-driven/quarantine"
	"github.com/fireflycore/go-event-driven/saga"
	"github.com/fireflycore/go-micro/service"
)

func applicationTestDescriptor(name string) event.EventDescriptor {
	return event.EventDescriptor{
		EventType:     "example.user." + name + ".v1",
		MajorVersion:  1,
		Domain:        "user",
		EventName:     name,
		Semantics:     event.SemanticsSnapshot,
		ScopePolicy:   event.ScopePolicyTenantOnly,
		AggregateType: "user",
	}
}

func TestApplicationCatalogMultipleEventsAndSources(t *testing.T) {
	updated := applicationTestDescriptor("updated")
	disabled := applicationTestDescriptor("disabled")
	var calls []string
	handler := func(_ context.Context, envelope *event.Envelope) error {
		calls = append(calls, envelope.EventType)
		return nil
	}
	catalog, err := NewCatalog(
		Publish(updated),
		Subscribe("projections", "projection.users", updated, handler),
		Subscribe("projections", "projection.users", disabled, handler),
	)
	if err != nil {
		t.Fatal(err)
	}
	if err := Publish(disabled)(catalog); err == nil {
		t.Fatal("catalog could be modified after construction")
	}
	config := SubscriptionConfig{
		Stream:   "EVENTS",
		Consumer: "USERS",
		Sources: map[string][]string{
			updated.EventType:  {"user_service"},
			disabled.EventType: {"admin_service"},
		},
	}
	bindings, err := catalog.bindings("projections", "test", config)
	if err != nil || len(bindings) != 2 {
		t.Fatalf("bindings=%v, error=%v", bindings, err)
	}
	for i, binding := range bindings {
		if err := binding.Handler(context.Background(), &event.Envelope{
			EventType: binding.Subscription.EventType,
		}); err != nil {
			t.Fatal(err)
		}
		binding.AllowedSourceAppIDs[0] = "mutated"
		if config.Sources[binding.Subscription.EventType][0] == "mutated" {
			t.Fatalf("binding %d mutated deployment source configuration", i)
		}
	}
	if len(calls) != 2 || calls[0] != updated.EventType || calls[1] != disabled.EventType {
		t.Fatalf("handlers did not receive their registered events: %v", calls)
	}
	identity := event.ProducerIdentity{
		Env:          "test",
		ServiceAppID: "application",
	}
	valid := ApplicationConfig{
		Enabled: true,
		URL:     "tls://remote.example:4222",
		CertDir: "certs",
		Publisher: &PublishConfig{
			Stream: "EVENTS",
		},
		Subscriptions: map[string]SubscriptionConfig{
			"projections": config,
		},
	}
	if err := valid.validate(catalog, identity); err != nil {
		t.Fatal(err)
	}
	delete(config.Sources, disabled.EventType)
	if err := valid.validate(catalog, identity); err == nil {
		t.Fatal("missing per-event source whitelist was accepted")
	}
}

func TestApplicationRejectsAmbiguousRegistrationsAndBindings(t *testing.T) {
	descriptor := applicationTestDescriptor("updated")
	handler := func(context.Context, *event.Envelope) error { return nil }
	conflicting := descriptor
	conflicting.AggregateType = "other"
	for _, declarations := range [][]Declaration{
		{Publish(descriptor), Publish(descriptor)},
		{Publish(descriptor), Subscribe("projection", "projection.user", conflicting, handler)},
		{Subscribe("projection", "projection.user", descriptor, nil)},
		{Subscribe("projection", "projection.user", descriptor, handler), Subscribe("projection", "another.user", descriptor, handler)},
		{Subscribe("first", "projection.user", descriptor, handler), Subscribe("second", "projection.user", descriptor, handler)},
	} {
		if _, err := NewCatalog(declarations...); err == nil {
			t.Fatal("ambiguous or invalid event declaration was accepted")
		}
	}
	catalog, err := NewCatalog(
		Subscribe("first", "first.user", descriptor, handler),
		Subscribe("second", "second.user", descriptor, handler),
	)
	if err != nil {
		t.Fatal(err)
	}
	config := ApplicationConfig{
		Enabled: true,
		URL:     "tls://remote.example:4222",
		CertDir: "certs",
		Subscriptions: map[string]SubscriptionConfig{
			"first": {
				Stream:   "EVENTS",
				Consumer: "SHARED",
				Sources: map[string][]string{
					descriptor.EventType: {"source"},
				},
			},
			"second": {
				Stream:   "EVENTS",
				Consumer: "SHARED",
				Sources: map[string][]string{
					descriptor.EventType: {"source"},
				},
			},
		},
	}
	if err := config.validate(catalog, event.ProducerIdentity{
		Env:          "test",
		ServiceAppID: "application",
	}); err == nil {
		t.Fatal("independent groups were allowed to compete for the same durable")
	}
	if err := validateCredentialRole("../../secret", "consumer"); err == nil {
		t.Fatal("credential role escaped its configured directory")
	}
	second := config.Subscriptions["second"]
	second.Consumer = "INDEPENDENT"
	second.IntakeScope = "shared.intake"
	config.Subscriptions["second"] = second
	first := config.Subscriptions["first"]
	first.IntakeScope = "shared.intake"
	config.Subscriptions["first"] = first
	if err := config.validate(catalog, event.ProducerIdentity{
		Env:          "test",
		ServiceAppID: "application",
	}); err == nil {
		t.Fatal("independent groups were allowed to share a quarantine intake scope")
	}
}

func TestApplicationBrokerSubjectsCoverAllRegisteredEvents(t *testing.T) {
	descriptor := applicationTestDescriptor("updated")
	for _, pattern := range []string{
		"evt.test.source.user.*.v1.*",
		"evt.test.source.>",
		">",
	} {
		if err := requireSubjectCoverage([]string{pattern}, "test", "source", descriptor); err != nil {
			t.Fatal("valid multi-event filter was rejected", err)
		}
	}
	for _, pattern := range []string{
		"evt.test.source.user.disabled.v1.*",
		"evt.test.other.user.updated.v1.*",
		"evt.prod.source.user.updated.v1.*",
		"evt.test.source.user.updated.v1.one_tenant",
		"evt.test.source.user.updated.v1",
	} {
		if err := requireSubjectCoverage([]string{pattern}, "test", "source", descriptor); err == nil {
			t.Fatalf("incomplete broker event coverage was accepted: %s", pattern)
		}
	}
	descriptor.ScopePolicy = event.ScopePolicyGlobalOnly
	if err := requireSubjectCoverage([]string{"evt.test.source.user.updated.v1._global"}, "test", "source", descriptor); err != nil {
		t.Fatal("explicit global event binding was rejected", err)
	}
}

func TestApplicationReplayUsesOriginalOrApprovedScope(t *testing.T) {
	var calls []string
	replay := replayByScope(map[string]quarantine.Replayer{
		"first": func(context.Context, quarantine.Record) error {
			calls = append(calls, "first")
			return nil
		},
		"second": func(context.Context, quarantine.Record) error {
			calls = append(calls, "second")
			return nil
		},
	})
	for _, record := range []quarantine.Record{
		{
			ConsumerScope: "first",
		},
		{
			ConsumerScope:       "intake",
			TargetConsumerScope: "second",
		},
	} {
		if err := replay(context.Background(), record); err != nil {
			t.Fatal(err)
		}
	}
	if len(calls) != 2 || calls[0] != "first" || calls[1] != "second" {
		t.Fatalf("recovery routed to the wrong subscription group: %v", calls)
	}
	if err := replay(context.Background(), quarantine.Record{
		ConsumerScope: "unknown",
	}); err == nil {
		t.Fatal("unknown recovery target was accepted")
	}
}

type applicationOutboxProbe struct {
	calls int
}

func (p *applicationOutboxProbe) Append(context.Context, string, []byte, ...outbox.AppendOption) error {
	p.calls++
	return nil
}

func TestApplicationPublisherCannotPublishSubscribedOnlyEvent(t *testing.T) {
	probe := &applicationOutboxProbe{}
	descriptor := applicationTestDescriptor("updated")
	a := &Application{
		outbox: probe,
		publications: map[string]event.EventDescriptor{
			descriptor.EventType: descriptor,
		},
	}
	if err := a.Append(context.Background(), descriptor.EventType, nil); err != nil {
		t.Fatal(err)
	}
	if err := a.Append(context.Background(), applicationTestDescriptor("disabled").EventType, nil); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("undeclared publication accepted: %v", err)
	}
	if probe.calls != 1 {
		t.Fatalf("undeclared event reached persistent outbox: calls=%d", probe.calls)
	}
	disabled, err := NewApplication(ApplicationConfig{}, nil, nil, nil, nil)
	if err != nil || !disabled.Ready() || disabled.Status().Enabled {
		t.Fatal("disabled application must not require infrastructure", err)
	}
	if err := disabled.Append(context.Background(), descriptor.EventType, nil); err == nil {
		t.Fatal("disabled publisher accepted an event")
	}
	if disabled.Saga() != nil {
		t.Fatal("disabled application must not expose active saga orchestrator")
	}
}

func TestApplicationCatalogSagaAndEventUnifiedDeclarations(t *testing.T) {
	snapshotDesc := applicationTestDescriptor("updated")
	cmdDesc := event.EventDescriptor{
		EventType:     "example.saga.step_b_cmd.v1",
		MajorVersion:  1,
		Domain:        "saga",
		EventName:     "step_b_cmd",
		Semantics:     event.SemanticsCommand,
		ScopePolicy:   event.ScopePolicyTenantOnly,
		AggregateType: saga.StepAggregateType,
	}
	replyDesc := event.EventDescriptor{
		EventType:     "example.saga.step_b_reply.v1",
		MajorVersion:  1,
		Domain:        "saga",
		EventName:     "step_b_reply",
		Semantics:     event.SemanticsReply,
		ScopePolicy:   event.ScopePolicyTenantOnly,
		AggregateType: saga.StepAggregateType,
	}
	noopHandler := func(context.Context, *event.Envelope) error { return nil }

	// 1. 普通 Subscribe 禁止绑定 COMMAND / REPLY，避免普通订阅绕过仲裁或冒充参与者。
	if _, err := NewCatalog(Subscribe("events", "plain.scope", cmdDesc, noopHandler)); err == nil {
		t.Fatal("plain Subscribe must reject COMMAND semantics")
	}
	if _, err := NewCatalog(Subscribe("events", "plain.scope", replyDesc, noopHandler)); err == nil {
		t.Fatal("plain Subscribe must reject REPLY semantics")
	}

	wf := saga.Workflow{
		Name:    "example.two_step",
		Version: 1,
		Steps: []saga.StepSpec{
			{
				Name: "A",
				LocalExecute: func(context.Context, saga.LocalStepRequest) (saga.StepOutput, error) {
					return saga.StepOutput{Ownership: saga.OwnershipCreated, ResourceVersion: 1}, nil
				},
				LocalCompensate: func(context.Context, saga.LocalCompensateRequest) error { return nil },
			},
			{
				Name:                "B",
				DependsOn:           []string{"A"},
				Participant:         "svc_b",
				ExpectedSourceAppID: "svc_b_app",
				CommandEventType:    cmdDesc.EventType,
				ReplyEventType:      replyDesc.EventType,
			},
		},
	}

	// 2. 伪装成 SNAPSHOT 的事务命令必须被 RegisterSagaWorkflow 拒绝。
	fakeCmd := cmdDesc
	fakeCmd.Semantics = event.SemanticsSnapshot
	if _, err := NewCatalog(RegisterSagaWorkflow("saga_replies", "app.saga", wf, fakeCmd, replyDesc)); err == nil {
		t.Fatal("RegisterSagaWorkflow must reject SNAPSHOT disguised as command")
	}

	// 3. 普通事件 + Saga 流程 + Saga 参与方统一在同一个 Catalog 中注册并通过配置校验。
	participantStep := saga.ParticipantStep{
		WorkflowName:     wf.Name,
		WorkflowVersion:  wf.Version,
		StepName:         "B",
		Participant:      "svc_b",
		CommandEventType: cmdDesc.EventType,
		ReplyEventType:   replyDesc.EventType,
		Execute: func(context.Context, saga.ExecuteRequest) (saga.StepOutput, error) {
			return saga.StepOutput{Ownership: saga.OwnershipCreated, ResourceVersion: 1}, nil
		},
		Compensate: func(context.Context, saga.CompensateRequest) error { return nil },
	}
	catalog, err := NewCatalog(
		Publish(snapshotDesc),
		Subscribe("shared_group", "app.user_projection", snapshotDesc, noopHandler),
		RegisterSagaWorkflow("shared_group", "app.saga_orchestrator", wf, cmdDesc, replyDesc),
		RegisterSagaParticipant("shared_group", "app.saga_participant_b", participantStep, cmdDesc, replyDesc),
	)
	if err != nil {
		t.Fatalf("unified catalog failed: %v", err)
	}

	cfg := ApplicationConfig{
		Enabled: true,
		URL:     "tls://remote.example:4222",
		CertDir: "certs",
		Publisher: &PublishConfig{
			Stream: "EVENTS",
		},
		Subscriptions: map[string]SubscriptionConfig{
			"shared_group": {
				Stream:   "EVENTS",
				Consumer: "UNIFIED_CONSUMER",
				Sources: map[string][]string{
					snapshotDesc.EventType: {"user_service"},
					cmdDesc.EventType:      {"initiator_app"},
					replyDesc.EventType:    {"svc_b_app"},
				},
			},
		},
	}
	if err := cfg.validate(catalog, event.ProducerIdentity{Env: "test", ServiceAppID: "initiator_app"}); err != nil {
		t.Fatalf("unified config validate failed: %v", err)
	}
}

func TestApplicationRPCConfigMatrixAndServiceContextBridge(t *testing.T) {
	snapshotDesc := applicationTestDescriptor("updated")
	noopHandler := func(context.Context, *event.Envelope) error { return nil }
	noopInvoker := saga.RPCInvokerFunc(func(context.Context, saga.Invocation) (saga.InvocationResult, error) {
		return saga.InvocationResult{}, nil
	})
	rpcWF := saga.Workflow{
		Name:    "example.pure_rpc",
		Version: 1,
		Steps: []saga.StepSpec{
			{
				Name: "A",
				LocalExecute: func(context.Context, saga.LocalStepRequest) (saga.StepOutput, error) {
					return saga.StepOutput{Ownership: saga.OwnershipCreated, ResourceVersion: 1}, nil
				},
				LocalCompensate: func(context.Context, saga.LocalCompensateRequest) error { return nil },
			},
			{
				Name:                "B",
				DependsOn:           []string{"A"},
				Participant:         "inventory.reserve",
				ExpectedSourceAppID: "inventory_service",
				Transport:           saga.TransportRPC,
				RPCBinding:          "inventory.v1",
			},
		},
	}
	rpcPartStep := saga.RPCParticipantStep{
		WorkflowName:    rpcWF.Name,
		WorkflowVersion: rpcWF.Version,
		StepName:        "B",
		Participant:     "inventory.reserve",
		AllowedCallers:  []string{"order_service"},
		Execute: func(context.Context, saga.ExecuteRequest) (saga.StepOutput, error) {
			return saga.StepOutput{Ownership: saga.OwnershipCreated, ResourceVersion: 1}, nil
		},
		Compensate: func(context.Context, saga.CompensateRequest) error { return nil },
	}
	identity := event.ProducerIdentity{Env: "test", ServiceAppID: "order_service"}

	// 1. 纯 RPC 配置：事件关闭、事务开启，无 URL/CertDir/Publisher/Subscriptions 校验通过。
	pureRPCCatalog, err := NewCatalog(
		RegisterRPCWorkflow(rpcWF),
		BindRPCInvoker("inventory.v1", noopInvoker),
		RegisterRPCParticipant("inventory.participant", rpcPartStep),
	)
	if err != nil {
		t.Fatalf("pure RPC catalog failed: %v", err)
	}
	pureRPCCfg := ApplicationConfig{
		Enabled:      false,
		Transactions: &TransactionConfig{Enabled: true},
	}
	if err := pureRPCCfg.validate(pureRPCCatalog, identity); err != nil {
		t.Fatalf("pure RPC config should validate without broker settings: %v", err)
	}

	// 2. 缺少 RPCBinding 必须在装配校验期拒绝。
	missingBindingCatalog, err := NewCatalog(RegisterRPCWorkflow(rpcWF))
	if err != nil {
		t.Fatal(err)
	}
	if err := pureRPCCfg.validate(missingBindingCatalog, identity); !errors.Is(err, saga.ErrMissingRPCBinding) {
		t.Fatalf("expected ErrMissingRPCBinding, got %v", err)
	}
	missingSourceWF := rpcWF
	missingSourceWF.Steps = append([]saga.StepSpec(nil), rpcWF.Steps...)
	missingSourceWF.Steps[1].ExpectedSourceAppID = ""
	if _, err := NewCatalog(RegisterRPCWorkflow(missingSourceWF), BindRPCInvoker("inventory.v1", noopInvoker)); !errors.Is(err, saga.ErrInvalidStep) {
		t.Fatalf("RPC catalog must reject missing expected service identity: %v", err)
	}

	// 3. 显式关闭事务但 Catalog 含事务声明 -> 拒绝配置冲突。
	txDisabledCfg := ApplicationConfig{
		Enabled:      true,
		URL:          "tls://remote.example:4222",
		CertDir:      "certs",
		Publisher:    &PublishConfig{Stream: "EVENTS"},
		Transactions: &TransactionConfig{Enabled: false},
	}
	hybridCatalog, err := NewCatalog(
		Publish(snapshotDesc),
		RegisterRPCWorkflow(rpcWF),
		BindRPCInvoker("inventory.v1", noopInvoker),
	)
	if err != nil {
		t.Fatal(err)
	}
	if err := txDisabledCfg.validate(hybridCatalog, identity); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected conflict error when transactions disabled with saga declarations, got %v", err)
	}

	// 4. 事件关闭、事务开启，但 Catalog 含普通事件 -> 拒绝配置冲突。
	if err := pureRPCCfg.validate(hybridCatalog, identity); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected conflict error when events disabled with ordinary publication, got %v", err)
	}

	// 5. 事件与事务同时开启（RPC + 普通事件共存）校验通过。
	bothEnabledCfg := ApplicationConfig{
		Enabled:      true,
		URL:          "tls://remote.example:4222",
		CertDir:      "certs",
		Publisher:    &PublishConfig{Stream: "EVENTS"},
		Transactions: &TransactionConfig{Enabled: true},
		Subscriptions: map[string]SubscriptionConfig{
			"projections": {
				Stream:   "EVENTS",
				Consumer: "AUDIT",
				Sources:  map[string][]string{snapshotDesc.EventType: {"order_service"}},
			},
		},
	}
	coexistCatalog, err := NewCatalog(
		Publish(snapshotDesc),
		Subscribe("projections", "order.audit", snapshotDesc, noopHandler),
		RegisterRPCWorkflow(rpcWF),
		BindRPCInvoker("inventory.v1", noopInvoker),
	)
	if err != nil {
		t.Fatal(err)
	}
	if err := bothEnabledCfg.validate(coexistCatalog, identity); err != nil {
		t.Fatalf("coexisting events + RPC saga config should validate: %v", err)
	}

	// 6. RegisterRPCWorkflow 拒绝 MESSAGE 传输步骤。
	msgWF := saga.Workflow{
		Name:    "example.msg_only",
		Version: 1,
		Steps: []saga.StepSpec{{
			Name:             "B",
			Participant:      "svc_b",
			CommandEventType: "example.saga.b_cmd.v1",
			ReplyEventType:   "example.saga.b_reply.v1",
		}},
	}
	if _, err := NewCatalog(RegisterRPCWorkflow(msgWF)); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("RegisterRPCWorkflow must reject MESSAGE step, got %v", err)
	}

	// 7. go-micro service.Context 桥接缺少认证身份或 ServiceAppId 不匹配时必须拒绝。
	if _, err := HandleRPCParticipantFromServiceContext(context.Background(), &saga.Participant{}, "inventory_service", saga.CommandMessage{}); !errors.Is(err, saga.ErrUntrustedCaller) {
		t.Fatalf("expected ErrUntrustedCaller without service.Context, got %v", err)
	}
	mismatchCtx := service.WithContext(context.Background(), &service.Context{
		ServiceAppId: "wrong_service",
		InvokeAppId:  "order_service",
	})
	if _, err := HandleRPCParticipantFromServiceContext(mismatchCtx, &saga.Participant{}, "inventory_service", saga.CommandMessage{}); !errors.Is(err, ErrServiceAppMismatch) {
		t.Fatalf("expected ErrServiceAppMismatch, got %v", err)
	}
}
