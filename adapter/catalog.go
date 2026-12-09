package adapter

import (
	"fmt"
	"sort"
	"strings"

	"github.com/fireflycore/go-event-driven/consumer"
	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/inbox"
	"github.com/fireflycore/go-event-driven/saga"
)

// Catalog 在启动期集中声明应用发布的事件、订阅的方法以及 Saga 流程/参与步骤（支持 MESSAGE 与 RPC 传输），构造完成后不可变。
type Catalog struct {
	registry            *event.Registry
	publications        map[string]event.EventDescriptor
	groups              map[string][]subscription
	sagaWorkflows       []saga.Workflow
	sagaParticipants    []sagaParticipantDecl
	sagaRPCParticipants []sagaRPCParticipantDecl
	rpcInvokers         map[string]saga.RPCInvoker
	sealed              bool
}

type subscriptionKind uint8

const (
	subscriptionKindEvent subscriptionKind = iota
	subscriptionKindSagaReply
	subscriptionKindSagaCommand
)

type subscription struct {
	kind         subscriptionKind
	descriptor   event.EventDescriptor
	scope        string
	handler      inbox.TransactionalHandler
	capabilities event.SubscriptionCapabilities
}

type sagaParticipantDecl struct {
	scope string
	step  saga.ParticipantStep
}

type sagaRPCParticipantDecl struct {
	scope string
	step  saga.RPCParticipantStep
}

// Declaration 描述一个事件发布、订阅或 Saga 注册声明。
type Declaration func(*Catalog) error

// Publish 声明应用允许发布的事件，不包含消费者身份或底层连接。
func Publish(descriptor event.EventDescriptor) Declaration {
	return func(c *Catalog) error {
		if err := c.register(descriptor); err != nil {
			return err
		}
		if _, exists := c.publications[descriptor.EventType]; exists {
			return fmt.Errorf("%w: duplicate publication %q", ErrInvalidConfig, descriptor.EventType)
		}
		c.publications[descriptor.EventType] = descriptor
		return nil
	}
}

// Subscribe 将普通事件绑定到应用方法；同组复用一个 durable Consumer，scope 保持业务幂等身份。
// 普通订阅不自动参与事务，且禁止绑定 COMMAND / REPLY 事务消息。
func Subscribe(group, scope string, descriptor event.EventDescriptor, handler inbox.TransactionalHandler) Declaration {
	return func(c *Catalog) error {
		if err := event.ValidateRouteSlot("subscription group", group); err != nil {
			return err
		}
		if descriptor.Semantics == event.SemanticsCommand || descriptor.Semantics == event.SemanticsReply {
			return fmt.Errorf("%w: event %q with semantics %q must be registered via Saga declarations, not plain Subscribe",
				ErrInvalidConfig, descriptor.EventType, descriptor.Semantics)
		}
		if err := c.register(descriptor); err != nil {
			return err
		}
		wrapped, err := WrapTransactionalHandler(scope, handler)
		if err != nil {
			return err
		}
		if err := c.ensureScopeUniqueAcrossGroups(group, scope); err != nil {
			return err
		}
		for _, sub := range c.groups[group] {
			if sub.descriptor.EventType == descriptor.EventType {
				return fmt.Errorf("%w: event %q already subscribed in %q", ErrInvalidConfig, descriptor.EventType, group)
			}
		}
		c.groups[group] = append(c.groups[group], subscription{
			kind:       subscriptionKindEvent,
			descriptor: descriptor,
			scope:      scope,
			handler:    wrapped,
			capabilities: event.SubscriptionCapabilities{
				MaxDeliver: -1,
			},
		})
		return nil
	}
}

// RegisterSagaWorkflow 在应用 Catalog 中注册版本化的 Saga 流程：
// 对 MESSAGE 传输的远端节点自动声明 COMMAND 发布契约并在 replyGroup 上订阅 REPLY；
// 兼容 v0.0.3 入口，亦允许同一流程内混用 LOCAL / MESSAGE / RPC 节点（RPC 节点须配合 BindRPCInvoker 登记）。
func RegisterSagaWorkflow(replyGroup, orchestratorScope string, wf saga.Workflow, descriptors ...event.EventDescriptor) Declaration {
	return func(c *Catalog) error {
		if c == nil || c.sealed {
			return fmt.Errorf("%w: event catalog is immutable after construction", ErrInvalidConfig)
		}
		if err := wf.Validate(); err != nil {
			return err
		}
		hasMessageRemote := false
		for _, step := range wf.Steps {
			kind := step.Kind
			if kind == "" {
				if step.LocalExecute != nil {
					kind = saga.StepKindLocal
				} else {
					kind = saga.StepKindRemote
				}
			}
			transport := step.Transport
			if kind == saga.StepKindRemote && transport == "" {
				transport = saga.TransportMessage
			}
			if kind == saga.StepKindRemote && transport == saga.TransportMessage {
				hasMessageRemote = true
				break
			}
		}
		descByType := make(map[string]event.EventDescriptor, len(descriptors))
		for _, desc := range descriptors {
			if err := desc.Validate(); err != nil {
				return err
			}
			if prev, exists := descByType[desc.EventType]; exists && prev != desc {
				return fmt.Errorf("%w: conflicting descriptor for %q", event.ErrDescriptorConflict, desc.EventType)
			}
			descByType[desc.EventType] = desc
		}
		if hasMessageRemote {
			if err := event.ValidateRouteSlot("subscription group", replyGroup); err != nil {
				return err
			}
			if strings.TrimSpace(orchestratorScope) == "" || strings.ContainsAny(orchestratorScope, " \t\r\n") {
				return fmt.Errorf("%w: invalid saga orchestrator scope %q", ErrInvalidConfig, orchestratorScope)
			}
			if err := c.ensureScopeUniqueAcrossGroups(replyGroup, orchestratorScope); err != nil {
				return err
			}
		}

		for _, existing := range c.sagaWorkflows {
			if existing.Name == wf.Name && existing.Version == wf.Version {
				return fmt.Errorf("%w: %s v%d", saga.ErrDuplicateWorkflow, wf.Name, wf.Version)
			}
		}

		for _, step := range wf.Steps {
			kind := step.Kind
			if kind == "" {
				if step.LocalExecute != nil {
					kind = saga.StepKindLocal
				} else {
					kind = saga.StepKindRemote
				}
			}
			transport := step.Transport
			if kind == saga.StepKindRemote && transport == "" {
				transport = saga.TransportMessage
			}
			if kind != saga.StepKindRemote || transport != saga.TransportMessage {
				continue
			}
			cmdDesc, ok := descByType[step.CommandEventType]
			if !ok {
				return fmt.Errorf("%w: missing COMMAND descriptor %q for workflow %q step %q",
					ErrInvalidConfig, step.CommandEventType, wf.Name, step.Name)
			}
			if cmdDesc.Semantics != event.SemanticsCommand {
				return fmt.Errorf("%w: step %q command event %q must use COMMAND semantics, got %q",
					ErrInvalidConfig, step.Name, cmdDesc.EventType, cmdDesc.Semantics)
			}
			replyDesc, ok := descByType[step.ReplyEventType]
			if !ok {
				return fmt.Errorf("%w: missing REPLY descriptor %q for workflow %q step %q",
					ErrInvalidConfig, step.ReplyEventType, wf.Name, step.Name)
			}
			if replyDesc.Semantics != event.SemanticsReply {
				return fmt.Errorf("%w: step %q reply event %q must use REPLY semantics, got %q",
					ErrInvalidConfig, step.Name, replyDesc.EventType, replyDesc.Semantics)
			}

			if err := c.registerSagaPublication(cmdDesc); err != nil {
				return err
			}
			if err := c.registerSagaSubscription(replyGroup, orchestratorScope, subscriptionKindSagaReply, replyDesc, event.SubscriptionCapabilities{
				HasSagaOrchestrator: true,
				MaxDeliver:          -1,
			}); err != nil {
				return err
			}
		}

		c.sagaWorkflows = append(c.sagaWorkflows, wf)
		return nil
	}
}

// RegisterRPCWorkflow 登记纯本地/RPC 传输的 Saga 流程，不要求订阅组、事件描述符或 Broker 绑定。
// 若流程包含 MESSAGE 步骤则拒绝，引导使用 RegisterSagaWorkflow 显式声明事件契约。
func RegisterRPCWorkflow(wf saga.Workflow) Declaration {
	return func(c *Catalog) error {
		if c == nil || c.sealed {
			return fmt.Errorf("%w: event catalog is immutable after construction", ErrInvalidConfig)
		}
		if err := wf.Validate(); err != nil {
			return err
		}
		for _, step := range wf.Steps {
			kind := step.Kind
			if kind == "" {
				if step.LocalExecute != nil {
					kind = saga.StepKindLocal
				} else {
					kind = saga.StepKindRemote
				}
			}
			transport := step.Transport
			if kind == saga.StepKindRemote && transport == "" {
				transport = saga.TransportMessage
			}
			if kind == saga.StepKindRemote && transport != saga.TransportRPC {
				return fmt.Errorf("%w: RegisterRPCWorkflow rejects MESSAGE step %q in workflow %q; use RegisterSagaWorkflow instead",
					ErrInvalidConfig, step.Name, wf.Name)
			}
		}
		for _, existing := range c.sagaWorkflows {
			if existing.Name == wf.Name && existing.Version == wf.Version {
				return fmt.Errorf("%w: %s v%d", saga.ErrDuplicateWorkflow, wf.Name, wf.Version)
			}
		}
		c.sagaWorkflows = append(c.sagaWorkflows, wf)
		return nil
	}
}

// BindRPCInvoker 在 Catalog 中为逻辑 RPCBinding 绑定对应的客户端调用端口。
func BindRPCInvoker(binding string, invoker saga.RPCInvoker) Declaration {
	return func(c *Catalog) error {
		if c == nil || c.sealed {
			return fmt.Errorf("%w: event catalog is immutable after construction", ErrInvalidConfig)
		}
		binding = strings.TrimSpace(binding)
		if binding == "" || strings.ContainsAny(binding, " \t\r\n") {
			return fmt.Errorf("%w: rpc binding must be non-empty without whitespace", ErrInvalidConfig)
		}
		if invoker == nil {
			return fmt.Errorf("%w: nil rpc invoker for binding %q", ErrInvalidConfig, binding)
		}
		if _, dup := c.rpcInvokers[binding]; dup {
			return fmt.Errorf("%w: duplicate rpc binding %q", ErrInvalidConfig, binding)
		}
		c.rpcInvokers[binding] = invoker
		return nil
	}
}

// RegisterRPCParticipant 在 Catalog 中注册 RPC 传输的 Saga 参与方步骤，不要求订阅组、事件描述符或 Outbox。
// 同一 participantScope 可同时通过 RegisterSagaParticipant 与 RegisterRPCParticipant 承接双传输，共用同一仲裁行。
func RegisterRPCParticipant(participantScope string, step saga.RPCParticipantStep) Declaration {
	return func(c *Catalog) error {
		if c == nil || c.sealed {
			return fmt.Errorf("%w: event catalog is immutable after construction", ErrInvalidConfig)
		}
		if strings.TrimSpace(participantScope) == "" || strings.ContainsAny(participantScope, " \t\r\n") {
			return fmt.Errorf("%w: invalid saga participant scope %q", ErrInvalidConfig, participantScope)
		}
		if strings.TrimSpace(step.WorkflowName) == "" || step.WorkflowVersion <= 0 ||
			strings.TrimSpace(step.StepName) == "" || strings.TrimSpace(step.Participant) == "" ||
			step.Execute == nil || step.Compensate == nil {
			return fmt.Errorf("%w: RPC participant step requires WorkflowName, WorkflowVersion (>0), StepName, Participant, Execute, and Compensate", saga.ErrInvalidStep)
		}
		c.sagaRPCParticipants = append(c.sagaRPCParticipants, sagaRPCParticipantDecl{
			scope: participantScope,
			step:  step,
		})
		return nil
	}
}

// RegisterSagaParticipant 在应用 Catalog 中注册 Saga 参与方步骤：
// 自动在 commandGroup 上按 HasSagaArbitration 能力订阅 COMMAND 意图，并声明 REPLY 结果发布契约。
func RegisterSagaParticipant(commandGroup, participantScope string, step saga.ParticipantStep, commandDesc, replyDesc event.EventDescriptor) Declaration {
	return func(c *Catalog) error {
		if c == nil || c.sealed {
			return fmt.Errorf("%w: event catalog is immutable after construction", ErrInvalidConfig)
		}
		if err := event.ValidateRouteSlot("subscription group", commandGroup); err != nil {
			return err
		}
		if strings.TrimSpace(participantScope) == "" || strings.ContainsAny(participantScope, " \t\r\n") {
			return fmt.Errorf("%w: invalid saga participant scope %q", ErrInvalidConfig, participantScope)
		}
		if err := commandDesc.Validate(); err != nil {
			return err
		}
		if err := replyDesc.Validate(); err != nil {
			return err
		}
		if commandDesc.Semantics != event.SemanticsCommand {
			return fmt.Errorf("%w: participant command event %q must use COMMAND semantics, got %q",
				ErrInvalidConfig, commandDesc.EventType, commandDesc.Semantics)
		}
		if replyDesc.Semantics != event.SemanticsReply {
			return fmt.Errorf("%w: participant reply event %q must use REPLY semantics, got %q",
				ErrInvalidConfig, replyDesc.EventType, replyDesc.Semantics)
		}
		if step.CommandEventType == "" {
			step.CommandEventType = commandDesc.EventType
		}
		if step.ReplyEventType == "" {
			step.ReplyEventType = replyDesc.EventType
		}
		if step.CommandEventType != commandDesc.EventType || step.ReplyEventType != replyDesc.EventType {
			return fmt.Errorf("%w: participant step %q event types do not match supplied descriptors", ErrInvalidConfig, step.StepName)
		}
		if step.StepName == "" || step.Execute == nil || step.Compensate == nil {
			return fmt.Errorf("%w: participant step requires StepName, Execute, and Compensate", saga.ErrInvalidStep)
		}
		if err := c.ensureScopeUniqueAcrossGroups(commandGroup, participantScope); err != nil {
			return err
		}
		if err := c.registerSagaPublication(replyDesc); err != nil {
			return err
		}
		if err := c.registerSagaSubscription(commandGroup, participantScope, subscriptionKindSagaCommand, commandDesc, event.SubscriptionCapabilities{
			HasSagaArbitration: true,
			MaxDeliver:         -1,
		}); err != nil {
			return err
		}
		c.sagaParticipants = append(c.sagaParticipants, sagaParticipantDecl{
			scope: participantScope,
			step:  step,
		})
		return nil
	}
}

// NewCatalog 校验事件与 Saga 声明；同一契约可以同时发布和订阅，也可以供不同订阅组使用。
func NewCatalog(declarations ...Declaration) (*Catalog, error) {
	c := &Catalog{
		registry:     event.NewRegistry(),
		publications: make(map[string]event.EventDescriptor),
		groups:       make(map[string][]subscription),
		rpcInvokers:  make(map[string]saga.RPCInvoker),
	}
	for _, declaration := range declarations {
		if declaration == nil {
			return nil, fmt.Errorf("%w: nil event declaration", ErrInvalidConfig)
		}
		if err := declaration(c); err != nil {
			return nil, err
		}
	}
	c.sealed = true
	return c, nil
}

func (c *Catalog) register(descriptor event.EventDescriptor) error {
	if c == nil || c.sealed {
		return fmt.Errorf("%w: event catalog is immutable after construction", ErrInvalidConfig)
	}
	if old, err := c.registry.LookupByEventType(descriptor.EventType); err == nil {
		if old != descriptor {
			return fmt.Errorf("%w: event %q has conflicting declarations", event.ErrDescriptorConflict, descriptor.EventType)
		}
		return nil
	}
	return c.registry.Register(descriptor)
}

func (c *Catalog) registerSagaPublication(descriptor event.EventDescriptor) error {
	if err := c.register(descriptor); err != nil {
		return err
	}
	if existing, exists := c.publications[descriptor.EventType]; exists {
		if existing != descriptor {
			return fmt.Errorf("%w: event %q has conflicting publication declarations", event.ErrDescriptorConflict, descriptor.EventType)
		}
		return nil
	}
	c.publications[descriptor.EventType] = descriptor
	return nil
}

func (c *Catalog) registerSagaSubscription(group, scope string, kind subscriptionKind, descriptor event.EventDescriptor, caps event.SubscriptionCapabilities) error {
	if err := c.register(descriptor); err != nil {
		return err
	}
	if err := c.ensureScopeUniqueAcrossGroups(group, scope); err != nil {
		return err
	}
	for _, sub := range c.groups[group] {
		if sub.descriptor.EventType == descriptor.EventType {
			if sub.kind == kind && sub.scope == scope && sub.descriptor == descriptor {
				// 允许同一组内多个 Saga 流程或步骤复用同一 COMMAND / REPLY 通道和同一逻辑职责。
				return nil
			}
			return fmt.Errorf("%w: event %q already subscribed in %q", ErrInvalidConfig, descriptor.EventType, group)
		}
	}
	c.groups[group] = append(c.groups[group], subscription{
		kind:         kind,
		descriptor:   descriptor,
		scope:        scope,
		capabilities: caps,
	})
	return nil
}

func (c *Catalog) ensureScopeUniqueAcrossGroups(group, scope string) error {
	for otherGroup, subscriptions := range c.groups {
		for _, sub := range subscriptions {
			if sub.scope == scope && otherGroup != group {
				return fmt.Errorf("%w: consumer scope %q is already registered", ErrInvalidConfig, scope)
			}
		}
	}
	return nil
}

func (c *Catalog) groupNames() []string {
	groups := make([]string, 0, len(c.groups))
	for group := range c.groups {
		groups = append(groups, group)
	}
	sort.Strings(groups)
	return groups
}

func (c *Catalog) bindings(group, env string, config SubscriptionConfig) ([]consumer.RouteBinding, error) {
	return c.bindingsWithHandlers(group, env, config, nil, nil)
}

func (c *Catalog) bindingsWithHandlers(
	group, env string,
	config SubscriptionConfig,
	orchestrator *saga.Orchestrator,
	participants map[string]*saga.Participant,
) ([]consumer.RouteBinding, error) {
	subs := c.groups[group]
	bindings := make([]consumer.RouteBinding, 0, len(subs))
	for _, sub := range subs {
		sources := append([]string(nil), config.Sources[sub.descriptor.EventType]...)
		if len(sources) == 0 {
			return nil, fmt.Errorf("%w: subscription %q requires sources for %q", ErrInvalidConfig, group, sub.descriptor.EventType)
		}
		handler := sub.handler
		switch sub.kind {
		case subscriptionKindSagaReply:
			if orchestrator != nil {
				wrapped, err := WrapTransactionalHandler(sub.scope, orchestrator.HandleReply)
				if err != nil {
					return nil, err
				}
				handler = wrapped
			}
		case subscriptionKindSagaCommand:
			if participants != nil {
				p := participants[sub.scope]
				if p == nil {
					return nil, fmt.Errorf("%w: missing saga participant %q", ErrInvalidConfig, sub.scope)
				}
				wrapped, err := WrapTransactionalHandler(sub.scope, p.HandleCommand)
				if err != nil {
					return nil, err
				}
				handler = wrapped
			}
		}
		bindings = append(bindings, consumer.RouteBinding{
			Subscription: event.SubscriptionDescriptor{
				ConsumerScope: sub.scope,
				EventType:     sub.descriptor.EventType,
				HandlerMode:   event.HandlerModeTransactional,
				Capabilities:  sub.capabilities,
			},
			AllowedEnv:          env,
			AllowedSourceAppIDs: sources,
			Handler:             handler,
		})
	}
	if len(config.Sources) != len(bindings) {
		return nil, fmt.Errorf("%w: subscription %q contains sources for unregistered events", ErrInvalidConfig, group)
	}
	return bindings, nil
}
